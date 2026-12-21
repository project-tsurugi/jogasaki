/*
 * Copyright 2018-2026 Project Tsurugi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include <cstdlib>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <takatori/plan/forward.h>
#include <takatori/plan/graph.h>
#include <takatori/plan/group.h>
#include <takatori/plan/process.h>
#include <takatori/plan/step_kind.h>
#include <takatori/relation/emit.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/relation/graph.h>
#include <takatori/relation/project.h>
#include <takatori/relation/scan.h>
#include <takatori/relation/step/offer.h>
#include <takatori/relation/step/take_flat.h>
#include <takatori/scalar/cast.h>
#include <takatori/scalar/variable_reference.h>
#include <takatori/type/primitive.h>
#include <yugawara/analyzer/expression_mapping.h>
#include <yugawara/analyzer/variable_mapping.h>
#include <yugawara/binding/factory.h>
#include <yugawara/compiled_info.h>
#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index.h>
#include <yugawara/storage/table.h>

#include <jogasaki/configuration.h>
#include <jogasaki/request_context.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/executor/process/flow.h>
#include <jogasaki/distributed_query/operation_location.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/distributed_query/remote_routing.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/executor/process/processor_info.h>
#include <jogasaki/plan/compiler.h>
#include <jogasaki/plan/distributed_query_compiler_support.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/plan_exception.h>

namespace jogasaki::testing {

namespace {

namespace relation = takatori::relation;
namespace type = takatori::type;

using step_set = std::multiset<takatori::plan::step const*>;

// Test double for capture/selection validation; SQL compilation uses the formal compiler query.
class dummy_operation_locations final : public distributed_query::operation_locations {
public:
    using steps_type = std::unordered_map<takatori::plan::step const*, location_id_set_type>;
    using names_type = std::unordered_map<location_id_type, std::string>;

    dummy_operation_locations(steps_type steps, names_type names) :
        steps_(std::move(steps)),
        names_(std::move(names))
    {}

    [[nodiscard]] location_id_set_type find(takatori::plan::step const& step) const override {
        queried_.emplace_back(std::addressof(step));
        auto it = steps_.find(&step);
        // Throws rather than returning an empty set, so that looking up a step the compiler
        // never placed (foreign, or added after compilation) cannot pass silently.
        if (it == steps_.end()) throw std::out_of_range("step is not part of the compiled graph");
        return it->second;
    }

    [[nodiscard]] std::string location_name(location_id_type id) const override {
        return names_.at(id);
    }

    [[nodiscard]] std::vector<takatori::plan::step const*> const& queried() const noexcept {
        return queried_;
    }

private:
    steps_type steps_;
    names_type names_;
    mutable std::vector<takatori::plan::step const*> queried_{};
};

class operation_location_test : public ::testing::Test {
protected:
    operation_location_test() {
        table_ = storages_.add_table({"T0", {{"C0", type::int8{}}}});
        index_ = storages_.add_index({table_, "I0"});
        catalogs_ = std::make_shared<distributed_query::remote_catalog_snapshot>(
            distributed_query::remote_catalog_snapshot::catalogs_type{},
            distributed_query::remote_catalog_snapshot::definitions_type{{index_.get(), {"worker", distributed_query::remote_declaration_kind::index, 1257}}});
    }

    // Shape of a compiler which did not split the remote source from the local emit.
    takatori::plan::process& add_inline_process() {
        auto& process = plan_.insert(takatori::plan::process{});
        auto c0 = bindings_.stream_variable("c0");
        variables_->bind(c0, type::int8{});
        auto& scan = process.operators().insert(relation::scan{bindings_(*index_), {{bindings_(table_->columns()[0]), c0}}, {}, {}});
        auto& emit = process.operators().insert(relation::emit{
            {
                {c0, "c0"},
            },
        });
        scan.output() >> emit.input();
        return process;
    }

    // Shape after the compiler converted the fence into a forward exchange.
    std::pair<takatori::plan::process*, takatori::plan::process*> add_fenced_processes() {
        auto& source = plan_.insert(takatori::plan::process{});
        auto& forward = plan_.insert(takatori::plan::forward{bindings_.exchange_column("x0")});
        auto& consumer = plan_.insert(takatori::plan::process{});
        auto c0 = bindings_.stream_variable("c0");
        auto d0 = bindings_.stream_variable("d0");
        variables_->bind(c0, type::int8{});
        variables_->bind(forward.columns()[0], type::int8{});
        variables_->bind(d0, type::int8{});
        auto& scan = source.operators().insert(relation::scan{bindings_(*index_), {{bindings_(table_->columns()[0]), c0}}, {}, {}});
        auto& offer = source.operators().insert(relation::step::offer{bindings_.exchange(forward), {{c0, forward.columns()[0]}}});
        scan.output() >> offer.input();
        auto& take = consumer.operators().insert(relation::step::take_flat{bindings_.exchange(forward), {{forward.columns()[0], d0}}});
        auto& emit = consumer.operators().insert(relation::emit{
            {
                {d0, "c0"},
            },
        });
        take.output() >> emit.input();
        source >> forward;
        forward >> consumer;
        return {&source, &consumer};
    }

    [[nodiscard]] yugawara::compiled_info info() const {
        return {std::make_shared<yugawara::analyzer::expression_mapping>(), variables_};
    }

    [[nodiscard]] static std::vector<relation::expression_kind> kinds(takatori::plan::process const& process) {
        std::vector<relation::expression_kind> result{};
        relation::sort_from_upstream(process.operators(), [&](relation::expression const& op) {
            result.emplace_back(op.kind());
        });
        return result;
    }

    yugawara::binding::factory bindings_{};
    yugawara::storage::configurable_provider storages_{};
    std::shared_ptr<yugawara::storage::table const> table_{};
    std::shared_ptr<yugawara::storage::index const> index_{};
    std::shared_ptr<yugawara::analyzer::variable_mapping> variables_{std::make_shared<yugawara::analyzer::variable_mapping>()};
    std::shared_ptr<distributed_query::remote_catalog_snapshot> catalogs_{};
    takatori::plan::graph_type plan_{};
};

TEST_F(operation_location_test, rejects_remote_placement_when_request_role_forbids_dispatch) {
    auto [source, consumer] = add_fenced_processes();
    auto snapshot = std::make_shared<distributed_query::remote_catalog_snapshot>(
        distributed_query::remote_catalog_snapshot::catalogs_type{},
        distributed_query::remote_catalog_snapshot::definitions_type{
            {table_.get(), {"worker", distributed_query::remote_declaration_kind::table, std::nullopt}}});
    for (bool captured : {false, true}) {
        for (bool coordinator : {false, true}) {
            for (bool worker : {false, true}) {
                if (coordinator && !worker) continue;
                SCOPED_TRACE(::testing::Message() << captured << coordinator << worker);
                auto config = std::make_shared<configuration>();
                config->distributed_query_coordinator_enabled(coordinator);
                request_context request{config};
                request.remote_worker(worker);
                request.remote_catalogs(snapshot);
                auto processor = std::make_shared<executor::process::processor_info>(source->operators(), info());
                if (captured) processor->captured_location("worker");
                auto selected = distributed_query::select_remote_execution_server(request, *processor);
                EXPECT_FALSE(selected.server);
                EXPECT_EQ("Remote query execution is not available in this execution context.", selected.error);
                // Rejection must happen before dereferencing the local execution step or starting an RPC.
                executor::process::flow flow{&request, nullptr, processor};
                EXPECT_TRUE(flow.create_tasks().empty());
                ASSERT_TRUE(request.error_info());
                EXPECT_EQ(error_code::restricted_operation_exception, request.error_info()->code());
                EXPECT_EQ(status::err_illegal_operation, request.error_info()->status());
            }
        }
    }
}

TEST_F(operation_location_test, requires_captured_remote_placement_when_dispatch_is_allowed) {
    auto [source, consumer] = add_fenced_processes();
    auto config = std::make_shared<configuration>();
    config->distributed_query_coordinator_enabled(true);
    request_context request{config};
    request.remote_catalogs(std::make_shared<distributed_query::remote_catalog_snapshot>(
        distributed_query::remote_catalog_snapshot::catalogs_type{},
        distributed_query::remote_catalog_snapshot::definitions_type{
            {table_.get(), {"worker", distributed_query::remote_declaration_kind::table, std::nullopt}}}));
    auto processor = std::make_shared<executor::process::processor_info>(source->operators(), info());
    auto selected = distributed_query::select_remote_execution_server(request, *processor);
    EXPECT_FALSE(selected.server);
    EXPECT_EQ("Compiler-provided execution locations are required for a remote process.", selected.error);
    // A null local step would fail if the guard incorrectly continued into local execution.
    executor::process::flow flow{&request, nullptr, processor};
    EXPECT_TRUE(flow.create_tasks().empty());
    ASSERT_TRUE(request.error_info());
    EXPECT_EQ(error_code::restricted_operation_exception, request.error_info()->code());
    processor->captured_location("captured-worker");
    selected = distributed_query::select_remote_execution_server(request, *processor);
    EXPECT_TRUE(selected.error.empty());
    EXPECT_EQ(std::optional<std::string>{"captured-worker"}, selected.server);
}

TEST_F(operation_location_test, explicit_local_placement_does_not_route_again_on_a_worker) {
    auto [source, consumer] = add_fenced_processes();
    executor::process::processor_info processor{source->operators(), info()};
    processor.captured_location({});
    auto snapshot = std::make_shared<distributed_query::remote_catalog_snapshot>(
        distributed_query::remote_catalog_snapshot::catalogs_type{},
        distributed_query::remote_catalog_snapshot::definitions_type{
            {table_.get(), {"worker", distributed_query::remote_declaration_kind::table, std::nullopt}}});
    for (bool coordinator : {false, true}) {
        for (bool worker : {false, true}) {
            auto config = std::make_shared<configuration>();
            config->distributed_query_coordinator_enabled(coordinator);
            request_context request{config};
            request.remote_worker(worker);
            request.remote_catalogs(snapshot);
            auto selected = distributed_query::select_remote_execution_server(request, processor);
            EXPECT_TRUE(selected.error.empty());
            EXPECT_FALSE(selected.server);
        }
    }
}

TEST_F(operation_location_test, removed_environment_override_is_always_ignored) {
    constexpr auto name = "JOGASAKI_DQ_REMOTE_EXECUTION_SERVER";
    auto* original = std::getenv(name);
    class restore_environment {
    public:
        explicit restore_environment(std::optional<std::string> original) : original_(std::move(original)) {}
        ~restore_environment() {
            if (original_) setenv("JOGASAKI_DQ_REMOTE_EXECUTION_SERVER", original_->c_str(), 1);
            else unsetenv("JOGASAKI_DQ_REMOTE_EXECUTION_SERVER");
        }
    private:
        std::optional<std::string> original_;
    } restore{original ? std::optional<std::string>{original} : std::nullopt};
    ASSERT_EQ(0, setenv(name, "environment-only-worker", 1));
    auto [source, consumer] = add_fenced_processes();
    executor::process::processor_info processor{source->operators(), info()};
    auto option = std::make_shared<api::transaction_option>();
    option->readonly(true);
    auto transaction = std::make_shared<transaction_context>(nullptr, option);
    for (bool coordinator : {false, true}) {
        for (bool worker : {false, true}) {
            auto config = std::make_shared<configuration>();
            config->distributed_query_coordinator_enabled(coordinator);
            request_context request{config};
            request.remote_worker(worker);
            request.transaction(transaction);
            auto selected = distributed_query::select_remote_execution_server(request, processor);
            EXPECT_TRUE(selected.error.empty());
            EXPECT_FALSE(selected.server);
        }
    }
    auto config = std::make_shared<configuration>();
    config->distributed_query_coordinator_enabled(true);
    request_context request{config};
    request.transaction(transaction);
    auto selected = distributed_query::select_remote_execution_server(request, processor);
    EXPECT_TRUE(selected.error.empty());
    EXPECT_FALSE(selected.server);
    processor.captured_location({});
    selected = distributed_query::select_remote_execution_server(request, processor);
    EXPECT_TRUE(selected.error.empty());
    EXPECT_FALSE(selected.server);
}

TEST_F(operation_location_test, absent_placement_remains_local_when_dispatch_is_disabled) {
    auto [source, consumer] = add_fenced_processes();
    executor::process::processor_info processor{source->operators(), info()};
    auto config = std::make_shared<configuration>();
    config->distributed_query_coordinator_enabled(false);
    request_context request{config};
    auto selected = distributed_query::select_remote_execution_server(request, processor);
    EXPECT_TRUE(selected.error.empty());
    EXPECT_FALSE(selected.server);
}

TEST_F(operation_location_test, preserves_generation_failure_status_at_capture) {
    auto [source, consumer] = add_fenced_processes();
    dummy_operation_locations query{{{source, {7}}, {consumer, {0}}}, {{7, "worker"}}};
    // The table is remote, but this snapshot cannot map its index declaration.
    distributed_query::remote_catalog_snapshot missing{
        {}, {{table_.get(), {"worker", distributed_query::remote_declaration_kind::table, std::nullopt}}}};
    auto captured = distributed_query::capture_process_locations(plan_, query, &missing);
    EXPECT_FALSE(captured.locations);
    EXPECT_EQ(error_code::compile_exception, captured.code);
    auto valid = distributed_query::capture_process_locations(plan_, query, catalogs_.get());
    EXPECT_TRUE(valid.error.empty()) << valid.error;
    EXPECT_EQ(error_code::none, valid.code);

}

TEST_F(operation_location_test, queries_each_compiled_process_once_and_keeps_graph) {
    auto [source, consumer] = add_fenced_processes();
    auto source_kinds = kinds(*source);
    auto consumer_kinds = kinds(*consumer);
    dummy_operation_locations query{{{source, {7}}, {consumer, {0}}}, {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    ASSERT_TRUE(captured.error.empty()) << captured.error;
    // Exactly the compiled process objects, each once; the forward exchange is not placed.
    EXPECT_EQ((step_set{source, consumer}), step_set(query.queried().begin(), query.queried().end()));
    EXPECT_EQ(3, plan_.size());
    EXPECT_EQ(source_kinds, kinds(*source));
    EXPECT_EQ(consumer_kinds, kinds(*consumer));
    ASSERT_EQ(2, captured.locations->size());
    ASSERT_TRUE(captured.locations->find(*source));
    EXPECT_EQ("worker", captured.locations->find(*source)->server);
    // The local emit consumer stays on the coordinator.
    ASSERT_TRUE(captured.locations->find(*consumer));
    EXPECT_TRUE(captured.locations->find(*consumer)->server.empty());
}

TEST_F(operation_location_test, dummy_query_throws_for_steps_it_did_not_place) {
    auto [source, consumer] = add_fenced_processes();
    dummy_operation_locations query{{{source, {7}}, {consumer, {0}}}, {{7, "worker"}}};
    auto& added = plan_.insert(takatori::plan::process{});
    takatori::plan::process foreign{};

    EXPECT_THROW((void) query.find(added), std::out_of_range);
    EXPECT_THROW((void) query.find(foreign), std::out_of_range);
    EXPECT_THROW((void) query.location_name(9), std::out_of_range);
    // Capturing after a step was added reaches that step, which the query cannot answer.
    EXPECT_THROW((void) distributed_query::capture_process_locations(plan_, query, catalogs_.get()), std::out_of_range);
}

TEST_F(operation_location_test, captured_locations_reject_foreign_and_added_steps) {
    auto [source, consumer] = add_fenced_processes();
    dummy_operation_locations query{{{source, {7}}, {consumer, {0}}}, {{7, "worker"}}};
    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());
    ASSERT_TRUE(captured.error.empty()) << captured.error;
    auto& added = plan_.insert(takatori::plan::process{});
    takatori::plan::process foreign{};

    EXPECT_EQ(nullptr, captured.locations->find(added));
    EXPECT_EQ(nullptr, captured.locations->find(foreign));
    auto mirrors = std::make_shared<jogasaki::plan::mirror_container>();
    mirrors->process_locations(captured.locations);
    executor::process::processor_info processor{source->operators(), info()};
    EXPECT_THROW(jogasaki::plan::apply_remote_process_location(added, *mirrors, processor), jogasaki::plan::plan_exception);
    EXPECT_THROW(jogasaki::plan::apply_remote_process_location(foreign, *mirrors, processor), jogasaki::plan::plan_exception);
    // Rejection uses the captured identity; the query is not consulted again.
    EXPECT_EQ(2, query.queried().size());
}

TEST_F(operation_location_test, captured_location_outlives_query_owner_and_reaches_processor) {
    auto [source, consumer] = add_fenced_processes();
    auto query = std::make_shared<dummy_operation_locations>(
        dummy_operation_locations::steps_type{{source, {7}}, {consumer, {0}}},
        dummy_operation_locations::names_type{{7, "worker"}});
    std::weak_ptr<dummy_operation_locations> observer = query;
    auto captured = distributed_query::capture_process_locations(plan_, *query, catalogs_.get());
    ASSERT_TRUE(captured.error.empty()) << captured.error;
    query.reset();
    ASSERT_TRUE(observer.expired());

    auto compiled = info();
    auto mirrors = std::make_shared<jogasaki::plan::mirror_container>();
    mirrors->set(
        source,
        std::make_shared<executor::process::impl::block_variables_definition const>(source->operators(), compiled)
    );
    mirrors->set(
        consumer,
        std::make_shared<executor::process::impl::block_variables_definition const>(consumer->operators(), compiled)
    );
    mirrors->process_locations(captured.locations);
    auto remote = jogasaki::plan::impl::create(*source, compiled, mirrors, nullptr);
    auto local = jogasaki::plan::impl::create(*consumer, compiled, mirrors, nullptr);

    ASSERT_TRUE(remote.info()->captured_location());
    EXPECT_EQ("worker", *remote.info()->captured_location());
    ASSERT_TRUE(local.info()->captured_location());
    EXPECT_TRUE(local.info()->captured_location()->empty());
}

TEST_F(operation_location_test, rejects_remote_emit_consumer_without_rewriting) {
    auto [source, consumer] = add_fenced_processes();
    auto consumer_kinds = kinds(*consumer);
    dummy_operation_locations query{{{source, {0}}, {consumer, {7}}}, {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    EXPECT_NE(std::string::npos, captured.error.find("did not separate")) << captured.error;
    EXPECT_FALSE(captured.locations);
    EXPECT_EQ(3, plan_.size());
    EXPECT_EQ(consumer_kinds, kinds(*consumer));
}

TEST_F(operation_location_test, rejects_unsplit_remote_process_without_rewriting) {
    auto& process = add_inline_process();
    auto process_kinds = kinds(process);
    dummy_operation_locations query{{{&process, {7}}}, {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    EXPECT_NE(std::string::npos, captured.error.find("did not separate")) << captured.error;
    EXPECT_FALSE(captured.locations);
    EXPECT_EQ(1, plan_.size());
    EXPECT_EQ(process_kinds, kinds(process));
    EXPECT_EQ((step_set{&process}), step_set(query.queried().begin(), query.queried().end()));
}

TEST_F(operation_location_test, rejects_empty_multiple_and_unknown_locations) {
    auto [source, consumer] = add_fenced_processes();
    auto error_for = [&, source = source, consumer = consumer](distributed_query::operation_locations::location_id_set_type ids) {
        dummy_operation_locations query{{{source, std::move(ids)}, {consumer, {0}}}, {{7, "worker"}, {8, "other"}}};
        return distributed_query::capture_process_locations(plan_, query, catalogs_.get()).error;
    };

    EXPECT_NE(std::string::npos, error_for({}).find("no executable location"));
    EXPECT_TRUE(error_for({0, 7}).empty());
    EXPECT_NE(std::string::npos, error_for({7, 8}).find("multiple remote executable locations"));
    EXPECT_NE(std::string::npos, error_for({9}).find("unknown location ID 9"));
    EXPECT_TRUE(error_for({7}).empty());
}

TEST_F(operation_location_test, prefers_local_including_multiple_remote_candidates) {
    auto [source, consumer] = add_fenced_processes();
    auto original_source = kinds(*source);
    auto original_consumer = kinds(*consumer);
    for (auto ids : {distributed_query::operation_locations::location_id_set_type{0}, {0, 7}, {7, 0}, {0, 7, 8}, {0, 99}}) {
        // No remote names are registered: local preference must not query them.
        dummy_operation_locations query{{{source, ids}, {consumer, ids}}, {}};
        auto result = distributed_query::capture_process_locations(plan_, query, catalogs_.get());
        ASSERT_TRUE(result.error.empty()) << result.error;
        ASSERT_TRUE(result.locations);
        for (auto* process : {source, consumer}) {
            auto* location = result.locations->find(*process);
            ASSERT_TRUE(location);
            EXPECT_EQ(0, location->id);
            EXPECT_TRUE(location->server.empty());
        }
        EXPECT_EQ((step_set{source, consumer}), step_set(query.queried().begin(), query.queried().end()));
        EXPECT_EQ(original_source, kinds(*source));
        EXPECT_EQ(original_consumer, kinds(*consumer));
    }
}

TEST_F(operation_location_test, phase_c0_relay_prefers_local_without_counting_another_remote) {
    auto [source, consumer] = add_fenced_processes();
    // Insert a take_flat -> offer relay between two forward exchanges.
    auto& input = takatori::util::unsafe_downcast<takatori::plan::forward>(source->downstreams()[0]);
    auto& output = plan_.insert(takatori::plan::forward{bindings_.exchange_column("relay_output")});
    auto& relay = plan_.insert(takatori::plan::process{});
    auto variable = bindings_.stream_variable("relay_value");
    variables_->bind(variable, type::int8{});
    variables_->bind(output.columns()[0], type::int8{});
    auto& take = relay.operators().insert(relation::step::take_flat{
        bindings_.exchange(input), {{input.columns()[0], variable}}});
    auto& offer = relay.operators().insert(relation::step::offer{
        bindings_.exchange(output), {{variable, output.columns()[0]}}});
    take.output() >> offer.input();
    for (auto& op : consumer->operators()) {
        if (op.kind() != relation::expression_kind::take_flat) continue;
        auto& sink = takatori::util::unsafe_downcast<relation::step::take_flat>(op);
        sink.source() = bindings_.exchange(output);
        sink.columns()[0].source() = output.columns()[0];
    }
    input.remove_downstream(*consumer);
    input >> relay;
    relay >> output;
    output >> *consumer;
    auto source_kinds = kinds(*source);
    auto relay_kinds = kinds(relay);
    auto consumer_kinds = kinds(*consumer);
    dummy_operation_locations query{{{source, {7}}, {&relay, {0, 7}}, {consumer, {0}}}, {{7, "worker"}}};
    auto result = distributed_query::capture_process_locations(plan_, query, catalogs_.get());
    ASSERT_TRUE(result.error.empty()) << result.error;
    ASSERT_TRUE(result.locations);
    EXPECT_EQ(7, result.locations->find(*source)->id);
    EXPECT_EQ(0, result.locations->find(relay)->id);
    EXPECT_EQ(0, result.locations->find(*consumer)->id);
    EXPECT_EQ((step_set{source, &relay, consumer}), step_set(query.queried().begin(), query.queried().end()));
    EXPECT_EQ(source_kinds, kinds(*source));
    EXPECT_EQ(relay_kinds, kinds(relay));
    EXPECT_EQ(consumer_kinds, kinds(*consumer));
}

TEST_F(operation_location_test, rejects_multiple_remote_processes) {
    auto [first, first_consumer] = add_fenced_processes();
    auto [second, second_consumer] = add_fenced_processes();
    dummy_operation_locations query{
        {{first, {7}}, {first_consumer, {0}}, {second, {7}}, {second_consumer, {0}}},
        {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    EXPECT_NE(std::string::npos, captured.error.find("at most one")) << captured.error;
    EXPECT_FALSE(captured.locations);
}

TEST_F(operation_location_test, rejects_remote_output_into_non_forward_exchange) {
    auto& process = plan_.insert(takatori::plan::process{});
    auto c0 = bindings_.stream_variable("c0");
    auto g0 = bindings_.exchange_column("g0");
    auto& group = plan_.insert(takatori::plan::group{
        {
            g0,
        },
        {
            g0,
        },
    });
    auto& scan = process.operators().insert(relation::scan{bindings_(*index_), {{bindings_(table_->columns()[0]), c0}}, {}, {}});
    auto& offer = process.operators().insert(relation::step::offer{bindings_.exchange(group), {{c0, g0}}});
    scan.output() >> offer.input();
    process >> group;
    dummy_operation_locations query{{{&process, {7}}}, {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    EXPECT_NE(std::string::npos, captured.error.find("single forward")) << captured.error;
    EXPECT_FALSE(captured.locations);
}

TEST_F(operation_location_test, rejects_remote_output_not_connected_downstream) {
    auto& process = plan_.insert(takatori::plan::process{});
    auto& forward = plan_.insert(takatori::plan::forward{bindings_.exchange_column("x0")});
    auto c0 = bindings_.stream_variable("c0");
    auto& scan = process.operators().insert(relation::scan{bindings_(*index_), {{bindings_(table_->columns()[0]), c0}}, {}, {}});
    auto& offer = process.operators().insert(relation::step::offer{bindings_.exchange(forward), {{c0, forward.columns()[0]}}});
    scan.output() >> offer.input();
    // The step graph has no process -> forward edge, so the runtime would bind no output.
    dummy_operation_locations query{{{&process, {7}}}, {{7, "worker"}}};

    auto captured = distributed_query::capture_process_locations(plan_, query, catalogs_.get());

    EXPECT_NE(std::string::npos, captured.error.find("single forward")) << captured.error;
    EXPECT_FALSE(captured.locations);
}

} // namespace

TEST_F(operation_location_test, unsupported_type_is_a_diagnostic_not_a_query_exception) {
    auto [source, consumer] = add_fenced_processes();
    relation::scan* scan{};
    relation::step::offer* offer{};
    for (auto& op : source->operators()) {
        if (op.kind() == relation::expression_kind::scan) scan = &static_cast<relation::scan&>(op);
        if (op.kind() == relation::expression_kind::offer) offer = &static_cast<relation::step::offer&>(op);
    }
    ASSERT_TRUE(scan); ASSERT_TRUE(offer);
    auto c1 = bindings_.stream_variable("small");
    using scalar = takatori::scalar::cast;
    using column = relation::project::column;
    auto& project = source->operators().insert(relation::project{
        std::initializer_list<takatori::util::rvalue_reference_wrapper<column>>{
            column{c1, scalar{type::int1{}, takatori::scalar::cast_loss_policy::error,
                takatori::scalar::variable_reference{scan->columns()[0].destination()}}},
        },
    });
    scan->output().disconnect_all();
    scan->output() >> project.input();
    project.output() >> offer->input();
    dummy_operation_locations query{{{source, {7}}, {consumer, {0}}}, {{7, "worker"}}};
    distributed_query::process_locations_result result{};
    EXPECT_NO_THROW(result = distributed_query::capture_process_locations(plan_, query, catalogs_.get()));
    EXPECT_FALSE(result.locations);
    EXPECT_NE(std::string::npos, result.error.find("unsupported remote execution type"));
}

} // namespace jogasaki::testing
