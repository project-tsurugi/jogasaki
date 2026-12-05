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
#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <mutex>
#include <optional>
#include <string>
#include <sstream>
#include <utility>
#include <unordered_map>
#include <vector>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <takatori/relation/sort_direction.h>
#include <takatori/type/primitive.h>
#include <takatori/util/reference_vector.h>
#include <yugawara/aggregate/configurable_provider.h>
#include <yugawara/aggregate/declaration.h>
#include <yugawara/aggregate/provider.h>
#include <yugawara/function/configurable_provider.h>
#include <yugawara/function/declaration.h>
#include <yugawara/function/provider.h>
#include <yugawara/schema/catalog.h>
#include <yugawara/schema/configurable_provider.h>
#include <yugawara/schema/declaration.h>
#include <yugawara/schema/provider.h>
#include <yugawara/storage/column.h>
#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index.h>
#include <yugawara/storage/provider.h>
#include <yugawara/storage/table.h>
#include <yugawara/variable/criteria.h>
#include <yugawara/variable/nullity.h>
#include <tateyama/grpc/distributed_query/service_adapter.h>
#include <tateyama/proto/distributed_query/remote_catalog.grpc.pb.h>

#include <jogasaki/api/api_test_base.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/utils/create_req_info.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/distributed_query/local_catalog_handler.h>
#include <jogasaki/distributed_query/remote_catalog_command.h>
#include <jogasaki/distributed_query/remote_catalog_decoder.h>
#include <jogasaki/distributed_query/remote_catalog_encoder.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/distributed_query/remote_function_id_registry.h>
#include <jogasaki/distributed_query/rpc_remote_catalog_fetcher.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/plan/compile_option.h>
#include <jogasaki/error_code.h>

namespace jogasaki::testing {
namespace {

namespace wire = ::tateyama::grpc::proto;
namespace dq = ::tateyama::grpc::distributed_query;
using type_ptr = std::shared_ptr<takatori::type::data const>;

enum class stream_mode { normal, fail_after_first, sequence_gap, wait_for_deadline };

// one element per response, so that reassembly across fragments is always exercised
std::vector<wire::RemoteCatalogResponse> one_element_per_fragment(wire::RemoteCatalog const& catalog) {
    std::vector<wire::RemoteCatalogResponse> result{};
    auto next = [&]() -> wire::RemoteCatalog& {
        result.emplace_back();
        result.back().set_sequence_number(result.size() - 1);
        return *result.back().mutable_catalog_fragment();
    };
    for (auto const& e : catalog.schema_list()) *next().add_schema_list() = e;
    for (auto const& e : catalog.table_list()) *next().add_table_list() = e;
    for (auto const& e : catalog.column_list()) *next().add_column_list() = e;
    for (auto const& e : catalog.index_list()) *next().add_index_list() = e;
    for (auto const& e : catalog.function_list()) *next().add_function_list() = e;
    for (auto const& e : catalog.aggregate_function_list()) *next().add_aggregate_function_list() = e;
    return result;
}

/** @brief stream catalog fragments from the in-process Tateyama catalog handler. */
class catalog_server final : public wire::DistributedQueryService::Service {
public:
    std::shared_ptr<dq::remote_catalog_handler> handler{};
    std::atomic<stream_mode> mode{stream_mode::normal};
    std::atomic_int calls{};
    grpc::StatusCode failure{grpc::StatusCode::OK};
    std::atomic_int execution_calls{};

    grpc::Status ExecuteRemoteProcess(grpc::ServerContext*, wire::RemoteProcessRequest const*,
        grpc::ServerWriter<wire::RemoteProcessResult>*) override {
        ++execution_calls;
        return {grpc::StatusCode::INTERNAL, "unexpected remote execution during catalog test"};
    }


    grpc::Status GetRemoteCatalog(
        grpc::ServerContext* context,
        wire::RemoteCatalogRequest const* request,
        grpc::ServerWriter<wire::RemoteCatalogResponse>* writer
    ) override {
        ++calls;
        {
            std::lock_guard lock{mutex_};
            metadata_ = request->metadata();
            finite_deadline_ = context->deadline() < std::chrono::system_clock::time_point::max();
        }
        if (mode == stream_mode::wait_for_deadline) {
            while (!context->IsCancelled()) std::this_thread::sleep_for(std::chrono::milliseconds{1});
            return {grpc::StatusCode::CANCELLED, "deadline reached"};
        }
        if (failure != grpc::StatusCode::OK) {
            return {failure, "injected catalog failure"};
        }
        auto result = (*handler)();
        if (!result.success) {
            return {result.error_kind == dq::remote_catalog_error_kind::unsupported ?
                grpc::StatusCode::UNIMPLEMENTED : grpc::StatusCode::INTERNAL, result.error};
        }
        wire::RemoteCatalog catalog{};
        if (!catalog.ParseFromString(result.catalog)) return {grpc::StatusCode::INTERNAL, "malformed catalog"};
        auto responses = one_element_per_fragment(catalog);
        for (std::size_t i = 0; i < responses.size(); ++i) {
            if (i == 1 && mode == stream_mode::fail_after_first) {
                return {grpc::StatusCode::UNAVAILABLE, "injected failure after the first fragment"};
            }
            if (i == 1 && mode == stream_mode::sequence_gap) responses[i].set_sequence_number(5);
            if (!writer->Write(responses[i])) return {grpc::StatusCode::CANCELLED, "closed"};
        }
        return grpc::Status::OK;
    }

    [[nodiscard]] wire::CatalogRequestMetadata metadata() {
        std::lock_guard lock{mutex_};
        return metadata_;
    }

    [[nodiscard]] bool finite_deadline() {
        std::lock_guard lock{mutex_};
        return finite_deadline_;
    }

private:
    std::mutex mutex_{};
    wire::CatalogRequestMetadata metadata_{};
    bool finite_deadline_{};
};

class encoding_handler final : public dq::remote_catalog_handler {
public:
    explicit encoding_handler(std::shared_ptr<yugawara::schema::catalog const> catalog) : catalog_(std::move(catalog)) {}

    dq::remote_catalog_result operator()() override {
        wire::RemoteCatalog message{};
        std::string diagnostic{};
        if (auto rc = distributed_query::remote_catalog_encoder{}.encode(*catalog_, message, diagnostic); rc != status::ok) {
            return {false, {}, diagnostic, rc == status::err_unsupported ?
                dq::remote_catalog_error_kind::unsupported : dq::remote_catalog_error_kind::internal};
        }
        return {true, message.SerializeAsString(), {}};
    }

private:
    std::shared_ptr<yugawara::schema::catalog const> catalog_;
};

class unsupported_handler final : public dq::remote_catalog_handler {
public:
    dq::remote_catalog_result operator()() override {
        return {false, {}, "unsupported data type: bit", dq::remote_catalog_error_kind::unsupported};
    }
};

type_ptr int8_type() { return std::make_shared<takatori::type::int8>(); }

// remote_schema.T(C0 BIGINT PRIMARY KEY) with one scalar and one aggregate function
std::shared_ptr<yugawara::schema::catalog const> remote_catalog(bool include_optional_fields = false, std::optional<std::uint64_t> index_identity = 502) {
    auto storage = std::make_shared<yugawara::storage::configurable_provider>();
    auto table = std::make_shared<yugawara::storage::table>(
        std::optional<yugawara::storage::table::definition_id_type>{501}, "T",
        takatori::util::reference_vector<yugawara::storage::column>{}, std::string{});
    table->columns().emplace_back("C0", int8_type(), yugawara::variable::criteria{yugawara::variable::nullity{false}},
        yugawara::storage::column_value{}, yugawara::storage::column_feature_set{});
    if (include_optional_fields) {
        table->columns().emplace_back("C1", int8_type(), yugawara::variable::criteria{yugawara::variable::nullity{true}},
            yugawara::storage::column_value{}, yugawara::storage::column_feature_set{});
    }
    storage->add_table(table);
    std::vector<yugawara::storage::index::column_ref> values{};
    if (include_optional_fields) values.emplace_back(table->columns()[1]);
    auto features = yugawara::storage::index_feature_set{yugawara::storage::index_feature::primary,
        yugawara::storage::index_feature::find, yugawara::storage::index_feature::scan,
        yugawara::storage::index_feature::unique};
    if (include_optional_fields) features.insert(yugawara::storage::index_feature::unique_constraint);
    std::vector<yugawara::storage::index::key> keys{};
    keys.emplace_back(table->columns()[0], include_optional_fields ? takatori::relation::sort_direction::descendant :
        takatori::relation::sort_direction::ascendant);
    storage->add_index(yugawara::storage::index{
        index_identity, table, "T", std::move(keys), std::move(values), features, std::string{}});
    auto functions = std::make_shared<yugawara::function::configurable_provider>();
    functions->add(yugawara::function::declaration{503, "remote_f", int8_type(), std::vector<type_ptr>{int8_type()},
        {yugawara::function::function_feature::scalar_function}});
    auto aggregates = std::make_shared<yugawara::aggregate::configurable_provider>();
    aggregates->add(yugawara::aggregate::declaration{504, "remote_agg", int8_type(), std::vector<type_ptr>{int8_type()}, true});
    auto schemas = std::make_shared<yugawara::schema::configurable_provider>();
    schemas->add(yugawara::schema::declaration{std::nullopt, "remote_schema", storage, {}, functions, aggregates});
    return std::make_shared<yugawara::schema::catalog>("remote_source", std::nullopt, schemas);
}

template <class Provider, class Declaration>
std::shared_ptr<Declaration const> first(Provider const& provider) {
    std::shared_ptr<Declaration const> result{};
    provider.each([&](std::shared_ptr<Declaration const> const& d) { if (!result) result = d; });
    return result;
}

}  // namespace

class remote_catalog_rpc_test : public ::testing::Test, public api_test_base {
public:
    bool to_explain() override { return false; }

    void SetUp() override {
        int port{};
        grpc::ServerBuilder builder{};
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&remote_);
        server_ = builder.BuildAndStart();
        ASSERT_TRUE(server_);
        remote_.handler = std::make_shared<encoding_handler>(remote_catalog());
        auto cfg = std::make_shared<configuration>();
        cfg->distributed_query_coordinator_enabled(true);
        cfg->distributed_query_remote_servers({
            {"worker", "dns:///127.0.0.1:" + std::to_string(port), false, distributed_query::root_certificate_source::none, {}}});
        db_setup(cfg);
    }

    void TearDown() override {
        if (db_) db_teardown();
        if (server_) server_->Shutdown();
    }

protected:
    catalog_server remote_{};
    std::unique_ptr<grpc::Server> server_{};

    std::shared_ptr<distributed_query::remote_catalog_manager> manager() { return db_impl()->remote_catalogs_manager(); }

    status create(std::string const& name, std::string& diagnostic) {
        return distributed_query::execute_create_foreign_catalog({{name, "worker"}, false, false}, *manager(),
            db_impl()->remote_server_channels(), diagnostic);
    }
};

TEST_F(remote_catalog_rpc_test, formal_sql_create_and_drop_use_catalog_rpc) {
    db_impl()->config()->lowercase_regular_identifiers(true);
    EXPECT_TRUE(manager()->entries()->empty());
    execute_statement("CREATE FOREIGN CATALOG Remote SERVER WORKER");
    auto catalog = manager()->find_catalog("remote");
    ASSERT_TRUE(catalog);
    EXPECT_FALSE(manager()->find_catalog("Remote"));
    EXPECT_EQ(1, remote_.calls);
    EXPECT_EQ(0, remote_.execution_calls);
    auto schema = catalog->schema_provider().find("remote_schema");
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("T");
    ASSERT_TRUE(table);
    EXPECT_EQ(501U, manager()->snapshot()->remote_definition(*table)->remote_definition_id);
    execute_statement("DROP FOREIGN CATALOG REMOTE");
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(1, remote_.calls);
    db_impl()->config()->lowercase_regular_identifiers(false);
}

TEST_F(remote_catalog_rpc_test, formal_catalog_registration_is_independent_of_transaction_rollback) {
    auto create_tx = utils::create_transaction(*db_);
    execute_statement("CREATE FOREIGN CATALOG remote SERVER worker", *create_tx);
    ASSERT_TRUE(manager()->find_catalog("remote"));
    ASSERT_EQ(status::ok, create_tx->abort());
    EXPECT_TRUE(manager()->find_catalog("remote"));
    EXPECT_EQ(1, remote_.calls);
    auto drop_tx = utils::create_transaction(*db_);
    execute_statement("DROP FOREIGN CATALOG remote", *drop_tx);
    EXPECT_FALSE(manager()->find_catalog("remote"));
    ASSERT_EQ(status::ok, drop_tx->abort());
    EXPECT_FALSE(manager()->find_catalog("remote"));
    EXPECT_EQ(1, remote_.calls);
    EXPECT_EQ(0, remote_.execution_calls);
}

TEST_F(remote_catalog_rpc_test, formal_sql_respects_disabled_identifier_normalization) {
    db_impl()->config()->lowercase_regular_identifiers(false);
    execute_statement("CREATE FOREIGN CATALOG Remote SERVER worker");
    EXPECT_TRUE(manager()->find_catalog("Remote"));
    EXPECT_FALSE(manager()->find_catalog("remote"));
    execute_statement("DROP FOREIGN CATALOG Remote");
    EXPECT_TRUE(manager()->entries()->empty());
}

TEST_F(remote_catalog_rpc_test, formal_sql_conditions_are_evaluated_at_execution) {
    execute_statement("CREATE FOREIGN CATALOG IF NOT EXISTS remote SERVER worker");
    execute_statement("CREATE FOREIGN CATALOG IF NOT EXISTS remote SERVER worker");
    EXPECT_EQ(1, remote_.calls);
    test_stmt_err("CREATE FOREIGN CATALOG remote SERVER worker", error_code::target_already_exists_exception);
    execute_statement("CREATE FOREIGN CATALOG IF NOT EXISTS remote SERVER IF EXISTS missing");
    execute_statement("CREATE FOREIGN CATALOG skipped SERVER IF EXISTS missing");
    EXPECT_FALSE(manager()->find_catalog("skipped"));
    EXPECT_EQ(1, remote_.calls);
    test_stmt_err("CREATE FOREIGN CATALOG failed SERVER missing", error_code::target_not_found_exception);
    EXPECT_FALSE(manager()->find_catalog("failed"));
    api::statement_handle drop{};
    ASSERT_EQ(status::ok, db_->prepare("DROP FOREIGN CATALOG IF EXISTS later", drop));
    execute_statement("CREATE FOREIGN CATALOG later SERVER worker");
    ASSERT_TRUE(manager()->find_catalog("later"));
    execute_statement(drop);
    EXPECT_FALSE(manager()->find_catalog("later"));
    ASSERT_EQ(status::ok, db_->destroy_statement(drop));
    execute_statement("DROP FOREIGN CATALOG IF EXISTS missing");
    test_stmt_err("DROP FOREIGN CATALOG missing", error_code::target_not_found_exception);
}

TEST_F(remote_catalog_rpc_test, formal_sql_preserves_delimited_catalog_and_server_names) {
    execute_statement("CREATE FOREIGN CATALOG \"Remote.Catalog\" SERVER \"worker\"");
    ASSERT_TRUE(manager()->find_catalog("Remote.Catalog"));
    EXPECT_FALSE(manager()->find_catalog("remote.catalog"));
    execute_statement("DROP FOREIGN CATALOG \"Remote.Catalog\"");
    EXPECT_TRUE(manager()->entries()->empty());
    test_stmt_err("CREATE FOREIGN CATALOG other SERVER \"WORKER\"", error_code::target_not_found_exception);
    EXPECT_FALSE(manager()->find_catalog("other"));
    EXPECT_EQ(1, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, formal_sql_rejects_qualified_names_and_drop_behaviors_during_compile) {
    for (auto sql : {"CREATE FOREIGN CATALOG a.b SERVER worker", "CREATE FOREIGN CATALOG remote SERVER a.b",
                     "DROP FOREIGN CATALOG a.b"}) {
        SCOPED_TRACE(sql);
        test_stmt_err(sql, error_code::unsupported_compiler_feature_exception);
    }
    for (auto sql : {"DROP FOREIGN CATALOG remote CASCADE", "DROP FOREIGN CATALOG remote RESTRICT"}) {
        SCOPED_TRACE(sql);
        test_stmt_err(sql, error_code::syntax_exception);
    }
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(0, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, formal_sql_prepare_and_explain_have_no_registration_side_effect) {
    api::statement_handle prepared{};
    ASSERT_EQ(status::ok, db_->prepare("CREATE FOREIGN CATALOG remote SERVER worker", prepared));
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, statement));
    EXPECT_TRUE(api::impl::get_impl(*statement).body()->is_ddl());
    std::ostringstream explain{};
    std::shared_ptr<error::error_info> error{};
    EXPECT_EQ(status::ok, db_impl()->explain(*statement, explain, error, {}));
    EXPECT_FALSE(explain.str().empty());
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(0, remote_.calls);
    ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
    plan::compile_option option{};
    option.explain_by_text_only(true);
    std::unordered_map<std::string, api::field_type_kind> variables{};
    for (auto sql : {"CREATE FOREIGN CATALOG remote SERVER worker", "DROP FOREIGN CATALOG remote"}) {
        ASSERT_EQ(status::ok, db_impl()->prepare(sql, variables, prepared, error, option));
        ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
    }
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(0, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, formal_sql_failed_fetch_does_not_publish_and_can_retry) {
    remote_.failure = grpc::StatusCode::UNAVAILABLE;
    test_stmt_err("CREATE FOREIGN CATALOG remote SERVER worker", error_code::sql_execution_exception);
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(1, remote_.calls);
    remote_.failure = grpc::StatusCode::OK;
    execute_statement("CREATE FOREIGN CATALOG remote SERVER worker");
    EXPECT_TRUE(manager()->find_catalog("remote"));
    EXPECT_EQ(2, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, formal_sql_requires_administrator_before_catalog_changes) {
    auto info = utils::create_req_info("user1", tateyama::api::server::user_type::standard);
    test_stmt_err("CREATE FOREIGN CATALOG remote SERVER worker", info, error_code::permission_error);
    EXPECT_TRUE(manager()->entries()->empty());
    EXPECT_EQ(0, remote_.calls);
    execute_statement("CREATE FOREIGN CATALOG remote SERVER worker");
    auto original = manager()->find_catalog("remote");
    test_stmt_err("DROP FOREIGN CATALOG remote", info, error_code::permission_error);
    EXPECT_EQ(original, manager()->find_catalog("remote"));
}

TEST_F(remote_catalog_rpc_test, create_fetches_over_rpc_and_publishes_resolvable_catalog) {
    // Default product configuration starts empty; CREATE uses RPC without a catalog-source setting.
    EXPECT_EQ(0, remote_.calls);
    ASSERT_TRUE(manager()->entries());
    EXPECT_TRUE(manager()->entries()->empty());

    std::string diagnostic{};
    ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
    EXPECT_EQ(1, remote_.calls);
    auto metadata = remote_.metadata();
    EXPECT_EQ(1U, metadata.protocol_version().major());
    EXPECT_EQ(0U, metadata.protocol_version().minor());
    EXPECT_FALSE(metadata.request_id().empty());
    EXPECT_TRUE(remote_.finite_deadline());

    auto catalog = manager()->find_catalog("remote");
    ASSERT_TRUE(catalog);
    EXPECT_EQ("remote", catalog->name());
    auto schema = catalog->schema_provider().find("remote_schema");
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("T");
    ASSERT_TRUE(table);
    auto snapshot = manager()->snapshot();
    EXPECT_EQ(501U, snapshot->remote_definition(*table)->remote_definition_id);
    ASSERT_TRUE(snapshot->remote_server(*table));
    EXPECT_EQ("worker", *snapshot->remote_server(*table));
    auto index = schema->storage_provider().find_index("T");
    ASSERT_TRUE(index);
    EXPECT_EQ(502U, snapshot->remote_definition(*index)->remote_definition_id);
    auto function = first<yugawara::function::provider, yugawara::function::declaration>(schema->function_provider());
    ASSERT_TRUE(function);
    EXPECT_NE(503U, function->definition_id());
    EXPECT_EQ(503U, snapshot->remote_definition(*function)->remote_definition_id);
    auto aggregate = first<yugawara::aggregate::provider, yugawara::aggregate::declaration>(schema->set_function_provider());
    ASSERT_TRUE(aggregate);
    EXPECT_TRUE(aggregate->incremental());
    EXPECT_EQ(504U, snapshot->remote_definition(*aggregate)->remote_definition_id);

    std::unique_ptr<api::executable_statement> statement{};
    EXPECT_EQ(status::ok, db_->create_executable("SELECT C0 FROM remote.remote_schema.T", statement));
    // the fetch happened only once, during CREATE
    EXPECT_EQ(1, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, drop_keeps_references_obtained_before) {
    std::string diagnostic{};
    ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
    auto old_snapshot = manager()->snapshot();
    auto old_catalog = manager()->find_catalog("remote");
    ASSERT_TRUE(old_catalog);
    auto ids = db_impl()->remote_function_ids();
    ASSERT_TRUE(ids);
    EXPECT_EQ(2U, ids->reserved_count());

    ASSERT_EQ(status::ok, distributed_query::execute_drop_foreign_catalog({"remote", false}, *manager(), diagnostic));
    EXPECT_FALSE(manager()->find_catalog("remote"));
    EXPECT_TRUE(manager()->snapshot()->catalogs().empty());
    // earlier references keep the catalog, its declarations and their coordinator IDs
    ASSERT_EQ(1U, old_snapshot->catalogs().size());
    EXPECT_EQ(old_catalog, old_snapshot->catalogs().front());
    auto table = old_catalog->schema_provider().find("remote_schema")->storage_provider().find_table("T");
    ASSERT_TRUE(table);
    EXPECT_TRUE(old_snapshot->remote_server(*table));
    EXPECT_EQ(2U, ids->reserved_count());
    table.reset();
    old_catalog.reset();
    old_snapshot.reset();
    EXPECT_EQ(0U, ids->reserved_count());

    std::unique_ptr<api::executable_statement> statement{};
    EXPECT_NE(status::ok, db_->create_executable("SELECT C0 FROM remote.remote_schema.T", statement));
    // a new CREATE fetches again
    ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
    EXPECT_EQ(2, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, failed_fetch_publishes_nothing) {
    auto ids = db_impl()->remote_function_ids();
    ASSERT_TRUE(ids);
    auto check_failed = [&](char const* name) {
        std::string diagnostic{};
        EXPECT_NE(status::ok, create("remote", diagnostic)) << name;
        EXPECT_FALSE(diagnostic.empty()) << name;
        EXPECT_FALSE(manager()->find_catalog("remote")) << name;
        EXPECT_TRUE(manager()->entries()->empty()) << name;
        EXPECT_TRUE(manager()->snapshot()->catalogs().empty()) << name;
        EXPECT_EQ(0U, ids->reserved_count()) << name;
    };
    remote_.mode = stream_mode::fail_after_first;
    check_failed("stream failure after a fragment");
    remote_.mode = stream_mode::sequence_gap;
    check_failed("sequence gap");
    remote_.mode = stream_mode::normal;
    remote_.handler = std::make_shared<unsupported_handler>();
    check_failed("UNIMPLEMENTED");
    EXPECT_EQ(3, remote_.calls);

    // nothing is retried automatically; the next CREATE fetches again
    remote_.handler = std::make_shared<encoding_handler>(remote_catalog());
    std::string diagnostic{};
    ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
    EXPECT_EQ(4, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, unreachable_server_publishes_nothing) {
    server_->Shutdown();
    server_.reset();
    std::string diagnostic{};
    EXPECT_NE(status::ok, create("remote", diagnostic));
    EXPECT_FALSE(diagnostic.empty());
    EXPECT_TRUE(manager()->entries()->empty());
}

TEST_F(remote_catalog_rpc_test, local_catalog_handler_serves_local_definitions) {
    execute_statement("CREATE TABLE LT (C0 BIGINT PRIMARY KEY, C1 VARCHAR(10))");
    distributed_query::local_catalog_handler handler{*db_};
    auto result = handler();
    ASSERT_TRUE(result.success) << result.error;
    wire::RemoteCatalog message{};
    ASSERT_TRUE(message.ParseFromString(result.catalog));
    ASSERT_EQ(1, message.schema_list_size());
    EXPECT_EQ("public", message.schema_list(0).schema_name());
    auto local = db_impl()->tables()->find_table("LT");
    ASSERT_TRUE(local);
    bool found = false;
    for (auto const& table : message.table_list()) {
        if (table.table_name() != "LT") continue;
        found = true;
        EXPECT_EQ(
            local->definition_id().has_value(),
            table.remote_definition_id_presence_case() == wire::RemoteTable::kRemoteDefinitionId);
        if (local->definition_id()) EXPECT_EQ(*local->definition_id(), table.remote_definition_id());
        ASSERT_EQ(2, table.column_index_list_size());
        auto const& c1 = message.column_list(static_cast<int>(table.column_index_list(1)));
        EXPECT_EQ("C1", c1.column_name());
        EXPECT_TRUE(c1.data_type().character_type().varying());
        EXPECT_EQ(10U, c1.data_type().character_type().length());
    }
    EXPECT_TRUE(found);
    // built-in regular and aggregate functions are part of the local catalog
    EXPECT_GT(message.function_list_size(), 0);
    EXPECT_GT(message.aggregate_function_list_size(), 0);
    distributed_query::remote_catalog_information decoded{};
    std::string diagnostic{};
    EXPECT_EQ(status::ok, distributed_query::remote_catalog_decoder{}.decode(message, decoded, diagnostic)) << diagnostic;
}

TEST_F(remote_catalog_rpc_test, local_catalog_round_trips_through_rpc_into_manager) {
    execute_statement("CREATE TABLE LT (C0 BIGINT PRIMARY KEY, C1 VARCHAR(10))");
    remote_.handler = std::make_shared<distributed_query::local_catalog_handler>(*db_);
    std::string diagnostic{};
    ASSERT_EQ(status::ok, create("loop", diagnostic)) << diagnostic;
    auto schema = manager()->find_catalog("loop")->schema_provider().find("public");
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("LT");
    ASSERT_TRUE(table);
    EXPECT_EQ(db_impl()->tables()->find_table("LT")->definition_id(),
        manager()->snapshot()->remote_definition(*table)->remote_definition_id);
}

TEST_F(remote_catalog_rpc_test, missing_worker_index_identity_is_rejected_during_prepare) {
    for (auto identity : {std::optional<std::uint64_t>{502}, std::optional<std::uint64_t>{}}) {
        SCOPED_TRACE(identity ? "defined index ID" : "missing index ID");
        remote_.handler = std::make_shared<encoding_handler>(remote_catalog(false, identity));
        std::string diagnostic{};
        ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
        api::statement_handle statement{};
        std::shared_ptr<error::error_info> info{};
        auto result = db_impl()->prepare("SELECT C0 FROM remote.remote_schema.T", statement, info);
        if (identity) {
            ASSERT_EQ(status::ok, result) << (info ? info->message() : "");
            EXPECT_EQ(status::ok, db_->destroy_statement(statement));
        } else {
            EXPECT_EQ(status::err_invalid_argument, result);
            ASSERT_TRUE(info);
            EXPECT_EQ(error_code::compile_exception, info->code());
            EXPECT_EQ(status::err_invalid_argument, info->status());
            EXPECT_NE(std::string::npos, info->message().find("storage definition identity"));
        }
        EXPECT_EQ(0, remote_.execution_calls);
        ASSERT_EQ(status::ok, manager()->drop("remote"));
    }
}

TEST_F(remote_catalog_rpc_test, remote_only_functions_never_compile_for_local_execution) {
    std::string diagnostic{};
    ASSERT_EQ(status::ok, create("remote", diagnostic)) << diagnostic;
    auto snapshot = manager()->snapshot();
    ASSERT_EQ(1, snapshot->catalogs().size());
    auto schema = snapshot->catalogs().front()->schema_provider().find("remote_schema");
    ASSERT_TRUE(schema);
    auto function = first<yugawara::function::provider, yugawara::function::declaration>(schema->function_provider());
    auto aggregate = first<yugawara::aggregate::provider, yugawara::aggregate::declaration>(schema->set_function_provider());
    ASSERT_TRUE(function);
    ASSERT_TRUE(aggregate);
    execute_statement("CREATE TABLE L(C0 BIGINT PRIMARY KEY)");
    for (auto const* sql : {"SELECT remote_f(1)", "SELECT remote_schema.remote_f(1)",
            "SELECT remote_f(C0) FROM L", "SELECT remote_agg(C0) FROM L"}) {
        api::statement_handle statement{};
        std::shared_ptr<error::error_info> info{};
        EXPECT_NE(status::ok, db_impl()->prepare(sql, statement, info)) << sql;
        ASSERT_TRUE(info) << sql;
        EXPECT_EQ(error_code::symbol_analyze_exception, info->code()) << sql;
        EXPECT_EQ(1, remote_.calls) << sql;
        EXPECT_EQ(0, remote_.execution_calls) << sql;
    }
    // Ordinary builtin resolution still succeeds while the remote catalog is present.
    api::statement_handle local{};
    EXPECT_EQ(status::ok, db_->prepare("SELECT ABS(-1)", local));
    EXPECT_EQ(1, remote_.calls);
    EXPECT_EQ(snapshot, manager()->snapshot());
    EXPECT_EQ(function, (first<yugawara::function::provider, yugawara::function::declaration>(schema->function_provider())));
    EXPECT_EQ(aggregate, (first<yugawara::aggregate::provider, yugawara::aggregate::declaration>(schema->set_function_provider())));
    EXPECT_TRUE(snapshot->remote_definition(*function));
    EXPECT_TRUE(snapshot->remote_definition(*aggregate));
}


TEST_F(remote_catalog_rpc_test, empty_catalog_stream_builds_an_empty_result_and_publishes_no_schema) {
    auto schemas = std::make_shared<yugawara::schema::configurable_provider>();
    auto empty = std::make_shared<yugawara::schema::catalog>("empty", std::nullopt, schemas);
    remote_.handler = std::make_shared<encoding_handler>(empty);
    distributed_query::rpc_remote_catalog_fetcher fetcher{};
    distributed_query::remote_catalog_information result{};
    result.schemas.push_back({"previous", {}, {}});
    std::string diagnostic{};
    ASSERT_EQ(status::ok, fetcher.fetch({"empty", "worker"},
        db_impl()->remote_server_channels().find_channel("worker"),
        std::chrono::system_clock::now() + std::chrono::seconds(5), result, diagnostic, nullptr)) << diagnostic;
    EXPECT_TRUE(result.schemas.empty());
    EXPECT_TRUE(result.tables.empty());
    EXPECT_TRUE(result.columns.empty());
    EXPECT_TRUE(result.indices.empty());
    EXPECT_TRUE(result.functions.empty());
    EXPECT_TRUE(result.aggregate_functions.empty());
    EXPECT_EQ(1, remote_.calls);
    // Characterize the current publication policy; L3-07 only specifies empty-stream acceptance.
    ASSERT_EQ(status::ok, create("empty", diagnostic)) << diagnostic;
    auto catalog = manager()->find_catalog("empty");
    ASSERT_TRUE(catalog);
    std::size_t schemas_count{};
    catalog->schema_provider().each([&](auto const&) { ++schemas_count; });
    EXPECT_EQ(0, schemas_count);
    EXPECT_EQ(0, db_impl()->remote_function_ids()->reserved_count());
    ASSERT_TRUE(manager()->entries());
    EXPECT_EQ(1, manager()->entries()->size());
    EXPECT_EQ(2, remote_.calls);
}

TEST_F(remote_catalog_rpc_test, rpc_preserves_the_described_catalog_contract) {
    auto source = remote_catalog(true);
    remote_.handler = std::make_shared<encoding_handler>(source);
    distributed_query::rpc_remote_catalog_fetcher rpc{};
    distributed_query::remote_catalog_information expected{}, actual{};
    std::string diagnostic{};
    distributed_query::remote_catalog_reference reference{"remote_source", "worker"};
    ASSERT_EQ(status::ok, distributed_query::describe_remote_catalog(*source, expected, diagnostic)) << diagnostic;
    ASSERT_EQ(status::ok, rpc.fetch(reference, db_impl()->remote_server_channels().find_channel("worker"),
        std::chrono::system_clock::now() + std::chrono::seconds(5), actual, diagnostic, nullptr)) << diagnostic;
    ASSERT_EQ(1, actual.schemas.size()); ASSERT_EQ(1, expected.schemas.size());
    EXPECT_EQ(expected.schemas[0].name, actual.schemas[0].name);
    EXPECT_EQ(expected.schemas[0].tables, actual.schemas[0].tables);
    EXPECT_EQ(expected.schemas[0].indices, actual.schemas[0].indices);
    EXPECT_EQ(expected.schemas[0].functions, actual.schemas[0].functions);
    EXPECT_EQ(expected.schemas[0].aggregate_functions, actual.schemas[0].aggregate_functions);
    ASSERT_EQ(1, actual.tables.size()); ASSERT_EQ(1, expected.tables.size());
    EXPECT_EQ(expected.tables[0].name, actual.tables[0].name);
    EXPECT_EQ(expected.tables[0].remote_definition_id, actual.tables[0].remote_definition_id);
    EXPECT_EQ(expected.tables[0].columns, actual.tables[0].columns);
    ASSERT_EQ(2, actual.columns.size()); ASSERT_EQ(2, expected.columns.size());
    for (std::size_t i = 0; i < expected.columns.size(); ++i) {
        EXPECT_EQ(expected.columns[i].name, actual.columns[i].name);
        EXPECT_EQ(expected.columns[i].nullable, actual.columns[i].nullable);
        EXPECT_EQ(*expected.columns[i].type, *actual.columns[i].type);
    }
    EXPECT_FALSE(actual.columns[0].nullable);
    EXPECT_TRUE(actual.columns[1].nullable);
    ASSERT_EQ(1, actual.indices.size()); ASSERT_EQ(1, expected.indices.size());
    auto const& ei = expected.indices[0]; auto const& ai = actual.indices[0];
    EXPECT_EQ(ei.name, ai.name); EXPECT_EQ(ei.remote_definition_id, ai.remote_definition_id);
    EXPECT_EQ(ei.table, ai.table); EXPECT_EQ(ei.features, ai.features); EXPECT_EQ(ei.values, ai.values);
    ASSERT_EQ(1, ai.keys.size()); ASSERT_EQ(1, ei.keys.size());
    EXPECT_EQ(ei.keys[0].column, ai.keys[0].column);
    EXPECT_EQ(ei.keys[0].direction, ai.keys[0].direction);
    EXPECT_EQ(takatori::relation::sort_direction::descendant, ai.keys[0].direction);
    EXPECT_EQ((std::vector<distributed_query::remote_catalog_information::index_type>{1}), ai.values);
    EXPECT_TRUE(ai.features.contains(yugawara::storage::index_feature::unique_constraint));
    ASSERT_EQ(1, actual.functions.size()); ASSERT_EQ(1, expected.functions.size());
    auto const& ef = expected.functions[0]; auto const& af = actual.functions[0];
    EXPECT_EQ(ef.name, af.name); EXPECT_EQ(ef.remote_definition_id, af.remote_definition_id);
    EXPECT_EQ(ef.features, af.features); EXPECT_EQ(*ef.return_type, *af.return_type);
    ASSERT_EQ(1, af.parameter_types.size()); ASSERT_EQ(1, ef.parameter_types.size());
    EXPECT_EQ(*ef.parameter_types[0], *af.parameter_types[0]);
    ASSERT_EQ(1, actual.aggregate_functions.size()); ASSERT_EQ(1, expected.aggregate_functions.size());
    auto const& ea = expected.aggregate_functions[0]; auto const& aa = actual.aggregate_functions[0];
    EXPECT_EQ(ea.name, aa.name); EXPECT_EQ(ea.remote_definition_id, aa.remote_definition_id);
    EXPECT_EQ(ea.incremental, aa.incremental); EXPECT_EQ(*ea.return_type, *aa.return_type);
    ASSERT_EQ(1, aa.parameter_types.size()); ASSERT_EQ(1, ea.parameter_types.size());
    EXPECT_EQ(*ea.parameter_types[0], *aa.parameter_types[0]);
}


TEST_F(remote_catalog_rpc_test, deadline_failure_releases_catalog_name_for_retry) {
    distributed_query::remote_catalog_manager timed{std::make_shared<distributed_query::rpc_remote_catalog_fetcher>(),
        std::chrono::milliseconds{500}, db_impl()->remote_function_ids()};
    ASSERT_EQ(status::ok, timed.start());
    auto reserved_before = db_impl()->remote_function_ids()->reserved_count();
    remote_.mode = stream_mode::wait_for_deadline;
    std::string diagnostic{};
    distributed_query::rpc_remote_catalog_fetcher fetcher{};
    distributed_query::remote_catalog_information unchanged{};
    unchanged.schemas.push_back({"previous", {}, {}});
    EXPECT_EQ(status::err_time_out, fetcher.fetch({"retry", "worker"},
        db_impl()->remote_server_channels().find_channel("worker"),
        std::chrono::system_clock::now() + std::chrono::milliseconds{500}, unchanged, diagnostic, nullptr));
    ASSERT_EQ(1U, unchanged.schemas.size());
    EXPECT_EQ("previous", unchanged.schemas.front().name);
    EXPECT_NE(status::ok, timed.create({"retry", "worker"}, db_impl()->remote_server_channels(), diagnostic));
    EXPECT_FALSE(timed.find_catalog("retry"));
    EXPECT_TRUE(timed.snapshot()->catalogs().empty());
    EXPECT_EQ(reserved_before, db_impl()->remote_function_ids()->reserved_count());
    remote_.mode = stream_mode::normal;
    ASSERT_EQ(status::ok, timed.create({"retry", "worker"}, db_impl()->remote_server_channels(), diagnostic)) << diagnostic;
    EXPECT_TRUE(timed.find_catalog("retry"));
}


TEST_F(remote_catalog_rpc_test, all_rpc_statuses_survive_manager_and_do_not_publish) {
    for (auto [wire_status, expected] : {
            std::pair{grpc::StatusCode::CANCELLED, status::err_io_error},
            {grpc::StatusCode::UNKNOWN, status::err_unknown},
            {grpc::StatusCode::INVALID_ARGUMENT, status::err_invalid_argument},
            {grpc::StatusCode::DEADLINE_EXCEEDED, status::err_time_out},
            {grpc::StatusCode::NOT_FOUND, status::err_not_found},
            {grpc::StatusCode::ALREADY_EXISTS, status::err_unknown},
            {grpc::StatusCode::PERMISSION_DENIED, status::err_unknown},
            {grpc::StatusCode::RESOURCE_EXHAUSTED, status::err_resource_limit_reached},
            {grpc::StatusCode::FAILED_PRECONDITION, status::err_unknown},
            {grpc::StatusCode::ABORTED, status::err_unknown},
            {grpc::StatusCode::OUT_OF_RANGE, status::err_unknown},
            {grpc::StatusCode::UNIMPLEMENTED, status::err_unsupported},
            {grpc::StatusCode::INTERNAL, status::err_unknown},
            {grpc::StatusCode::UNAVAILABLE, status::err_io_error},
            {grpc::StatusCode::DATA_LOSS, status::err_invalid_state},
            {grpc::StatusCode::UNAUTHENTICATED, status::err_unknown}}) {
        SCOPED_TRACE(static_cast<int>(wire_status));
        remote_.failure = wire_status;
        std::string diagnostic{};
        auto before = manager()->snapshot();
        std::shared_ptr<error::error_info> failure{};
        EXPECT_EQ(expected, distributed_query::execute_create_foreign_catalog(
            {{"status_test", "worker"}, false, false}, *manager(),
            db_impl()->remote_server_channels(), diagnostic, &failure));
        ASSERT_TRUE(failure);
        auto expected_code = error_code::sql_execution_exception;
        if (wire_status == grpc::StatusCode::DEADLINE_EXCEEDED) {
            expected_code = error_code::sql_request_timeout_exception;
        } else if (wire_status == grpc::StatusCode::UNIMPLEMENTED) {
            expected_code = error_code::unsupported_runtime_feature_exception;
        } else if (wire_status == grpc::StatusCode::INTERNAL || wire_status == grpc::StatusCode::DATA_LOSS) {
            expected_code = error_code::internal_exception;
        }
        EXPECT_EQ(expected_code, failure->code());
        EXPECT_EQ(expected, failure->status());
        EXPECT_NE(std::string::npos, diagnostic.find("[distributed-query] GetRemoteCatalog"));
        EXPECT_EQ(before, manager()->snapshot());
        EXPECT_FALSE(manager()->find_catalog("status_test"));
        EXPECT_EQ(0U, db_impl()->remote_function_ids()->reserved_count());
    }
    remote_.failure = grpc::StatusCode::OK;
    std::string diagnostic{};
    EXPECT_EQ(status::ok, create("status_test", diagnostic));
}

}  // namespace jogasaki::testing
