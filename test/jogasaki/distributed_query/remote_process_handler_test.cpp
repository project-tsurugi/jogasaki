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
#include <tateyama/proto/distributed_query/remote_execution_block.pb.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <thread>
#include <gtest/gtest.h>

#include <takatori/relation/scan.h>
#include <takatori/relation/step/offer.h>
#include <takatori/plan/forward.h>
#include <yugawara/binding/factory.h>
#include <jogasaki/distributed_query/remote_execution_graph_compiler.h>
#include <jogasaki/meta/variable_order.h>
#include <jogasaki/utils/field_types.h>
#include <jogasaki/utils/get_storage_by_index_name.h>
#include <takatori/type/character.h>
#include <takatori/type/date.h>
#include <takatori/type/decimal.h>
#include <takatori/type/octet.h>
#include <takatori/type/primitive.h>
#include <takatori/type/time_of_day.h>
#include <takatori/type/time_point.h>
#include <takatori/value/character.h>
#include <takatori/value/date.h>
#include <takatori/value/decimal.h>
#include <takatori/value/octet.h>
#include <takatori/value/primitive.h>
#include <takatori/value/time_of_day.h>
#include <takatori/value/time_point.h>
#include <yugawara/type/conversion.h>

#include <jogasaki/api/api_test_base.h>
#include <jogasaki/api/transaction_handle_internal.h>
#include <jogasaki/distributed_query/remote_execution_block_proto.h>
#include <jogasaki/distributed_query/remote_execution_block_decoder.h>
#include <jogasaki/test_utils/int8_remote_result.h>
#include <jogasaki/distributed_query/remote_process_handler.h>
#include <jogasaki/distributed_query/remote_type_codec.h>
#include <jogasaki/executor/expr/details/cast_evaluation.h>
#include <jogasaki/executor/expr/details/decimal_context.h>
#include <jogasaki/executor/expr/evaluator.h>
#include <jogasaki/executor/expr/evaluator_context.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/storage/unique_lock.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/storage/storage_list.h>
#include <jogasaki/proto/distributed_query/remote_execution_block.pb.h>
#include <jogasaki/proto/distributed_query/portable_type.pb.h>
#include <jogasaki/proto/sql/response.pb.h>
#include <jogasaki/request_cancel_config.h>
#include <jogasaki/scheduler/thread_local_info.h>
#include <jogasaki/serializer/value_input.h>
#include <jogasaki/utils/as_any.h>
#include <jogasaki/utils/cancel_request.h>
#include <jogasaki/utils/create_tx.h>

namespace jogasaki::testing {
namespace {
distributed_query::remote_result_column int8_column(std::uint64_t id, bool nullable) {
    return {id, "int8()", nullable, distributed_query::encode_remote_type(takatori::type::int8{})};
}
distributed_query::remote_scalar_expression int8_literal(std::int64_t value) {
    distributed_query::remote_scalar_expression result{};

    result.kind = distributed_query::remote_scalar_expression_kind::immediate;
    result.value_kind = "int8";
    result.value = std::to_string(value);
    result.type = "int8()";
    result.type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
    result.literal_payload = distributed_query::encode_remote_literal(takatori::value::int8{value});
    return result;
}
distributed_query::remote_execution_block scan_block() {
    distributed_query::remote_execution_block block{};
    block.values = {0};
    block.stream_variables = {0};
    block.external_relations = {0};
    block.result_schema = {int8_column(0, false)};
    distributed_query::remote_operator scan{};
    scan.operator_id = 0;
    scan.kind = distributed_query::remote_operator_kind::scan;
    scan.output_value_id = 0;
    scan.source = distributed_query::remote_source{};
    scan.source->table_name = "T";
    scan.source->index_name = "T";
    scan.source->definition_id = 1257;
    scan.source->columns = {{"C0", 0, 0, distributed_query::encode_remote_type(takatori::type::int8{})}};
    distributed_query::remote_operator offer{};
    offer.operator_id = 1;
    offer.kind = distributed_query::remote_operator_kind::offer;
    offer.input_value_id = 0;
    offer.offer = distributed_query::remote_offer{0, {{0, 0}}};
    block.operators = {scan, offer};
    return block;
}
// Projects a 1 MiB literal per scanned row so that the stream sink is called during the scan.
distributed_query::remote_execution_block large_row_block() {
    auto block = scan_block();
    block.values = {0, 1};
    block.stream_variables = {0, 1};
    block.result_value_id = 1;
    auto literal = takatori::value::character{std::string(1024 * 1024, 'x')};
    distributed_query::remote_scalar_expression expression{};

    expression.kind = distributed_query::remote_scalar_expression_kind::immediate;
    expression.type_payload = distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying});
    expression.literal_payload = distributed_query::encode_remote_literal(literal);
    block.scalar_expressions = {expression};
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0; project.output_value_id = 1;
    project.project_columns = {{1, 0}};
    auto offer = block.operators.back();
    offer.operator_id = 2; offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), project, offer};
    block.result_schema = {{0, "character()", true, distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying})}};
    return block;
}
}
// The fixture supplies explicit definition identities. Normal SQL DDL currently
// does not assign them; missing identities are tested separately below.
class identity_test_base : public api_test_base {
public:
    void create_with_identity(std::string const& ddl, std::uint64_t identity = 1257) {
        execute_statement(ddl);
        std::vector<std::shared_ptr<yugawara::storage::index const>> indices{};
        db_impl()->tables()->each_index([&](std::string_view, auto const& index) {
            if (index->simple_name() == "T" || index->simple_name() == "sales") indices.emplace_back(index);
        });
        for (auto const& index : indices) {
            auto replacement = std::make_shared<yugawara::storage::index>(*index);
            replacement->definition_id(identity);
            db_impl()->tables()->add_index(std::move(replacement), true);
        }
    }
};
class remote_process_handler_test : public ::testing::Test, public identity_test_base {
public:
    bool to_explain() override { return false; }
    void SetUp() override { db_setup(); }
    void TearDown() override { if (db_) db_teardown(); }
};
class remote_process_handler_single_worker_test : public ::testing::Test, public identity_test_base {
public:
    bool to_explain() override { return false; }
    void SetUp() override {
        auto config = std::make_shared<configuration>();
        config->thread_pool_size(1);
        db_setup(config);
    }
    void TearDown() override { if (db_) db_teardown(); }
};
TEST(remote_rtx_start_failure_test, classifies_start_failure_by_cause) {
    using kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    EXPECT_EQ(kind::resource_exhausted, distributed_query::classify_remote_rtx_start_failure(status::err_resource_limit_reached, false));
    EXPECT_EQ(kind::unavailable, distributed_query::classify_remote_rtx_start_failure(status::err_time_out, false));
    EXPECT_EQ(kind::cancelled, distributed_query::classify_remote_rtx_start_failure(status::request_canceled, false));
    EXPECT_EQ(kind::unavailable, distributed_query::classify_remote_rtx_start_failure(status::err_invalid_state, true));
    EXPECT_EQ(kind::internal, distributed_query::classify_remote_rtx_start_failure(status::err_invalid_state, false));
    EXPECT_EQ(kind::internal, distributed_query::classify_remote_rtx_start_failure(status::err_unknown, false));
}

TEST(remote_process_completion_test, success_requires_observed_successful_close) {
    namespace dq = tateyama::grpc::distributed_query;
    for (auto close : {std::optional<int>{static_cast<int>(status::ok)},
                       std::optional<int>{static_cast<int>(status::err_invalid_argument)},
                       std::optional<int>{static_cast<int>(status::err_io_error)}, std::optional<int>{}}) {
        SCOPED_TRACE(close ? std::to_string(*close) : "unobserved");
        dq::remote_process_observation observed{};
        observed.begin_status = static_cast<int>(status::ok);
        observed.commit_status = static_cast<int>(status::ok);
        observed.close_status = close;
        auto result = distributed_query::finalize_remote_process_result({true, "result bytes", {}}, observed);
        EXPECT_EQ(close == static_cast<int>(status::ok), result.success);
        EXPECT_EQ(close, result.observation.close_status);
        EXPECT_EQ(observed.commit_status, result.observation.commit_status);
        if (result.success) {
            EXPECT_EQ("result bytes", result.payload);
            EXPECT_TRUE(result.error.empty());
        } else {
            EXPECT_EQ(dq::remote_process_error_kind::internal, result.error_kind);
            EXPECT_EQ("failed to close remote RTX", result.error);
            EXPECT_TRUE(result.payload.empty());
        }
    }
}

TEST(remote_process_completion_test, close_failure_preserves_the_original_failure_and_observations) {
    namespace dq = tateyama::grpc::distributed_query;
    for (auto kind : {dq::remote_process_error_kind::cancelled, dq::remote_process_error_kind::sql_error,
                      dq::remote_process_error_kind::resource_exhausted, dq::remote_process_error_kind::internal}) {
        for (auto close : {std::optional<int>{static_cast<int>(status::err_invalid_argument)}, std::optional<int>{}}) {
            SCOPED_TRACE(close ? std::to_string(*close) : "unobserved");
            dq::remote_process_observation observed{};
            observed.rollback_requested = true;
            observed.rollback_status = static_cast<int>(status::err_io_error);
            observed.close_status = close;
            auto result = distributed_query::finalize_remote_process_result({false, {}, "original failure", kind, "SQL details"}, observed);
            EXPECT_FALSE(result.success);
            EXPECT_EQ(kind, result.error_kind);
            EXPECT_EQ("original failure", result.error);
            EXPECT_EQ("SQL details", result.sql_error_details);
            EXPECT_TRUE(result.observation.rollback_requested);
            EXPECT_EQ(observed.rollback_status, result.observation.rollback_status);
            EXPECT_EQ(observed.close_status, result.observation.close_status);
        }
    }
}

TEST_F(remote_process_handler_test, rebound_worker_process_executes_locally_with_coordinator_enabled) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    // The worker executor must not redispatch even on a DB that also has a coordinator role.
    auto config = db_impl()->configuration();
    auto was_enabled = config->distributed_query_coordinator_enabled();
    config->distributed_query_coordinator_enabled(true);
    auto before = db_impl()->transaction_count();
    distributed_query::remote_process_handler handler{*db_};
    auto result = handler(distributed_query::serialize_remote_execution_block_proto(scan_block()));
    config->distributed_query_coordinator_enabled(was_enabled);
    ASSERT_TRUE(result.success) << result.error;
    std::string error{};
    auto decoded = test_utils::deserialize_int8_remote_result(result.payload, error);
    ASSERT_TRUE(decoded) << error;
    ASSERT_EQ(1, decoded->rows.size());
    ASSERT_EQ(1, decoded->rows[0].size());
    EXPECT_EQ(205, decoded->rows[0][0]);
    EXPECT_EQ(before, db_impl()->transaction_count());
}

TEST_F(remote_process_handler_test, releases_transaction_registration_after_success_for_all_entry_points) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto before = db_impl()->transaction_count();
    auto payload = distributed_query::serialize_remote_execution_block_proto(scan_block());
    distributed_query::remote_process_handler handler{*db_};
    // No other SQL or RPC runs concurrently while the test reads transaction_count().
    for (int attempt = 0; attempt < 2; ++attempt) {
        auto result = handler(payload);
        ASSERT_TRUE(result.success) << result.error;
        EXPECT_EQ("done", result.observation.phase);
        EXPECT_TRUE(result.observation.local_job_id);
        EXPECT_TRUE(result.observation.transaction_handle);
        EXPECT_EQ(static_cast<int>(status::ok), result.observation.begin_status);
        EXPECT_EQ(static_cast<int>(status::ok), result.observation.commit_status);
        EXPECT_FALSE(result.observation.rollback_requested);
        EXPECT_FALSE(result.observation.rollback_status);
        EXPECT_EQ(static_cast<int>(status::ok), result.observation.close_status);
        EXPECT_EQ(before, db_impl()->transaction_count());
        std::size_t batches{};
        auto records = handler.execute_records(payload, {}, [&](auto const& rows) {
            ++batches;
            EXPECT_EQ(before + 1, db_impl()->transaction_count());
            EXPECT_EQ(1, rows.size());
            return true;
        });
        EXPECT_TRUE(records.success) << records.error;
        EXPECT_EQ("done", records.observation.phase);
        EXPECT_EQ(static_cast<int>(status::ok), records.observation.commit_status);
        EXPECT_EQ(static_cast<int>(status::ok), records.observation.close_status);
        EXPECT_TRUE(records.observation.local_job_id);
        EXPECT_EQ(1, batches);
        EXPECT_EQ(before, db_impl()->transaction_count());
        auto stream = handler.execute_stream(payload, {}, [&](auto) {
            EXPECT_EQ(before + 1, db_impl()->transaction_count());
            return true;
        });
        EXPECT_TRUE(stream.success) << stream.error;
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
}
TEST_F(remote_process_handler_test, releases_transaction_registration_after_sink_failure) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto before = db_impl()->transaction_count();
    bool called{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), {}, [&](auto const&) -> bool {
            called = true;
            EXPECT_EQ(before + 1, db_impl()->transaction_count());
            throw std::runtime_error("sink failure after RTX creation");
        });
    EXPECT_TRUE(called);
    EXPECT_TRUE(result.observation.rollback_requested);
    EXPECT_FALSE(result.observation.rollback_status); // existing void abort API: no fabricated success
    EXPECT_EQ(static_cast<int>(status::ok), result.observation.close_status);
    EXPECT_FALSE(result.observation.commit_status);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());
}
TEST_F(remote_process_handler_test, internal_error_is_reported_without_the_worker_stack_trace) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto before = db_impl()->transaction_count();
    bool removed{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), [&] {
            // Remove the storage behind the resolved catalog; the scan then fails with an internal error.
            if (!removed && db_impl()->transaction_count() > before) {
                removed = true;
                auto storage = utils::get_storage_by_index_name("T");
                EXPECT_TRUE(storage);
                if (storage) {
                    EXPECT_EQ(status::ok, storage->delete_storage());
                }
            }
            return false;
        }, [](auto const&) { return true; });
    EXPECT_TRUE(removed);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, result.error_kind);
    EXPECT_EQ("remote process execution failed with an internal error", result.error);
    EXPECT_TRUE(result.sql_error_details.empty());
    EXPECT_EQ(before, db_impl()->transaction_count());
}
TEST_F(remote_process_handler_test, holds_shared_storage_lock_until_remote_scan_ends) {
    // as local DML does, so that DDL on the scanned table fails as blocked instead of removing the storage
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto& storages = *global::storage_manager();
    auto entry = storages.find_by_name("T");
    ASSERT_TRUE(entry);
    auto ddl_can_lock = [&] {
        auto lock = storages.create_unique_lock();
        return storages.add_locked_storages(storage::storage_list{*entry}, *lock);
    };
    bool called{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), {}, [&](auto const&) -> bool {
            called = true;
            EXPECT_FALSE(ddl_can_lock());
            return true;
        });
    EXPECT_TRUE(result.success) << result.error;
    EXPECT_TRUE(called);
    EXPECT_TRUE(ddl_can_lock());
}
TEST_F(remote_process_handler_test, reports_blocked_by_ddl_while_table_is_exclusively_locked) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto& storages = *global::storage_manager();
    auto entry = storages.find_by_name("T");
    ASSERT_TRUE(entry);
    auto payload = distributed_query::serialize_remote_execution_block_proto(scan_block());
    distributed_query::remote_process_handler handler{*db_};
    auto before = db_impl()->transaction_count();
    {
        auto ddl = storages.create_unique_lock();
        ASSERT_TRUE(storages.add_locked_storages(storage::storage_list{*entry}, *ddl));
        bool called{};
        auto result = handler.execute_records(payload, {}, [&](auto const&) -> bool {
            called = true;
            return true;
        });
        EXPECT_FALSE(called);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::sql_error, result.error_kind);
        EXPECT_EQ("DML operation was blocked by DDL operation", result.error);
        EXPECT_FALSE(result.sql_error_details.empty());
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
    auto result = handler.execute_records(payload, {}, [](auto const&) -> bool { return true; });
    EXPECT_TRUE(result.success) << result.error;
}
TEST_F(remote_process_handler_test, keeps_cleanup_observations_when_cancellation_check_throws_after_begin) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto before = db_impl()->transaction_count();
    bool threw{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), [&] {
            if (db_impl()->transaction_count() > before) {
                threw = true;
                throw std::runtime_error("cancellation observer failed after begin");
            }
            return false;
        }, [](auto const&) { return true; });
    EXPECT_TRUE(threw);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, result.error_kind);
    EXPECT_EQ(static_cast<int>(status::ok), result.observation.begin_status);
    EXPECT_TRUE(result.observation.rollback_requested);
    EXPECT_EQ(static_cast<int>(status::ok), result.observation.close_status);
    EXPECT_EQ(before, db_impl()->transaction_count());
}

TEST_F(remote_process_handler_test, releases_transaction_registration_after_cancellation_during_execution) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (101), (205), (308)");
    auto before = db_impl()->transaction_count();
    std::atomic_bool cancel{};
    std::size_t batches{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(large_row_block()), [&] { return cancel.load(); },
        [&](auto const& rows) {
            ++batches;
            EXPECT_EQ(before + 1, db_impl()->transaction_count());
            EXPECT_EQ(1, rows.size());
            cancel.store(true);
            return true;
        });
    EXPECT_EQ(1, batches);
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());
}
TEST_F(remote_process_handler_test, rejects_missing_worker_definition_without_name_fallback) {
    execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    distributed_query::remote_process_handler handler{*db_};
    using error_kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    auto before = db_impl()->transaction_count();
    for (int source_kind : {0, 1, 2}) { // unbound scan, bounded scan, find
        SCOPED_TRACE(source_kind);
        auto block = scan_block();
        block.scalar_expressions = {int8_literal(205)};
        auto& source = *block.operators.front().source;
        if (source_kind == 1) {
            source.lower_endpoint_kind = distributed_query::remote_endpoint_kind::inclusive;
            source.lower_key_expression_indexes = {0};
        } else if (source_kind == 2) {
            block.operators.front().kind = distributed_query::remote_operator_kind::find;
            source.find_key_expression_indexes = {0};
        }
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(error_kind::failed_precondition, response.error_kind);
        EXPECT_EQ(before, db_impl()->transaction_count());
        // Malformed IR must still be rejected before consulting the worker's catalog.
        block.scalar_expressions.front().literal_payload.clear();
        auto malformed = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(malformed.success);
        EXPECT_EQ(error_kind::invalid_request, malformed.error_kind);
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
}

TEST_F(remote_process_handler_test, resolves_identity_and_rejects_mismatched_column_metadata) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES(205)");
    distributed_query::remote_process_handler handler{*db_};
    auto valid = scan_block();
    ASSERT_TRUE(handler(distributed_query::serialize_remote_execution_block_proto(valid)).success);
    using error_kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    auto check = [&](distributed_query::remote_execution_block const& block, error_kind expected = error_kind::failed_precondition) {
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(expected, response.error_kind);
    };
    auto different_id = valid;
    different_id.operators[0].source->definition_id = 1258;
    check(different_id, error_kind::failed_precondition);
    auto different_name = valid;
    different_name.operators[0].source->index_name = "other";
    check(different_name, error_kind::failed_precondition);
    auto out_of_range = valid;
    out_of_range.operators[0].source->columns[0].column_index = 1;
    check(out_of_range);
    auto different_column = valid;
    different_column.operators[0].source->columns[0].column_name = "other";
    check(different_column);
    auto different_type = valid;
    different_type.operators[0].source->columns[0].type_payload = distributed_query::encode_remote_type(takatori::type::int4{});
    check(different_type);
}

TEST_F(remote_process_handler_test, rejects_recreated_same_name_and_duplicate_definition_id) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto old = scan_block();
    execute_statement("DROP TABLE T");
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)", 1258);
    distributed_query::remote_process_handler handler{*db_};
    auto stale = handler(distributed_query::serialize_remote_execution_block_proto(old));
    EXPECT_FALSE(stale.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::failed_precondition, stale.error_kind);
    auto current = old;
    current.operators[0].source->definition_id = 1258;
    ASSERT_TRUE(handler(distributed_query::serialize_remote_execution_block_proto(current)).success);
    auto original = db_impl()->tables()->find_index("T");
    auto duplicate = std::make_shared<yugawara::storage::index>(*original);
    duplicate->simple_name("other");
    db_impl()->tables()->add_index(std::move(duplicate));
    auto ambiguous = handler(distributed_query::serialize_remote_execution_block_proto(current));
    EXPECT_FALSE(ambiguous.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::failed_precondition, ambiguous.error_kind);
}

TEST_F(remote_process_handler_test, accepts_definition_id_zero) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)", 0);
    auto block = scan_block();
    block.operators[0].source->definition_id = 0;
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_TRUE(response.success) << response.error;
}

TEST_F(remote_process_handler_test, rejects_missing_sinks_before_cancellation_and_decoding) {
    distributed_query::remote_process_handler handler{*db_};
    std::size_t cancellation_checks{};
    auto cancelled = [&] { ++cancellation_checks; return true; };
    auto records = handler.execute_records("not protobuf", cancelled, {});
    EXPECT_FALSE(records.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, records.error_kind);
    EXPECT_EQ("remote record sink is required", records.error);
    EXPECT_TRUE(records.payload.empty());
    auto stream = handler.execute_stream("not protobuf", cancelled, {});
    EXPECT_FALSE(stream.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, stream.error_kind);
    EXPECT_EQ("remote result sink is required", stream.error);
    EXPECT_TRUE(stream.payload.empty());
    EXPECT_EQ(0, cancellation_checks);
}
TEST_F(remote_process_handler_test, record_sink_reads_fresh_rows_and_nullable_values) {
    create_with_identity("CREATE TABLE sales(sale_number BIGINT PRIMARY KEY, amount BIGINT)");
    execute_statement("INSERT INTO sales VALUES (308, 20000), (101, 12000), (205, 18000)");
    auto block = scan_block();
    block.stream_variables = {0, 1};
    block.external_relations = {42};
    block.result_schema = {int8_column(1055, false), int8_column(1900, true)};
    block.operators.front().source->table_name = "sales";
    block.operators.front().source->index_name = "sales";
    block.operators.front().source->columns = {
        {"sale_number", 0, 0, distributed_query::encode_remote_type(takatori::type::int8{})},
        {"amount", 1, 1, distributed_query::encode_remote_type(takatori::type::int8{})},
    };
    block.operators.back().offer = distributed_query::remote_offer{42, {{0, 1055}, {1, 1900}}};
    auto payload = distributed_query::serialize_remote_execution_block_proto(block);
    distributed_query::remote_process_handler handler{*db_};
    auto read = [&] {
        test_utils::int8_remote_result wire{};
        wire.columns = block.result_schema;
        std::size_t batches{};
        std::size_t cancellation_checks{};
        auto response = handler.execute_records(payload, [&] { ++cancellation_checks; return false; },
            [&](std::vector<std::string> const& rows) {
            ++batches;
            EXPECT_FALSE(scheduler::thread_local_info_.is_worker_thread());
            EXPECT_FALSE(rows.empty());
            wire.encoded_rows.insert(wire.encoded_rows.end(), rows.begin(), rows.end());
            return true;
        });
        EXPECT_TRUE(response.success) << response.error;
        EXPECT_TRUE(response.payload.empty());
        EXPECT_EQ(1, batches);
        EXPECT_GT(cancellation_checks, 0);
        std::string error{};
        auto decoded = test_utils::deserialize_int8_remote_result(test_utils::serialize_int8_remote_result(wire), error);
        EXPECT_TRUE(decoded) << error;
        return decoded;
    };
    auto first = read();
    ASSERT_TRUE(first);
    ASSERT_EQ(3, first->rows.size());
    EXPECT_EQ(101, first->rows[0][0]); EXPECT_EQ(12000, first->rows[0][1]);
    EXPECT_EQ(205, first->rows[1][0]); EXPECT_EQ(18000, first->rows[1][1]);
    EXPECT_EQ(308, first->rows[2][0]); EXPECT_EQ(20000, first->rows[2][1]);
    // A subsequent RPC must read the committed update rather than reuse the earlier read snapshot.
    execute_statement("UPDATE sales SET amount = NULL WHERE sale_number = 205");
    auto next = read();
    ASSERT_TRUE(next);
    ASSERT_EQ(3, next->rows.size());
    EXPECT_EQ(101, next->rows[0][0]); EXPECT_EQ(12000, next->rows[0][1]);
    EXPECT_EQ(205, next->rows[1][0]); EXPECT_FALSE(next->rows[1][1].has_value());
    EXPECT_EQ(308, next->rows[2][0]); EXPECT_EQ(20000, next->rows[2][1]);
    EXPECT_EQ(18000, first->rows[1][1]);
}
TEST_F(remote_process_handler_test, record_sink_empty_result_succeeds_without_batch) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    std::size_t batches{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [&](std::vector<std::string> const&) { ++batches; return true; });
    EXPECT_TRUE(result.success) << result.error;
    EXPECT_TRUE(result.payload.empty());
    EXPECT_EQ(0, batches);
}
TEST_F(remote_process_handler_test, record_sink_rejection_at_finish_is_cancelled) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    std::size_t batches{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), {}, [&](std::vector<std::string> const& rows) {
            ++batches; EXPECT_EQ(1, rows.size()); return false;
        });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, result.error_kind);
    EXPECT_EQ("remote result sink was closed", result.error);
    EXPECT_EQ(1, batches);
}
TEST_F(remote_process_handler_test, record_sink_exception_at_finish_is_internal) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    std::size_t batches{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), {}, [&](std::vector<std::string> const&) -> bool {
            ++batches; throw std::runtime_error("record sink failed at finish");
        });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, result.error_kind);
    EXPECT_EQ(1, batches);
}
TEST_F(remote_process_handler_test, record_sink_rejection_during_execution_stops_batches) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20), (30)");
    distributed_query::remote_process_handler handler{*db_};
    std::size_t batches{};
    auto result = handler.execute_records(distributed_query::serialize_remote_execution_block_proto(large_row_block()), {},
        [&](std::vector<std::string> const& rows) { ++batches; EXPECT_EQ(1, rows.size()); return false; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, result.error_kind);
    EXPECT_EQ("remote result sink was closed", result.error);
    EXPECT_EQ(1, batches);
    auto next = handler(distributed_query::serialize_remote_execution_block_proto(scan_block()));
    EXPECT_TRUE(next.success) << next.error;
}
TEST_F(remote_process_handler_test, record_sink_exception_during_execution_is_internal) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20), (30)");
    std::size_t batches{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_records(
        distributed_query::serialize_remote_execution_block_proto(large_row_block()), {},
        [&](std::vector<std::string> const&) -> bool {
            ++batches;
            throw std::runtime_error("record sink failed during execution");
        });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, result.error_kind);
    EXPECT_EQ(1, batches);
}
TEST_F(remote_process_handler_test, stream_sink_rejection_during_execution_stops_output) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20), (30)");
    std::size_t chunks{};
    auto result = distributed_query::remote_process_handler{*db_}.execute_stream(
        distributed_query::serialize_remote_execution_block_proto(large_row_block()), {},
        [&](std::string_view payload) {
            ++chunks;
            std::string error{};
            auto decoded = distributed_query::deserialize_remote_execution_result(payload, error);
            EXPECT_TRUE(decoded) << error;
            if (decoded) EXPECT_EQ(1, decoded->encoded_rows.size());
            return false;
        });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, result.error_kind);
    EXPECT_EQ("remote result sink was closed", result.error);
    EXPECT_EQ(1, chunks);
}
TEST_F(remote_process_handler_test, stream_emits_schema_for_empty_result) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    distributed_query::remote_process_handler handler{*db_};
    std::size_t chunks{};
    auto result = handler.execute_stream(distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [&](std::string_view payload) {
            ++chunks;
            std::string error{};
            auto rows = distributed_query::deserialize_remote_execution_result(payload, error);
            EXPECT_TRUE(rows);
            if (rows) { EXPECT_EQ(1, rows->columns.size()); EXPECT_TRUE(rows->encoded_rows.empty()); }
            return true;
        });
    EXPECT_TRUE(result.success) << result.error;
    EXPECT_TRUE(result.payload.empty());
    EXPECT_EQ(1, chunks);
}
TEST_F(remote_process_handler_test, stream_stops_when_sink_rejects_result) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES(1)");
    distributed_query::remote_process_handler handler{*db_};
    std::size_t calls{};
    auto result = handler.execute_stream(distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [&](std::string_view) { ++calls; return false; });
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, result.error_kind);
    EXPECT_EQ(1, calls);
}
TEST_F(remote_process_handler_test, scan_observes_cancel_on_rpc_thread) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20), (30)");
    std::atomic_int observed{};
    std::atomic_bool on_shared_worker{};
    auto response = distributed_query::remote_process_handler{*db_}.execute(
        distributed_query::serialize_remote_execution_block_proto(scan_block()), [&] {
            // The remote job runs on the calling thread, never on the shared worker pool.
            if (scheduler::thread_local_info_.is_worker_thread()) on_shared_worker = true;
            return ++observed >= 2;
        });
    EXPECT_GE(observed.load(), 2);
    EXPECT_FALSE(on_shared_worker.load());
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, response.error_kind);
}
TEST_F(remote_process_handler_single_worker_test, blocked_stream_sink_does_not_occupy_shared_worker) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1), (2), (3), (4)");
    std::mutex mutex{};
    std::condition_variable cv{};
    bool entered{};
    bool released{};
    std::atomic_bool sink_on_shared_worker{};
    std::atomic_bool local_done{};
    std::size_t local_rows{};
    tateyama::grpc::distributed_query::remote_process_result stream_result{};
    std::thread remote{};
    std::thread local{};
    struct cleanup {
        std::function<void()> body;
        ~cleanup() { body(); }
    } guard{[&] {
        // Always unblock the sink so that both threads can finish even when an assertion fails.
        {
            std::lock_guard lock{mutex};
            released = true;
        }
        cv.notify_all();
        if (remote.joinable()) remote.join();
        if (local.joinable()) local.join();
    }};
    remote = std::thread{[&] {
        stream_result = distributed_query::remote_process_handler{*db_}.execute_stream(
            distributed_query::serialize_remote_execution_block_proto(large_row_block()), {}, [&](std::string_view) {
                if (scheduler::thread_local_info_.is_worker_thread()) sink_on_shared_worker = true;
                std::unique_lock lock{mutex};
                entered = true;
                cv.notify_all();
                cv.wait(lock, [&] { return released; });
                return true;
            });
    }};
    {
        std::unique_lock lock{mutex};
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds{20}, [&] { return entered; }));
    }
    local = std::thread{[&] {
        std::vector<mock::basic_record> rows{};
        execute_query("SELECT C0 FROM T", rows);
        local_rows = rows.size();
        local_done = true;
    }};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{20};
    while (!local_done && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    // The local SQL must complete on the only shared worker while the remote sink is still blocked.
    ASSERT_TRUE(local_done.load());
    {
        std::lock_guard lock{mutex};
        EXPECT_FALSE(released);
    }
    guard.body();
    guard.body = [] {};
    EXPECT_EQ(4, local_rows);
    EXPECT_FALSE(sink_on_shared_worker.load());
    EXPECT_TRUE(stream_result.success) << stream_result.error;
}
TEST_F(remote_process_handler_test, non_standard_sink_exception_during_scan_is_internal_failure) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1), (2), (3)");
    std::size_t calls{};
    auto response = distributed_query::remote_process_handler{*db_}.execute_stream(
        distributed_query::serialize_remote_execution_block_proto(large_row_block()), {}, [&](std::string_view) -> bool {
            ++calls;
            throw std::runtime_error("stream sink failed");
        });
    EXPECT_EQ(1, calls);
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, response.error_kind);
}
TEST_F(remote_process_handler_test, rpc_cancel_reaches_filtered_scan_when_scan_cancel_is_disabled) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    std::string sql = "INSERT INTO T VALUES ";
    for (int i = 0; i < 2000; ++i) { if (i) sql += ','; sql += '(' + std::to_string(i) + ')'; }
    execute_statement(sql);
    // C0 > 1000000 matches no row, so the sink is never reached while scanning.
    auto block = scan_block();
    block.values = {0, 1};
    block.result_value_id = 1;
    block.scalar_expressions = {
        {distributed_query::remote_scalar_expression_kind::variable_reference, {}, {}, {}, {}, 0, {}},
        int8_literal(1000000),
        {distributed_query::remote_scalar_expression_kind::compare, "greater", {}, {}, {}, {}, {0, 1}},
    };
    distributed_query::remote_operator filter{};
    filter.operator_id = 1;
    filter.kind = distributed_query::remote_operator_kind::filter;
    filter.input_value_id = 0;
    filter.output_value_id = 1;
    filter.filter_expression_index = 2;
    auto offer = block.operators.back();
    offer.operator_id = 2;
    offer.input_value_id = 1;
    block.operators = {block.operators.front(), filter, offer};
    auto payload = distributed_query::serialize_remote_execution_block_proto(block);

    auto config = global::config_pool();
    auto previous = config->req_cancel_config();
    constexpr std::size_t cancel_at = 50;
    std::atomic_size_t checks{};
    std::atomic_bool force_cancel{};
    std::future<tateyama::grpc::distributed_query::remote_process_result> call{};
    struct cleanup {
        std::function<void()> body;
        ~cleanup() { body(); }
    } guard{[&] {
        // Always let the RPC finish and restore the global cancel configuration.
        force_cancel = true;
        if (call.valid()) call.wait();
        global::config_pool()->req_cancel_config(previous);
    }};
    // No kind is enabled, so local SQL would not check cancellation in scan.
    config->req_cancel_config(std::make_shared<request_cancel_config>());
    ASSERT_FALSE(utils::request_cancel_enabled(request_cancel_kind::scan));
    call = std::async(std::launch::async, [&] {
        return distributed_query::remote_process_handler{*db_}.execute_stream(payload,
            [&] { return ++checks >= cancel_at || force_cancel.load(); },
            [](std::string_view) { return true; });
    });
    ASSERT_EQ(std::future_status::ready, call.wait_for(std::chrono::seconds{20}));
    auto response = call.get();
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, response.error_kind);
    // Without the scan observing the RPC, only the entry, RTX start and final checks would run.
    EXPECT_EQ(cancel_at, checks.load());
}
TEST_F(remote_process_handler_test, escaped_task_exception_discards_job_before_next_rpc_on_thread) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1), (2), (3), (4)");
    distributed_query::remote_process_handler handler{*db_};
    auto before = db_impl()->transaction_count();
    bool flushed{};
    bool thrown{};
    // The task wrapper converts only std/boost exceptions, so a non-standard exception from the
    // cancellation check inside the scan leaves the serial scheduler while the job is unfinished.
    auto run_failing = [&] {
        return handler.execute_stream(distributed_query::serialize_remote_execution_block_proto(large_row_block()), [&] {
            if (flushed && !thrown) {
                thrown = true;
                throw 42;
            }
            return false;
        }, [&](std::string_view) {
            flushed = true;
            return true;
        });
    };
    tateyama::grpc::distributed_query::remote_process_result failed{};
    EXPECT_NO_THROW(failed = run_failing());
    EXPECT_TRUE(thrown);
    EXPECT_FALSE(failed.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, failed.error_kind);

    EXPECT_EQ(before, db_impl()->transaction_count());

    // The next RPC on the same thread must see none of the discarded work and complete normally.
    std::size_t rows{};
    auto next = handler.execute_stream(distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [&](std::string_view payload) {
            std::string error{};
            auto result = distributed_query::deserialize_remote_execution_result(payload, error);
            EXPECT_TRUE(result) << error;
            if (result) rows += result->encoded_rows.size();
            return true;
        });
    EXPECT_TRUE(next.success) << next.error;
    EXPECT_EQ(4, rows);
    EXPECT_EQ(before, db_impl()->transaction_count());
}
TEST_F(remote_process_handler_test, stops_when_encoded_output_exceeds_limit) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    std::string sql = "INSERT INTO T VALUES ";
    for (int i = 0; i < 70; ++i) { if (i) sql += ','; sql += '(' + std::to_string(i) + ')'; }
    execute_statement(sql);
    auto block = scan_block();
    block.values = {0, 1};
    block.stream_variables = {0, 1};
    block.result_value_id = 1;
    auto literal = takatori::value::character{std::string(1024 * 1024, 'x')};
    distributed_query::remote_scalar_expression expression{};

    expression.kind = distributed_query::remote_scalar_expression_kind::immediate;
    expression.type_payload = distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying});
    expression.literal_payload = distributed_query::encode_remote_literal(literal);
    block.scalar_expressions = {expression};
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0; project.output_value_id = 1;
    project.project_columns = {{1, 0}};
    auto offer = block.operators.back();
    offer.operator_id = 2; offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), project, offer};
    block.result_schema = {{0, "character()", true, distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying})}};
    auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_TRUE(response.payload.empty());
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::resource_exhausted, response.error_kind);
}
TEST_F(remote_process_handler_test, stream_result_total_may_exceed_message_limit) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    std::string sql = "INSERT INTO T VALUES ";
    for (int i = 0; i < 70; ++i) { if (i) sql += ','; sql += '(' + std::to_string(i) + ')'; }
    execute_statement(sql);
    auto block = scan_block();
    block.values = {0, 1};
    block.stream_variables = {0, 1};
    block.result_value_id = 1;
    auto literal = takatori::value::character{std::string(1024 * 1024, 'x')};
    distributed_query::remote_scalar_expression expression{};

    expression.kind = distributed_query::remote_scalar_expression_kind::immediate;
    expression.type_payload = distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying});
    expression.literal_payload = distributed_query::encode_remote_literal(literal);
    block.scalar_expressions = {expression};
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0; project.output_value_id = 1;
    project.project_columns = {{1, 0}};
    auto offer = block.operators.back();
    offer.operator_id = 2; offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), project, offer};
    block.result_schema = {{0, "character()", true, distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying})}};
    std::size_t chunks{}, rows{}, total{};
    auto response = distributed_query::remote_process_handler{*db_}.execute_stream(
        distributed_query::serialize_remote_execution_block_proto(block), {}, [&](std::string_view payload) {
            ++chunks;
            total += payload.size();
            EXPECT_LT(payload.size(), std::size_t{64} * 1024U * 1024U);
            std::string error{};
            auto result = distributed_query::deserialize_remote_execution_result(payload, error);
            EXPECT_TRUE(result) << error;
            if (result) rows += result->encoded_rows.size();
            // Model a slow consumer: the synchronous sink provides backpressure.
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
            return true;
        });
    EXPECT_TRUE(response.success) << response.error;
    EXPECT_TRUE(response.payload.empty());
    EXPECT_GT(chunks, 1);
    EXPECT_EQ(70, rows);
    EXPECT_GT(total, std::size_t{64} * 1024U * 1024U);
}

TEST_F(remote_process_handler_test, sink_exception_is_internal_failure_not_client_cancellation) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY, C1 BIGINT)");
    execute_statement("INSERT INTO T VALUES (10, 99)");
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler.execute_stream(distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [](std::string_view) -> bool { throw std::runtime_error("sink failed"); });
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::internal, response.error_kind);
}

TEST_F(remote_process_handler_test, resolves_sales_output_in_schema_column_order) {
    create_with_identity("CREATE TABLE sales(sale_number BIGINT PRIMARY KEY, amount BIGINT)");
    execute_statement("INSERT INTO sales VALUES (308, 20000), (101, 12000), (205, 18000)");
    auto block = scan_block();
    // Stream variable IDs are separate from output column IDs and column positions.
    block.stream_variables = {123, 987};
    block.external_relations = {42};
    block.operators[0].source->table_name = "sales";
    block.operators[0].source->index_name = "sales";
    block.operators[0].source->columns = {{"sale_number", 123, 0, distributed_query::encode_remote_type(takatori::type::int8{})}, {"amount", 987, 1, distributed_query::encode_remote_type(takatori::type::int8{})}};
    block.operators.back().offer = distributed_query::remote_offer{42, {{123, 1055}, {987, 1900}}};
    // Both the normal and reversed schemas must resolve sparse IDs, not use IDs as positions.
    for (bool reversed : {false, true}) {
        block.result_schema = reversed
            ? std::vector<distributed_query::remote_result_column>{int8_column(1900, true), int8_column(1055, false)}
            : std::vector<distributed_query::remote_result_column>{int8_column(1055, false), int8_column(1900, true)};
        auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << response.error;
        std::string error{};
        auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
        ASSERT_TRUE(result) << error;
        ASSERT_EQ(3, result->rows.size());
        auto number_position = reversed ? 1 : 0;
        auto amount_position = reversed ? 0 : 1;
        EXPECT_EQ(101, result->rows[0][number_position]);
        EXPECT_EQ(12000, result->rows[0][amount_position]);
        EXPECT_EQ(205, result->rows[1][number_position]);
        EXPECT_EQ(18000, result->rows[1][amount_position]);
        EXPECT_EQ(308, result->rows[2][number_position]);
        EXPECT_EQ(20000, result->rows[2][amount_position]);
    }
}
TEST_F(remote_process_handler_test, resolves_sparse_external_ids_and_schema_column_order) {
    create_with_identity("CREATE TABLE sales(sale_number BIGINT PRIMARY KEY, amount BIGINT)");
    execute_statement("INSERT INTO sales VALUES (101, 12000), (205, NULL)");
    auto block = scan_block();
    block.stream_variables = {123, 987};
    block.external_relations = {42};
    block.operators[0].source->table_name = "sales";
    block.operators[0].source->index_name = "sales";
    block.operators[0].source->columns = {{"sale_number", 123, 0, distributed_query::encode_remote_type(takatori::type::int8{})}, {"amount", 987, 1, distributed_query::encode_remote_type(takatori::type::int8{})}};
    // Reverse the output order while retaining the documentation's sparse column IDs.
    block.result_schema = {int8_column(1900, true), int8_column(1055, false)};
    block.operators.back().offer = distributed_query::remote_offer{42, {{123, 1055}, {987, 1900}}};
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(response.success) << response.error;
    std::string error{};
    auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
    ASSERT_TRUE(result) << error;
    ASSERT_EQ(2, result->rows.size());
    EXPECT_EQ(12000, result->rows[0][0]); EXPECT_EQ(101, result->rows[0][1]);
    EXPECT_FALSE(result->rows[1][0]); EXPECT_EQ(205, result->rows[1][1]);
}
TEST_F(remote_process_handler_test, rejects_unknown_external_binding_before_execution) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto block = scan_block();
    block.operators.back().offer->external_relation_id = 999;
    auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
}
TEST_F(remote_process_handler_test, rejects_unknown_output_column_before_execution) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto block = scan_block();
    block.external_relations = {42};
    block.result_schema[0].column_id = 1055;
    // The destination column is absent from result_schema, although the relation is valid.
    block.operators.back().offer = distributed_query::remote_offer{42, {{0, 1055}, {0, 1900}}};
    auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
    EXPECT_NE(std::string::npos, response.error.find("result column"));
    EXPECT_NE(std::string::npos, response.error.find("1900"));
}
TEST_F(remote_process_handler_test, rejects_duplicate_and_missing_output_columns) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    for (bool duplicate : {false, true}) {
        auto block = scan_block();
        if (duplicate) block.operators.back().offer->columns.push_back({0, 0});
        else block.result_schema.push_back(int8_column(42, false));
        auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
    }
}
TEST_F(remote_process_handler_test, declared_output_type_does_not_override_inferred_source_type) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES(42)");
    auto block = scan_block();
    // A valid but wrong schema must not coerce BIGINT to INTEGER via type hints.
    block.result_schema[0].type = "int4()";
    block.result_schema[0].type_payload = distributed_query::encode_remote_type(takatori::type::int4{});
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
    EXPECT_EQ("remote result schema type mismatch", response.error);
}

TEST_F(remote_process_handler_test, reads_worker_table_in_independent_rtx) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20)");
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(scan_block()));
    ASSERT_TRUE(response.success) << response.error;
    std::string error{};
    auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
    ASSERT_TRUE(result) << error;
    ASSERT_EQ(2, result->rows.size());
    EXPECT_EQ(10, result->rows[0][0]);
    EXPECT_EQ(20, result->rows[1][0]);
}
TEST_F(remote_process_handler_test, filters_and_projects_worker_rows) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20)");
    auto block = scan_block();
    block.values = {0, 1, 2};
    block.stream_variables = {0, 1};
    block.result_value_id = 2;
    block.scalar_expressions = {
        {distributed_query::remote_scalar_expression_kind::variable_reference, {}, {}, {}, {}, 0, {}},
        int8_literal(10),
        {distributed_query::remote_scalar_expression_kind::compare, "greater", {}, {}, {}, {}, {0, 1}},
        {distributed_query::remote_scalar_expression_kind::binary, "add", {}, {}, {}, {}, {0, 1}},
    };
    distributed_query::remote_operator filter{};
    filter.operator_id = 1;
    filter.kind = distributed_query::remote_operator_kind::filter;
    filter.input_value_id = 0;
    filter.output_value_id = 1;
    filter.filter_expression_index = 2;
    distributed_query::remote_operator project{};
    project.operator_id = 2;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 1;
    project.output_value_id = 2;
    project.project_columns = {{1, 3}};
    auto offer = block.operators.back();
    offer.operator_id = 3;
    offer.input_value_id = 2;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), filter, project, offer};
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(response.success) << response.error;
    std::string error{};
    auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
    ASSERT_TRUE(result) << error;
    ASSERT_EQ(1, result->rows.size());
    EXPECT_EQ(30, result->rows[0][0]);
}
TEST_F(remote_process_handler_test, executes_find_when_offer_is_stored_first) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20)");
    auto block = scan_block();
    block.operators.front().kind = distributed_query::remote_operator_kind::find;
    block.operators.front().source->find_key_count = 1;
    block.operators.front().source->find_key_expression_indexes = {0};
    block.scalar_expressions = {
        int8_literal(20),
    };
    std::reverse(block.operators.begin(), block.operators.end());
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(response.success) << response.error;
    std::string error{};
    auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
    ASSERT_TRUE(result) << error;
    ASSERT_EQ(1, result->rows.size());
    EXPECT_EQ(20, result->rows[0][0]);
}

TEST_F(remote_process_handler_test, rejects_find_with_partial_index_key) {
    create_with_identity("CREATE TABLE T(C0 BIGINT, C1 BIGINT, PRIMARY KEY(C0, C1))");
    execute_statement("INSERT INTO T VALUES (10, 1), (10, 2)");
    auto block = scan_block();
    block.operators.front().kind = distributed_query::remote_operator_kind::find;
    block.operators.front().source->find_key_count = 1;
    block.operators.front().source->find_key_expression_indexes = {0};
    block.scalar_expressions = {
        int8_literal(10),
    };
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_NE(std::string::npos, response.error.find("find keys do not cover the index key")) << response.error;
}

TEST_F(remote_process_handler_test, executes_every_operator_storage_permutation) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10), (20)");
    auto block = scan_block();
    block.values = {0, 1, 2};
    block.stream_variables = {0, 1};
    block.result_value_id = 2;
    block.scalar_expressions = {
        {distributed_query::remote_scalar_expression_kind::variable_reference, {}, {}, {}, {}, 0, {}},
        int8_literal(10),
        {distributed_query::remote_scalar_expression_kind::compare, "greater", {}, {}, {}, {}, {0, 1}},
        {distributed_query::remote_scalar_expression_kind::binary, "add", {}, {}, {}, {}, {0, 1}},
    };
    distributed_query::remote_operator filter{};
    filter.operator_id = 1;
    filter.kind = distributed_query::remote_operator_kind::filter;
    filter.input_value_id = 0;
    filter.output_value_id = 1;
    filter.filter_expression_index = 2;
    distributed_query::remote_operator project{};
    project.operator_id = 2;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 1;
    project.output_value_id = 2;
    project.project_columns = {{1, 3}};
    auto offer = block.operators.back();
    offer.operator_id = 3;
    offer.input_value_id = 2;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), filter, project, offer};
    auto operators = block.operators;
    // Operator IDs deliberately differ from both connection and storage order.
    operators[0].operator_id = 90;
    operators[1].operator_id = 7;
    operators[2].operator_id = 42;
    operators[3].operator_id = 0;
    std::array<std::size_t, 4> permutation{0, 1, 2, 3};
    distributed_query::remote_process_handler handler{*db_};
    std::size_t count{};
    do {
        SCOPED_TRACE(++count);
        for (std::size_t i = 0; i < permutation.size(); ++i) block.operators[i] = operators[permutation[i]];
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << response.error;
        std::string error{};
        auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
        ASSERT_TRUE(result) << error;
        ASSERT_EQ(1, result->rows.size());
        EXPECT_EQ(30, result->rows[0][0]);
    } while (std::next_permutation(permutation.begin(), permutation.end()));
    EXPECT_EQ(24, count);
    block.operators = operators;
    block.operators[2].input_value_id = operators[0].output_value_id;
    auto invalid = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(invalid.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, invalid.error_kind);
}

TEST_F(remote_process_handler_test, evaluates_and_returns_all_output_types) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    struct sample { std::shared_ptr<t::data const> type; std::unique_ptr<v::data> value; };
    std::vector<sample> samples{};
    samples.push_back({std::make_shared<t::boolean>(), std::make_unique<v::boolean>(true)});
    samples.push_back({std::make_shared<t::int4>(), std::make_unique<v::int4>(123456)});
    samples.push_back({std::make_shared<t::int8>(), std::make_unique<v::int8>(123456789012LL)});
    samples.push_back({std::make_shared<t::float4>(), std::make_unique<v::float4>(1.25F)});
    samples.push_back({std::make_shared<t::float8>(), std::make_unique<v::float8>(1.125)});
    samples.push_back({std::make_shared<t::decimal>(10, 2), std::make_unique<v::decimal>("12.34")});
    samples.push_back({std::make_shared<t::character>(t::varying, 40), std::make_unique<v::character>("abc-日本語")});
    samples.push_back({std::make_shared<t::octet>(t::varying, 40), std::make_unique<v::octet>(std::string{"a\0b", 3})});
    samples.push_back({std::make_shared<t::date>(), std::make_unique<v::date>(takatori::datetime::date{2024, 1, 2})});
    samples.push_back({std::make_shared<t::time_of_day>(), std::make_unique<v::time_of_day>(takatori::datetime::time_of_day{12, 34, 56})});
    samples.push_back({std::make_shared<t::time_point>(), std::make_unique<v::time_point>(takatori::datetime::time_point{takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}})});
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    distributed_query::remote_process_handler handler{*db_};
    for (auto const& sample : samples) {
        auto block = scan_block();
        block.values = {0, 1};
        block.stream_variables = {0, 1};
        block.result_value_id = 1;
        block.result_schema[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(*sample.value);
        distributed_query::remote_operator project{};
        project.operator_id = 1;
        project.kind = distributed_query::remote_operator_kind::project;
        project.input_value_id = 0;
        project.output_value_id = 1;
        project.project_columns = {{1, 0}};
        auto offer = block.operators.back();
        offer.operator_id = 2;
        offer.input_value_id = 1;
        offer.offer->columns[0].source_variable_id = 1;
        block.operators = {block.operators.front(), project, offer};
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << *sample.type << ": " << response.error;
        std::string error{};
        auto result = distributed_query::deserialize_remote_execution_result(response.payload, error);
        ASSERT_TRUE(result) << error;
        ASSERT_EQ(1, result->encoded_rows.size());
        char const* pos = result->encoded_rows[0].data();
        auto* end = pos + result->encoded_rows[0].size();
        ASSERT_EQ(1, serializer::read_row_begin(pos, end));
        auto actual = distributed_query::decode_remote_literal(std::string_view{pos, static_cast<std::size_t>(end-pos)}, *sample.type);
        ASSERT_TRUE(actual);
        EXPECT_EQ(*sample.value, *actual) << *sample.type;
    }
}
TEST_F(remote_process_handler_test, rejects_literals_outside_declared_length_and_precision) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    struct sample { std::shared_ptr<t::data const> type; std::unique_ptr<v::data> value; };
    std::vector<sample> samples{};
    samples.push_back({std::make_shared<t::character>(t::varying, 3), std::make_unique<v::character>("abcdef")});
    samples.push_back({std::make_shared<t::character>(t::varying, 3), std::make_unique<v::character>("あa")});
    samples.push_back({std::make_shared<t::octet>(t::varying, 3), std::make_unique<v::octet>("abcd")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("123.4")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("1.23")});
    samples.push_back({std::make_shared<t::decimal>(1, std::nullopt), std::make_unique<v::decimal>("1E3")});
    samples.push_back({std::make_shared<t::decimal>(1, std::nullopt), std::make_unique<v::decimal>("0.001")});
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    distributed_query::remote_process_handler handler{*db_};
    for (auto const& sample : samples) {
        SCOPED_TRACE(::testing::Message{} << *sample.type << ": " << *sample.value);
        auto block = scan_block();
        block.values = {0, 1};
        block.stream_variables = {0, 1};
        block.result_value_id = 1;
        block.result_schema[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(*sample.value);
        distributed_query::remote_operator project{};
        project.operator_id = 1;
        project.kind = distributed_query::remote_operator_kind::project;
        project.input_value_id = 0;
        project.output_value_id = 1;
        project.project_columns = {{1, 0}};
        auto offer = block.operators.back();
        offer.operator_id = 2;
        offer.input_value_id = 1;
        offer.offer->columns[0].source_variable_id = 1;
        block.operators = {block.operators.front(), project, offer};
        auto before = db_impl()->transaction_count();
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
}
TEST_F(remote_process_handler_test, accepts_literal_boundaries_nulls_and_exact_decimal_values) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    struct sample { std::shared_ptr<t::data const> type; std::unique_ptr<v::data> value; };
    std::vector<sample> samples{};
    samples.push_back({std::make_shared<t::character>(t::varying, 3), std::make_unique<v::character>("あ")});
    samples.push_back({std::make_shared<t::character>(3), std::make_unique<v::character>("a")});
    samples.push_back({std::make_shared<t::octet>(t::varying, 3), std::make_unique<v::octet>(std::string{"a\0b", 3})});
    samples.push_back({std::make_shared<t::character>(t::varying), std::make_unique<v::character>("abcdef")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("99.9")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("-99.9")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("1.10")});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::decimal>("0.000")});
    samples.push_back({std::make_shared<t::decimal>(3, 3), std::make_unique<v::decimal>("0.001")});
    samples.push_back({std::make_shared<t::decimal>(), std::make_unique<v::decimal>("123.456")});
    samples.push_back({std::make_shared<t::decimal>(3, std::nullopt), std::make_unique<v::decimal>("1.10")});
    samples.push_back({std::make_shared<t::decimal>(38, 0), std::make_unique<v::decimal>("99999999999999999999999999999999999999")});
    samples.push_back({std::make_shared<t::character>(t::varying, 3), std::make_unique<v::unknown>(v::unknown_kind::null)});
    samples.push_back({std::make_shared<t::decimal>(3, 1), std::make_unique<v::unknown>(v::unknown_kind::null)});
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    distributed_query::remote_process_handler handler{*db_};
    for (auto const& sample : samples) {
        SCOPED_TRACE(::testing::Message{} << *sample.type << ": " << *sample.value);
        auto block = scan_block();
        block.values = {0, 1};
        block.stream_variables = {0, 1};
        block.result_value_id = 1;
        block.result_schema[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.result_schema[0].nullable = true;
        block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(*sample.type);
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(*sample.value);
        distributed_query::remote_operator project{};
        project.operator_id = 1;
        project.kind = distributed_query::remote_operator_kind::project;
        project.input_value_id = 0;
        project.output_value_id = 1;
        project.project_columns = {{1, 0}};
        auto offer = block.operators.back();
        offer.operator_id = 2;
        offer.input_value_id = 1;
        offer.offer->columns[0].source_variable_id = 1;
        block.operators = {block.operators.front(), project, offer};
        auto before = db_impl()->transaction_count();
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << response.error;
        std::string diagnostic{};
        auto result = distributed_query::deserialize_remote_execution_result(response.payload, diagnostic);
        ASSERT_TRUE(result) << diagnostic;
        EXPECT_EQ(1U, result->encoded_rows.size());
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
}
TEST_F(remote_process_handler_test, returns_native_sql_error_details) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    auto block = scan_block();
    block.values = {0, 1};
    block.stream_variables = {0, 1};
    block.result_value_id = 1;
    block.scalar_expressions = {
        {distributed_query::remote_scalar_expression_kind::variable_reference, {}, {}, {}, {}, 0, {}},
        int8_literal(0),
        {distributed_query::remote_scalar_expression_kind::binary, "divide", {}, {}, {}, {}, {0, 1}},
    };
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0;
    project.output_value_id = 1;
    project.project_columns = {{1, 2}};
    auto offer = block.operators.back();
    offer.operator_id = 2;
    offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), project, offer};
    distributed_query::remote_process_handler handler{*db_};
    auto before = db_impl()->transaction_count();
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(before, db_impl()->transaction_count());
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::sql_error, response.error_kind);
    proto::sql::response::Error error{};
    ASSERT_TRUE(error.ParseFromString(response.sql_error_details));
    EXPECT_EQ(proto::sql::error::VALUE_EVALUATION_EXCEPTION, error.code());
    EXPECT_FALSE(error.detail().empty());
}
TEST_F(remote_process_handler_test, evaluates_supported_intermediate_records) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    using kind = distributed_query::remote_scalar_expression_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    distributed_query::remote_process_handler handler{*db_};
    auto run = [&](t::data const& input_type, v::data const& literal, std::string operation,
                   t::data const& output_type, v::data const& expected) {
        auto block = scan_block();
        block.values = {0, 1, 2};
        block.stream_variables = {0, 1, 2};
        block.result_value_id = 2;
        block.result_schema[0].type_payload = distributed_query::encode_remote_type(output_type);
        block.scalar_expressions = {{kind::immediate}, {kind::variable_reference}, {kind::unary, operation}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(input_type);
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(literal);
        block.scalar_expressions[1].variable_id = 1;
        block.scalar_expressions[2].operand_expression_indexes = {1};
        distributed_query::remote_operator first{};
        first.operator_id = 1; first.kind = distributed_query::remote_operator_kind::project;
        first.input_value_id = 0; first.output_value_id = 1; first.project_columns = {{1, 0}};
        auto second = first;
        second.operator_id = 2; second.input_value_id = 1; second.output_value_id = 2; second.project_columns = {{2, 2}};
        if (operation == "concat_length") {
            block.scalar_expressions[2].kind = kind::binary;
            block.scalar_expressions[2].operator_kind = "concat";
            block.scalar_expressions[2].operand_expression_indexes = {1, 1};
            block.scalar_expressions.push_back({kind::unary, "length", {}, {}, {}, {}, {2}});
            second.project_columns = {{2, 3}};
        }
        if (operation == "cast") {
            block.scalar_expressions[2].kind = kind::cast;
            block.scalar_expressions[2].operator_kind = "error";
            block.scalar_expressions[2].type_payload = distributed_query::encode_remote_type(output_type);
        }

        auto offer = block.operators.back();
        offer.operator_id = 3; offer.input_value_id = 2; offer.offer->columns[0].source_variable_id = 2;
        block.operators = {block.operators.front(), first, second, offer};
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << response.error;
        std::string error;
        auto result = distributed_query::deserialize_remote_execution_result(response.payload, error);
        ASSERT_TRUE(result) << error;
        ASSERT_EQ(1, result->encoded_rows.size());
        char const* pos = result->encoded_rows[0].data();
        auto* end = pos + result->encoded_rows[0].size();
        ASSERT_EQ(1, serializer::read_row_begin(pos, end));
        auto actual = distributed_query::decode_remote_literal(std::string_view{pos, static_cast<std::size_t>(end-pos)}, output_type);
        ASSERT_TRUE(actual);
        EXPECT_EQ(expected, *actual);
    };
    run(t::character{t::varying, 5}, v::character{"abc"}, "length", t::int4{}, v::int4{3});
    run(t::character{t::varying, 5}, v::character{"abc"}, "concat_length", t::int4{}, v::int4{6});
}

TEST_F(remote_process_handler_test, rejects_boolean_and_octet_operation_extensions) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    using kind = distributed_query::remote_scalar_expression_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    auto run = [&](std::vector<distributed_query::remote_scalar_expression> expressions, t::data const& type, v::data const&) {
        auto block = scan_block();
        block.values = {0, 1}; block.stream_variables = {0, 1}; block.result_value_id = 1;
        block.result_schema[0].type_payload = distributed_query::encode_remote_type(type);
        block.scalar_expressions = std::move(expressions);
        distributed_query::remote_operator project{};
        project.operator_id = 1; project.kind = distributed_query::remote_operator_kind::project;
        project.input_value_id = 0; project.output_value_id = 1;
        project.project_columns = {{1, block.scalar_expressions.size() - 1}};
        auto offer = block.operators.back(); offer.operator_id = 2; offer.input_value_id = 1;
        offer.offer->columns[0].source_variable_id = 1;
        block.operators = {block.operators.front(), project, offer};
        auto response = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unsupported, response.error_kind);
    };
    std::vector<distributed_query::remote_scalar_expression> operands{{kind::immediate}, {kind::immediate}};
    for (std::size_t i = 0; i < 2; ++i) {
        operands[i].type_payload = distributed_query::encode_remote_type(t::boolean{});
        operands[i].literal_payload = distributed_query::encode_remote_literal(v::boolean{i == 1});
    }
    for (auto const& [operation, expected] : std::vector<std::pair<std::string, bool>>{
        {"equal", false}, {"not_equal", true}, {"less", true}, {"less_equal", true},
        {"greater", false}, {"greater_equal", false}, {"is_distinct_from", true}, {"is_not_distinct_from", false}}) {
        SCOPED_TRACE(operation);
        auto expressions = operands; expressions.push_back({kind::compare, operation});
        expressions.back().operand_expression_indexes = {0, 1};
        run(std::move(expressions), t::boolean{}, v::boolean{expected});
    }
    auto cast = operands;
    cast.push_back({kind::cast, "error"});
    cast.back().operand_expression_indexes = {0};
    cast.back().type_payload = distributed_query::encode_remote_type(t::character{t::varying, 5});
    run(std::move(cast), t::character{t::varying, 5}, v::character{"false"});
    operands[0].type_payload = operands[1].type_payload = distributed_query::encode_remote_type(t::octet{t::varying, 3});
    operands[0].literal_payload = distributed_query::encode_remote_literal(v::octet{std::string{"a\0", 2}});
    operands[1].literal_payload = distributed_query::encode_remote_literal(v::octet{"b"});
    operands.push_back({kind::binary, "concat"}); operands.back().operand_expression_indexes = {0, 1};
    run(operands, t::octet{t::varying, 6}, v::octet{std::string{"a\0b", 3}});
    operands.back().kind = kind::unary;
    operands.back().operator_kind = "length";
    operands.back().operand_expression_indexes = {0};
    run(std::move(operands), t::int4{}, v::int4{2});
}
TEST_F(remote_process_handler_test, remote_cast_preserves_existing_sql_limits) {
    namespace t = takatori::type;
    namespace expr = executor::expr;
    using data::any;
    memory::lifo_paged_memory_resource resource{std::addressof(global::page_pool())};
    expr::evaluator_context context{&resource};
    EXPECT_FALSE(global::config_pool()->support_boolean());
    EXPECT_FALSE(global::config_pool()->support_smallint());
    auto boolean = any{std::in_place_type<bool>, true};
    auto small = any{std::in_place_type<std::int32_t>, 42};
    EXPECT_TRUE(expr::details::conduct_cast(context, t::boolean{}, t::character{t::varying, 5}, boolean).error());
    for (auto const& type : std::vector<std::shared_ptr<t::data>>{std::make_shared<t::int1>(), std::make_shared<t::int2>()}) {
        EXPECT_TRUE(expr::details::conduct_cast(context, *type, t::int8{}, small).error());
    }
    auto date = any{std::in_place_type<takatori::datetime::date>, takatori::datetime::date{2024, 2, 29}};
    EXPECT_TRUE(expr::details::conduct_cast(context, t::date{}, t::time_point{}, date).error());
    auto text = any{std::in_place_type<accessor::text>, accessor::text{&resource, "2024-02-29"}};
    auto result = expr::details::conduct_cast(context, t::character{t::varying, 10}, t::date{}, text);
    ASSERT_TRUE(result) << context;
    EXPECT_EQ(date, result);

}
TEST_F(remote_process_handler_test, covers_analyzer_accepted_cast_pairs) {
    namespace t = takatori::type;
    namespace v = takatori::value;
    namespace expr = executor::expr;
    struct sample { std::shared_ptr<t::data> type; std::unique_ptr<v::data> value; };
    std::vector<sample> samples{};
    samples.push_back({std::make_shared<t::int4>(), std::make_unique<v::int4>(1)});
    samples.push_back({std::make_shared<t::int8>(), std::make_unique<v::int8>(1)});
    samples.push_back({std::make_shared<t::float4>(), std::make_unique<v::float4>(1)});
    samples.push_back({std::make_shared<t::float8>(), std::make_unique<v::float8>(1)});
    samples.push_back({std::make_shared<t::decimal>(10, 2), std::make_unique<v::decimal>("1")});
    samples.push_back({std::make_shared<t::character>(t::varying, 100), std::make_unique<v::character>("1")});
    samples.push_back({std::make_shared<t::octet>(t::varying, 40), std::make_unique<v::octet>("a")});
    samples.push_back({std::make_shared<t::date>(), std::make_unique<v::date>(takatori::datetime::date{2024, 1, 2})});
    samples.push_back({std::make_shared<t::time_of_day>(), std::make_unique<v::time_of_day>(takatori::datetime::time_of_day{12, 34, 56})});
    samples.push_back({std::make_shared<t::time_point>(), std::make_unique<v::time_point>(takatori::datetime::time_point{takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}})});
    samples.push_back({std::make_shared<t::time_of_day>(t::with_time_zone), std::make_unique<v::time_of_day>(takatori::datetime::time_of_day{12, 34, 56})});
    samples.push_back({std::make_shared<t::time_point>(t::with_time_zone), std::make_unique<v::time_point>(takatori::datetime::time_point{takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}})});
    auto tx = utils::create_transaction(*db_, true, false);
    auto transaction = api::get_transaction_context(*tx);
    transaction->start_time(transaction_context::clock::now());
    memory::lifo_paged_memory_resource resource{std::addressof(global::page_pool())};
    expr::evaluator_context context{&resource, transaction.get()};
    expr::details::ensure_decimal_context();
    std::size_t checked{};
    for (auto const& source : samples) {
        auto value = utils::as_any(*source.value, *source.type, &resource);
        for (auto const& target : samples) {
            if (yugawara::type::is_cast_convertible(*source.type, *target.type) != true) continue;
            SCOPED_TRACE(::testing::Message{} << *source.type << " -> " << *target.type);
            auto input = value;
            if (source.type->kind() == t::type_kind::character) {
                std::string text = "1";
                switch (target.type->kind()) {
                    case t::type_kind::boolean: text = "true"; break;
                    case t::type_kind::date: text = "2024-01-02"; break;
                    case t::type_kind::time_of_day: text = "12:34:56"; break;
                    case t::type_kind::time_point: text = "2024-01-02 12:34:56"; break;
                    case t::type_kind::octet: text = "01"; break;
                    default: break;
                }
                input = data::any{std::in_place_type<accessor::text>, accessor::text{&resource, text}};
            }
            auto result = expr::details::conduct_cast(context, *source.type, *target.type, input);
            auto source_kind = source.type->kind();
            if (source_kind == t::type_kind::date || source_kind == t::type_kind::time_of_day || source_kind == t::type_kind::time_point) {
                EXPECT_TRUE(result.error()) << context;
            } else {
                EXPECT_TRUE(result) << context;
            }
            ++checked;
        }
    }
    EXPECT_GE(checked, 50);
    RecordProperty("cast_pairs_checked", static_cast<int>(checked));
}
TEST_F(remote_process_handler_test, distinguishes_unsupported_ir_from_malformed_ir_before_rtx) {
    namespace wire = tateyama::grpc::proto;
    using kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto base = scan_block();
    base.scalar_expressions = {int8_literal(7)};
    wire::RemoteExecutionBlock valid{};
    ASSERT_TRUE(valid.ParseFromString(distributed_query::serialize_remote_execution_block_proto(base)));
    ASSERT_TRUE(distributed_query::remote_process_handler{*db_}(valid.SerializeAsString()).success);
    auto before = db_impl()->transaction_count();
    auto check = [&](wire::RemoteExecutionBlock const& block, bool unsupported) {
        auto payload = block.SerializeAsString();
        auto decoded = distributed_query::decode_remote_execution_block(payload);
        EXPECT_FALSE(decoded.block);
        EXPECT_EQ(unsupported, decoded.unsupported) << decoded.error;
        auto result = distributed_query::remote_process_handler{*db_}(payload);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(unsupported ? kind::unsupported : kind::invalid_request, result.error_kind) << result.error;
        EXPECT_EQ(before, db_impl()->transaction_count());
    };
    for (auto version : {0U, 1U, 2U, 4294967295U}) {
        auto block = valid; block.set_version(version);
        check(block, version != 0);
    }
    auto unknown_version = valid;
    unknown_version.set_version(4);
    unknown_version.clear_operators(); unknown_version.clear_result_schema();
    check(unknown_version, true);
    auto block = valid;
    block.mutable_operators(0)->set_kind(wire::OPERATOR_KIND_UNSPECIFIED);
    check(block, false);
    block = valid;
    block.mutable_operators(0)->set_kind(static_cast<wire::OperatorKind>(2026));
    check(block, true);
    block = valid;
    block.mutable_scalar_expressions(0)->set_kind(wire::SCALAR_EXPRESSION_KIND_UNSPECIFIED);
    check(block, false);
    block = valid;
    block.mutable_scalar_expressions(0)->set_kind(static_cast<wire::ScalarExpressionKind>(2026));
    check(block, true);
    block = valid;
    block.mutable_operators(0)->mutable_source()->mutable_lower()->set_kind(static_cast<wire::EndpointKind>(2026));
    check(block, true);
    // Zero is a valid unbound endpoint, not UNSPECIFIED.
    EXPECT_EQ(wire::ENDPOINT_KIND_UNBOUND, valid.operators(0).source().lower().kind());
}

TEST_F(remote_process_handler_test, distinguishes_unknown_type_kinds_from_invalid_type_payloads) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    using kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    for (int position = 0; position < 3; ++position) {
        for (int problem = 0; problem < 4; ++problem) {
            SCOPED_TRACE(::testing::Message{} << position << ':' << problem);
            auto block = scan_block();
            block.scalar_expressions = {int8_literal(7)};
            auto* payload = position == 0 ? &block.scalar_expressions[0].type_payload
                : position == 1 ? &block.result_schema[0].type_payload
                                : &block.operators[0].source->columns[0].type_payload;
            proto::distributed_query::PortableType type{};
            switch (problem) {
                case 0: type.set_kind("future_type"); type.set_precision(9); *payload = type.SerializeAsString(); break;
                case 1: payload->clear(); break;
                case 2: *payload = std::string(1, static_cast<char>(0xff)); break;
                case 3: type.set_kind("int8"); type.set_precision(9); *payload = type.SerializeAsString(); break;
            }
            auto before = db_impl()->transaction_count();
            auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
            EXPECT_FALSE(result.success);
            EXPECT_EQ(problem == 0 ? kind::unsupported : kind::invalid_request, result.error_kind) << result.error;
            EXPECT_EQ(before, db_impl()->transaction_count());
        }
    }
}

TEST_F(remote_process_handler_test, distinguishes_unknown_scalar_operations_from_missing_operations) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    using kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    for (auto operation : {distributed_query::remote_scalar_expression_kind::unary, distributed_query::remote_scalar_expression_kind::binary,
                           distributed_query::remote_scalar_expression_kind::compare, distributed_query::remote_scalar_expression_kind::cast}) {
        for (auto const* name : {"", "future_operation"}) {
            auto block = scan_block();
            block.values = {0, 1}; block.stream_variables = {0, 1}; block.result_value_id = 1;
            distributed_query::remote_scalar_expression expression{};
            expression.kind = operation; expression.operator_kind = name;
            expression.operand_expression_indexes = {0};
            if (operation == distributed_query::remote_scalar_expression_kind::binary || operation == distributed_query::remote_scalar_expression_kind::compare)
                expression.operand_expression_indexes.push_back(0);
            if (operation == distributed_query::remote_scalar_expression_kind::cast)
                expression.type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
            block.scalar_expressions = {int8_literal(7), expression};
            distributed_query::remote_operator project{};
            project.operator_id = 1; project.kind = distributed_query::remote_operator_kind::project;
            project.input_value_id = 0; project.output_value_id = 1; project.project_columns = {{1, 1}};
            auto offer = block.operators.back(); offer.operator_id = 2; offer.input_value_id = 1;
            offer.offer->columns[0].source_variable_id = 1;
            block.operators = {block.operators.front(), project, offer};
            auto before = db_impl()->transaction_count();
            auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
            EXPECT_FALSE(result.success);
            EXPECT_EQ(*name ? kind::unsupported : kind::invalid_request, result.error_kind) << result.error;
            EXPECT_EQ(before, db_impl()->transaction_count());
        }
    }
}

TEST_F(remote_process_handler_test, requires_type_payload_at_each_explicit_type_position) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (10)");
    auto valid = scan_block();
    valid.values = {0, 1};
    valid.stream_variables = {0, 1};
    valid.result_value_id = 1;
    valid.scalar_expressions = {int8_literal(7), {distributed_query::remote_scalar_expression_kind::cast, "error"}};
    valid.scalar_expressions[1].type = "int8()";
    valid.scalar_expressions[1].type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
    valid.scalar_expressions[1].operand_expression_indexes = {0};
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0;
    project.output_value_id = 1;
    project.project_columns = {{1, 1}};
    auto offer = valid.operators.back();
    offer.operator_id = 2;
    offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    valid.operators = {valid.operators.front(), project, offer};
    distributed_query::remote_process_handler handler{*db_};
    auto success = handler(distributed_query::serialize_remote_execution_block_proto(valid));
    ASSERT_TRUE(success.success) << success.error;
    for (int position = 0; position < 4; ++position) {
        SCOPED_TRACE(position);
        auto block = valid;
        switch (position) {
            case 0: block.scalar_expressions[0].type_payload.clear(); break;
            case 1: block.scalar_expressions[1].type_payload.clear(); break;
            case 2: block.result_schema[0].type_payload.clear(); break;
            case 3: block.operators[0].source->columns[0].type_payload.clear(); break;
        }
        // Both entry forms must reject before graph resolution or RTX creation.
        EXPECT_TRUE(distributed_query::validate_remote_execution_block(block));
        auto before = db_impl()->transaction_count();
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
    // Type names are display information; a valid payload determines the type.
    valid.scalar_expressions[0].type = "int4()";
    valid.scalar_expressions[0].value_kind = "int4";
    valid.scalar_expressions[0].value = "999";
    valid.scalar_expressions[1].type = "int4()";
    valid.result_schema[0].type = "int4()";
    auto displayed = handler(distributed_query::serialize_remote_execution_block_proto(valid));
    ASSERT_TRUE(displayed.success) << displayed.error;
    std::string diagnostic{};
    auto result = test_utils::deserialize_int8_remote_result(displayed.payload, diagnostic);
    ASSERT_TRUE(result) << diagnostic;
    ASSERT_EQ(1U, result->rows.size());
    EXPECT_EQ(7, result->rows[0][0]);
}

TEST_F(remote_process_handler_test, rejects_unsupported_types_before_execution) {
    for (auto const* name : {"int1", "int2", "bit", "datetime_interval"}) {
        proto::distributed_query::PortableType type{};
        type.set_kind(name);
        for (bool output : {false, true}) {
            for (bool typed_payload : {false, true}) {
                auto block = scan_block();
                if (output) {
                    block.result_schema[0].type = std::string{name} + "()";
                    block.result_schema[0].type_payload = typed_payload ? type.SerializeAsString() : std::string{};
                } else {
                    block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
                    auto& expression = block.scalar_expressions[0];
                    expression.type = std::string{name} + "()";
                    if (typed_payload) expression.type_payload = type.SerializeAsString();
                    expression.literal_payload = distributed_query::encode_remote_literal(takatori::value::unknown{takatori::value::unknown_kind::null});
                }
                distributed_query::remote_process_handler handler{*db_};
                auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
                EXPECT_FALSE(response.success);
                EXPECT_EQ(typed_payload ? tateyama::grpc::distributed_query::remote_process_error_kind::unsupported
                                        : tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request,
                          response.error_kind);
            }
        }
    }
}
TEST_F(remote_process_handler_test, rejects_unsupported_output_before_runtime_layout) {
    auto block = scan_block();
    proto::distributed_query::PortableType unsupported_type{};
    unsupported_type.set_kind("int1");
    block.result_schema[0].type_payload = unsupported_type.SerializeAsString();
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unsupported, response.error_kind);
}
TEST_F(remote_process_handler_test, rejects_blob_source_even_when_not_offered) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY, C1 BLOB)");
    auto block = scan_block();
    block.stream_variables = {0, 1};
    // An INT8 wire hint must not hide the actual unsupported BLOB column.
    block.operators[0].source->columns.push_back({"C1", 1, 1, distributed_query::encode_remote_type(takatori::type::int8{})});
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unsupported, response.error_kind);
}
TEST_F(remote_process_handler_test, rejects_cyclic_expression_graph) {
    auto block = scan_block();
    block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::unary, "plus", {}, {}, {}, {}, {1}}};
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
}
TEST_F(remote_process_handler_test, rejects_invalid_payload) {
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler("not-protobuf");
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
}
TEST_F(remote_process_handler_test, cancels_before_execution) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler.execute(distributed_query::serialize_remote_execution_block_proto(scan_block()), [] { return true; });
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, response.error_kind);
}

TEST_F(remote_process_handler_test, rejects_unknown_scalar_operator_as_unsupported) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto block = scan_block();
    block.values = {0, 1};
    block.stream_variables = {0, 1};
    block.result_value_id = 1;
    block.scalar_expressions = {
        {distributed_query::remote_scalar_expression_kind::variable_reference, {}, {}, {}, {}, 0, {}},
        {distributed_query::remote_scalar_expression_kind::unary, "invalid_operator", {}, {}, {}, {}, {0}},
    };
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0;
    project.output_value_id = 1;
    project.project_columns = {{1, 1}};
    auto offer = block.operators.back();
    offer.operator_id = 2;
    offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators.front(), project, offer};
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unsupported, response.error_kind);
    EXPECT_NE(std::string::npos, response.error.find("unary operator"));
}
TEST_F(remote_process_handler_test, rejects_find_with_ignored_scan_options) {
    distributed_query::remote_process_handler handler{*db_};
    for (int option = 0; option != 3; ++option) {
        SCOPED_TRACE(option);
        auto block = scan_block();
        auto& source = *block.operators.front().source;
        block.operators.front().kind = distributed_query::remote_operator_kind::find;
        if (option == 0) source.limit = 0;
        if (option == 1) source.lower_endpoint_kind = distributed_query::remote_endpoint_kind::inclusive;
        if (option == 2) source.upper_endpoint_kind = distributed_query::remote_endpoint_kind::exclusive;
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
        EXPECT_NE(std::string::npos, response.error.find("find operator"));
    }
}
TEST_F(remote_process_handler_test, rejects_unbound_scan_endpoint_with_keys) {
    auto block = scan_block();
    block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
    block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
    block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(takatori::value::int8{205});
    block.operators.front().source->lower_key_count = 1;
    block.operators.front().source->lower_key_expression_indexes = {0};
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, response.error_kind);
    EXPECT_NE(std::string::npos, response.error.find("unbound scan endpoint"));
}

TEST_F(remote_process_handler_test, holds_database_request_reference_until_execution_returns) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto& database = api::impl::get_impl(*db_);
    EXPECT_EQ(1U, database.requests_inprocess().count());
    distributed_query::remote_process_handler handler{*db_};
    bool called{};
    auto response = handler.execute_records(distributed_query::serialize_remote_execution_block_proto(scan_block()), {},
        [&](auto const&) {
            called = true;
            EXPECT_EQ(2U, database.requests_inprocess().count());
            return true;
        });
    EXPECT_TRUE(response.success) << response.error;
    EXPECT_TRUE(called);
    EXPECT_EQ(1U, database.requests_inprocess().count());
    auto invalid = handler("not protobuf");
    EXPECT_FALSE(invalid.success);
    EXPECT_EQ(1U, database.requests_inprocess().count());
    auto cancelled = handler.execute({}, [] { return true; });
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::cancelled, cancelled.error_kind);
    EXPECT_EQ(1U, database.requests_inprocess().count());
}
TEST_F(remote_process_handler_test, rejects_execution_after_database_stop) {
    distributed_query::remote_process_handler handler{*db_};
    ASSERT_EQ(status::ok, db_->stop());
    auto response = handler("not protobuf");
    EXPECT_FALSE(response.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unavailable, response.error_kind);
    EXPECT_EQ(status::ok, db_->start());
}

TEST_F(remote_process_handler_test, executes_find_and_bounded_scan_keys) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (101), (205), (309)");
    distributed_query::remote_process_handler handler{*db_};
    for (bool find : {false, true}) {
        auto block = scan_block();
        block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(takatori::value::int8{205});
        auto& source = *block.operators.front().source;
        if (find) {
            block.operators.front().kind = distributed_query::remote_operator_kind::find;
            source.find_key_count = 1;
            source.find_key_expression_indexes = {0};
        } else {
            source.lower_key_count = 1;
            source.upper_key_count = 1;
            source.lower_endpoint_kind = distributed_query::remote_endpoint_kind::prefixed_inclusive;
            source.upper_endpoint_kind = distributed_query::remote_endpoint_kind::prefixed_inclusive;
            source.lower_key_expression_indexes = {0};
            source.upper_key_expression_indexes = {0};
        }
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        ASSERT_TRUE(response.success) << response.error;
        std::string error{};
        auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
        ASSERT_TRUE(result) << error;
        ASSERT_EQ(1U, result->rows.size());
        ASSERT_EQ(1U, result->rows.front().size());
        EXPECT_EQ(205, result->rows.front().front());
        if (!find) {
            source.upper_endpoint_kind = distributed_query::remote_endpoint_kind::prefixed_exclusive;
            auto excluded = handler(distributed_query::serialize_remote_execution_block_proto(block));
            ASSERT_TRUE(excluded.success) << excluded.error;
            auto empty = test_utils::deserialize_int8_remote_result(excluded.payload, error);
            ASSERT_TRUE(empty) << error;
            EXPECT_TRUE(empty->rows.empty());
        }
        if (find) {
            source.find_key_count = 2;
            source.find_key_expression_indexes = {0, 0};
        } else {
            source.lower_key_count = 2;
            source.lower_key_expression_indexes = {0, 0};
        }
        auto excessive_keys = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(excessive_keys.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, excessive_keys.error_kind);
        EXPECT_NE(std::string::npos, excessive_keys.error.find("storage key column"));
    }
}

TEST_F(remote_process_handler_test, creator_schema_order_and_nullability_reach_worker_results) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY, C1 BIGINT)");
    execute_statement("INSERT INTO T VALUES (205, 18000), (309, NULL)");
    auto storage = db_impl()->tables();
    auto table = storage->find_table("T");
    auto index = storage->find_index("T");
    ASSERT_TRUE(table);
    ASSERT_TRUE(index);
    yugawara::binding::factory bindings{};
    auto first = bindings.stream_variable();
    auto second = bindings.stream_variable();
    auto output_first = bindings.exchange_column();
    auto output_second = bindings.exchange_column();
    takatori::plan::forward forward{output_first, output_second};
    takatori::relation::graph_type graph{};
    auto& scan = graph.insert(takatori::relation::scan{bindings(*index),
        {{bindings(table->columns()[0]), first}, {bindings(table->columns()[1]), second}}, {}, {}});
    auto& offer = graph.insert(takatori::relation::step::offer{bindings.exchange(forward),
        {{second, output_second}, {first, output_first}}});
    scan.output() >> offer.input();
    auto compiled = distributed_query::compile_remote_execution_graph(graph);
    ASSERT_TRUE(compiled.processor_info) << compiled.error;
    auto int8 = utils::type_for(takatori::type::int8{});
    meta::record_meta meta{std::vector<meta::field_type>{int8, int8}, boost::dynamic_bitset<std::uint64_t>{2, 2}};
    meta::variable_order order{meta::variable_ordering_enum_tag<meta::variable_ordering_kind::flat_record>, forward.columns()};
    auto block = distributed_query::create_remote_execution_block(graph, compiled.compiled_info.get(), &meta, &order);
    ASSERT_TRUE(block);
    ASSERT_EQ(2U, block->result_schema.size());
    EXPECT_FALSE(block->result_schema[0].nullable);
    EXPECT_TRUE(block->result_schema[1].nullable);
    distributed_query::remote_process_handler handler{*db_};
    auto response = handler(distributed_query::serialize_remote_execution_block_proto(*block));
    ASSERT_TRUE(response.success) << response.error;
    std::string error{};
    auto result = test_utils::deserialize_int8_remote_result(response.payload, error);
    ASSERT_TRUE(result) << error;
    ASSERT_EQ(2U, result->rows.size());
    EXPECT_EQ((std::vector<std::optional<std::int64_t>>{205, 18000}), result->rows[0]);
    EXPECT_EQ((std::vector<std::optional<std::int64_t>>{309, std::nullopt}), result->rows[1]);
    meta::record_meta wrong_width{std::vector<meta::field_type>{int8}, boost::dynamic_bitset<std::uint64_t>{1, 0}};
    EXPECT_FALSE(distributed_query::create_remote_execution_block(graph, compiled.compiled_info.get(), &wrong_width, &order));
}

TEST_F(remote_process_handler_test, rejects_unexecutable_scan_endpoint_before_transaction) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto before = db_impl()->transaction_count();
    distributed_query::remote_process_handler handler{*db_};
    for (auto kind : {distributed_query::remote_endpoint_kind::inclusive, distributed_query::remote_endpoint_kind::exclusive}) {
        auto block = scan_block();
        block.scalar_expressions = {{distributed_query::remote_scalar_expression_kind::immediate}};
        block.scalar_expressions[0].type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
        block.scalar_expressions[0].literal_payload = distributed_query::encode_remote_literal(takatori::value::int8{205});
        auto& source = *block.operators.front().source;
        source.lower_key_count = 1;
        source.lower_key_expression_indexes = {0};
        source.lower_endpoint_kind = kind;
        auto response = handler(distributed_query::serialize_remote_execution_block_proto(block));
        EXPECT_FALSE(response.success);
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::unsupported, response.error_kind);
        EXPECT_NE(std::string::npos, response.error.find("scan endpoint"));
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
}

TEST_F(remote_process_handler_test, validates_l3_storage_identity_before_creating_transaction) {
    auto base = scan_block();
    auto encode = [&] { return distributed_query::encode_remote_execution_block(base); };
    for (auto const& text : {"0", "1257", "18446744073709551615"}) {
        auto block = encode();
        block.mutable_operators(0)->mutable_source()->mutable_storage()->set_remote_definition_id(text);
        auto decoded = distributed_query::decode_remote_execution_block(block.SerializeAsString());
        ASSERT_TRUE(decoded.block) << decoded.error;
        EXPECT_EQ(text, std::to_string(*decoded.block->operators[0].source->definition_id));
    }
    auto before = db_impl()->transaction_count();
    for (auto const& text : {"", "-1", "+1", " 1", "1 ", "01", "1x", "18446744073709551616"}) {
        auto block = encode();
        block.mutable_operators(0)->mutable_source()->mutable_storage()->set_remote_definition_id(text);
        auto decoded = distributed_query::decode_remote_execution_block(block.SerializeAsString());
        EXPECT_FALSE(decoded.block) << text;
        auto result = distributed_query::remote_process_handler{*db_}(block.SerializeAsString());
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
    EXPECT_EQ("0", [&] {
        auto zero = base;
        zero.operators[0].source->definition_id = 0;
        return distributed_query::encode_remote_execution_block(zero).operators(0).source().storage().remote_definition_id();
    }());
    // Old wire field 1 must not become a v3 identity when the envelope is relabelled.
    auto old = encode();
    auto* storage = old.mutable_operators(0)->mutable_source()->mutable_storage();
    storage->clear_remote_definition_id();
    storage->GetReflection()->MutableUnknownFields(storage)->AddVarint(1, 1257);
    auto rejected = distributed_query::decode_remote_execution_block(old.SerializeAsString());
    EXPECT_FALSE(rejected.block);
    EXPECT_EQ("operator 0 has no storage definition ID", rejected.error);
}

TEST_F(remote_process_handler_test, validates_post_order_expression_indexes_and_project_presence) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto base = scan_block();
    base.scalar_expressions = {int8_literal(7),
        {distributed_query::remote_scalar_expression_kind::binary, "add", {}, {}, {}, {}, {0, 0}}};
    // Repeated use of the same earlier operand is valid; unused well-formed expressions are allowed.
    auto valid = distributed_query::encode_remote_execution_block(base);
    ASSERT_TRUE(distributed_query::decode_remote_execution_block(valid.SerializeAsString()).block);
    auto before = db_impl()->transaction_count();
    for (auto operand : {1U, 2U, 999U}) {
        auto broken = valid;
        broken.mutable_scalar_expressions(1)->set_operand_expression_indexes(0, operand);
        auto result = distributed_query::remote_process_handler{*db_}(broken.SerializeAsString());
        EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
        EXPECT_NE(std::string::npos, result.error.find("must precede"));
        EXPECT_EQ(before, db_impl()->transaction_count());
    }
    auto broken = valid;
    broken.mutable_scalar_expressions()->SwapElements(0, 1);
    EXPECT_NE(std::string::npos, distributed_query::decode_remote_execution_block(broken.SerializeAsString()).error.find("must precede"));
    // Version rejection happens before interpreting malformed fields.
    broken.set_version(2);
    auto legacy = distributed_query::decode_remote_execution_block(broken.SerializeAsString());
    EXPECT_TRUE(legacy.unsupported);
    EXPECT_EQ("unsupported RemoteExecutionBlock version", legacy.error);

    auto project_base = scan_block();
    project_base.values = {0, 1};
    project_base.stream_variables = {0, 1};
    project_base.result_value_id = 1;
    project_base.scalar_expressions = {int8_literal(7)};
    distributed_query::remote_operator project_op{};
    project_op.kind = distributed_query::remote_operator_kind::project;
    project_op.operator_id = 1;
    project_op.input_value_id = 0;
    project_op.output_value_id = 1;
    project_op.project_columns = {{1, 0}};
    auto offer = project_base.operators.back();
    offer.operator_id = 2;
    offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    project_base.operators = {project_base.operators[0], project_op, offer};
    auto project = distributed_query::encode_remote_execution_block(project_base);
    ASSERT_TRUE(distributed_query::decode_remote_execution_block(project.SerializeAsString()).block);
    auto result = distributed_query::remote_process_handler{*db_}(project.SerializeAsString());
    ASSERT_TRUE(result.success) << result.error;
    std::string decode_error{};
    auto rows = test_utils::deserialize_int8_remote_result(result.payload, decode_error);
    ASSERT_TRUE(rows); ASSERT_EQ(1U, rows->rows.size());
    EXPECT_EQ(7, rows->rows[0][0]);
    project.mutable_operators(1)->mutable_project_columns(0)->clear_expression_index();
    EXPECT_EQ("project expression index is missing",
        distributed_query::decode_remote_execution_block(project.SerializeAsString()).error);

    auto filter_base = scan_block();
    filter_base.values = {0, 1}; filter_base.result_value_id = 1;
    distributed_query::remote_scalar_expression condition{};
    condition.kind = distributed_query::remote_scalar_expression_kind::immediate;
    condition.type_payload = distributed_query::encode_remote_type(takatori::type::boolean{});
    condition.literal_payload = distributed_query::encode_remote_literal(takatori::value::boolean{true});
    filter_base.scalar_expressions = {condition};
    distributed_query::remote_operator filter{};
    filter.operator_id = 1; filter.kind = distributed_query::remote_operator_kind::filter;
    filter.input_value_id = 0; filter.output_value_id = 1; filter.filter_expression_index = 0;
    offer = filter_base.operators.back(); offer.operator_id = 2; offer.input_value_id = 1;
    filter_base.operators = {filter_base.operators[0], filter, offer};
    auto filter_wire = distributed_query::encode_remote_execution_block(filter_base);
    result = distributed_query::remote_process_handler{*db_}(filter_wire.SerializeAsString());
    ASSERT_TRUE(result.success) << result.error;
    rows = test_utils::deserialize_int8_remote_result(result.payload, decode_error);
    ASSERT_TRUE(rows); ASSERT_EQ(1U, rows->rows.size()); EXPECT_EQ(205, rows->rows[0][0]);
    filter_wire.mutable_operators(1)->clear_filter_expression_index();
    EXPECT_NE(std::string::npos,
        distributed_query::decode_remote_execution_block(filter_wire.SerializeAsString()).error.find("has an undefined filter expression"));

}

TEST_F(remote_process_handler_test, bounds_expansion_of_shared_post_order_operands) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto block = scan_block();
    block.values = {0, 1}; block.stream_variables = {0, 1}; block.result_value_id = 1;
    block.scalar_expressions = {int8_literal(1)};
    for (std::uint64_t index = 1; index <= 20; ++index) {
        distributed_query::remote_scalar_expression expression{};
        expression.kind = distributed_query::remote_scalar_expression_kind::binary;
        expression.operator_kind = "add";
        expression.operand_expression_indexes = {index - 1, index - 1};
        block.scalar_expressions.push_back(std::move(expression));
    }
    distributed_query::remote_operator project{};
    project.operator_id = 1; project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0; project.output_value_id = 1; project.project_columns = {{1, 20}};
    auto offer = block.operators.back(); offer.operator_id = 2; offer.input_value_id = 1;
    offer.offer->columns[0].source_variable_id = 1;
    block.operators = {block.operators[0], project, offer};
    auto before = db_impl()->transaction_count();
    auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_FALSE(result.success);
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
    EXPECT_NE(std::string::npos, result.error.find("scalar expression expansion limit exceeded"));
    EXPECT_EQ(before, db_impl()->transaction_count());
}

TEST_F(remote_process_handler_test, validates_unused_scalar_semantics_before_begin) {
    using expression_kind = distributed_query::remote_scalar_expression_kind;
    using error_kind = tateyama::grpc::distributed_query::remote_process_error_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    auto before = db_impl()->transaction_count();
    for (auto kind : {expression_kind::unary, expression_kind::binary,
                      expression_kind::compare, expression_kind::cast}) {
        for (auto const* name : {"", "not_supported"}) {
            SCOPED_TRACE(::testing::Message{} << static_cast<int>(kind) << ":" << name);
            auto block = scan_block();
            block.scalar_expressions = {int8_literal(1)};
            distributed_query::remote_scalar_expression expression{};
            expression.kind = kind;
            expression.operator_kind = name;
            expression.operand_expression_indexes = kind == expression_kind::binary || kind == expression_kind::compare
                ? std::vector<std::uint64_t>{0, 0} : std::vector<std::uint64_t>{0};
            if (kind == expression_kind::cast) expression.type_payload = distributed_query::encode_remote_type(takatori::type::int8{});
            block.scalar_expressions.push_back(expression);
            bool unsupported{};
            EXPECT_TRUE(distributed_query::validate_remote_scalar_expressions(block, &unsupported));
            EXPECT_EQ(name[0] != '\0', unsupported);
            auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
            EXPECT_FALSE(result.success);
            EXPECT_EQ(name[0] == '\0' ? error_kind::invalid_request : error_kind::unsupported, result.error_kind);
            EXPECT_EQ(before, db_impl()->transaction_count());
        }
    }
    auto block = scan_block();
    auto literal = int8_literal(0);
    literal.type_payload = distributed_query::encode_remote_type(takatori::type::character{takatori::type::varying, 2});
    literal.literal_payload = distributed_query::encode_remote_literal(takatori::value::character{"abc"});
    block.scalar_expressions = {literal};
    auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(error_kind::invalid_request, result.error_kind);
    literal.type_payload = distributed_query::encode_remote_type(takatori::type::decimal{3, 1});
    literal.literal_payload = distributed_query::encode_remote_literal(takatori::value::decimal{"1.23"});
    block.scalar_expressions = {literal};
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(error_kind::invalid_request, result.error_kind);
    block.scalar_expressions[0].type_payload.clear();
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(error_kind::invalid_request, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());
}

TEST_F(remote_process_handler_test, validates_but_does_not_evaluate_unused_expressions) {
    using kind = distributed_query::remote_scalar_expression_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto block = scan_block();
    block.scalar_expressions = {int8_literal(1), int8_literal(0),
        {kind::binary, "divide", {}, {}, {}, {}, {0, 1}}, int8_literal(9223372036854775807LL),
        {kind::cast, "error", {}, {}, {}, {}, {3}}};
    block.scalar_expressions.back().type_payload = distributed_query::encode_remote_type(takatori::type::int4{});
    auto decimal = int8_literal(0);
    decimal.type_payload = distributed_query::encode_remote_type(takatori::type::decimal{38, 0});
    decimal.literal_payload = distributed_query::encode_remote_literal(takatori::value::decimal{"99999999999999999999999999999999999999"});
    block.scalar_expressions.push_back(decimal);
    block.scalar_expressions.push_back({kind::binary, "multiply", {}, {}, {}, {}, {5, 5}});
    auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(result.success) << result.error;
    std::string error{};
    auto rows = test_utils::deserialize_int8_remote_result(result.payload, error);
    ASSERT_TRUE(rows) << error;
    ASSERT_EQ(1U, rows->rows.size());
    EXPECT_EQ(205, rows->rows[0][0]);
}

TEST_F(remote_process_handler_test, enforces_scalar_count_boundary_including_unused_expressions) {
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto block = scan_block();
    block.scalar_expressions.assign(512, int8_literal(1));
    EXPECT_FALSE(distributed_query::validate_remote_scalar_expressions(block));
    auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(result.success) << result.error;
    block.scalar_expressions.push_back(int8_literal(1));
    EXPECT_EQ("too many scalar expressions", distributed_query::validate_remote_scalar_expressions(block));
    auto before = db_impl()->transaction_count();
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());
}

TEST_F(remote_process_handler_test, enforces_expansion_boundary_across_shared_roots_and_unused_dags) {
    using kind = distributed_query::remote_scalar_expression_kind;
    create_with_identity("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (205)");
    auto block = scan_block();
    block.scalar_expressions = {int8_literal(1)};
    for (std::uint64_t index = 1; index != 8; ++index) {
        block.scalar_expressions.push_back({kind::binary, "add", {}, {}, {}, {}, {index - 1, index - 1}});
    }
    distributed_query::remote_operator project{};
    project.operator_id = 1;
    project.kind = distributed_query::remote_operator_kind::project;
    project.input_value_id = 0;
    project.output_value_id = 1;
    // Cost(index 7) = 255. 39 copies + 55 leaf copies = exactly 10,000 nodes.
    for (std::uint64_t index = 0; index != 94; ++index) {
        project.project_columns.push_back({index + 1, index < 39 ? 7U : 0U});
        block.stream_variables.push_back(index + 1);
    }
    auto offer = block.operators.back();
    offer.operator_id = 2; offer.input_value_id = 1;
    offer.offer->columns.clear();
    block.result_schema.clear();
    for (std::uint64_t index = 0; index != 94; ++index) {
        offer.offer->columns.push_back({index + 1, index});
        block.result_schema.push_back(int8_column(index, false));
    }
    block.values = {0, 1}; block.result_value_id = 1;
    block.operators = {block.operators.front(), project, offer};
    EXPECT_FALSE(distributed_query::validate_remote_scalar_expressions(block));
    auto result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    ASSERT_TRUE(result.success) << result.error;
    std::string error{};
    auto rows = test_utils::deserialize_int8_remote_result(result.payload, error);
    ASSERT_TRUE(rows) << error;
    ASSERT_EQ(1U, rows->rows.size());
    ASSERT_EQ(94U, rows->rows[0].size());
    EXPECT_EQ(128, rows->rows[0].front());
    EXPECT_EQ(1, rows->rows[0].back());
    auto before = db_impl()->transaction_count();
    block.stream_variables.push_back(95);
    block.operators[1].project_columns.push_back({95, 0});
    EXPECT_EQ("scalar expression expansion limit exceeded", distributed_query::validate_remote_scalar_expressions(block));
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());

    auto unused = scan_block();
    unused.scalar_expressions = {int8_literal(1)};
    for (std::uint64_t index = 1; index != 512; ++index) {
        unused.scalar_expressions.push_back({kind::binary, "add", {}, {}, {}, {}, {index - 1, index - 1}});
    }
    // Exponentially shared, but unused: contributes to storage count, never to expansion or evaluation.
    EXPECT_FALSE(distributed_query::validate_remote_scalar_expressions(unused));
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(unused));
    ASSERT_TRUE(result.success) << result.error;
    block.scalar_expressions = unused.scalar_expressions;
    block.operators[1].project_columns = {{1, 511}};
    EXPECT_EQ("scalar expression expansion limit exceeded", distributed_query::validate_remote_scalar_expressions(block));
    result = distributed_query::remote_process_handler{*db_}(distributed_query::serialize_remote_execution_block_proto(block));
    EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::invalid_request, result.error_kind);
    EXPECT_EQ(before, db_impl()->transaction_count());
}

} // namespace jogasaki::testing
