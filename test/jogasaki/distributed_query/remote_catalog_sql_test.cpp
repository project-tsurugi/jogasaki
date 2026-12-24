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
#include <future>
#include <sstream>
#include <filesystem>
#include <fstream>
#include <unistd.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <tateyama/proto/distributed_query/remote_catalog.grpc.pb.h>

#include <takatori/statement/create_table.h>
#include <takatori/statement/create_index.h>
#include <takatori/statement/drop_table.h>
#include <takatori/statement/drop_index.h>
#include <takatori/statement/execute.h>
#include <takatori/statement/write.h>
#include <takatori/plan/process.h>
#include <takatori/relation/write.h>
#include <takatori/relation/scan.h>
#include <takatori/type/primitive.h>
#include <takatori/util/downcast.h>
#include <yugawara/binding/extract.h>
#include <yugawara/binding/factory.h>
#include <yugawara/schema/provider.h>
#include <yugawara/schema/configurable_provider.h>
#include <yugawara/storage/configurable_provider.h>
#include <jogasaki/distributed_query/remote_catalog_encoder.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/remote_write_target.h>
#include <jogasaki/plan/compiler.h>
#include <jogasaki/api/api_test_base.h>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/api/impl/result_store_channel.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/record.h>
#include <jogasaki/api/result_set.h>
#include <jogasaki/api/result_set_iterator.h>
#include <jogasaki/api/transaction_handle_internal.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/data/result_store.h>
#include <jogasaki/distributed_query/remote_execution_block_decoder.h>
#include <jogasaki/test_utils/int8_remote_result.h>
#include <jogasaki/executor/common/foreign_catalog_statement.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/scheduler/job_context.h>
#include <jogasaki/scheduler/statement_scheduler.h>
#include <jogasaki/scheduler/serial_task_scheduler.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/runner.h>

namespace jogasaki::testing {
namespace {
namespace wire = tateyama::grpc::proto;
class catalog_worker : public wire::DistributedQueryService::Service {
public:
    std::string schema{};
    grpc::Status GetRemoteCatalog(grpc::ServerContext*, wire::RemoteCatalogRequest const*,
            grpc::ServerWriter<wire::RemoteCatalogResponse>* writer) override {
        auto storage = std::make_shared<yugawara::storage::configurable_provider>();
        auto table = storage->add_table({"T", {{"C0", takatori::type::int8{},
            yugawara::variable::criteria{yugawara::variable::nullity{false}}}}});
        table->definition_id(1234);
        auto index = std::make_shared<yugawara::storage::index>(table, "T",
            std::vector<yugawara::storage::index::key>{{table->columns()[0]}},
            std::vector<std::reference_wrapper<yugawara::storage::column const>>{},
            yugawara::storage::index_feature_set{yugawara::storage::index_feature::primary,
                yugawara::storage::index_feature::unique, yugawara::storage::index_feature::scan,
                yugawara::storage::index_feature::find});
        index->definition_id(1257);
        storage->add_index(index);
        auto schemas = std::make_shared<yugawara::schema::configurable_provider>();
        schemas->add(yugawara::schema::declaration{std::nullopt, schema, storage});
        yugawara::schema::catalog catalog{"source", std::nullopt, schemas};
        wire::RemoteCatalogResponse response{};
        response.set_sequence_number(0);
        std::string diagnostic{};
        if (distributed_query::remote_catalog_encoder{}.encode(catalog, *response.mutable_catalog_fragment(), diagnostic)
                != error_code::none) {
            return {grpc::StatusCode::INTERNAL, diagnostic};
        }
        return writer->Write(response) ? grpc::Status::OK
            : grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
    }
    std::int64_t value{};
    std::atomic_int calls{};
    std::promise<void> execution_started{};
    std::shared_future<void> resume_execution{};

    grpc::Status ExecuteRemoteProcess(grpc::ServerContext*, wire::RemoteProcessRequest const* request, grpc::ServerWriter<wire::RemoteProcessResult>* writer) override {
        ++calls;
        if (resume_execution.valid()) {
            execution_started.set_value();
            if (resume_execution.wait_for(std::chrono::seconds{10}) != std::future_status::ready) {
                return {grpc::StatusCode::DEADLINE_EXCEEDED, "test did not resume execution"};
            }
        }
        test_utils::int8_remote_result result{};
        auto block = distributed_query::decode_remote_execution_block(request->execution_block().SerializeAsString());
        if (!block.block) return {grpc::StatusCode::INVALID_ARGUMENT, block.error};
        if (block.block->operators.front().source->definition_id != std::optional<std::uint64_t>{1257}) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "unexpected storage definition identity"};
        }
        result.columns = block.block->result_schema; result.rows = {{value}};
        wire::RemoteProcessResult response{};
        std::string error{};
        auto encoded = test_utils::deserialize_int8_remote_result(test_utils::serialize_int8_remote_result(result), error);
        if (!encoded) return {grpc::StatusCode::INTERNAL, error};
        for (auto const& row : encoded->encoded_rows) response.add_record_list(row);
        return writer->Write(response) ? grpc::Status::OK : grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
    }
};
}
class remote_catalog_sql_test : public ::testing::Test, public api_test_base {
public:
    bool to_explain() override { return false; }
    void SetUp() override {
        a_.schema = "schema_a"; b_.schema = "schema_b";
        int first{}, second{};
        grpc::ServerBuilder a{}; a.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &first); a.RegisterService(&a_); server_a_ = a.BuildAndStart();
        grpc::ServerBuilder b{}; b.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &second); b.RegisterService(&b_); server_b_ = b.BuildAndStart();
        ASSERT_TRUE(server_a_); ASSERT_TRUE(server_b_); a_.value = 101; b_.value = 202;
        auto cfg = std::make_shared<configuration>(); cfg->thread_pool_size(4); cfg->distributed_query_coordinator_enabled(true);
        cfg->distributed_query_remote_servers({
            {"worker_a", "dns:///127.0.0.1:" + std::to_string(first), false, distributed_query::root_certificate_source::none, {}},
            {"worker_b", "dns:///127.0.0.1:" + std::to_string(second), false, distributed_query::root_certificate_source::none, {}}});
        db_setup(cfg);
        execute_statement("CREATE FOREIGN CATALOG worker_a SERVER worker_a");
        execute_statement("CREATE FOREIGN CATALOG worker_b SERVER worker_b");
    }
    void TearDown() override {
        if (db_) db_teardown();
        if (server_a_) server_a_->Shutdown(); if (server_b_) server_b_->Shutdown();
    }
    std::int64_t query(std::string_view text) {
        auto tx = utils::create_transaction(*db_, true, false);
        std::vector<mock::basic_record> records{}; execute_query(text, *tx, records);
        EXPECT_EQ(status::ok, tx->commit());
        EXPECT_EQ(1, records.size());
        return records.empty() ? -1 : records[0].get_value<std::int64_t>(0);
    }
    void expect_catalog_dropped(api::executable_statement& statement) {
        auto tx = utils::create_transaction(*db_, true, false);
        std::unique_ptr<api::result_set> results{};
        std::shared_ptr<error::error_info> error{};
        std::shared_ptr<request_statistics> statistics{};
        EXPECT_EQ(status::err_not_found, executor::execute(*db_impl(), api::get_transaction_context(*tx),
            statement, results, error, statistics, request_info{}));
        ASSERT_TRUE(error);
        EXPECT_EQ(error_code::target_not_found_exception, error->code());
        EXPECT_EQ(status::err_not_found, error->status());
        EXPECT_EQ("Foreign catalog \"worker_a\" has been dropped.", error->message());
        EXPECT_EQ(status::err_inactive_transaction, tx->commit());
        // Completion callbacks can return before their jobs are unregistered.
        db_impl()->task_scheduler()->wait_for_progress(scheduler::job_context::undefined_id);
        std::ostringstream diagnostic{};
        db_impl()->task_scheduler()->print_diagnostic(diagnostic);
        EXPECT_NE(std::string::npos, diagnostic.str().find("job_count: 0"));
    }
protected:
    catalog_worker a_{}, b_{};
    std::unique_ptr<grpc::Server> server_a_{}, server_b_{};
};
TEST_F(remote_catalog_sql_test, request_factory_connects_catalog_ddl_to_database_registry) {
    auto request = api::impl::create_request_context(*db_impl(), {}, {}, {}, {}, false, {});
    auto job_id = request->job()->id();
    EXPECT_EQ(db_impl()->remote_catalogs_manager(), request->remote_catalogs_manager());
    executor::common::drop_foreign_catalog drop{{"worker_a", false}};
    request->stmt_scheduler()->schedule(drop, *request);
    EXPECT_EQ(status::ok, request->status_code());
    EXPECT_FALSE(db_impl()->remote_catalogs_manager()->find_catalog("worker_a"));
    db_impl()->task_scheduler()->unregister_job(job_id);
}

TEST_F(remote_catalog_sql_test, remote_plan_rejects_disabled_coordinator_without_rpc_and_finishes_job) {
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM worker_a.schema_a.T", statement));
    auto tx = utils::create_transaction(*db_, true, false);
    std::unique_ptr<api::result_set> results{};
    std::shared_ptr<error::error_info> error{};
    std::shared_ptr<request_statistics> statistics{};
    auto config = db_impl()->configuration();
    config->distributed_query_coordinator_enabled(false);
    auto result = executor::execute(*db_impl(), api::get_transaction_context(*tx),
        *statement, results, error, statistics, request_info{});
    config->distributed_query_coordinator_enabled(true);
    EXPECT_EQ(status::err_illegal_operation, result);
    ASSERT_TRUE(error);
    EXPECT_EQ(error_code::restricted_operation_exception, error->code());
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(0, b_.calls);
    db_impl()->task_scheduler()->wait_for_progress(scheduler::job_context::undefined_id);
    std::ostringstream diagnostic{};
    db_impl()->task_scheduler()->print_diagnostic(diagnostic);
    EXPECT_NE(std::string::npos, diagnostic.str().find("job_count: 0"));
    EXPECT_EQ(101, query("SELECT C0 FROM worker_a.schema_a.T"));
}

TEST_F(remote_catalog_sql_test, executable_rejects_execution_after_catalog_drop) {
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM worker_a.schema_a.T", statement));
    auto manager = db_impl()->remote_catalogs_manager();
    ASSERT_TRUE(manager);
    execute_statement("DROP FOREIGN CATALOG worker_a");
    EXPECT_FALSE(manager->find_catalog("worker_a"));
    expect_catalog_dropped(*statement);
    EXPECT_EQ(0, a_.calls);
    std::unique_ptr<api::executable_statement> later{};
    EXPECT_NE(status::ok, db_->create_executable("SELECT C0 FROM worker_a.schema_a.T", later));
}

TEST_F(remote_catalog_sql_test, prepared_statement_keeps_snapshot_but_rejects_execution_after_drop) {
    auto manager = db_impl()->remote_catalogs_manager();
    ASSERT_TRUE(manager);
    std::weak_ptr<distributed_query::remote_catalog_snapshot const> original = manager->snapshot();
    api::statement_handle prepared{};
    ASSERT_EQ(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T", prepared));
    execute_statement("DROP FOREIGN CATALOG worker_a");
    EXPECT_FALSE(manager->find_catalog("worker_a"));
    ASSERT_FALSE(original.expired());
    EXPECT_EQ(0, a_.calls);

    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, statement));
    ASSERT_TRUE(statement);
    EXPECT_EQ(0U, api::impl::get_impl(*statement).body()->mirrors()->mutable_storage_operation().storages().size());
    EXPECT_EQ(0, a_.calls);
    auto captured = api::impl::get_impl(*statement).body()->mirrors()->remote_catalogs();
    EXPECT_EQ(original.lock(), captured);
    ASSERT_TRUE(captured);
    std::shared_ptr<yugawara::schema::declaration const> schema{};
    for (auto const& catalog : captured->catalogs()) {
        if (auto found = catalog->schema_provider().find("schema_a")) {
            schema = std::move(found);
            break;
        }
    }
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("T");
    ASSERT_TRUE(table);
    auto* placement = captured->remote_server(*table);
    ASSERT_NE(nullptr, placement);
    EXPECT_EQ("worker_a", *placement);
    ASSERT_TRUE(captured->remote_definition(*table));
    EXPECT_TRUE(captured->remote_definition(*table)->remote_definition_id.has_value());
    EXPECT_NE(manager->snapshot(), api::impl::get_impl(*statement).body()->mirrors()->remote_catalogs());
    ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
    ASSERT_FALSE(original.expired());

    expect_catalog_dropped(*statement);
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(0, b_.calls);

    api::statement_handle later{};
    EXPECT_NE(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T", later));
}

TEST_F(remote_catalog_sql_test, catalog_recreation_does_not_revalidate_old_prepared_statement) {
    api::statement_handle prepared{};
    ASSERT_EQ(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T", prepared));
    auto manager = db_impl()->remote_catalogs_manager();
    auto original = manager->find_catalog("worker_a");
    ASSERT_EQ(error_code::none, manager->drop("worker_a"));
    ASSERT_EQ(error_code::none, manager->create({"worker_a", "worker_a"}, db_impl()->remote_server_channels()));
    EXPECT_NE(original, manager->find_catalog("worker_a"));
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, statement));
    expect_catalog_dropped(*statement);
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(101, query("SELECT C0 FROM worker_a.schema_a.T"));
    ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
}

TEST_F(remote_catalog_sql_test, unrelated_catalog_drop_does_not_invalidate_remote_or_local_statement) {
    execute_statement("CREATE TABLE LOCAL_T (C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO LOCAL_T VALUES (303)");
    std::unique_ptr<api::executable_statement> remote{};
    std::unique_ptr<api::executable_statement> local{};
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM worker_a.schema_a.T", remote));
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM LOCAL_T", local));
    ASSERT_EQ(error_code::none, db_impl()->remote_catalogs_manager()->drop("worker_b"));
    for (auto* statement : {remote.get(), local.get()}) {
        auto tx = utils::create_transaction(*db_, true, false);
        std::unique_ptr<api::result_set> results{};
        std::shared_ptr<error::error_info> error{};
        std::shared_ptr<request_statistics> statistics{};
        ASSERT_EQ(status::ok, executor::execute(*db_impl(), api::get_transaction_context(*tx),
            *statement, results, error, statistics, request_info{}));
        ASSERT_TRUE(results);
        auto iterator = results->iterator();
        ASSERT_TRUE(iterator->has_next());
        EXPECT_EQ(statement == remote.get() ? 101 : 303, iterator->next()->get_int8(0));
        EXPECT_FALSE(iterator->has_next());
        results->close();
        ASSERT_EQ(status::ok, tx->commit());
    }
    EXPECT_EQ(1, a_.calls);
    EXPECT_EQ(0, b_.calls);
}

TEST_F(remote_catalog_sql_test, drop_between_execution_admission_and_rpc_does_not_cancel_execution) {
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM worker_a.schema_a.T", statement));
    auto tx = utils::create_transaction(*db_, true, false);
    auto store = std::make_unique<data::result_store>();
    auto channel = std::make_shared<api::impl::result_store_channel>(
        takatori::util::maybe_shared_ptr{store.get()});
    scheduler::serial_task_scheduler scheduler{};
    auto context = api::impl::create_request_context(*db_impl(), api::get_transaction_context(*tx),
        channel, std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
        request_info{}, true, nullptr, &scheduler);
    std::size_t completions{};
    ASSERT_TRUE(executor::execute_async_on_context(*db_impl(), context,
        takatori::util::maybe_shared_ptr{statement.get()},
        [&](status result, std::shared_ptr<error::error_info>, std::shared_ptr<request_statistics>) {
            EXPECT_EQ(status::ok, result);
            ++completions;
        }, false));
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(0U, completions);
    ASSERT_EQ(error_code::none, db_impl()->remote_catalogs_manager()->drop("worker_a"));
    scheduler.wait_for_progress(context->job()->id());
    EXPECT_EQ(1, a_.calls);
    EXPECT_EQ(1U, completions);
    ASSERT_EQ(status::ok, tx->commit());
}

TEST_F(remote_catalog_sql_test, accepted_execution_survives_drop_but_reexecution_is_rejected) {
    api::statement_handle prepared{};
    ASSERT_EQ(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T", prepared));
    std::unique_ptr<api::executable_statement> statement{};
    ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, statement));
    std::promise<void> resume{};
    a_.resume_execution = resume.get_future().share();
    auto started = a_.execution_started.get_future();
    auto tx = utils::create_transaction(*db_, true, false);
    std::unique_ptr<api::result_set> results{};
    std::shared_ptr<error::error_info> error{};
    std::shared_ptr<request_statistics> statistics{};
    auto completion = std::async(std::launch::async, [&] {
        return executor::execute(*db_impl(), api::get_transaction_context(*tx),
            *statement, results, error, statistics, request_info{});
    });
    ASSERT_EQ(std::future_status::ready, started.wait_for(std::chrono::seconds{10}));
    auto manager = db_impl()->remote_catalogs_manager();
    ASSERT_EQ(error_code::none, manager->drop("worker_a"));
    EXPECT_FALSE(manager->find_catalog("worker_a"));
    resume.set_value();
    ASSERT_EQ(status::ok, completion.get());
    ASSERT_TRUE(results);
    auto iterator = results->iterator();
    ASSERT_TRUE(iterator->has_next());
    EXPECT_EQ(101, iterator->next()->get_int8(0));
    EXPECT_FALSE(iterator->has_next());
    results->close();
    ASSERT_EQ(status::ok, tx->commit());
    EXPECT_EQ(1, a_.calls);

    std::unique_ptr<api::executable_statement> repeated{};
    ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, repeated));
    expect_catalog_dropped(*repeated);
    EXPECT_EQ(1, a_.calls);
    ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
}

TEST_F(remote_catalog_sql_test, occ_remote_failure_completes_graph) {
    auto tx = utils::create_transaction(*db_);
    status result{};
    builder().text("SELECT C0 FROM worker_a.schema_a.T").tx(*tx).expect_error(true).st(result).run();
    // Non-RTX execution uses the existing restricted-operation error classification.
    EXPECT_EQ(status::err_illegal_operation, result);
    EXPECT_EQ(0, a_.calls);
}
TEST_F(remote_catalog_sql_test, host_variables_prepare_without_rpc) {
    api::statement_handle statement{};
    std::unordered_map<std::string, api::field_type_kind> variables{{"key", api::field_type_kind::int8}};
    EXPECT_EQ(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T WHERE C0 = :key", variables, statement));
    ASSERT_EQ(status::ok, db_->destroy_statement(statement));
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
}
TEST_F(remote_catalog_sql_test, remote_write_is_rejected_before_rpc) {
    api::statement_handle statement{};
    EXPECT_NE(status::ok, db_->prepare("INSERT INTO worker_a.schema_a.T(C0) VALUES(999)", statement));
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(0, b_.calls);
}
TEST_F(remote_catalog_sql_test, remote_truncate_and_privilege_statements_do_not_reach_same_named_local_table) {
    // these statements look up their target by simple name at execution, so the compiler must reject them first
    execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES(303)");
    for (auto const* sql : {
             "TRUNCATE TABLE worker_a.schema_a.T",
             "GRANT SELECT ON TABLE worker_a.schema_a.T TO PUBLIC",
             "REVOKE SELECT ON TABLE worker_a.schema_a.T FROM PUBLIC",
         }) {
        SCOPED_TRACE(sql);
        api::statement_handle statement{};
        EXPECT_NE(status::ok, db_->prepare(sql, statement));
    }
    EXPECT_EQ(303, query("SELECT C0 FROM T"));
    EXPECT_EQ(0, a_.calls);
    EXPECT_EQ(0, b_.calls);
}
TEST_F(remote_catalog_sql_test, qualified_same_table_names_select_distinct_workers) {
    EXPECT_EQ(101, query("SELECT C0 FROM worker_a.schema_a.T"));
    EXPECT_EQ(202, query("SELECT C0 FROM worker_b.schema_b.T"));
    EXPECT_EQ(1, a_.calls); EXPECT_EQ(1, b_.calls);
}
TEST_F(remote_catalog_sql_test, local_collision_wins_and_qualified_remote_remains_available) {
    execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY)"); execute_statement("INSERT INTO T VALUES(303)");
    std::unique_ptr<api::executable_statement> remote{};
    ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM worker_b.schema_b.T", remote));
    EXPECT_EQ(0U, api::impl::get_impl(*remote).body()->mirrors()->mutable_storage_operation().storages().size());
    EXPECT_EQ(303, query("SELECT C0 FROM T")); EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
    EXPECT_EQ(202, query("SELECT C0 FROM worker_b.schema_b.T")); EXPECT_EQ(1, b_.calls);
}
TEST_F(remote_catalog_sql_test, missing_table_and_multi_remote_plan_do_not_start_rpc) {
    api::statement_handle statement{};
    EXPECT_NE(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.MISSING", statement));
    EXPECT_EQ(status::err_unsupported, db_->prepare("SELECT a.C0 FROM worker_a.schema_a.T a JOIN worker_b.schema_b.T b ON a.C0=b.C0", statement));
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
}

TEST_F(remote_catalog_sql_test, request_factory_keeps_original_snapshot_after_drop_and_new_request_sees_drop) {
    auto manager = db_impl()->remote_catalogs_manager();
    auto before = api::impl::create_request_context(*db_impl(), {}, {}, {}, {}, false);
    auto original = before->remote_catalogs();
    ASSERT_TRUE(original);
    ASSERT_EQ(2, original->catalogs().size());
    EXPECT_EQ(manager, before->remote_catalogs_manager());
    EXPECT_EQ(std::addressof(db_impl()->remote_server_channels()), before->remote_server_channels());
    ASSERT_EQ(error_code::none, manager->drop("worker_a"));
    auto after = api::impl::create_request_context(*db_impl(), {}, {}, {}, {}, false);
    EXPECT_EQ(original, before->remote_catalogs());
    EXPECT_NE(original, after->remote_catalogs());
    ASSERT_TRUE(after->remote_catalogs());
    ASSERT_EQ(1, after->remote_catalogs()->catalogs().size());
    EXPECT_EQ("worker_b", after->remote_catalogs()->catalogs().front()->name());
    EXPECT_EQ(2, before->remote_catalogs()->catalogs().size());
    db_impl()->task_scheduler()->unregister_job(before->job()->id());
    db_impl()->task_scheduler()->unregister_job(after->job()->id());
}

TEST_F(remote_catalog_sql_test, resolved_remote_writes_fail_before_runtime_metadata) {
    namespace st = takatori::statement;
    auto snapshot = db_impl()->remote_catalogs();
    ASSERT_TRUE(snapshot);
    auto schema = snapshot->catalogs().front()->schema_provider().find("schema_a");
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("T");
    auto index = schema->storage_provider().find_index("T");
    ASSERT_TRUE(table); ASSERT_TRUE(index);
    ASSERT_TRUE(snapshot->remote_definition(*table));
    ASSERT_TRUE(snapshot->remote_definition(*index));
    yugawara::binding::factory bindings{};
    for (auto kind : {takatori::relation::write_kind::insert, takatori::relation::write_kind::insert_skip,
                      takatori::relation::write_kind::insert_overwrite, takatori::relation::write_kind::update,
                      takatori::relation::write_kind::delete_}) {
        auto statement = std::make_shared<st::write>(kind, bindings(*index),
            std::vector<st::write::column>{}, std::vector<st::write::tuple>{});
        plan::compiler_context context{};
        context.remote_catalogs(snapshot);
        auto [result, mirror] = plan::impl::preprocess_mirror(statement, {}, {}, context);
        EXPECT_EQ(status::err_illegal_operation, result);
        EXPECT_FALSE(mirror);
        ASSERT_TRUE(context.error_info());
        EXPECT_EQ(error_code::restricted_operation_exception, context.error_info()->code());
        EXPECT_EQ(status::err_illegal_operation, context.error_info()->status());
        EXPECT_EQ("[distributed-query] cannot modify a remote table", context.error_info()->message());
    }
    auto statement = std::make_shared<st::execute>();
    auto local = std::make_shared<yugawara::storage::configurable_provider>();
    auto local_table = local->add_table({"T", {{"C0", takatori::type::int8{}}}});
    auto local_index = local->add_index({std::uint64_t{1257}, local_table, "T"});
    auto& first = statement->execution_plan().insert(takatori::plan::process{});
    first.operators().insert(takatori::relation::write{takatori::relation::write_kind::update,
        bindings(*local_index), std::vector<takatori::relation::write::key>{}, std::vector<takatori::relation::write::column>{}});
    auto& second = statement->execution_plan().insert(takatori::plan::process{});
    second.operators().insert(takatori::relation::write{takatori::relation::write_kind::delete_,
        bindings(*index), std::vector<takatori::relation::write::key>{}, std::vector<takatori::relation::write::column>{}});
    plan::compiler_context context{};
    context.remote_catalogs(snapshot);
    auto [result, mirror] = plan::impl::preprocess_mirror(statement, {}, {}, context);
    EXPECT_EQ(status::err_illegal_operation, result);
    EXPECT_FALSE(mirror);
    ASSERT_TRUE(context.error_info());
    EXPECT_EQ(error_code::restricted_operation_exception, context.error_info()->code());
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
    EXPECT_EQ(table, schema->storage_provider().find_table("T"));
    EXPECT_EQ(index, schema->storage_provider().find_index("T"));
    EXPECT_EQ(snapshot, db_impl()->remote_catalogs());
}

TEST_F(remote_catalog_sql_test, resolved_foreign_table_and_index_ddl_fail_before_runtime_metadata) {
    namespace st = takatori::statement;
    auto snapshot = db_impl()->remote_catalogs();
    auto schema = snapshot->catalogs().front()->schema_provider().find("schema_a");
    ASSERT_TRUE(schema);
    auto table = schema->storage_provider().find_table("T");
    auto index = schema->storage_provider().find_index("T");
    ASSERT_TRUE(table); ASSERT_TRUE(index);
    auto prototype = std::make_shared<yugawara::storage::table>("NEW_T",
        std::initializer_list<yugawara::storage::column>{{"C0", takatori::type::int8{}}});
    auto primary = std::make_shared<yugawara::storage::index>(std::nullopt, prototype, "NEW_T");
    auto secondary = std::make_shared<yugawara::storage::index>(std::nullopt, table, "NEW_I");
    yugawara::binding::factory bindings{};
    std::vector<std::shared_ptr<st::statement>> statements{};
    statements.push_back(std::make_shared<st::create_table>(bindings(schema), bindings(prototype), bindings(*primary)));
    statements.push_back(std::make_shared<st::create_index>(bindings(schema), bindings(*secondary)));
    statements.push_back(std::make_shared<st::drop_table>(bindings(schema), bindings(table)));
    statements.push_back(std::make_shared<st::drop_index>(bindings(schema), bindings(*index)));
    // A local-looking schema descriptor must not hide the remote table of an index.
    auto local_provider = std::make_shared<yugawara::storage::configurable_provider>();
    auto local_schema = std::make_shared<yugawara::schema::declaration>(std::nullopt, "schema_a", local_provider);
    statements.push_back(std::make_shared<st::create_index>(bindings(local_schema), bindings(*secondary)));
    // Copied schema views still own the remote storage provider.
    auto alias = std::make_shared<yugawara::schema::declaration>(std::nullopt, "alias", schema->shared_storage_provider());
    statements.push_back(std::make_shared<st::create_table>(bindings(alias), bindings(prototype), bindings(*primary)));
    for (auto const& statement : statements) {
        SCOPED_TRACE(::testing::Message{} << statement->kind());
        plan::compiler_context context{};
        context.remote_catalogs(snapshot);
        auto [result, mirror] = plan::impl::preprocess_mirror(statement, {}, {}, context);
        EXPECT_EQ(status::err_illegal_operation, result);
        EXPECT_FALSE(mirror);
        ASSERT_TRUE(context.error_info());
        EXPECT_EQ(error_code::restricted_operation_exception, context.error_info()->code());
        EXPECT_EQ("[distributed-query] cannot change a definition in a foreign catalog", context.error_info()->message());
    }
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
    EXPECT_EQ(table, schema->storage_provider().find_table("T"));
    EXPECT_EQ(index, schema->storage_provider().find_index("T"));
    EXPECT_FALSE(schema->storage_provider().find_table("NEW_T"));
    EXPECT_FALSE(schema->storage_provider().find_index("NEW_I"));
    EXPECT_EQ(snapshot, db_impl()->remote_catalogs());
}

TEST_F(remote_catalog_sql_test, remote_target_guard_uses_compiler_retained_declaration_identity) {
    api::statement_handle handle{};
    ASSERT_EQ(status::ok, db_->prepare("SELECT C0 FROM worker_a.schema_a.T", handle));
    auto prepared = db_impl()->find_statement(handle)->body();
    auto snapshot = prepared->mirrors()->remote_catalogs();
    ASSERT_TRUE(snapshot);
    auto const& plan = takatori::util::unsafe_downcast<takatori::statement::execute>(*prepared->statement()).execution_plan();
    takatori::util::maybe_shared_ptr<yugawara::storage::index const> source{};
    for (auto const& step : plan) {
        if (step.kind() != takatori::plan::step_kind::process) continue;
        for (auto const& relation : takatori::util::unsafe_downcast<takatori::plan::process>(step).operators()) {
            if (relation.kind() == takatori::relation::expression_kind::scan) {
                source = yugawara::binding::extract_shared<yugawara::storage::index>(
                    takatori::util::unsafe_downcast<takatori::relation::scan>(relation).source());
            }
        }
    }
    ASSERT_TRUE(source);
    ASSERT_TRUE(snapshot->remote_definition(*source));
    ASSERT_TRUE(snapshot->remote_definition(source->table()));
    yugawara::binding::factory bindings{};
    takatori::statement::write write{takatori::relation::write_kind::insert, bindings(*source),
        std::vector<takatori::statement::write::column>{}, std::vector<takatori::statement::write::tuple>{}};
    auto error = distributed_query::validate_remote_write_target(write, snapshot.get());
    ASSERT_TRUE(error);
    EXPECT_EQ(error_code::restricted_operation_exception, error->code());
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
    ASSERT_EQ(status::ok, db_->destroy_statement(handle));
}

TEST_F(remote_catalog_sql_test, compiler_errors_are_not_reclassified_as_remote_target_errors) {
    struct sample { std::string_view sql; error_code code; };
    for (auto const& test : {
        sample{"INSERT INTO schema_a.T(C0) VALUES(999)", error_code::symbol_analyze_exception},
        sample{"UPDATE schema_a.T SET C0=999 WHERE C0=101", error_code::symbol_analyze_exception},
        sample{"DELETE FROM schema_a.T WHERE C0=101", error_code::symbol_analyze_exception},
        sample{"DROP TABLE schema_a.T", error_code::symbol_analyze_exception},
        sample{"DROP INDEX schema_a.T", error_code::symbol_analyze_exception},
        sample{"CREATE TABLE schema_a.NEW_T(C0 BIGINT PRIMARY KEY)", error_code::unsupported_compiler_feature_exception},
    }) {
        SCOPED_TRACE(test.sql);
        api::statement_handle handle{};
        std::shared_ptr<error::error_info> error{};
        EXPECT_NE(status::ok, db_impl()->prepare(test.sql, handle, error));
        ASSERT_TRUE(error);
        EXPECT_EQ(test.code, error->code()) << error->message();
        EXPECT_NE(error_code::restricted_operation_exception, error->code());
    }
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
}

TEST_F(remote_catalog_sql_test, local_writes_and_ddl_keep_existing_behavior_with_remote_catalogs) {
    // Qualified local DDL is rejected by the existing compiler before the remote guard.
    api::statement_handle handle{};
    std::shared_ptr<error::error_info> error{};
    ASSERT_NE(status::ok, db_impl()->prepare("CREATE TABLE \"public\".Q(C0 BIGINT PRIMARY KEY)", handle, error));
    ASSERT_TRUE(error);
    EXPECT_EQ(error_code::unsupported_compiler_feature_exception, error->code());
    execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY, C1 BIGINT)");
    // A same-named local schema has a different provider and must not be treated as foreign.
    auto schema = std::make_shared<yugawara::schema::declaration>(std::nullopt, "schema_a", db_impl()->tables());
    auto table = db_impl()->tables()->find_table("T");
    auto index = db_impl()->tables()->find_index("T");
    ASSERT_TRUE(table); ASSERT_TRUE(index);
    yugawara::binding::factory bindings{};
    takatori::statement::create_table ddl{bindings(schema), bindings(table), bindings(*index)};
    EXPECT_FALSE(distributed_query::validate_remote_write_target(ddl, db_impl()->remote_catalogs().get()));
    execute_statement("CREATE INDEX I ON T(C1)");
    execute_statement("INSERT INTO T VALUES(1, 10)");
    execute_statement("UPDATE T SET C1=20 WHERE C0=1");
    EXPECT_EQ(20, query("SELECT C1 FROM T WHERE C0=1"));
    execute_statement("DROP INDEX I");
    execute_statement("DELETE FROM T WHERE C0=1");
    EXPECT_EQ(0, query("SELECT COUNT(*) FROM T"));
    execute_statement("DROP TABLE T");
    EXPECT_FALSE(db_impl()->tables()->find_table("T"));
    EXPECT_EQ(0, a_.calls); EXPECT_EQ(0, b_.calls);
}

}
