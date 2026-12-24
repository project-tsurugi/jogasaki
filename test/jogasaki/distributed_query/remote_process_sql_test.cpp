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
#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <future>
#include <functional>
#include <iterator>
#include <mutex>
#include <optional>
#include <sstream>
#include <string_view>
#include <unordered_map>
#include <poll.h>
#include <spawn.h>
#include <thread>
#include <unistd.h>
#include <grpcpp/grpcpp.h>
#include <takatori/type/primitive.h>
#include <takatori/value/decimal.h>
#include <jogasaki/accessor/text.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <sys/wait.h>

#include <takatori/util/maybe_shared_ptr.h>
#include <tateyama/api/server/mock/request_response.h>
#include <tateyama/proto/distributed_query/remote_catalog.grpc.pb.h>

#include <jogasaki/api/api_test_base.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/distributed_query/local_catalog_handler.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/remote_type_codec.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/api/impl/prepared_statement.h>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/api/impl/result_store_channel.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/api/transaction_handle_internal.h>
#include <jogasaki/data/result_store.h>
#include <jogasaki/data/small_record_store.h>
#include <jogasaki/distributed_query/remote_execution_block_proto.h>
#include <jogasaki/distributed_query/remote_execution_block_decoder.h>
#include <jogasaki/distributed_query/remote_process_handler.h>
#include <jogasaki/distributed_query/remote_record_codec.h>
#include <jogasaki/distributed_query/remote_record_stream.h>
#include <jogasaki/distributed_query/remote_server_configuration.h>
#include <jogasaki/distributed_query/remote_sql_error.h>
#include <jogasaki/test_utils/remote_process_run.h>
#include <jogasaki/distributed_query/remote_rpc_error.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/exchange/forward/flow.h>
#include <jogasaki/executor/exchange/forward/sink.h>
#include <jogasaki/executor/exchange/forward/input_partition.h>
#include <jogasaki/model/flow_repository.h>
#include <jogasaki/executor/common/execute.h>
#include <jogasaki/executor/process/step.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/statement_work_level.h>
#include <takatori/relation/scan.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/request_context.h>
#include <jogasaki/request_statistics.h>
#include <jogasaki/scheduler/serial_task_scheduler.h>
#include <jogasaki/scheduler/conditional_task.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/scheduler/job_context.h>
#include <jogasaki/termination_state.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/transaction_state_kind.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/runner.h>

extern char** environ;
namespace jogasaki::testing {
namespace {
namespace wire = tateyama::grpc::proto;

void append_varint(std::string& output, std::uint64_t value) {
    while (value >= 0x80U) {
        output.push_back(static_cast<char>((value & 0x7fU) | 0x80U));
        value >>= 7U;
    }
    output.push_back(static_cast<char>(value));
}

void append_varint_field(std::string& output, std::uint32_t field_number, std::uint64_t value) {
    append_varint(output, (static_cast<std::uint64_t>(field_number) << 3U));
    append_varint(output, value);
}

void append_bytes_field(std::string& output, std::uint32_t field_number, std::string_view value) {
    append_varint(output, (static_cast<std::uint64_t>(field_number) << 3U) | 2U);
    append_varint(output, value.size());
    output.append(value);
}

grpc::Status sql_failure(proto::sql::response::Error const& error) {
    google::protobuf::Any detail{};
    detail.set_type_url("type.googleapis.com/jogasaki.proto.sql.response.Error");
    detail.set_value(error.SerializeAsString());
    std::string bytes{};
    append_varint_field(bytes, 1, 2);
    append_bytes_field(bytes, 2, error.detail());
    append_bytes_field(bytes, 3, detail.SerializeAsString());
    return {grpc::StatusCode::UNKNOWN, error.detail(), bytes};
}
bool write_message(grpc::ServerWriter<wire::RemoteProcessResult>* writer, std::uint64_t sequence, std::string const& payload) {
    wire::RemoteProcessResult response{};
    response.set_sequence_number(sequence);
    std::string error{};
    auto result = test_utils::deserialize_remote_execution_result(payload, error);
    if (!result) return false;
    for (auto const& record : result->encoded_rows) response.add_record_list(record);
    return writer->Write(response);
}
// Hold the RPC reply until its task has registered a wait. With no result messages,
// the first true check proves that Finish() and the done publication have completed.
class completion_race_scheduler : public scheduler::serial_task_scheduler {
public:
    std::function<void()> on_wait{};
    std::function<void()> on_ready{};
    bool injected{};
    void do_schedule_conditional_task(scheduler::conditional_task&& task) override {
        if (!injected) {
            on_wait();
            // Before cancellation or an existing error, check only observes readiness.
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            bool ready = task.check();
            while (!ready && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                ready = task.check();
            }
            EXPECT_TRUE(ready) << "RPC did not finish before the test wait limit";
            injected = true;
            on_ready();
            EXPECT_TRUE(task.check()); // Observe cancellation before the task resumes.
        }
        scheduler::serial_task_scheduler::do_schedule_conditional_task(std::move(task));
    }
};
// Observe a failed remote resume before its queued DAG event can run the downstream reader.
class batch_observation_scheduler final : public completion_race_scheduler {
public:
    std::function<void(request_context&)> after_failure{};
    bool probed{};
    void do_schedule_task(scheduler::flat_task&& task, scheduler::schedule_option opt) override {
        if (injected && !probed && task.req_context()->status_code() != status::ok) {
            probed = true;
            after_failure(*task.req_context());
        }
        scheduler::serial_task_scheduler::do_schedule_task(std::move(task), opt);
    }
};
class rpc_service final : public wire::DistributedQueryService::Service {
public:
    std::function<tateyama::grpc::distributed_query::remote_catalog_result()> catalog_handler{};
    grpc::Status GetRemoteCatalog(grpc::ServerContext*, wire::RemoteCatalogRequest const*,
        grpc::ServerWriter<wire::RemoteCatalogResponse>* writer) override {
        if (!catalog_handler) return {grpc::StatusCode::UNAVAILABLE, "catalog handler is not ready"};
        auto result = catalog_handler();
        if (!result.success) return {grpc::StatusCode::INTERNAL, result.error};
        wire::RemoteCatalogResponse response{};
        response.set_sequence_number(0);
        if (!response.mutable_catalog_fragment()->ParseFromString(result.catalog)) {
            return {grpc::StatusCode::INTERNAL, "invalid catalog"};
        }
        // Keep a distinct schema to exercise the fixture's full catalog.schema.table name.
        for (auto& schema : *response.mutable_catalog_fragment()->mutable_schema_list()) {
            schema.set_schema_name("worker_schema");
        }
        return writer->Write(response) ? grpc::Status::OK : grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
    }
    std::function<tateyama::grpc::distributed_query::remote_process_result(std::string_view)> handler{};
    std::function<tateyama::grpc::distributed_query::remote_process_result(std::string_view,
        tateyama::grpc::distributed_query::remote_process_handler::cancellation_check const&,
        tateyama::grpc::distributed_query::remote_process_handler::result_sink const&)> stream_handler{};
    // Writes responses directly to model protocol violations of a remote server.
    std::function<grpc::Status(std::string_view, grpc::ServerWriter<wire::RemoteProcessResult>*)> raw{};
    std::atomic_size_t chunks{};
    std::atomic_size_t calls{};
    std::chrono::milliseconds delay{};
    grpc::Status injected_status{};
    grpc::StatusCode failure{grpc::StatusCode::OK};
    bool typed_records{};
    std::uint64_t sequence_offset{};
    grpc::Status ExecuteRemoteProcess(grpc::ServerContext* context, wire::RemoteProcessRequest const* request,
        grpc::ServerWriter<wire::RemoteProcessResult>* writer) override {
        ++calls;
        if (!request->has_metadata() || request->metadata().protocol_version().major() != 1) return {grpc::StatusCode::INVALID_ARGUMENT, "invalid metadata"};
        auto deadline = std::chrono::steady_clock::now() + delay;
        while (std::chrono::steady_clock::now() < deadline) {
            if (context->IsCancelled()) return {grpc::StatusCode::CANCELLED, "cancelled"};
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (!injected_status.ok()) return injected_status;
        if (failure != grpc::StatusCode::OK) return {failure, "test remote failure"};
        if (raw) return raw(request->execution_block().SerializeAsString(), writer);
        if (stream_handler && !typed_records) {
            auto sequence = sequence_offset;
            auto result = stream_handler(request->execution_block().SerializeAsString(), [context] { return context->IsCancelled(); },
                [&](std::string_view payload) {
                    wire::RemoteProcessResult response{};
                    response.set_sequence_number(sequence++);
                    std::string error{};
                    auto result = test_utils::deserialize_remote_execution_result(payload, error);
                    if (!result) return false;
                    for (auto const& record : result->encoded_rows) response.add_record_list(record);
                    ++chunks;
                    return writer->Write(response);
                });
            if (!result.success) return {grpc::StatusCode::INTERNAL, result.error};
            return grpc::Status::OK;
        }
        auto result = handler(request->execution_block().SerializeAsString());
        if (!result.success) return {grpc::StatusCode::INVALID_ARGUMENT, result.error};
        if (typed_records) {
            std::string error{};
            auto records = test_utils::deserialize_remote_execution_result(result.payload, error);
            if (!records) return {grpc::StatusCode::INTERNAL, error};
            // Exercise the formal record-list RPC with a small batch limit.
            distributed_query::remote_record_stream_writer stream{[&](auto const& message) {
                wire::RemoteProcessResult response{};
                response.set_sequence_number(message.sequence_number());
                for (auto const& record : message.record_list()) response.add_record_list(record);
                return writer->Write(response) ? error_code::none : error_code::request_canceled;
            }, 6, [&] { return context->IsCancelled(); }};
            for (auto const& record : records->encoded_rows) if (auto st = stream.append(record); st != error_code::none)
                return {grpc::StatusCode::RESOURCE_EXHAUSTED, "record stream failed"};
            return stream.finish() == error_code::none ? grpc::Status::OK : grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
        }
        wire::RemoteProcessResult response{};
        response.set_sequence_number(sequence_offset);
        std::string error{};
        auto records = test_utils::deserialize_remote_execution_result(result.payload, error);
        if (!records) return {grpc::StatusCode::INTERNAL, error};
        for (auto const& record : records->encoded_rows) response.add_record_list(record);
        return writer->Write(response) ? grpc::Status::OK : grpc::Status{grpc::StatusCode::CANCELLED, "stream closed"};
    }
};
}
class remote_process_sql_test : public ::testing::Test, public api_test_base {
public:
    bool to_explain() override { return false; }
    void SetUp() override {
        grpc::ServerBuilder builder{};
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port_);
        bool external = std::string{::testing::UnitTest::GetInstance()->current_test_info()->name()}.find("two_process_") == 0;
        if (external) launch_worker();
        builder.RegisterService(&service_);
        server_ = builder.BuildAndStart();
        ASSERT_TRUE(server_);
        auto config = std::make_shared<configuration>();
        bool single_worker = std::string{::testing::UnitTest::GetInstance()->current_test_info()->name()}.find("single_worker_") == 0;
        config->thread_pool_size(single_worker ? 1 : 4);
        if (std::string{::testing::UnitTest::GetInstance()->current_test_info()->name()}.find("lightweight_") == 0) {
            // Statements up to find + offer would run as lightweight (serial) jobs.
            config->lightweight_job_level(
                static_cast<std::size_t>(plan::statement_work_level_kind::simple_multirecord_operation));
        }
        config->distributed_query_coordinator_enabled(std::getenv("JOGASAKI_DQ_TEST_WORKER_READY_FD") == nullptr);
        config->distributed_query_remote_servers({distributed_query::remote_server_configuration{"worker", "dns:///127.0.0.1:" + std::to_string(external ? worker_port_ : port_), false, distributed_query::root_certificate_source::none, {}}});
        db_setup(config);
        service_.catalog_handler = [this] { return distributed_query::local_catalog_handler{*db_}(); };
        service_.handler = [this](std::string_view payload) { return test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload); };
        execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY, C1 VARCHAR(20), C2 DECIMAL(10,2))");
        install_identity("T", 1257);
        execute_statement("INSERT INTO T VALUES (10, 'worker-value', 12.34), (20, NULL, 56.78)");
        if (std::getenv("JOGASAKI_DQ_TEST_WORKER_READY_FD")) {
            execute_statement("DELETE FROM T");
            execute_statement("INSERT INTO T VALUES (900, 'remote-process', 12.34), (1000, NULL, 56.78)");
        } else {
            refresh_catalog();
        }
    }
    void install_identity(std::string_view name, std::uint64_t identity) {
        auto original = db_impl()->tables()->find_index(name);
        ASSERT_TRUE(original);
        auto replacement = std::make_shared<yugawara::storage::index>(*original);
        replacement->definition_id(identity);
        db_impl()->tables()->add_index(std::move(replacement), true);
    }
    void refresh_catalog() {
        auto manager = db_impl()->remote_catalogs_manager();
        if (manager->find_catalog("remote")) ASSERT_EQ(error_code::none, manager->drop("remote"));
        std::string diagnostic{};
        ASSERT_EQ(error_code::none, manager->create({"remote", "worker"}, db_impl()->remote_server_channels(), diagnostic))
            << diagnostic;
    }
    void TearDown() override {
        if (server_) server_->Shutdown();
        if (db_) db_teardown();
        if (child_ > 0) {
            char stop = 'x';
            auto stop_written = write(stop_fd_, &stop, 1);
            EXPECT_EQ(1, stop_written);
            close(stop_fd_);
            int status{};
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (waitpid(child_, &status, WNOHANG) == 0 && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(std::chrono::milliseconds(10));
            if (waitpid(child_, &status, WNOHANG) == 0) { kill(child_, SIGKILL); (void) waitpid(child_, &status, 0); }
            EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        }
    }
    void query(std::string_view sql, std::vector<mock::basic_record>& rows) {
        auto tx = utils::create_transaction(*db_, true, false);
        execute_query(sql, *tx, rows);
        ASSERT_EQ(status::ok, tx->commit());
    }
    void expect_remote_termination(bool expect_success, request_info info = {}) {
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", statement));
        auto tx = utils::create_transaction(*db_, true, false);
        auto transaction = api::get_transaction_context(*tx);
        auto store = std::make_unique<data::result_store>();
        auto channel = std::make_shared<api::impl::result_store_channel>(
            takatori::util::maybe_shared_ptr{store.get()});
        auto context = api::impl::create_request_context(api::impl::get_impl(*db_), transaction,
            channel, std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
            std::move(info), true, nullptr, nullptr,
            api::impl::get_impl(*statement).body()->mirrors()->emits_ordered_relation());
        auto* raw = context.get();
        std::size_t completions{};
        ASSERT_TRUE(executor::execute_async_on_context(api::impl::get_impl(*db_), context,
            takatori::util::maybe_shared_ptr{statement.get()},
            [&](status result, std::shared_ptr<error::error_info> /*error*/,
                std::shared_ptr<request_statistics> /*statistics*/) {
                ++completions;
                EXPECT_EQ(expect_success, result == status::ok);
                EXPECT_EQ(0, raw->job()->task_count().load());
                if (auto flows = raw->flows()) {
                    for (std::size_t i = 0; i < flows->size(); ++i) EXPECT_FALSE(flows->exists(i));
                }
            }, true));
        EXPECT_EQ(1, completions);
        EXPECT_EQ(0, transaction->termination_mgr().state().task_use_count());
        if (expect_success) EXPECT_EQ(status::ok, tx->commit());
        else if (transaction->termination_mgr().state().going_to_abort()) {
            EXPECT_EQ(transaction_state_kind::aborted, transaction->state());
        } else EXPECT_EQ(status::ok, tx->abort());
    }
    void launch_worker() {
        int ready[2]{}, stop[2]{};
        ASSERT_EQ(0, pipe(ready));
        ASSERT_EQ(0, pipe(stop));
        std::vector<std::string> variables{};
        for (char** p = environ; *p; ++p) variables.emplace_back(*p);
        variables.emplace_back("JOGASAKI_DQ_TEST_WORKER_READY_FD=" + std::to_string(ready[1]));
        variables.emplace_back("JOGASAKI_DQ_TEST_WORKER_STOP_FD=" + std::to_string(stop[0]));
        std::vector<char*> environment{};
        for (auto& value : variables) environment.push_back(value.data());
        environment.push_back(nullptr);
        char executable[] = "/proc/self/exe";
        char filter[] = "--gtest_filter=remote_process_sql_test.worker_process_helper";
        char* args[] = {executable, filter, nullptr};
        posix_spawn_file_actions_t actions{};
        ASSERT_EQ(0, posix_spawn_file_actions_init(&actions));
        posix_spawn_file_actions_addclose(&actions, ready[0]);
        posix_spawn_file_actions_addclose(&actions, stop[1]);
        auto result = posix_spawn(&child_, executable, &actions, nullptr, args, environment.data());
        posix_spawn_file_actions_destroy(&actions);
        close(ready[1]);
        close(stop[0]);
        ASSERT_EQ(0, result);
        stop_fd_ = stop[1];
        pollfd fd{ready[0], POLLIN, 0};
        ASSERT_GT(poll(&fd, 1, 20000), 0);
        char port[32]{};
        ASSERT_GT(read(ready[0], port, sizeof(port)-1), 0);
        close(ready[0]);
        worker_port_ = std::stoi(port);
        ASSERT_GT(worker_port_, 0);
    }
protected:
    pid_t child_{};
    int stop_fd_{};
    int worker_port_{};
    rpc_service service_{};
    std::unique_ptr<grpc::Server> server_{};
    int port_{};
};
// Keep prepared-parameter coverage at the SQL API boundary, using the same fixture and runner as other SQL tests.
TEST_F(remote_process_sql_test, prepared_bindings_match_local_sql_and_recover_after_invalid_parameters) {
    for (bool remote : {false, true}) {
        SCOPED_TRACE(remote);
        api::statement_handle prepared{};
        std::unordered_map<std::string, api::field_type_kind> variables{{"key", api::field_type_kind::int8}};
        auto sql = remote ? "SELECT C0 FROM remote.worker_schema.T WHERE C0=:key" : "SELECT C0 FROM T WHERE C0=:key";
        ASSERT_EQ(status::ok, db_->prepare(sql, variables, prepared));
        auto bind = [&](std::optional<std::int64_t> key) {
            auto parameters = api::create_parameter_set();
            if (key) parameters->set_int8("key", *key);
            else parameters->set_null("key");
            auto tx = utils::create_transaction(*db_, true, false);
            std::vector<mock::basic_record> actual{}, control{};
            auto before = service_.calls.load();
            auto run = builder().prepared(prepared).params(*parameters).tx(*tx).output_records(actual);
            ASSERT_TRUE(run.run()) << run.report();
            ASSERT_EQ(status::ok, tx->commit());
            query("SELECT C0 FROM T WHERE C0=" + (key ? std::to_string(*key) : "CAST(NULL AS BIGINT)"), control);
            EXPECT_EQ(control, actual);
            ASSERT_EQ(key ? 1U : 0U, actual.size());
            if (key) EXPECT_EQ(*key, actual.front().get_value<std::int64_t>(0));
            if (remote && key) EXPECT_EQ(before + 1, service_.calls.load());
            if (!remote) EXPECT_EQ(before, service_.calls.load());
        };
        ASSERT_NO_FATAL_FAILURE(bind(10));
        ASSERT_NO_FATAL_FAILURE(bind(std::nullopt));
        ASSERT_NO_FATAL_FAILURE(bind(20));
        for (bool wrong_type : {false, true}) {
            auto parameters = api::create_parameter_set();
            if (wrong_type) parameters->set_character("key", "not-an-integer");
            std::unique_ptr<api::executable_statement> executable{};
            std::shared_ptr<error::error_info> info{};
            auto before = service_.calls.load();
            EXPECT_EQ(status::err_unresolved_host_variable,
                db_impl()->resolve(prepared, std::shared_ptr{std::move(parameters)}, executable, info));
            ASSERT_TRUE(info);
            EXPECT_EQ(wrong_type ? error_code::parameter_exception : error_code::unresolved_placeholder_exception, info->code());
            EXPECT_FALSE(executable);
            EXPECT_EQ(before, service_.calls.load());
            ASSERT_NO_FATAL_FAILURE(bind(wrong_type ? 20 : 10));
        }
        EXPECT_EQ(status::ok, db_->destroy_statement(prepared));
    }
}

TEST_F(remote_process_sql_test, secondary_index_queries_match_local_order_nulls_and_limits) {
    execute_statement("CREATE TABLE S(C0 BIGINT PRIMARY KEY,C1 BIGINT)");
    execute_statement("CREATE INDEX I_S ON S(C1)");
    execute_statement("INSERT INTO S VALUES(308,1),(101,1),(205,1),(401,2),(501,NULL),(502,NULL),(601,0)");
    execute_statement("CREATE TABLE SD(C0 BIGINT,C1 BIGINT,PRIMARY KEY(C0 DESC))");
    execute_statement("CREATE INDEX I_SD ON SD(C1)");
    execute_statement("INSERT INTO SD VALUES(308,1),(101,1),(205,1)");
    execute_statement("CREATE TABLE SC(C0 BIGINT,C1 BIGINT,C2 BIGINT,PRIMARY KEY(C0,C1 DESC))");
    execute_statement("CREATE INDEX I_SC ON SC(C2)");
    execute_statement("INSERT INTO SC VALUES(2,1,7),(1,1,7),(1,3,7),(1,2,8)");
    refresh_catalog();
    EXPECT_TRUE(db_impl()->tables()->find_index("I_S")->features().contains(yugawara::storage::index_feature::ties_ordered_by_primary_key));
    struct sample {
        std::string_view table;
        std::string_view columns;
        std::string_view clause;
        std::vector<mock::basic_record> expected;
        std::string_view index;
    };
    using k = meta::field_type_kind;
    std::vector<sample> samples{
        {"S", "C0", "WHERE C1=1 ORDER BY C0 LIMIT 2",
            {mock::create_nullable_record<k::int8>(101), mock::create_nullable_record<k::int8>(205)}, "I_S"},
        {"S", "C0", "WHERE C1=1 ORDER BY C0 DESC LIMIT 2",
            {mock::create_nullable_record<k::int8>(308), mock::create_nullable_record<k::int8>(205)}, "I_S"},
        {"SD", "C0", "WHERE C1=1 ORDER BY C0 DESC LIMIT 2",
            {mock::create_nullable_record<k::int8>(308), mock::create_nullable_record<k::int8>(205)}, "I_SD"},
        {"SC", "C0,C1", "WHERE C2=7 ORDER BY C0,C1 DESC LIMIT 2",
            {mock::create_nullable_record<k::int8,k::int8>(1,3), mock::create_nullable_record<k::int8,k::int8>(1,1)}, "I_SC"},
        {"SC", "C0,C1", "WHERE C2=7 ORDER BY C0 DESC,C1 LIMIT 2",
            {mock::create_nullable_record<k::int8,k::int8>(2,1), mock::create_nullable_record<k::int8,k::int8>(1,1)}, "I_SC"},
        {"S", "C0,C1", "WHERE C1 IS NULL ORDER BY C0 LIMIT 1",
            {mock::create_nullable_record<k::int8,k::int8>(501,std::nullopt)}, {}},
        {"S", "C0,C1", "WHERE C1>=1 AND C1<=1 ORDER BY C1 DESC,C0 LIMIT 2",
            {mock::create_nullable_record<k::int8,k::int8>(101,1), mock::create_nullable_record<k::int8,k::int8>(205,1)}, {}},
        {"S", "C0,C1", "WHERE C1>=1 AND C1<=1 ORDER BY C1,C0 LIMIT 4",
            {mock::create_nullable_record<k::int8,k::int8>(101,1), mock::create_nullable_record<k::int8,k::int8>(205,1),
             mock::create_nullable_record<k::int8,k::int8>(308,1)}, {}},
    };
    for (auto const& sample : samples) {
        SCOPED_TRACE(sample.clause);
        auto select = "SELECT " + std::string{sample.columns} + " FROM ";
        auto suffix = std::string{sample.table} + " " + std::string{sample.clause};
        std::vector<mock::basic_record> actual{}, control{};
        query(select + suffix, control);
        EXPECT_EQ(sample.expected, control);
        auto before = service_.calls.load();
        query(select + "remote.worker_schema." + suffix, actual);
        EXPECT_EQ(sample.expected, actual);
        EXPECT_EQ(control, actual);
        EXPECT_EQ(before + 1, service_.calls.load());
        if (!sample.index.empty()) {
            std::unique_ptr<api::executable_statement> statement{};
            ASSERT_EQ(status::ok, db_->create_executable(select + "remote.worker_schema." + suffix, statement));
            std::ostringstream plan{};
            db_->explain(*statement, plan);
            EXPECT_NE(std::string::npos, plan.str().find("\"simple_name\":\"" + std::string{sample.index} + "\""));
        }
    }
}

TEST_F(remote_process_sql_test, stale_worker_definitions_fail_until_catalog_is_registered_again) {
    execute_statement("DELETE FROM T");
    execute_statement("CREATE INDEX I_T ON T(C1)");
    execute_statement("INSERT INTO T VALUES(10,'worker-value',12.34),(20,NULL,56.78)");
    refresh_catalog();
    // This fixture uses a loopback RPC and the same database as worker. Observe the real handler classification,
    // then expose its failure to the coordinator. Tateyama's service adapter is tested in its own repository.
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) {
            EXPECT_EQ(tateyama::grpc::distributed_query::remote_process_error_kind::failed_precondition, result.error_kind);
            return grpc::Status{grpc::StatusCode::FAILED_PRECONDITION, result.error};
        }
        return write_message(writer, 0, result.payload) ? grpc::Status::OK :
            grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
    };
    std::string sql{"SELECT C0 FROM remote.worker_schema.T WHERE C1='worker-value'"};
    auto reject = [&](api::statement_handle handle, error_code expected) {
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->resolve(handle, std::shared_ptr{api::create_parameter_set()}, statement));
        auto tx = utils::create_transaction(*db_, true, false);
        std::unique_ptr<api::result_set> results{};
        std::shared_ptr<error::error_info> error{};
        std::shared_ptr<request_statistics> statistics{};
        auto before = service_.calls.load();
        EXPECT_EQ(expected == error_code::target_not_found_exception ? status::err_not_found : status::err_unknown,
            executor::execute(*db_impl(), api::get_transaction_context(*tx), *statement, results, error, statistics));
        ASSERT_TRUE(error);
        EXPECT_EQ(expected, error->code());
        if (expected == error_code::sql_execution_exception) {
            EXPECT_NE(std::string::npos, error->message().find("remote precondition not satisfied"));
            EXPECT_EQ(before + 1, service_.calls.load());
        } else EXPECT_EQ(before, service_.calls.load());
        if (!api::get_transaction_context(*tx)->termination_mgr().state().going_to_abort()) {
            EXPECT_EQ(status::ok, tx->abort());
        }
        db_impl()->task_scheduler()->wait_for_progress(scheduler::job_context::undefined_id);
    };
    for (bool index_only : {false, true}) {
        SCOPED_TRACE(index_only);
        api::statement_handle prepared{};
        ASSERT_EQ(status::ok, db_->prepare(sql, prepared));
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->resolve(prepared, std::shared_ptr{api::create_parameter_set()}, statement));
        std::ostringstream plan{};
        db_->explain(*statement, plan);
        ASSERT_NE(std::string::npos, plan.str().find("\"simple_name\":\"I_T\""));
        std::vector<mock::basic_record> initial{};
        query(sql, initial);
        ASSERT_EQ(1U, initial.size());
        auto old_primary = db_impl()->tables()->find_index("T")->definition_id();
        auto old_secondary = db_impl()->tables()->find_index("I_T")->definition_id();
        if (index_only) {
            execute_statement("DELETE FROM T");
            execute_statement("DROP INDEX I_T");
        } else {
            execute_statement("DROP TABLE T");
            execute_statement("CREATE TABLE T(C0 BIGINT PRIMARY KEY,C1 VARCHAR(20),C2 DECIMAL(10,2))");
        }
        execute_statement("CREATE INDEX I_T ON T(C1)");
        execute_statement("INSERT INTO T VALUES(10,'worker-value',12.34),(20,NULL,56.78)");
        EXPECT_NE(old_secondary, db_impl()->tables()->find_index("I_T")->definition_id());
        if (index_only) EXPECT_EQ(old_primary, db_impl()->tables()->find_index("T")->definition_id());
        else EXPECT_NE(old_primary, db_impl()->tables()->find_index("T")->definition_id());
        std::vector<mock::basic_record> control{};
        query("SELECT C0 FROM T WHERE C1='worker-value'", control);
        EXPECT_EQ(initial, control);
        ASSERT_NO_FATAL_FAILURE(reject(prepared, error_code::sql_execution_exception));
        api::statement_handle stale{};
        ASSERT_EQ(status::ok, db_->prepare(sql, stale));
        ASSERT_NO_FATAL_FAILURE(reject(stale, error_code::sql_execution_exception));
        EXPECT_EQ(status::ok, db_->destroy_statement(stale));
        refresh_catalog();
        std::vector<mock::basic_record> fresh{};
        query(sql, fresh);
        EXPECT_EQ(initial, fresh);
        ASSERT_NO_FATAL_FAILURE(reject(prepared, error_code::target_not_found_exception));
        EXPECT_EQ(status::ok, db_->destroy_statement(prepared));
    }
}

TEST_F(remote_process_sql_test, unsupported_sql_combinations_are_rejected_before_remote_execution) {
    struct sample {
        std::string_view local;
        std::string_view remote;
        std::vector<std::int64_t> expected;
    };
    std::vector<sample> samples{
        {"SELECT a.C0 FROM T a JOIN T b ON a.C0=b.C0",
         "SELECT a.C0 FROM remote.worker_schema.T a JOIN remote.worker_schema.T b ON a.C0=b.C0", {10,20}},
        {"SELECT C0 FROM T UNION ALL SELECT C0 FROM T",
         "SELECT C0 FROM remote.worker_schema.T UNION ALL SELECT C0 FROM remote.worker_schema.T", {10,10,20,20}},
        {"SELECT C0 FROM T WHERE C0 IN (SELECT C0 FROM T)",
         "SELECT C0 FROM remote.worker_schema.T WHERE C0 IN (SELECT C0 FROM remote.worker_schema.T)", {10,20}},
    };
    for (auto const& sample : samples) {
        SCOPED_TRACE(sample.remote);
        std::vector<mock::basic_record> rows{};
        query(sample.local, rows);
        std::vector<std::int64_t> keys{};
        for (auto const& row : rows) keys.emplace_back(row.get_value<std::int64_t>(0));
        std::sort(keys.begin(), keys.end());
        EXPECT_EQ(sample.expected, keys);
        auto before = service_.calls.load();
        test_stmt_err(sample.remote, error_code::unsupported_compiler_feature_exception);
        EXPECT_EQ(before, service_.calls.load());
    }
}

// A catalog accepts a table with BLOB / CLOB columns; only reading those columns is outside remote execution.
TEST_F(remote_process_sql_test, lob_columns_are_rejected_only_when_read) {
    execute_statement("CREATE TABLE LOB_T(C0 BIGINT PRIMARY KEY, C1 BLOB, C2 CLOB, C3 BIGINT)");
    install_identity("LOB_T", 1301);
    execute_statement("INSERT INTO LOB_T(C0, C3) VALUES (1, 10), (2, 20)");
    refresh_catalog();
    std::mutex guard{};
    std::vector<std::string> sent_columns{};
    service_.stream_handler = [this, &guard, &sent_columns](std::string_view payload, auto const& check,
                                                            auto const& sink) {
        auto decoded = distributed_query::decode_remote_execution_block(payload);
        EXPECT_TRUE(decoded.block) << decoded.error;
        if (decoded.block) {
            std::lock_guard lock{guard};
            for (auto const& op : decoded.block->operators) {
                if (!op.source) continue;
                for (auto const& column : op.source->columns) sent_columns.emplace_back(column.column_name);
            }
        }
        return test_utils::stream_remote_process(distributed_query::remote_process_handler{*db_}, payload, check, sink);
    };
    std::vector<mock::basic_record> rows{};
    query("SELECT C0, C3 FROM remote.worker_schema.LOB_T ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_EQ(1, rows[0].get_value<std::int64_t>(0));
    EXPECT_EQ(10, rows[0].get_value<std::int64_t>(1));
    EXPECT_EQ(2, rows[1].get_value<std::int64_t>(0));
    EXPECT_EQ(20, rows[1].get_value<std::int64_t>(1));
    {
        std::lock_guard lock{guard};
        std::sort(sent_columns.begin(), sent_columns.end());
        EXPECT_EQ((std::vector<std::string>{"C0", "C3"}), sent_columns);
    }
    for (auto sql : {"SELECT C1 FROM remote.worker_schema.LOB_T", "SELECT C0, C2 FROM remote.worker_schema.LOB_T",
                     "SELECT * FROM remote.worker_schema.LOB_T"}) {
        SCOPED_TRACE(sql);
        auto calls = service_.calls.load();
        test_stmt_err(sql, error_code::unsupported_compiler_feature_exception);
        EXPECT_EQ(calls, service_.calls.load());
    }
}

TEST_F(remote_process_sql_test, formal_remote_ddl_is_rejected_without_changing_storage) {
    execute_statement("CREATE TABLE DDL_T(C0 BIGINT PRIMARY KEY,C1 BIGINT)");
    execute_statement("CREATE INDEX DDL_I ON DDL_T(C1)");
    execute_statement("INSERT INTO DDL_T VALUES(1,2)");
    execute_statement("CREATE TABLE DDL_CONTROL(C0 BIGINT PRIMARY KEY,C1 BIGINT)");
    refresh_catalog();
    auto table = db_impl()->tables()->find_table("DDL_T");
    auto primary = db_impl()->tables()->find_index("DDL_T");
    auto secondary = db_impl()->tables()->find_index("DDL_I");
    auto control = db_impl()->tables()->find_table("DDL_CONTROL");
    std::vector<mock::basic_record> before{};
    query("SELECT C0,C1 FROM DDL_T", before);
    for (auto sql : {"CREATE TABLE remote.worker_schema.DDL_NEW(C0 BIGINT PRIMARY KEY)",
                     "DROP TABLE remote.worker_schema.DDL_T",
                     "CREATE INDEX DDL_NEW_I ON remote.worker_schema.DDL_CONTROL(C1)",
                     "DROP INDEX remote.worker_schema.DDL_I"}) {
        SCOPED_TRACE(sql);
        auto calls = service_.calls.load();
        test_stmt_err(sql, error_code::unsupported_compiler_feature_exception);
        EXPECT_EQ(calls, service_.calls.load());
        EXPECT_EQ(table, db_impl()->tables()->find_table("DDL_T"));
        EXPECT_EQ(primary, db_impl()->tables()->find_index("DDL_T"));
        EXPECT_EQ(secondary, db_impl()->tables()->find_index("DDL_I"));
        EXPECT_EQ(control, db_impl()->tables()->find_table("DDL_CONTROL"));
        EXPECT_FALSE(db_impl()->tables()->find_table("DDL_NEW"));
        EXPECT_FALSE(db_impl()->tables()->find_index("DDL_NEW_I"));
        std::vector<mock::basic_record> after{};
        query("SELECT C0,C1 FROM DDL_T", after);
        EXPECT_EQ(before, after);
    }
    // The same DDL families remain available for local storage.
    execute_statement("CREATE TABLE DDL_NEW(C0 BIGINT PRIMARY KEY)");
    execute_statement("CREATE INDEX DDL_NEW_I ON DDL_CONTROL(C1)");
    execute_statement("DROP INDEX DDL_NEW_I");
    execute_statement("DROP TABLE DDL_NEW");
}

TEST_F(remote_process_sql_test, task_generation_preserves_failures_without_sending_rpc) {
    for (int failure = 0; failure < 3; ++failure) {
        SCOPED_TRACE(failure);
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", statement));
        auto& body = *api::impl::get_impl(*statement).body();
        auto snapshot = body.mirrors()->remote_catalogs();
        auto definitions = snapshot->definitions();
        if (failure == 0) {
            // the table stays remote, but its index can no longer be mapped
            for (auto it = definitions.begin(); it != definitions.end();) {
                it = it->second.kind == distributed_query::remote_declaration_kind::index ? definitions.erase(it)
                                                                                          : std::next(it);
            }
        }
        if (failure == 1) {
            for (auto& entry : definitions) entry.second.remote_definition_id.reset();
        }
        // Inject invalid retained metadata after compilation to exercise the final task guard.
        body.mirrors()->remote_catalogs(std::make_shared<distributed_query::remote_catalog_snapshot>(
            snapshot->catalogs(), std::move(definitions)));
        auto& execute = dynamic_cast<executor::common::execute&>(*body.operators());
        bool remote{};
        for (auto const& step : execute.operators().steps()) {
            auto* process = dynamic_cast<executor::process::step*>(step.get());
            if (!process || !process->info()->details().has_scan_operator()) continue;
            remote = true;
            process->info()->captured_location("worker");
            if (failure == 2) {
                for (auto const& op : process->info()->relations()) {
                    if (op.kind() == takatori::relation::expression_kind::scan) {
                        auto& scan = const_cast<takatori::relation::scan&>(static_cast<takatori::relation::scan const&>(op));
                        scan.direction() = takatori::relation::scan_direction::backward;
                    }
                }
            }
        }
        ASSERT_TRUE(remote);
        auto tx = utils::create_transaction(*db_, true, false);
        auto transaction = api::get_transaction_context(*tx);
        auto store = std::make_unique<data::result_store>();
        auto channel = std::make_shared<api::impl::result_store_channel>(takatori::util::maybe_shared_ptr{store.get()});
        auto context = api::impl::create_request_context(api::impl::get_impl(*db_), transaction,
            channel, std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()), {}, true, nullptr, nullptr,
            api::impl::get_impl(*statement).body()->mirrors()->emits_ordered_relation());
        std::size_t completions{};
        auto calls = service_.calls.load();
        ASSERT_TRUE(executor::execute_async_on_context(api::impl::get_impl(*db_), context,
            takatori::util::maybe_shared_ptr{statement.get()},
            [&](status result, std::shared_ptr<error::error_info> error, std::shared_ptr<request_statistics>) {
                ++completions;
                EXPECT_NE(status::ok, result);
                ASSERT_TRUE(error);
                EXPECT_EQ(failure == 2 ? error_code::unsupported_runtime_feature_exception
                    : error_code::sql_execution_exception, error->code());
                EXPECT_EQ(failure == 2 ? "[distributed-query] unsupported remote execution plan"
                    : "[distributed-query] failed to generate remote execution plan", error->message());
            }, true));
        EXPECT_EQ(1, completions);
        EXPECT_EQ(calls, service_.calls.load());
        EXPECT_EQ(0, transaction->termination_mgr().state().task_use_count());
        if (!transaction->termination_mgr().state().going_to_abort()) EXPECT_EQ(status::ok, tx->abort());
    }
}

TEST_F(remote_process_sql_test, streaming_worker_results_reach_existing_downstream_exchange) {
    service_.stream_handler = [this](std::string_view payload, auto const& check, auto const& sink) {
        return test_utils::stream_remote_process(distributed_query::remote_process_handler{*db_}, payload, check, sink);
    };
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_GT(service_.chunks.load(), 0);
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, downstream_satisfied_write_preserves_remote_success) {
    db_impl()->config()->enable_early_stop(true);
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T LIMIT 1", rows);
    ASSERT_EQ(1U, rows.size());
    auto value = rows[0].get_value<std::int64_t>(0);
    EXPECT_TRUE(value == 10 || value == 20);
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, downstream_satisfied_write_does_not_hide_final_rpc_failure) {
    db_impl()->config()->enable_early_stop(true);
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        (void) write_message(writer, 0, result.payload);
        return grpc::Status{grpc::StatusCode::INTERNAL, "worker failed after limited result"};
    };
    auto tx = utils::create_transaction(*db_, true, false);
    status st{};
    std::shared_ptr<error::error_info> info{};
    builder().text("SELECT C0 FROM remote.worker_schema.T LIMIT 1").tx(*tx).expect_error(true).st(st).error(info).run();
    EXPECT_NE(status::ok, st);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_execution_exception, info->code());
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, sql_generated_literals_preserve_utf8_and_decimal_boundaries) {
    service_.stream_handler = [this](std::string_view payload, auto const& check, auto const& sink) {
        auto decoded = distributed_query::decode_remote_execution_block(payload);
        EXPECT_TRUE(decoded.block) << decoded.error;
        std::size_t character_literals{};
        std::size_t decimal_literals{};
        if (decoded.block) {
            for (auto const& expression : decoded.block->scalar_expressions) {
                if (expression.kind != distributed_query::remote_scalar_expression_kind::immediate) continue;
                auto type = distributed_query::decode_remote_type(expression.type_payload);
                if (!type) continue;
                if (type->kind() == takatori::type::type_kind::character) ++character_literals;
                if (type->kind() == takatori::type::type_kind::decimal) ++decimal_literals;
            }
        }
        EXPECT_GE(character_literals, 1U);
        EXPECT_GE(decimal_literals, 2U);
        return test_utils::stream_remote_process(distributed_query::remote_process_handler{*db_}, payload, check, sink);
    };
    std::vector<mock::basic_record> rows{};
    // Output-only constants stay local with the formal compiler. Put literals in remote
    // predicates as well, so the RPC observation really checks SQL-generated Portable IR.
    query("SELECT CAST('あ' AS VARCHAR(3)), CAST(1.10 AS DECIMAL(3,1)), "
          "CAST(0.001 AS DECIMAL(3,3)) FROM remote.worker_schema.T "
          "WHERE C0=10 AND C1 <> 'あ' AND C2 > 1.10 AND C2 <> 0.001", rows);
    ASSERT_EQ(1U, rows.size());
    auto text = rows[0].get_value<accessor::text>(0);
    EXPECT_EQ("あ", static_cast<std::string_view>(text));
    EXPECT_EQ(takatori::value::decimal{"1.1"}.get(), rows[0].get_value<takatori::decimal::triple>(1));
    EXPECT_EQ(takatori::value::decimal{"0.001"}.get(), rows[0].get_value<takatori::decimal::triple>(2));
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, multiple_result_messages_preserve_rows_and_contiguous_sequence) {
    service_.stream_handler = [this](std::string_view payload, auto const&, auto const& sink) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) return result;
        std::string error{};
        auto decoded = test_utils::deserialize_remote_execution_result(result.payload, error);
        if (!decoded) return tateyama::grpc::distributed_query::remote_process_result{false, {}, error};
        for (auto const& row : decoded->encoded_rows) {
            test_utils::remote_execution_result chunk{};
            chunk.columns = decoded->columns;
            chunk.encoded_rows = {row};
            auto bytes = test_utils::serialize_remote_execution_result(chunk);
            if (!sink(bytes)) return tateyama::grpc::distributed_query::remote_process_result{false, {}, "closed"};
        }
        result.payload.clear();
        return result;
    };
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_EQ(10, rows[0].get_value<std::int64_t>(0));
    EXPECT_EQ(20, rows[1].get_value<std::int64_t>(0));
    EXPECT_EQ(2, service_.chunks.load());
}

TEST_F(remote_process_sql_test, typed_record_batches_cross_dummy_rpc_without_fragmenting_rows) {
    service_.typed_records = true;
    auto channel = grpc::CreateChannel("127.0.0.1:" + std::to_string(port_), grpc::InsecureChannelCredentials());
    auto stub = wire::DistributedQueryService::NewStub(channel);
    wire::RemoteProcessRequest request{};
    request.mutable_metadata()->mutable_protocol_version()->set_major(1);
    request.mutable_metadata()->set_coordinator_job_id("test"); request.mutable_metadata()->set_remote_execution_id("stream"); request.mutable_metadata()->set_attempt_number(1);
    auto block = distributed_query::remote_execution_block{};
    block.values = {0}; block.stream_variables = {0}; block.external_relations = {0}; block.result_schema = {{0, "int8()", false, distributed_query::encode_remote_type(takatori::type::int8{})}};
    distributed_query::remote_operator scan{}; scan.kind = distributed_query::remote_operator_kind::scan; scan.operator_id = 0; scan.output_value_id = 0;
    scan.source = distributed_query::remote_source{}; scan.source->table_name = "T"; scan.source->index_name = "T"; scan.source->definition_id = 1257; scan.source->columns = {{"C0", 0, 0, distributed_query::encode_remote_type(takatori::type::int8{})}};
    distributed_query::remote_operator offer{}; offer.kind = distributed_query::remote_operator_kind::offer; offer.operator_id = 1; offer.input_value_id = 0; offer.offer = distributed_query::remote_offer{0, {{0, 0}}};
    block.operators = {scan, offer}; ASSERT_TRUE(request.mutable_execution_block()->ParseFromString(distributed_query::serialize_remote_execution_block_proto(block)));
    grpc::ClientContext context{}; context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    auto reader = stub->ExecuteRemoteProcess(&context, request); wire::RemoteProcessResult response{};
    auto meta = std::make_shared<meta::record_meta>(std::vector<meta::field_type>{meta::field_type{meta::field_enum_tag<meta::field_type_kind::int8>}}, boost::dynamic_bitset<std::uint64_t>(1));
    distributed_query::remote_record_stream_reader stream{*meta, 6};
    std::vector<std::int64_t> values{}; std::size_t batches{};
    while (reader->Read(&response)) {
        EXPECT_EQ(batches++, response.sequence_number());
        ASSERT_EQ(error_code::none, stream.accept(response.SerializeAsString(), [&](auto bytes) {
            data::small_record_store record{meta}; std::string error{};
            if (!distributed_query::decode_remote_record(bytes, *meta, record.ref(), error)) return error_code::sql_execution_exception;
            values.push_back(record.ref().get_value<std::int64_t>(meta->value_offset(0))); return error_code::none;
        }));
    }
    EXPECT_TRUE(reader->Finish().ok()); EXPECT_EQ((std::vector<std::int64_t>{10, 20}), values); EXPECT_GT(batches, 1);
}
TEST_F(remote_process_sql_test, response_sequence_gap_fails_sql) {
    service_.sequence_offset = 1;
    auto tx = utils::create_transaction(*db_, true, false); status st{};
    std::shared_ptr<error::error_info> info{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(st).error(info).run();
    EXPECT_EQ(status::err_invalid_state, st);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_execution_exception, info->code());
    EXPECT_EQ("[distributed-query] invalid remote response sequence or size", info->message());
}
TEST_F(remote_process_sql_test, response_sequence_duplicate_fails_sql) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        if (write_message(writer, 0, result.payload)) (void) write_message(writer, 0, result.payload);
        return grpc::Status::OK;
    };
    auto tx = utils::create_transaction(*db_, true, false); status st{};
    std::shared_ptr<error::error_info> info{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(st).error(info).run();
    EXPECT_EQ(status::err_invalid_state, st);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_execution_exception, info->code());
    EXPECT_EQ("[distributed-query] invalid remote response sequence or size", info->message());
}
TEST_F(remote_process_sql_test, ok_without_result_message_returns_no_rows) {
    service_.raw = [](std::string_view, auto*) { return grpc::Status::OK; };
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    EXPECT_TRUE(rows.empty());
    EXPECT_EQ(1, service_.calls.load());
}
TEST_F(remote_process_sql_test, invalid_row_in_batch_publishes_no_rows_to_forward_exchange) {
    for (bool invalid_suffix : {false, true}) {
        SCOPED_TRACE(invalid_suffix);
        std::promise<void> reply{};
        auto may_reply = reply.get_future().share();
        service_.raw = [this, may_reply, invalid_suffix](std::string_view payload, auto* writer) {
            auto result = service_.handler(payload);
            if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
            std::string decode_error{};
            auto decoded = test_utils::deserialize_remote_execution_result(result.payload, decode_error);
            if (!decoded || decoded->encoded_rows.empty()) {
                return grpc::Status{grpc::StatusCode::INTERNAL, "missing valid fixture row"};
            }
            wire::RemoteProcessResult message{};
            message.set_sequence_number(0);
            message.add_record_list(decoded->encoded_rows[0]);
            if (invalid_suffix) message.add_record_list(std::string(1, '\0'));
            if (may_reply.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
                return grpc::Status{grpc::StatusCode::DEADLINE_EXCEEDED, "test reply gate timed out"};
            }
            return writer->Write(message) ? grpc::Status::OK : grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
        };
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM remote.worker_schema.T", statement));
        auto tx = utils::create_transaction(*db_, true, false);
        auto transaction = api::get_transaction_context(*tx);
        auto store = std::make_unique<data::result_store>();
        auto channel = std::make_shared<api::impl::result_store_channel>(takatori::util::maybe_shared_ptr{store.get()});
        batch_observation_scheduler scheduler{};
        auto context = api::impl::create_request_context(api::impl::get_impl(*db_), transaction,
            channel, std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()), {}, true, nullptr, &scheduler,
            api::impl::get_impl(*statement).body()->mirrors()->emits_ordered_relation());
        std::vector<std::shared_ptr<executor::exchange::forward::input_partition>> partitions{};
        scheduler.on_wait = [&] {
            auto flows = context->flows();
            ASSERT_TRUE(flows);
            for (std::size_t i = 0; i < flows->size(); ++i) {
                auto* forward = dynamic_cast<executor::exchange::forward::flow*>(flows->at(i));
                if (!forward) continue;
                for (std::size_t j = 0; j < forward->sink_count(); ++j) {
                    auto& sink = dynamic_cast<executor::exchange::forward::sink&>(forward->sink_at(j));
                    auto partition = sink.partition();
                    accessor::record_ref row{};
                    EXPECT_FALSE(partition->try_pop(row)); // Initialize and check before any RPC row arrives.
                    partitions.emplace_back(std::move(partition));
                }
            }
            EXPECT_FALSE(partitions.empty());
            reply.set_value();
        };
        scheduler.on_ready = [] {};
        scheduler.after_failure = [&](request_context& request) {
            auto info = request.error_info();
            ASSERT_TRUE(info);
            EXPECT_EQ("[distributed-query] failed to decode remote result record", info->message());
            for (auto const& partition : partitions) {
                accessor::record_ref row{};
                EXPECT_FALSE(partition->try_pop(row)); // The downstream reader has not run yet.
            }
        };
        std::size_t completions{};
        ASSERT_TRUE(executor::execute_async_on_context(api::impl::get_impl(*db_), context,
            takatori::util::maybe_shared_ptr{statement.get()},
            [&](status result, std::shared_ptr<error::error_info> info, std::shared_ptr<request_statistics>) {
                ++completions;
                EXPECT_EQ(invalid_suffix ? status::err_invalid_state : status::ok, result);
                if (invalid_suffix) {
                    ASSERT_TRUE(info);
                    EXPECT_EQ(error_code::sql_execution_exception, info->code());
                }
            }, true));
        ASSERT_TRUE(scheduler.injected);
        EXPECT_EQ(1, completions);
        EXPECT_EQ(invalid_suffix, scheduler.probed);
        auto rows = static_cast<std::size_t>(std::distance(store->begin(), store->end()));
        for (auto const& partition : partitions) rows += partition->count();
        EXPECT_EQ(invalid_suffix ? 0U : 1U, rows);
        partitions.clear(); // Release their memory before the transaction/database is destroyed.
        if (!transaction->termination_mgr().state().going_to_abort()) EXPECT_EQ(status::ok, tx->abort());
    }
}

TEST_F(remote_process_sql_test, invalid_record_between_messages_fails_sql) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        std::string error{};
        auto decoded = test_utils::deserialize_remote_execution_result(result.payload, error);
        if (!decoded || decoded->columns.empty()) return grpc::Status{grpc::StatusCode::INTERNAL, "invalid fixture"};
        auto changed = *decoded;
        changed.encoded_rows = {std::string{1, char{0}}};
        if (write_message(writer, 0, result.payload)) {
            (void) write_message(writer, 1, test_utils::serialize_remote_execution_result(changed));
        }
        return grpc::Status::OK;
    };
    auto tx = utils::create_transaction(*db_, true, false); status st{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(st).run();
    EXPECT_EQ(status::err_invalid_state, st);
}
TEST_F(remote_process_sql_test, error_after_partial_results_fails_whole_sql) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = test_utils::run_remote_process(distributed_query::remote_process_handler{*db_}, payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        (void) write_message(writer, 0, result.payload);
        return grpc::Status{grpc::StatusCode::INTERNAL, "worker failed after partial result"};
    };
    auto tx = utils::create_transaction(*db_, true, false);
    status st{};
    std::shared_ptr<error::error_info> info{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(st).error(info).run();
    EXPECT_NE(status::ok, st);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_execution_exception, info->code());
    EXPECT_EQ("[distributed-query] ExecuteRemoteProcess failed: RPC internal error", info->message());
}
TEST_F(remote_process_sql_test, select_uses_rpc_and_existing_downstream_exchange) {
    std::vector<mock::basic_record> rows{};
    query("SELECT C0, C1, C2 FROM remote.worker_schema.T WHERE C0 > 0 ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_GT(service_.calls, 0);
    EXPECT_EQ(10, rows[0].ref().get_value<std::int64_t>(rows[0].record_meta()->value_offset(0)));
}
TEST_F(remote_process_sql_test, delayed_rpc_releases_scheduler_worker) {
    service_.delay = std::chrono::milliseconds(100);
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_GT(service_.calls, 0);
}
}

namespace jogasaki::testing {
TEST_F(remote_process_sql_test, worker_process_helper) {
    auto* ready = std::getenv("JOGASAKI_DQ_TEST_WORKER_READY_FD");
    if (!ready) GTEST_SKIP() << "helper runs only in an explicitly spawned worker process";
    auto port = std::to_string(port_) + "\n";
    ASSERT_EQ(static_cast<ssize_t>(port.size()), write(std::stoi(ready), port.data(), port.size()));
    close(std::stoi(ready));
    auto stop = std::stoi(std::getenv("JOGASAKI_DQ_TEST_WORKER_STOP_FD"));
    char signal{};
    ASSERT_EQ(1, read(stop, &signal, 1));
    close(stop);
}
TEST_F(remote_process_sql_test, two_process_select_returns_worker_values) {
    std::vector<mock::basic_record> rows{};
    query("SELECT C0, C1, C2 FROM remote.worker_schema.T WHERE C0 > 0 ORDER BY C0", rows);
    ASSERT_EQ(2, rows.size());
    EXPECT_EQ(900, rows[0].get_value<std::int64_t>(0));
    EXPECT_EQ(1000, rows[1].get_value<std::int64_t>(0));
}
TEST_F(remote_process_sql_test, two_process_find_without_order_uses_worker_values) {
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 AS A, C0 AS B FROM remote.worker_schema.T WHERE C0 = 900", rows);
    ASSERT_EQ(1, rows.size());
    EXPECT_EQ(900, rows[0].get_value<std::int64_t>(0));
    EXPECT_EQ(900, rows[0].get_value<std::int64_t>(1));
}
TEST_F(remote_process_sql_test, no_implicit_five_second_deadline) {
    service_.delay = std::chrono::milliseconds(5200);
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    EXPECT_EQ(2, rows.size());
}
TEST_F(remote_process_sql_test, worker_timeout_status_fails_sql) {
    service_.failure = grpc::StatusCode::DEADLINE_EXCEEDED;
    auto tx = utils::create_transaction(*db_, true, false);
    status result{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
    EXPECT_NE(status::ok, result);
    std::shared_ptr<api::error_info> info{};
    ASSERT_EQ(status::ok, tx->error_info(info));
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_request_timeout_exception, info->code());
}
TEST_F(remote_process_sql_test, non_rtx_transactions_are_rejected_before_remote_execution) {
    for (bool is_long : {false, true}) {
        SCOPED_TRACE(is_long);
        auto tx = utils::create_transaction(*db_, false, is_long);
        status result{};
        builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
        EXPECT_EQ(status::err_illegal_operation, result);
        std::shared_ptr<api::error_info> info{};
        ASSERT_EQ(status::ok, tx->error_info(info));
        ASSERT_TRUE(info);
        EXPECT_EQ(error_code::restricted_operation_exception, info->code());
        EXPECT_EQ(0, service_.calls.load());
    }
}
TEST_F(remote_process_sql_test, sql_error_preserves_code_detail_and_supplemental_text) {
    proto::sql::response::Error remote{};
    remote.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    remote.set_detail("worker division by zero");
    remote.set_supplemental_text(R"({"source_file":"worker.cpp:42","additional_text":"remote diagnostic"})");
    service_.injected_status = sql_failure(remote);
    auto tx = utils::create_transaction(*db_, true, false);
    status result{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
    EXPECT_NE(status::ok, result);
    std::shared_ptr<api::error_info> info{};
    ASSERT_EQ(status::ok, tx->error_info(info));
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::value_evaluation_exception, info->code());
    EXPECT_EQ(remote.detail(), info->message());
    EXPECT_EQ(remote.supplemental_text(), info->supplemental_text());
}
TEST_F(remote_process_sql_test, unknown_worker_sql_code_preserves_details) {
    proto::sql::response::Error remote{};
    remote.set_code(static_cast<proto::sql::error::Code>(60000));
    remote.set_detail("worker error from a newer version");
    remote.set_supplemental_text(R"({"additional_text":"worker diagnostic"})");
    service_.injected_status = sql_failure(remote);
    auto tx = utils::create_transaction(*db_, true, false);
    status result{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
    EXPECT_NE(status::ok, result);
    std::shared_ptr<api::error_info> info{};
    ASSERT_EQ(status::ok, tx->error_info(info));
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::sql_execution_exception, info->code());
    EXPECT_EQ(remote.detail(), info->message());
    EXPECT_EQ(remote.supplemental_text(), info->supplemental_text());
}
TEST_F(remote_process_sql_test, resource_error_is_not_reported_as_expression_failure) {
    proto::sql::response::Error remote{};
    remote.set_code(proto::sql::error::SQL_LIMIT_REACHED_EXCEPTION);
    remote.set_detail("worker limit reached");
    service_.injected_status = sql_failure(remote);
    auto tx = utils::create_transaction(*db_, true, false);
    status result{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
    EXPECT_NE(status::ok, result);
    std::shared_ptr<api::error_info> info{};
    ASSERT_EQ(status::ok, tx->error_info(info));
    ASSERT_TRUE(info);
    EXPECT_TRUE(info->supplemental_text().empty());
}
TEST_F(remote_process_sql_test, mismatched_sql_status_details_are_protocol_error) {
    proto::sql::response::Error remote{};
    remote.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    remote.set_detail("worker error");
    auto valid = sql_failure(remote);
    for (auto const& invalid : std::vector<grpc::Status>{
        {grpc::StatusCode::UNKNOWN, "different outer message", valid.error_details()},
        {grpc::StatusCode::INVALID_ARGUMENT, remote.detail(), valid.error_details()}}) {
        service_.injected_status = invalid;
        auto tx = utils::create_transaction(*db_, true, false);
        status result{};
        builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
        EXPECT_EQ(status::err_invalid_state, result);
        std::shared_ptr<api::error_info> info{};
        ASSERT_EQ(status::ok, tx->error_info(info));
        ASSERT_TRUE(info);
        EXPECT_EQ(error_code::sql_execution_exception, info->code());
    }
}
TEST_F(remote_process_sql_test, malformed_sql_status_details_fall_back_to_transport_error) {
    service_.injected_status = {grpc::StatusCode::UNKNOWN, "original transport error", "invalid protobuf"};
    auto tx = utils::create_transaction(*db_, true, false);
    status result{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).run();
    EXPECT_NE(status::ok, result);
    std::shared_ptr<api::error_info> info{};
    ASSERT_EQ(status::ok, tx->error_info(info));
    ASSERT_TRUE(info);
    EXPECT_EQ("[distributed-query] ExecuteRemoteProcess failed: unclassified RPC error", info->message());
}
TEST_F(remote_process_sql_test, remote_statement_has_the_maximum_work_level) {
    // A remote process waits for its RPC, which a lightweight (serial) job cannot resume from.
    api::statement_handle handle{};
    ASSERT_EQ(status::ok, db_->prepare("SELECT C0 FROM remote.worker_schema.T WHERE C0 = 10", handle));
    auto level = reinterpret_cast<api::impl::prepared_statement*>(handle.get())->body()->mirrors()->work_level();
    EXPECT_EQ(static_cast<std::int32_t>(plan::statement_work_level_kind::infinity), level.value());
    ASSERT_EQ(status::ok, db_->destroy_statement(handle));
}
TEST_F(remote_process_sql_test, lightweight_job_level_does_not_stall_remote_find) {
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T WHERE C0 = 10", rows);
    ASSERT_EQ(1, rows.size());
    EXPECT_EQ(10, rows[0].get_value<std::int64_t>(0));
}
TEST_F(remote_process_sql_test, find_and_group_downstream_use_remote_rows) {
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T WHERE C0 = 10", rows);
    ASSERT_EQ(1, rows.size());
    EXPECT_EQ(10, rows[0].get_value<std::int64_t>(0));
    rows.clear();
    query("SELECT SUM(C0) FROM remote.worker_schema.T", rows);
    ASSERT_EQ(1, rows.size());
    EXPECT_EQ(30, rows[0].get_value<std::int64_t>(0));
    rows.clear();
    std::vector<mock::basic_record> control{};
    query("SELECT SUM(CASE WHEN COALESCE(C1,'missing')='missing' THEN ABS(C0) ELSE C0+1 END) FROM T", control);
    query("SELECT SUM(CASE WHEN COALESCE(C1,'missing')='missing' THEN ABS(C0) ELSE C0+1 END) FROM remote.worker_schema.T", rows);
    ASSERT_EQ(1U, rows.size());
    EXPECT_EQ(31, rows.front().get_value<std::int64_t>(0));
    EXPECT_EQ(control, rows);
    EXPECT_GE(service_.calls.load(), 3);
}

TEST_F(remote_process_sql_test, cancellation_is_forwarded_after_handler_entry) {
    service_.delay = std::chrono::seconds(1);
    auto response = std::make_shared<tateyama::api::server::mock::test_response>();
    auto tx = utils::create_transaction(*db_, true, false);
    std::thread cancel{[this, response] {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (service_.calls == 0 && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        response->cancel();
    }};
    status result{};
    std::shared_ptr<error::error_info> info{};
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).error(info).req_info(request_info{1, {}, response}).run();
    cancel.join();
    EXPECT_EQ(status::request_canceled, result);
    EXPECT_GT(service_.calls, 0);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::request_canceled, info->code());
}

TEST_F(remote_process_sql_test, commit_from_another_request_stops_remote_scan_without_results) {
    // No task of the query runs while it waits for the worker, so the COMMIT is accepted.
    // Only the wait condition of the remote task can observe it.
    service_.delay = std::chrono::seconds(30);
    auto tx = utils::create_transaction(*db_, true, false);
    std::thread commit{[this, tx] {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (service_.calls == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        // Let the task that started the RPC return, so that the query is only waiting.
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        EXPECT_EQ(status::ok, tx->commit());
    }};
    status result{};
    std::shared_ptr<error::error_info> info{};
    auto begin = std::chrono::steady_clock::now();
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).error(info).run();
    auto elapsed = std::chrono::steady_clock::now() - begin;
    commit.join();
    EXPECT_LT(elapsed, std::chrono::seconds(15));
    EXPECT_EQ(1, service_.calls.load());
    EXPECT_EQ(status::err_inactive_transaction, result);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::inactive_transaction_exception, info->code());
}
TEST_F(remote_process_sql_test, rollback_from_another_request_stops_remote_scan_without_results) {
    // No result message arrives, so only the wait condition of the remote task can observe the ROLLBACK.
    service_.delay = std::chrono::seconds(30);
    auto tx = utils::create_transaction(*db_, true, false);
    std::thread rollback{[this, tx] {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (service_.calls == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(status::ok, tx->abort());
    }};
    status result{};
    std::shared_ptr<error::error_info> info{};
    auto begin = std::chrono::steady_clock::now();
    builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx).expect_error(true).st(result).error(info).run();
    auto elapsed = std::chrono::steady_clock::now() - begin;
    rollback.join();
    EXPECT_LT(elapsed, std::chrono::seconds(15));
    EXPECT_EQ(1, service_.calls.load());
    EXPECT_EQ(status::err_inactive_transaction, result);
    ASSERT_TRUE(info);
    EXPECT_EQ(error_code::inactive_transaction_exception, info->code());
}

TEST_F(remote_process_sql_test, cancellation_observed_after_rpc_ok_prevents_sql_success) {
    auto cancel_config = std::make_shared<request_cancel_config>();
    cancel_config->enable(request_cancel_kind::scan);
    cancel_config->enable(request_cancel_kind::find);
    db_impl()->config()->req_cancel_config(cancel_config); // Only scan/find checks are enabled; downstream cancellation must not hide this result.
    for (bool prior_error : {false, true}) {
        SCOPED_TRACE(prior_error);
        std::promise<void> reply{};
        auto may_reply = reply.get_future().share();
        service_.raw = [may_reply](std::string_view, auto*) {
            if (may_reply.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
                return grpc::Status{grpc::StatusCode::DEADLINE_EXCEEDED, "test reply gate timed out"};
            }
            return grpc::Status::OK; // No messages: a ready condition means the RPC has finished.
        };
        std::unique_ptr<api::executable_statement> statement{};
        ASSERT_EQ(status::ok, db_->create_executable("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", statement));
        auto tx = utils::create_transaction(*db_, true, false);
        auto transaction = api::get_transaction_context(*tx);
        auto store = std::make_unique<data::result_store>();
        auto channel = std::make_shared<api::impl::result_store_channel>(takatori::util::maybe_shared_ptr{store.get()});
        auto response = std::make_shared<tateyama::api::server::mock::test_response>();
        completion_race_scheduler scheduler{};
        auto context = api::impl::create_request_context(api::impl::get_impl(*db_), transaction,
            channel, std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
            request_info{1, {}, response}, true, nullptr, &scheduler,
            api::impl::get_impl(*statement).body()->mirrors()->emits_ordered_relation());
        auto original = create_error_info(error_code::value_evaluation_exception, "earlier SQL failure", status::err_expression_evaluation_failure);
        scheduler.on_wait = [&] { reply.set_value(); };
        scheduler.on_ready = [&] {
            if (prior_error) error::set_error_info(*context, original);
            response->cancel();
        };
        std::size_t completions{};
        ASSERT_TRUE(executor::execute_async_on_context(api::impl::get_impl(*db_), context,
            takatori::util::maybe_shared_ptr{statement.get()},
            [&](status result, std::shared_ptr<error::error_info> error, std::shared_ptr<request_statistics>) {
                ++completions;
                EXPECT_EQ(prior_error ? status::err_expression_evaluation_failure : status::request_canceled, result);
                ASSERT_TRUE(error);
                EXPECT_EQ(prior_error ? error_code::value_evaluation_exception : error_code::request_canceled, error->code());
                if (prior_error) EXPECT_EQ(original, error);
                EXPECT_EQ(0, context->job()->task_count().load());
                if (auto flows = context->flows()) {
                    for (std::size_t i = 0; i < flows->size(); ++i) EXPECT_FALSE(flows->exists(i));
                }
            }, true));
        EXPECT_TRUE(scheduler.injected);
        EXPECT_EQ(1, completions);
        EXPECT_EQ(0, transaction->termination_mgr().state().task_use_count());
        if (!transaction->termination_mgr().state().going_to_abort()) EXPECT_EQ(status::ok, tx->abort());
    }
}

TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_on_success) {
    expect_remote_termination(true);
    EXPECT_EQ(1, service_.calls.load());
}
TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_on_transport_error) {
    service_.failure = grpc::StatusCode::UNAVAILABLE;
    expect_remote_termination(false);
    EXPECT_EQ(1, service_.calls.load());
}
TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_on_protocol_error) {
    service_.sequence_offset = 1;
    expect_remote_termination(false);
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_on_request_cancellation) {
    service_.delay = std::chrono::seconds(1);
    auto response = std::make_shared<tateyama::api::server::mock::test_response>();
    std::thread cancel{[this, response] {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (service_.calls == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        response->cancel();
    }};
    expect_remote_termination(false, request_info{1, {}, response});
    cancel.join();
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_after_partial_remote_output) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = service_.handler(payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        if (!write_message(writer, 0, result.payload)) {
            return grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
        }
        return grpc::Status{grpc::StatusCode::INTERNAL, "failure after partial remote output"};
    };
    expect_remote_termination(false);
    EXPECT_EQ(1, service_.calls.load());
}
TEST_F(remote_process_sql_test, completion_releases_tasks_and_flows_on_worker_timeout_status) {
    service_.failure = grpc::StatusCode::DEADLINE_EXCEEDED;
    expect_remote_termination(false);
    EXPECT_EQ(1, service_.calls.load());
}

TEST_F(remote_process_sql_test, transport_status_mapping_preserves_failure_category) {
    struct expected_failure {
        grpc::StatusCode transport;
        error_code sql;
        std::string_view reason;
    };
    for (auto const& expected : {
            expected_failure{grpc::StatusCode::CANCELLED,
                             error_code::sql_execution_exception, "was cancelled"},
            {grpc::StatusCode::UNKNOWN,
             error_code::sql_execution_exception, "failed: unclassified RPC error"},
            {grpc::StatusCode::INVALID_ARGUMENT,
             error_code::sql_execution_exception, "failed: invalid RPC request"},
            {grpc::StatusCode::DEADLINE_EXCEEDED,
             error_code::sql_request_timeout_exception, "timed out"},
            {grpc::StatusCode::NOT_FOUND,
             error_code::sql_execution_exception, "failed: remote RPC target not found"},
            {grpc::StatusCode::ALREADY_EXISTS,
             error_code::sql_execution_exception, "failed: remote RPC target already exists"},
            {grpc::StatusCode::PERMISSION_DENIED,
             error_code::sql_execution_exception, "failed: remote RPC permission denied"},
            {grpc::StatusCode::RESOURCE_EXHAUSTED,
             error_code::sql_execution_exception, "failed: resource exhausted"},
            {grpc::StatusCode::FAILED_PRECONDITION,
             error_code::sql_execution_exception, "failed: remote precondition not satisfied"},
            {grpc::StatusCode::ABORTED,
             error_code::sql_execution_exception, "was aborted"},
            {grpc::StatusCode::OUT_OF_RANGE,
             error_code::sql_execution_exception, "failed: RPC reported an out-of-range error"},
            {grpc::StatusCode::UNIMPLEMENTED,
             error_code::unsupported_runtime_feature_exception, "failed: unsupported feature"},
            {grpc::StatusCode::INTERNAL,
             error_code::sql_execution_exception, "failed: RPC internal error"},
            {grpc::StatusCode::UNAVAILABLE,
             error_code::sql_execution_exception, "failed: remote server unavailable"},
            {grpc::StatusCode::DATA_LOSS,
             error_code::sql_execution_exception, "failed: RPC reported data loss"},
            {grpc::StatusCode::UNAUTHENTICATED,
             error_code::sql_execution_exception, "failed: remote RPC authentication failed"}}) {
        SCOPED_TRACE(static_cast<int>(expected.transport));
        service_.failure = expected.transport;
        auto tx = utils::create_transaction(*db_, true, false);
        status actual{};
        std::shared_ptr<error::error_info> info{};
        builder().text("SELECT C0 FROM remote.worker_schema.T ORDER BY C0").tx(*tx)
            .expect_error(true).st(actual).error(info).run();
        EXPECT_NE(status::ok, actual);
        ASSERT_TRUE(info);
        EXPECT_EQ(expected.sql, info->code());
        EXPECT_EQ(std::string{"[distributed-query] ExecuteRemoteProcess "} + std::string{expected.reason}, info->message());
    }
}

TEST(remote_rpc_error_test, success_and_unknown_status_mapping) {
    auto success = distributed_query::classify_remote_rpc_error(grpc::StatusCode::OK);
    EXPECT_EQ(error_code::none, success.code);
    for (auto value : {-1, 99}) {
        auto failure = distributed_query::classify_remote_rpc_error(static_cast<grpc::StatusCode>(value));
        EXPECT_EQ(error_code::sql_execution_exception, failure.code);
        EXPECT_EQ("[distributed-query] GetRemoteCatalog failed: unclassified RPC error",
                  distributed_query::remote_rpc_message("GetRemoteCatalog", failure));
    }
}

TEST(remote_sql_error_test, rejects_duplicate_envelope_fields_and_duplicate_sql_detail) {
    proto::sql::response::Error error{};
    error.set_code(proto::sql::error::EVALUATION_EXCEPTION);
    error.set_detail("division failed");
    auto original = sql_failure(error);
    for (int duplicate = 0; duplicate != 3; ++duplicate) {
        SCOPED_TRACE(duplicate);
        auto bytes = original.error_details();
        if (duplicate == 0) append_varint_field(bytes, 1, 2);
        if (duplicate == 1) append_bytes_field(bytes, 2, error.detail());
        if (duplicate == 2) {
            google::protobuf::Any detail{};
            detail.set_type_url("type.googleapis.com/jogasaki.proto.sql.response.Error");
            detail.set_value(error.SerializeAsString());
            append_bytes_field(bytes, 3, detail.SerializeAsString());
        }
        bool protocol_error{true};
        EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 2, error.detail(), protocol_error));
        EXPECT_FALSE(protocol_error); // An unparseable envelope falls back before status comparison.
    }
}
TEST(remote_sql_error_test, checks_status_consistency_before_selecting_sql_detail) {
    struct sample {
        grpc::StatusCode inner;
        grpc::StatusCode outer;
        bool same_message;
        bool sql_detail;
        bool protocol_error;
    };
    for (auto const& test : std::array<sample, 4>{{
             {grpc::StatusCode::UNKNOWN, grpc::StatusCode::INTERNAL, true, false, true},
             {grpc::StatusCode::UNKNOWN, grpc::StatusCode::UNKNOWN, false, false, true},
             {grpc::StatusCode::INTERNAL, grpc::StatusCode::INTERNAL, true, true, false},
             {grpc::StatusCode::UNKNOWN, grpc::StatusCode::UNKNOWN, true, false, false}}}) {
        SCOPED_TRACE(::testing::Message{} << "inner=" << test.inner << " outer=" << test.outer
                     << " same_message=" << test.same_message << " sql_detail=" << test.sql_detail);
        proto::sql::response::Error error{};
        error.set_code(proto::sql::error::EVALUATION_EXCEPTION);
        error.set_detail("worker evaluation failed");
        std::string bytes{};
        append_varint_field(bytes, 1, test.inner);
        append_bytes_field(bytes, 2, "worker status");
        if (test.sql_detail) {
            google::protobuf::Any detail{};
            detail.set_type_url("type.googleapis.com/jogasaki.proto.sql.response.Error");
            detail.set_value(error.SerializeAsString());
            append_bytes_field(bytes, 3, detail.SerializeAsString());
        }
        bool protocol_error{true};
        EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, test.outer,
            test.same_message ? "worker status" : "different outer status", protocol_error));
        EXPECT_EQ(test.protocol_error, protocol_error);
    }
}

TEST(remote_sql_error_test, bounds_long_texts_at_character_boundaries) {
    // a gRPC status exceeding the receiver's metadata limit would replace the SQL error with RESOURCE_EXHAUSTED
    auto const message_limit = distributed_query::remote_sql_error_message_limit;
    auto const supplemental_limit = distributed_query::remote_sql_error_supplemental_text_limit;
    std::string const multibyte{"\xE3\x81\x82"};
    auto message = std::string(message_limit - 2, 'm') + multibyte + std::string(5000, 'x');
    auto supplemental = std::string(supplemental_limit - 1, 's') + multibyte + std::string(5000, 'y');
    error::error_info info{error_code::sql_execution_exception, message, supplemental};
    proto::sql::response::Error decoded{};
    ASSERT_TRUE(decoded.ParseFromString(distributed_query::serialize_remote_sql_error(info)));
    EXPECT_EQ(std::string(message_limit - 2, 'm'), decoded.detail());
    EXPECT_EQ(std::string(supplemental_limit - 1, 's'), decoded.supplemental_text());
    EXPECT_EQ(decoded.detail(), distributed_query::remote_sql_error_message(info));

    error::error_info fits{error_code::sql_execution_exception, std::string(message_limit - 3, 'm') + multibyte,
                           "short"};
    ASSERT_TRUE(decoded.ParseFromString(distributed_query::serialize_remote_sql_error(fits)));
    EXPECT_EQ(std::string(message_limit - 3, 'm') + multibyte, decoded.detail());
    EXPECT_EQ("short", decoded.supplemental_text());
}

TEST(remote_sql_error_test, keeps_stack_trace_out_of_the_serialized_error) {
    auto with_stack = error::create_error_info_with_stack_impl(error_code::sql_execution_exception, "failed",
        "worker_source.cpp", "12", status::err_unknown, "frame0\nframe1");
    ASSERT_NE(std::string::npos, with_stack->supplemental_text().find("stacktrace"));
    bool removed{};
    (void) distributed_query::remote_sql_error_supplemental_text(with_stack->supplemental_text(), &removed);
    EXPECT_TRUE(removed);
    proto::sql::response::Error decoded{};
    ASSERT_TRUE(decoded.ParseFromString(distributed_query::serialize_remote_sql_error(*with_stack)));
    EXPECT_EQ("failed", decoded.detail());
    EXPECT_EQ(std::string::npos, decoded.supplemental_text().find("stacktrace"));
    EXPECT_EQ(std::string::npos, decoded.supplemental_text().find("frame0"));
    EXPECT_NE(std::string::npos, decoded.supplemental_text().find("worker_source.cpp:12"));

    auto without_stack = create_error_info(error_code::sql_execution_exception, "failed", status::err_unknown);
    (void) distributed_query::remote_sql_error_supplemental_text(without_stack->supplemental_text(), &removed);
    EXPECT_FALSE(removed);
    ASSERT_TRUE(decoded.ParseFromString(distributed_query::serialize_remote_sql_error(*without_stack)));
    EXPECT_EQ(without_stack->supplemental_text(), decoded.supplemental_text());
}

TEST(remote_sql_error_test, ignores_unrelated_detail_and_restores_sql_status) {
    proto::sql::response::Error error{};
    error.set_code(proto::sql::error::EVALUATION_EXCEPTION);
    error.set_detail("division failed");
    auto original = sql_failure(error);
    std::string bytes{};
    google::protobuf::Any unrelated{};
    unrelated.set_type_url("type.googleapis.com/example.Trace");
    unrelated.set_value("trace");
    append_bytes_field(bytes, 3, unrelated.SerializeAsString());
    bytes += original.error_details();
    bool protocol_error{};
    auto decoded = distributed_query::deserialize_remote_sql_error(bytes, 2, error.detail(), protocol_error);
    ASSERT_TRUE(decoded);
    EXPECT_FALSE(protocol_error);
    auto restored = distributed_query::restore_remote_sql_error(*decoded);
    EXPECT_EQ(error_code::evaluation_exception, restored->code());
    EXPECT_NE(status::ok, restored->status());
    EXPECT_EQ(error.detail(), restored->message());
}

TEST_F(remote_process_sql_test, many_result_messages_deliver_every_row) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = service_.handler(payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        for (std::uint64_t sequence = 0; sequence != 200; ++sequence) {
            if (!write_message(writer, sequence, result.payload)) return grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
        }
        return grpc::Status::OK;
    };
    std::vector<mock::basic_record> rows{};
    query("SELECT C0 FROM remote.worker_schema.T ORDER BY C0", rows);
    ASSERT_EQ(400U, rows.size());
    EXPECT_EQ(10, rows.front().get_value<std::int64_t>(0));
    EXPECT_EQ(20, rows.back().get_value<std::int64_t>(0));
}
TEST_F(remote_process_sql_test, invalid_record_during_many_messages_completes_cleanup) {
    service_.raw = [this](std::string_view payload, auto* writer) {
        auto result = service_.handler(payload);
        if (!result.success) return grpc::Status{grpc::StatusCode::INTERNAL, result.error};
        for (std::uint64_t sequence = 0; sequence != 200; ++sequence) {
            if (sequence == 30) {
                wire::RemoteProcessResult invalid{};
                invalid.set_sequence_number(sequence);
                invalid.add_record_list(std::string(1, '\0'));
                if (!writer->Write(invalid)) return grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
            } else if (!write_message(writer, sequence, result.payload)) {
                return grpc::Status{grpc::StatusCode::CANCELLED, "closed"};
            }
        }
        return grpc::Status::OK;
    };
    expect_remote_termination(false);
}

}
