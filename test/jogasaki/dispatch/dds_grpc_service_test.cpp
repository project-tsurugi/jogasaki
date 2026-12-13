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
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <jogasaki/api/database.h>
#include <jogasaki/dispatch/dds_dummy_analyzer.h>
#include <jogasaki/dispatch/grpc/dds_grpc_service.h>
#include <jogasaki/proto/dispatch/control.grpc.pb.h>
#include <jogasaki/proto/dispatch/transfer.grpc.pb.h>

#include "jogasaki/api/api_test_base.h"

namespace jogasaki::dispatch::grpc_adapter {
namespace {

namespace control = ::tsurugi::dispatch::control::v1;
namespace shared = ::tsurugi::dispatch::experimental::v1;

constexpr std::string_view dds_id = "dds-1";
constexpr std::string_view job_id = "job-1";

/**
 * @brief DUMMY scratchpad that keeps the received Arrow IPC stream in memory
 */
class memory_scratchpad final : public shared::ScratchpadTransfer::Service {
public:
    ::grpc::Status Send(
        ::grpc::ServerContext*,
        ::grpc::ServerReader<shared::TransferFrame>* reader,
        shared::TransferResult* result) override {
        shared::TransferFrame frame{};
        std::string bytes{};
        shared::Ticket ticket{};
        bool first = true;
        while (reader->Read(&frame)) {
            if (first) {
                if (!frame.has_ticket()) {
                    return {::grpc::StatusCode::INVALID_ARGUMENT, "ticket is required first"};
                }
                ticket = frame.ticket();
                first = false;
                continue;
            }
            bytes.append(frame.arrow_ipc());
        }
        std::lock_guard lock{mutex_};
        ticket_ = ticket;
        bytes_ = std::move(bytes);
        result->set_accepted(!reject_);
        if (reject_) {
            result->set_message("rejected by the test");
        }
        return ::grpc::Status::OK;
    }

    void reject() {
        std::lock_guard lock{mutex_};
        reject_ = true;
    }

    [[nodiscard]] std::string bytes() const {
        std::lock_guard lock{mutex_};
        return bytes_;
    }

    [[nodiscard]] shared::Ticket ticket() const {
        std::lock_guard lock{mutex_};
        return ticket_;
    }

private:
    mutable std::mutex mutex_{};
    bool reject_{};
    std::string bytes_{};
    shared::Ticket ticket_{};
};

// a short timeout so that a test that keeps the stream open does not wait long
constexpr std::chrono::milliseconds close_timeout{500};

// api_test_base requires implementing to_explain(), so the fixture follows the
// existing API test pattern of deriving from both bases.
class dds_grpc_service_test : public ::testing::Test, public testing::api_test_base {  // NOLINT(fuchsia-multiple-inheritance)
public:
    bool to_explain() override { return false; }

    void SetUp() override {
        db_setup();
        execute_statement("CREATE TABLE orders(customer_id BIGINT, order_id BIGINT PRIMARY KEY, amount INT)");
        execute_statement("INSERT INTO orders VALUES (1, 10, 150), (2, 20, 50), (1, 30, NULL), (3, 40, 300)");
        auto database = std::shared_ptr<api::database>{db_.get(), [](api::database*) {}};
        dds_database_provider provider = [database] { return database; };
        service_ = std::make_unique<dds_grpc_service>(
            std::string{dds_id},
            provider,
            create_dds_dummy_analyzer(provider),
            open_dds_grpc_transfer,
            close_timeout,
            [this](dds_credential_kind kind, std::string_view credential) {
                return authenticate(kind, credential);
            });
        ::grpc::ServerBuilder builder{};
        builder.AddListeningPort("127.0.0.1:0", ::grpc::InsecureServerCredentials(), &port_);
        builder.RegisterService(service_.get());
        builder.RegisterService(&scratchpad_);
        server_ = builder.BuildAndStart();
        ASSERT_NE(server_, nullptr);
        auto channel = ::grpc::CreateChannel("127.0.0.1:" + std::to_string(port_), ::grpc::InsecureChannelCredentials());
        stub_ = control::DataDispatchService::NewStub(channel);
    }

    void TearDown() override {
        if (server_) {
            server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds{5});
        }
        db_teardown();
    }

    std::unique_ptr<::grpc::ClientReaderWriter<control::SchedulerMessage, control::DdsMessage>> connect(
        ::grpc::ClientContext& context) {
        context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds{30});
        return stub_->Run(&context);
    }

    std::unique_ptr<::grpc::ClientReaderWriter<control::SchedulerMessage, control::DdsMessage>> open(
        ::grpc::ClientContext& context) {
        auto stream = connect(context);
        control::SchedulerMessage open{};
        open.mutable_open()->set_scheduler_id("scheduler-1");
        open.mutable_open()->set_job_id(std::string{job_id});
        EXPECT_TRUE(stream->Write(open));
        control::DdsMessage accepted{};
        EXPECT_TRUE(stream->Read(&accepted));
        EXPECT_TRUE(accepted.has_accepted());
        return stream;
    }

    [[nodiscard]] shared::Ticket ticket(std::string destination = "compute-1") const {
        shared::Ticket result{};
        result.set_job_id(std::string{job_id});
        result.set_source_dds_id(std::string{dds_id});
        result.set_destination_symbol(std::move(destination));
        result.set_scratchpad_endpoint("127.0.0.1:" + std::to_string(port_));
        return result;
    }

    /**
     * @brief a fake of the Tateyama authentication: tokens "admin", "user1" and "user2" are valid,
     *     "broken" fails by an error, and no credential is accepted as an administrator unless required
     */
    std::optional<dds_user> authenticate(dds_credential_kind kind, std::string_view credential) const {
        using tateyama::api::server::user_type;
        if (kind == dds_credential_kind::none) {
            return require_credential_ ? std::nullopt : std::optional<dds_user>{dds_user{}};
        }
        if (credential == "broken") {
            throw std::runtime_error("authentication service is not available");
        }
        if (kind == dds_credential_kind::remember_me
            && (credential == "admin" || credential == "user1" || credential == "user2")) {
            return dds_user{
                .name = std::string{credential},
                .type = credential == "admin" ? user_type::administrator : user_type::standard,
            };
        }
        return std::nullopt;
    }

    std::unique_ptr<::grpc::ClientReaderWriter<control::SchedulerMessage, control::DdsMessage>> open_with_token(
        ::grpc::ClientContext& context,
        std::string token,
        control::DdsMessage& response) {
        auto stream = connect(context);
        control::SchedulerMessage open{};
        open.mutable_open()->set_scheduler_id("scheduler-1");
        open.mutable_open()->set_job_id(std::string{job_id});
        open.mutable_open()->mutable_connection_options()->set_remember_me_credential(std::move(token));
        EXPECT_TRUE(stream->Write(open));
        EXPECT_TRUE(stream->Read(&response));
        return stream;
    }

    bool require_credential_{};  //NOLINT

    [[nodiscard]] memory_scratchpad& scratchpad() {
        return scratchpad_;
    }

private:
    std::unique_ptr<dds_grpc_service> service_{};
    memory_scratchpad scratchpad_{};
    std::unique_ptr<::grpc::Server> server_{};
    int port_{};
    std::unique_ptr<control::DataDispatchService::Stub> stub_{};
};

control::SchedulerMessage analyze(std::string sql) {
    control::SchedulerMessage result{};
    result.mutable_analyze()->set_sql(std::move(sql));
    return result;
}

control::SchedulerMessage execute(shared::Ticket const& ticket) {
    control::SchedulerMessage result{};
    *result.mutable_execute()->mutable_ticket() = ticket;
    return result;
}

std::vector<std::shared_ptr<arrow::RecordBatch>> decode(std::string const& bytes) {
    auto reader = arrow::ipc::RecordBatchStreamReader::Open(
        std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes))).ValueOrDie();
    std::vector<std::shared_ptr<arrow::RecordBatch>> result{};
    while (auto batch = reader->Next().ValueOrDie()) {
        result.push_back(std::move(batch));
    }
    return result;
}

/**
 * @brief runs analyze and execute on a new stream, and returns the analyzed and terminal responses
 */
struct dispatch_result {
    control::DdsMessage analyzed{};
    control::DdsMessage terminal{};
};

using conversion = shared::TypeConversionOptions;

control::SchedulerMessage analyze(std::string sql, conversion const& options) {
    auto result = analyze(std::move(sql));
    *result.mutable_analyze()->mutable_type_conversion_options() = options;
    return result;
}

control::SchedulerMessage execute(shared::Ticket const& ticket, shared::TransactionOptions const& options) {
    auto result = execute(ticket);
    *result.mutable_execute()->mutable_transaction_options() = options;
    return result;
}

std::shared_ptr<arrow::Schema> decode_schema(std::string const& bytes) {
    arrow::io::BufferReader input{arrow::Buffer::FromString(bytes)};
    return arrow::ipc::ReadSchema(&input, nullptr).ValueOrDie();
}

TEST_F(dds_grpc_service_test, dispatches_query_result_to_scratchpad) {
    ::grpc::ClientContext context{};
    auto stream = open(context);

    control::SchedulerMessage heartbeat{};
    heartbeat.mutable_heartbeat()->set_sequence(7);
    ASSERT_TRUE(stream->Write(heartbeat));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_heartbeat_ack());
    EXPECT_EQ(response.heartbeat_ack().sequence(), 7);

    ASSERT_TRUE(stream->Write(analyze(
        "SELECT customer_id, order_id, amount FROM orders WHERE amount >= 100"
        " DISPATCH PARTITION BY orders.customer_id ORDER BY order_id DESC TO ('compute-1')")));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    auto const& analyzed = response.analyzed();
    ASSERT_EQ(analyzed.destination_symbols_size(), 1);
    EXPECT_EQ(analyzed.destination_symbols(0), "compute-1");
    EXPECT_FALSE(analyzed.metadata().arrow_schema().empty());
    ASSERT_EQ(analyzed.metadata().partition_columns_size(), 1);
    EXPECT_EQ(analyzed.metadata().partition_columns(0), 0);
    ASSERT_EQ(analyzed.metadata().sort_keys_size(), 1);
    EXPECT_EQ(analyzed.metadata().sort_keys(0).column(), 1);
    EXPECT_EQ(analyzed.metadata().sort_keys(0).direction(), shared::Metadata::SortKey::DESC);
    EXPECT_EQ(analyzed.metadata().mode(), shared::Metadata::SHUFFLE);
    EXPECT_FALSE(analyzed.metadata().sorted());

    ASSERT_TRUE(stream->Write(execute(ticket())));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_complete()) << response.DebugString();
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());

    EXPECT_EQ(scratchpad().ticket().job_id(), job_id);
    std::int64_t rows = 0;
    for (auto const& batch : decode(scratchpad().bytes())) {
        rows += batch->num_rows();
        auto amounts = std::static_pointer_cast<arrow::Int32Array>(batch->column(2));
        for (std::int64_t i = 0; i < batch->num_rows(); ++i) {
            EXPECT_GE(amounts->Value(i), 100);
        }
    }
    EXPECT_EQ(rows, 2);
}

TEST_F(dds_grpc_service_test, reports_analysis_failure) {
    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH PARTITION BY missing TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    EXPECT_EQ(response.error().code(), control::SQL_ANALYSIS_FAILED);
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_FALSE(stream->Read(&response));
    EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(dds_grpc_service_test, rejects_dispatch_clauses_outside_the_one_to_one_syntax) {
    for (auto const* sql : {
             "SELECT customer_id FROM orders DISPATCH ORDER BY customer_id TO 'compute-1'",
             "SELECT customer_id FROM orders DISPATCH TO ('compute-1', 'compute-2')",
             "SELECT customer_id FROM orders DISPATCH TO ALL ('compute-1')",
             "SELECT customer_id FROM orders DISPATCH DISTRIBUTE BY customer_id TO ('compute-1')",
             "SELECT customer_id FROM orders DISPATCH PARTITION BY customer_id SORT BY customer_id TO 'compute-1'",
         }) {
        ::grpc::ClientContext context{};
        auto stream = open(context);
        ASSERT_TRUE(stream->Write(analyze(sql))) << sql;
        control::DdsMessage response{};
        ASSERT_TRUE(stream->Read(&response)) << sql;
        ASSERT_TRUE(response.has_error()) << sql << ": " << response.DebugString();
        EXPECT_EQ(response.error().code(), control::SQL_ANALYSIS_FAILED) << sql;
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_FALSE(stream->Read(&response));
        EXPECT_TRUE(stream->Finish().ok());
    }
}

TEST_F(dds_grpc_service_test, rejects_ticket_for_another_destination) {
    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    EXPECT_EQ(response.analyzed().metadata().mode(), shared::Metadata::UNICAST);
    ASSERT_TRUE(stream->Write(execute(ticket("compute-2"))));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    EXPECT_EQ(response.error().code(), control::INVALID_REQUEST);
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());
    EXPECT_TRUE(scratchpad().bytes().empty());
}

TEST_F(dds_grpc_service_test, reports_scratchpad_rejection_as_execution_failure) {
    scratchpad().reject();
    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    ASSERT_TRUE(stream->Write(execute(ticket())));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    EXPECT_EQ(response.error().code(), control::EXECUTION_FAILED);
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(dds_grpc_service_test, cancels_analyzed_job) {
    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    control::SchedulerMessage cancel{};
    cancel.mutable_cancel();
    ASSERT_TRUE(stream->Write(cancel));
    ASSERT_TRUE(stream->Read(&response));
    EXPECT_TRUE(response.has_cancelled()) << response.DebugString();
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());
    EXPECT_TRUE(scratchpad().bytes().empty());
}

TEST_F(dds_grpc_service_test, requires_open_first) {
    ::grpc::ClientContext context{};
    auto stream = connect(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    EXPECT_EQ(response.error().code(), control::INVALID_REQUEST);
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(dds_grpc_service_test, ends_stream_when_peer_keeps_sending_side_open) {
    ::grpc::ClientContext context{};
    auto stream = connect(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    auto begin = std::chrono::steady_clock::now();
    EXPECT_FALSE(stream->Read(&response));
    EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds{10});
    EXPECT_FALSE(stream->Finish().ok());
}

TEST_F(dds_grpc_service_test, dispatches_with_transaction_options) {
    for (auto type : {shared::TransactionOptions::OCC, shared::TransactionOptions::LTX}) {
        ::grpc::ClientContext context{};
        auto stream = open(context);
        ASSERT_TRUE(stream->Write(analyze("SELECT order_id FROM orders DISPATCH TO 'compute-1'")));
        control::DdsMessage response{};
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
        shared::TransactionOptions options{};
        options.set_type(type);
        options.set_label("dds-test");
        if (type == shared::TransactionOptions::LTX) {
            options.add_read_areas_inclusive("orders");
        }
        options.set_scan_parallel(2);
        ASSERT_TRUE(stream->Write(execute(ticket(), options)));
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_complete()) << response.DebugString();
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
        std::int64_t rows = 0;
        for (auto const& batch : decode(scratchpad().bytes())) {
            rows += batch->num_rows();
        }
        EXPECT_EQ(rows, 4);
    }
}

TEST_F(dds_grpc_service_test, rejects_invalid_transaction_type) {
    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze("SELECT order_id FROM orders DISPATCH TO 'compute-1'")));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    shared::TransactionOptions options{};
    options.set_type(static_cast<shared::TransactionOptions::Type>(99));
    ASSERT_TRUE(stream->Write(execute(ticket(), options)));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_error()) << response.DebugString();
    EXPECT_EQ(response.error().code(), control::INVALID_REQUEST);
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(dds_grpc_service_test, converts_types) {
    conversion options{};
    auto* mapping = options.add_type_mappings();
    mapping->set_sql_type(conversion::INT8);
    mapping->set_arrow_type(conversion::INT32);
    auto* column = options.add_column_mappings();
    column->set_column("amount");
    column->set_arrow_type(conversion::INT64);

    ::grpc::ClientContext context{};
    auto stream = open(context);
    ASSERT_TRUE(stream->Write(analyze(
        "SELECT customer_id, amount FROM orders WHERE order_id = 10 DISPATCH TO 'compute-1'", options)));
    control::DdsMessage response{};
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
    auto schema = decode_schema(response.analyzed().metadata().arrow_schema());
    EXPECT_TRUE(schema->field(0)->type()->Equals(arrow::int32()));
    EXPECT_TRUE(schema->field(1)->type()->Equals(arrow::int64()));
    ASSERT_TRUE(stream->Write(execute(ticket())));
    ASSERT_TRUE(stream->Read(&response));
    ASSERT_TRUE(response.has_complete()) << response.DebugString();
    ASSERT_TRUE(stream->WritesDone());
    EXPECT_TRUE(stream->Finish().ok());

    auto batches = decode(scratchpad().bytes());
    ASSERT_EQ(batches.size(), 1);
    ASSERT_EQ(batches[0]->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int32Array>(batches[0]->column(0))->Value(0), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batches[0]->column(1))->Value(0), 150);
}

TEST_F(dds_grpc_service_test, handles_unrepresentable_values) {
    execute_statement("INSERT INTO orders VALUES (10000000000, 50, 1)");
    for (auto handling : {conversion::ERROR, conversion::NULL_VALUE}) {
        conversion options{};
        auto* mapping = options.add_type_mappings();
        mapping->set_sql_type(conversion::INT8);
        mapping->set_arrow_type(conversion::INT32);
        options.set_unrepresentable(handling);

        ::grpc::ClientContext context{};
        auto stream = open(context);
        ASSERT_TRUE(stream->Write(analyze(
            "SELECT customer_id FROM orders WHERE order_id = 50 DISPATCH TO 'compute-1'", options)));
        control::DdsMessage response{};
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_analyzed()) << response.DebugString();
        ASSERT_TRUE(stream->Write(execute(ticket())));
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
        if (handling == conversion::ERROR) {
            ASSERT_TRUE(response.has_error()) << response.DebugString();
            EXPECT_EQ(response.error().code(), control::EXECUTION_FAILED);
            continue;
        }
        ASSERT_TRUE(response.has_complete()) << response.DebugString();
        auto batches = decode(scratchpad().bytes());
        ASSERT_EQ(batches.size(), 1);
        ASSERT_EQ(batches[0]->num_rows(), 1);
        EXPECT_TRUE(batches[0]->column(0)->IsNull(0));
    }
}

TEST_F(dds_grpc_service_test, rejects_invalid_type_conversion) {
    conversion unsupported{};
    auto* mapping = unsupported.add_type_mappings();
    mapping->set_sql_type(conversion::INT8);
    mapping->set_arrow_type(conversion::UTF8);
    conversion unknown_column{};
    auto* column = unknown_column.add_column_mappings();
    column->set_column("missing");
    column->set_arrow_type(conversion::INT64);

    for (auto const& options : {unsupported, unknown_column}) {
        ::grpc::ClientContext context{};
        auto stream = open(context);
        ASSERT_TRUE(stream->Write(analyze("SELECT customer_id FROM orders DISPATCH TO 'compute-1'", options)));
        control::DdsMessage response{};
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_error()) << response.DebugString();
        EXPECT_EQ(response.error().code(), control::SQL_ANALYSIS_FAILED);
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
    }
}

TEST_F(dds_grpc_service_test, rejects_missing_or_incorrect_credential) {
    require_credential_ = true;
    {
        ::grpc::ClientContext context{};
        auto stream = connect(context);
        control::SchedulerMessage open{};
        open.mutable_open()->set_scheduler_id("scheduler-1");
        open.mutable_open()->set_job_id(std::string{job_id});
        ASSERT_TRUE(stream->Write(open));
        control::DdsMessage response{};
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_error()) << response.DebugString();
        EXPECT_EQ(response.error().code(), control::AUTHENTICATION_FAILED);
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
    }
    for (auto const* token : {"wrong", "broken"}) {
        ::grpc::ClientContext context{};
        control::DdsMessage response{};
        auto stream = open_with_token(context, token, response);
        ASSERT_TRUE(response.has_error()) << response.DebugString();
        EXPECT_EQ(response.error().code(), control::AUTHENTICATION_FAILED);
        EXPECT_EQ(response.error().message().find(token), std::string::npos) << "the credential must not be reported";
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
    }
}

TEST_F(dds_grpc_service_test, authorizes_table_access_of_authenticated_user) {
    execute_statement("GRANT SELECT ON TABLE orders TO user1");
    struct expectation {
        char const* token;
        bool allowed;
    };
    for (auto [token, allowed] : {
             expectation{.token = "admin", .allowed = true},
             expectation{.token = "user1", .allowed = true},
             expectation{.token = "user2", .allowed = false},
         }) {
        ::grpc::ClientContext context{};
        control::DdsMessage response{};
        auto stream = open_with_token(context, token, response);
        ASSERT_TRUE(response.has_accepted()) << token << ": " << response.DebugString();
        ASSERT_TRUE(stream->Write(analyze("SELECT order_id FROM orders DISPATCH TO 'compute-1'")));
        ASSERT_TRUE(stream->Read(&response));
        ASSERT_TRUE(response.has_analyzed()) << token << ": " << response.DebugString();
        ASSERT_TRUE(stream->Write(execute(ticket())));
        ASSERT_TRUE(stream->Read(&response));
        if (allowed) {
            EXPECT_TRUE(response.has_complete()) << token << ": " << response.DebugString();
        } else {
            ASSERT_TRUE(response.has_error()) << token << ": " << response.DebugString();
            EXPECT_EQ(response.error().code(), control::EXECUTION_FAILED);
        }
        ASSERT_TRUE(stream->WritesDone());
        EXPECT_TRUE(stream->Finish().ok());
    }
}

}  // namespace
}  // namespace jogasaki::dispatch::grpc_adapter
