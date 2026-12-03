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
#include <gtest/gtest.h>
#include <future>
#include <jogasaki/dispatch/jogasaki_backend.h>
#include <jogasaki/dispatch/grpc_transfer.h>
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include "tsurugi/dispatch/transfer.grpc.pb.h"
#include "jogasaki/api/api_test_base.h"

namespace jogasaki::dispatch {
// Only the compiler's distribution descriptor and the receiving scratchpad are substitutes.
// SQL prepare/resolve/execute, TX, IPC serialization and the sending gRPC client are real.
class dds_backend_test : public ::testing::Test, public testing::api_test_base {
public:
    bool to_explain() override { return false; }
    class receiver final : public shared::ScratchpadTransfer::Service {
    public:
        std::string bytes;
        bool reject{};
        grpc::Status Send(grpc::ServerContext*, grpc::ServerReader<shared::TransferFrame>* reader,
                          shared::TransferResult* result) override {
            shared::TransferFrame frame;
            if(!reader->Read(&frame) || !frame.has_ticket()) return {grpc::StatusCode::INVALID_ARGUMENT,"ticket required"};
            while(reader->Read(&frame)) {
                if(!frame.has_arrow_ipc()) return {grpc::StatusCode::INVALID_ARGUMENT,"IPC required"};
                bytes+=frame.arrow_ipc();
            }
            result->set_accepted(!reject);
            return grpc::Status::OK;
        }
    } peer;
    std::unique_ptr<grpc::Server> server;
    std::shared_ptr<jogasaki_backend> backend;
    wire::Execute request;
    void SetUp() override {
        db_setup();
        execute_statement("CREATE TABLE orders(customer_id BIGINT, order_id BIGINT PRIMARY KEY, amount INT)");
        execute_statement("INSERT INTO orders VALUES (1, 10, 150), (2, 20, 50), (1, 30, NULL)");
        grpc::ServerBuilder builder;
        int port=0;
        builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        builder.RegisterService(&peer); server=builder.BuildAndStart(); ASSERT_NE(server,nullptr);
        auto* ticket=request.mutable_ticket();
        ticket->set_job_id("j"); ticket->set_source_dds_id("dds"); ticket->set_destination_symbol("compute-1");
        ticket->set_scratchpad_endpoint("127.0.0.1:"+std::to_string(port));
        backend=std::make_shared<jogasaki_backend>(
            [this] { return std::shared_ptr<api::database>(db_.get(),[](api::database*){}); },
            [](std::string const& sql) {
                // Fixed compiler-owner fixture. This is not a DDS-local parser.
                if(sql == "SELECT customer_id, order_id, amount FROM orders WHERE amount >= 100 DISPATCH PARTITION BY customer_id TO 'compute-1'")
                    return distribution{"SELECT customer_id, order_id, amount FROM orders WHERE amount >= 100","compute-1",{0},{}};
                return distribution{sql,"compute-1",{0},{}};
            },
            open_grpc_transfer);
    }
    // Blocking helpers belong only in tests; the production backend is callback-based.
    std::unique_ptr<plan> analyze(std::string sql, cancellation const& cancel) {
        auto result = std::make_shared<std::promise<std::unique_ptr<plan>>>();
        backend->analyze(std::move(sql), cancel, [result](std::unique_ptr<plan> p, std::exception_ptr e) {
            if (e) result->set_exception(e); else result->set_value(std::move(p));
        });
        return result->get_future().get();
    }
    void execute(plan& p, wire::Execute request, cancellation& cancel) {
        auto result = std::make_shared<std::promise<void>>();
        backend->execute(p, std::move(request), cancel, [result](std::exception_ptr e) {
            if (e) result->set_exception(e); else result->set_value();
        });
        result->get_future().get();
    }
    void TearDown() override { backend.reset(); server->Shutdown(); server.reset(); db_teardown(); }
};
TEST_F(dds_backend_test, executes_sql_and_sends_actual_filtered_rows) {
    cancellation cancel;
    auto plan=analyze("SELECT customer_id, order_id, amount FROM orders WHERE amount >= 100 DISPATCH PARTITION BY customer_id TO 'compute-1'",cancel);
    ASSERT_FALSE(plan->result.metadata().arrow_schema().empty());
    execute(*plan,request,cancel);
    auto reader=arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(peer.bytes))).ValueOrDie();
    auto batch=reader->Next().ValueOrDie(); ASSERT_NE(batch,nullptr);
    ASSERT_EQ(batch->num_rows(),1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(0))->Value(0),1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(1))->Value(0),10);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int32Array>(batch->column(2))->Value(0),150);
    EXPECT_EQ(reader->Next().ValueOrDie(),nullptr);
}
TEST_F(dds_backend_test, real_compiler_rejects_unknown_column_before_transfer) {
    cancellation cancel;
    EXPECT_THROW(analyze("SELECT missing_column FROM orders",cancel),std::runtime_error);
    EXPECT_TRUE(peer.bytes.empty());
}
TEST_F(dds_backend_test, receiver_rejection_is_execution_failure) {
    cancellation cancel;
    auto plan=analyze("SELECT customer_id FROM orders",cancel);
    peer.reject=true;
    EXPECT_THROW(execute(*plan,request,cancel),std::runtime_error);
}
TEST_F(dds_backend_test, explicit_cancel_before_execution_does_not_send_data) {
    cancellation cancel;
    auto plan=analyze("SELECT customer_id FROM orders",cancel);
    cancel.request();
    EXPECT_THROW(execute(*plan,request,cancel),std::runtime_error);
    EXPECT_TRUE(peer.bytes.empty());
}
TEST_F(dds_backend_test, control_rpc_runs_jogasaki_and_completes_after_transfer) {
    service dds("dds",backend);
    grpc::ServerBuilder builder; int port=0;
    builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
    builder.RegisterService(&dds); auto control_server=builder.BuildAndStart();
    ASSERT_NE(control_server,nullptr);
    auto stub=wire::DataDispatchService::NewStub(grpc::CreateChannel("127.0.0.1:"+std::to_string(port),grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(10)); // Test hang guard only.
    auto call=stub->Run(&context);
    struct cleanup {
        grpc::ClientContext& context;
        grpc::Server& server;
        ~cleanup() { context.TryCancel(); server.Shutdown(std::chrono::system_clock::now()); }
    } guard{context,*control_server};
    wire::SchedulerMessage in; wire::DdsMessage out;
    in.mutable_open()->set_job_id("j"); in.mutable_open()->set_scheduler_id("s");
    ASSERT_TRUE(call->Write(in)); ASSERT_TRUE(call->Read(&out)); ASSERT_TRUE(out.has_accepted());
    in.Clear(); in.mutable_analyze()->set_sql("SELECT customer_id FROM orders WHERE order_id = 10");
    ASSERT_TRUE(call->Write(in)); ASSERT_TRUE(call->Read(&out)); ASSERT_TRUE(out.has_analyzed());
    ASSERT_FALSE(out.analyzed().metadata().arrow_schema().empty());
    in.Clear(); *in.mutable_execute()=request;
    ASSERT_TRUE(call->Write(in)); ASSERT_TRUE(call->Read(&out)); ASSERT_TRUE(out.has_complete());
    call->WritesDone(); EXPECT_FALSE(call->Read(&out)); EXPECT_TRUE(call->Finish().ok());
    auto reader=arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(peer.bytes))).ValueOrDie();
    auto batch=reader->Next().ValueOrDie(); ASSERT_NE(batch,nullptr); ASSERT_EQ(batch->num_rows(),1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(0))->Value(0),1);
    EXPECT_EQ(reader->Next().ValueOrDie(),nullptr);
}

TEST_F(dds_backend_test, heartbeat_responds_while_real_scheduler_runs_analysis) {
    std::promise<void> entered, resume;
    auto released = resume.get_future().share();
    backend = std::make_shared<jogasaki_backend>(
        [this] { return std::shared_ptr<api::database>(db_.get(), [](api::database*){}); },
        [&entered, released](std::string const& sql) {
            entered.set_value();
            released.wait(); // Only the compiler-owner fixture is paused.
            return distribution{sql, "compute-1", {0}, {}};
        }, open_grpc_transfer);
    service dds("dds", backend);
    grpc::ServerBuilder builder; int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&dds);
    auto control_server = builder.BuildAndStart(); ASSERT_NE(control_server, nullptr);
    auto stub = wire::DataDispatchService::NewStub(grpc::CreateChannel(
        "127.0.0.1:" + std::to_string(port), grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    auto call = stub->Run(&context);
    struct cleanup {
        std::promise<void>& resume;
        grpc::ClientContext& context;
        grpc::Server& server;
        ~cleanup() { resume.set_value(); context.TryCancel(); server.Shutdown(); }
    } guard{resume, context, *control_server};
    wire::SchedulerMessage in; wire::DdsMessage out;
    in.mutable_open()->set_job_id("j"); in.mutable_open()->set_scheduler_id("s");
    ASSERT_TRUE(call->Write(in)); ASSERT_TRUE(call->Read(&out)); ASSERT_TRUE(out.has_accepted());
    in.Clear(); in.mutable_analyze()->set_sql("SELECT customer_id FROM orders");
    ASSERT_TRUE(call->Write(in));
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(5)), std::future_status::ready);
    in.Clear(); in.mutable_heartbeat()->set_sequence(7);
    ASSERT_TRUE(call->Write(in)); ASSERT_TRUE(call->Read(&out));
    ASSERT_TRUE(out.has_heartbeat_ack()); EXPECT_EQ(out.heartbeat_ack().sequence(), 7);
    // Cleanup releases the compiler and cancels the RPC; it must not free an active analysis.
}

}
