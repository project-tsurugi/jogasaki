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
#include <jogasaki/dispatch/grpc_transfer.h>
#include "tsurugi/dispatch/transfer.grpc.pb.h"

namespace jogasaki::dispatch {
class dds_transfer_test : public ::testing::Test {
public:
    class receiver final : public shared::ScratchpadTransfer::Service {
    public:
        std::string bytes;
        shared::Ticket ticket;
        bool accept=true;
        std::promise<void> opened;
        grpc::Status Send(grpc::ServerContext*,grpc::ServerReader<shared::TransferFrame>* r,shared::TransferResult* result) override {
            shared::TransferFrame f;
            if(!r->Read(&f) || !f.has_ticket()) return {grpc::StatusCode::INVALID_ARGUMENT,"ticket"};
            ticket=f.ticket(); opened.set_value();
            while(r->Read(&f)) { if(!f.has_arrow_ipc()) return {grpc::StatusCode::INVALID_ARGUMENT,"payload"}; bytes+=f.arrow_ipc(); }
            result->set_accepted(accept); return grpc::Status::OK;
        }
    } peer;
    std::unique_ptr<grpc::Server> server;
    shared::Ticket ticket;
    void SetUp() override {
        grpc::ServerBuilder b; int port=0;
        b.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);
        b.RegisterService(&peer); server=b.BuildAndStart(); ASSERT_NE(server,nullptr);
        ticket.set_job_id("j"); ticket.set_source_dds_id("dds"); ticket.set_destination_symbol("compute-1");
        ticket.set_scratchpad_endpoint("127.0.0.1:"+std::to_string(port));
    }
    void TearDown() override { server->Shutdown(); }
};
TEST_F(dds_transfer_test, ticket_precedes_chunked_bytes_and_receiver_ack_is_required) {
    cancellation c; auto sink=open_grpc_transfer(ticket,c);
    std::string bytes(200000,'x'); bytes[65536]='\0';
    sink->write(bytes.data(),bytes.size()); sink->finish();
    EXPECT_EQ(peer.bytes,bytes); EXPECT_EQ(peer.ticket.SerializeAsString(),ticket.SerializeAsString());
}
TEST_F(dds_transfer_test, receiver_rejection_is_not_success) {
    peer.accept=false;
    cancellation c; auto sink=open_grpc_transfer(ticket,c);
    EXPECT_THROW(sink->finish(),std::runtime_error);
}
TEST_F(dds_transfer_test, explicit_cancellation_ends_open_transfer) {
    cancellation c; auto sink=open_grpc_transfer(ticket,c);
    ASSERT_EQ(peer.opened.get_future().wait_for(std::chrono::seconds(3)),std::future_status::ready);
    c.request();
    EXPECT_THROW(sink->finish(),std::runtime_error);
}
TEST_F(dds_transfer_test, cancellation_before_transfer_creation_is_not_lost) {
    cancellation c;
    c.request();
    EXPECT_THROW(open_grpc_transfer(ticket, c), std::runtime_error);
}

}
