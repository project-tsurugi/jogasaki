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
#include "grpc_transfer.h"
#include "tsurugi/dispatch/transfer.grpc.pb.h"
#include <algorithm>
#include <stdexcept>

namespace jogasaki::dispatch {
namespace {
class grpc_transfer final : public transfer {
    cancellation const& cancel_;
    grpc::ClientContext& context_;
    std::unique_ptr<shared::ScratchpadTransfer::Stub> stub_;
    shared::TransferResult result_;
    std::unique_ptr<grpc::ClientWriter<shared::TransferFrame>> writer_;
    bool finished_{};
public:
    grpc_transfer(shared::Ticket const& ticket,cancellation& cancel) : cancel_(cancel), context_(cancel.transfer_context()) {
        if(ticket.scratchpad_endpoint().empty()) throw std::invalid_argument("scratchpad endpoint missing");
        grpc::ChannelArguments args;
        args.SetInt("grpc.enable_retries",0);
        stub_=shared::ScratchpadTransfer::NewStub(grpc::CreateCustomChannel(ticket.scratchpad_endpoint(),grpc::InsecureChannelCredentials(),args));
        // Explicit cancellation wakes blocked gRPC writes. No new deadline/keepalive policy.
        try {
            writer_=stub_->Send(&context_,&result_);
            shared::TransferFrame frame; *frame.mutable_ticket()=ticket;
            if(!writer_->Write(frame)) throw std::runtime_error("scratchpad rejected transfer");
        } catch (...) {
            context_.TryCancel();
            if(writer_) writer_->Finish();
            throw;
        }
    }
    ~grpc_transfer() override {
        if(!finished_) { context_.TryCancel(); writer_->Finish(); }
    }
    void write(void const* data,std::size_t size) override {
        if(finished_ || cancel_.load()) throw std::runtime_error("transfer closed/cancelled");
        auto* bytes=static_cast<char const*>(data);
        while(size) {
            auto n=std::min<std::size_t>(size,64*1024);
            shared::TransferFrame frame; frame.set_arrow_ipc(bytes,n);
            if(!writer_->Write(frame)) throw std::runtime_error("scratchpad write failed");
            bytes+=n; size-=n;
        }
    }
    void finish() override {
        if(finished_) throw std::runtime_error("transfer already finished");
        bool sent=writer_->WritesDone();
        auto status=writer_->Finish(); finished_=true;
        if(!sent || !status.ok() || !result_.accepted() || cancel_.load()) throw std::runtime_error("scratchpad transfer failed");
    }
};
}
std::unique_ptr<transfer> open_grpc_transfer(shared::Ticket const& t,cancellation& c) {
    return std::make_unique<grpc_transfer>(t,c);
}
}
