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
#include "dds_grpc_transfer.h"

#include <algorithm>
#include <cstddef>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include <grpcpp/grpcpp.h>

#include <jogasaki/proto/dispatch/common.pb.h>
#include <jogasaki/proto/dispatch/transfer.grpc.pb.h>

namespace jogasaki::dispatch::grpc_adapter {

namespace shared = ::tsurugi::dispatch::experimental::v1;

void dds_transfer_cancellation::cancel() noexcept {
    std::shared_ptr<::grpc::ClientContext> context{};
    {
        std::lock_guard lock{mutex_};
        cancelled_ = true;
        context = context_;
    }
    if (context) {
        context->TryCancel();
    }
}

bool dds_transfer_cancellation::cancelled() const noexcept {
    std::lock_guard lock{mutex_};
    return cancelled_;
}

bool dds_transfer_cancellation::attach(std::shared_ptr<::grpc::ClientContext> context) noexcept {
    std::lock_guard lock{mutex_};
    if (cancelled_) {
        return false;
    }
    context_ = std::move(context);
    return true;
}

namespace {

constexpr std::size_t max_frame_bytes = 64UL * 1024UL;

class grpc_transfer final : public dds_transfer {
public:
    grpc_transfer(shared::Ticket const& ticket, std::shared_ptr<dds_transfer_cancellation> cancellation) :
        cancellation_(std::move(cancellation)),
        context_(std::make_shared<::grpc::ClientContext>())
    {
        if (ticket.endpoint().empty()) {
            throw std::invalid_argument("scratchpad endpoint is missing in the transfer ticket");
        }
        if (!cancellation_->attach(context_)) {
            throw std::runtime_error("transfer was cancelled");
        }
        ::grpc::ChannelArguments arguments{};
        arguments.SetInt("grpc.enable_retries", 0);
        stub_ = shared::ScratchpadTransfer::NewStub(::grpc::CreateCustomChannel(
            ticket.endpoint(),
            ::grpc::InsecureChannelCredentials(),
            arguments));
        writer_ = stub_->Send(context_.get(), &result_);
        shared::TransferFrame frame{};
        *frame.mutable_ticket() = ticket;
        if (!writer_->Write(frame)) {
            close();
            throw std::runtime_error("scratchpad rejected the transfer ticket");
        }
    }

    ~grpc_transfer() override {
        close();
    }

    grpc_transfer(grpc_transfer const&) = delete;
    grpc_transfer& operator=(grpc_transfer const&) = delete;
    grpc_transfer(grpc_transfer&&) = delete;
    grpc_transfer& operator=(grpc_transfer&&) = delete;

    void write(void const* data, std::size_t size) override {
        std::lock_guard lock{mutex_};
        if (finished_ || cancellation_->cancelled()) {
            throw std::runtime_error("transfer is closed or cancelled");
        }
        auto const* bytes = static_cast<char const*>(data);
        while (size > 0) {
            auto length = std::min(size, max_frame_bytes);
            shared::TransferFrame frame{};
            frame.set_arrow_ipc(bytes, length);
            if (!writer_->Write(frame)) {
                throw std::runtime_error("scratchpad transfer write failed");
            }
            bytes += length;  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
            size -= length;
        }
    }

    void finish() override {
        std::lock_guard lock{mutex_};
        if (finished_) {
            throw std::runtime_error("transfer is already finished");
        }
        bool sent = writer_->WritesDone();
        auto status = writer_->Finish();
        finished_ = true;
        if (!status.ok()) {
            throw std::runtime_error("scratchpad transfer failed: " + status.error_message());
        }
        if (!sent || !result_.accepted() || cancellation_->cancelled()) {
            throw std::runtime_error("scratchpad did not accept the transfer: " + result_.message());
        }
    }

    void close() noexcept override {
        // wakes a writer blocked in Write() on another thread; the stream itself is not thread-safe,
        // so Finish() waits for the writer to leave
        context_->TryCancel();
        std::lock_guard lock{mutex_};
        if (finished_ || !writer_) {
            return;
        }
        finished_ = true;
        (void) writer_->Finish();
    }

private:
    std::shared_ptr<dds_transfer_cancellation> cancellation_;
    std::shared_ptr<::grpc::ClientContext> context_;
    std::unique_ptr<shared::ScratchpadTransfer::Stub> stub_{};
    shared::TransferResult result_{};
    std::unique_ptr<::grpc::ClientWriter<shared::TransferFrame>> writer_{};
    // serializes the stream between the writer thread and the thread that closes the transfer
    std::mutex mutex_{};
    bool finished_{};
};

}  // namespace

std::unique_ptr<dds_transfer> open_dds_grpc_transfer(
    std::string_view serialized_ticket,
    std::shared_ptr<dds_transfer_cancellation> cancellation) {
    if (!cancellation) {
        throw std::invalid_argument("transfer cancellation is required");
    }
    shared::Ticket ticket{};
    if (!ticket.ParseFromString(std::string{serialized_ticket})) {
        throw std::invalid_argument("invalid transfer ticket");
    }
    return std::make_unique<grpc_transfer>(ticket, std::move(cancellation));
}

}  // namespace jogasaki::dispatch::grpc_adapter
