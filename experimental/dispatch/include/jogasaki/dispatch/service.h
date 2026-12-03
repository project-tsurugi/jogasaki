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
#pragma once
#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <string>
#include <grpcpp/grpcpp.h>
#include "tsurugi/dispatch/control.grpc.pb.h"

namespace jogasaki::dispatch {
namespace wire = ::tsurugi::dispatch::control::v1;
namespace shared = ::tsurugi::dispatch::experimental::v1;

// One transfer context per job, fixed before any RPC can request cancellation.
class cancellation {
public:
    bool load() const noexcept { return requested_.load(); }
    void request() {
        requested_.store(true);
        transfer_context_.TryCancel();
    }
    grpc::ClientContext& transfer_context() noexcept { return transfer_context_; }
private:
    std::atomic_bool requested_{false};
    grpc::ClientContext transfer_context_{};
};

// The real compiler integration owns its executable plan here. No SQL parser substitute.
struct plan {
    virtual ~plan() = default;
    wire::Analyzed result{};
};
class backend {
public:
    virtual ~backend() = default;
    using analysis_done = std::function<void(std::unique_ptr<plan>, std::exception_ptr)>;
    using execution_done = std::function<void(std::exception_ptr)>;
    // Completion is called exactly once, possibly inline. Do not throw after acceptance.
    // Callers retain the backend, plan and cancellation through the completion callback.
    virtual void analyze(std::string, cancellation const&, analysis_done) = 0;
    virtual void execute(plan&, wire::Execute, cancellation&, execution_done) = 0;
};
class service final : public wire::DataDispatchService::CallbackService {
public:
    service(std::string dds_id, std::shared_ptr<backend> implementation);
    ::grpc::ServerBidiReactor<wire::SchedulerMessage, wire::DdsMessage>* Run(
        ::grpc::CallbackServerContext*) override;
private:
    std::string dds_id_;
    std::shared_ptr<backend> backend_;
};
} // namespace jogasaki::dispatch
