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

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <grpcpp/grpcpp.h>

#include <jogasaki/dispatch/jogasaki_dds_runtime.h>
#include <jogasaki/proto/dispatch/control.grpc.pb.h>

#include "dds_grpc_transfer.h"

namespace jogasaki::api {
class database;
}

namespace jogasaki::dispatch::grpc_adapter {

/**
 * @brief opens a scratchpad transfer for a serialized ticket
 */
using dds_transfer_opener = std::function<std::unique_ptr<dds_transfer>(
    std::string_view,
    std::shared_ptr<dds_transfer_cancellation>)>;

/**
 * @brief provides the running database, or nullptr if it is not running
 */
using dds_database_provider = std::function<std::shared_ptr<api::database>()>;

/**
 * @brief authenticates the client of a control stream with its credential in the connection options
 * @return the authenticated user, or std::nullopt if the credential is missing or invalid
 * @throws std::runtime_error if authentication failed by an error
 */
using dds_authenticator = std::function<std::optional<dds_user>(
    dds_credential_kind,
    std::string_view)>;

/**
 * @brief accepts every client as an administrator, as the endpoints do if authentication is disabled
 */
std::optional<dds_user> dds_without_authentication(dds_credential_kind, std::string_view);

namespace details {

// The callback API has different names in old gRPC (grpc::experimental in 1.30), so the types are taken from
// the generated service instead of being named here.
template <class Service, class Reactor, class Context>
Reactor reactor_of(Reactor* (Service::*)(Context*));

template <class Service, class Reactor, class Context>
Context context_of(Reactor* (Service::*)(Context*));

}  // namespace details

/**
 * @brief the generated callback service of the control protocol
 */
using dds_control_service = ::tsurugi::dispatch::control::v1::DataDispatch::ExperimentalCallbackService;

/**
 * @brief the reactor of a control stream
 */
using dds_control_reactor = decltype(details::reactor_of(&dds_control_service::Run));

/**
 * @brief the server context of a control stream
 */
using dds_control_context = decltype(details::context_of(&dds_control_service::Run));

/**
 * @brief gRPC adapter of the data dispatch service (EXPERIMENTAL)
 * @details Each control stream handles one job. Messages are validated here, and the job is executed by
 * dds_execution_driver and jogasaki_dds_runtime on a dedicated thread per job. Heartbeats are answered
 * independently from SQL progress. This uses the callback gRPC API, because errors are reported by the status
 * of the stream (L3) and the stream must be finished while it is still waiting for the next request.
 * The stream ends right after the terminal response or the error.
 */
class dds_grpc_service final : public dds_control_service {
public:
    /**
     * @brief creates a new object
     * @param dds_id the data dispatch service ID
     * @param database the running database provider
     * @param analyzer the DISPATCH compiler boundary
     * @param transfer the scratchpad transfer boundary
     * @param authenticator authenticates the client when the control stream is opened
     */
    dds_grpc_service(
        std::string dds_id,
        dds_database_provider database,
        dds_distribution_analyzer analyzer,
        dds_transfer_opener transfer = open_dds_grpc_transfer,
        dds_authenticator authenticator = dds_without_authentication);

    dds_control_reactor* Run(dds_control_context* context) override;

    /**
     * @brief shared configuration of the sessions
     */
    struct configuration {
        std::string dds_id{};
        dds_database_provider database{};
        dds_distribution_analyzer analyzer{};
        dds_transfer_opener transfer{};
        dds_authenticator authenticator{};
    };

private:
    std::shared_ptr<configuration const> configuration_{};
};

}  // namespace jogasaki::dispatch::grpc_adapter
