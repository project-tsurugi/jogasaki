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

#include <memory>
#include <mutex>
#include <string_view>

#include <jogasaki/dispatch/dds_transfer.h>

namespace grpc {
class ClientContext;
}

namespace jogasaki::dispatch::grpc_adapter {

/**
 * @brief thread-safe cancellation of the scratchpad transfer of one job
 * @details cancel() wakes a transfer blocked in a gRPC call. A transfer opened after cancel() fails immediately.
 */
class dds_transfer_cancellation {
public:
    /**
     * @brief requests cancellation
     */
    void cancel() noexcept;

    /**
     * @brief returns whether cancellation was requested
     * @return true if cancellation was requested
     */
    [[nodiscard]] bool cancelled() const noexcept;

    /**
     * @brief attaches the gRPC context of the current transfer
     * @param context the context
     * @return false if cancellation was already requested
     */
    bool attach(std::shared_ptr<::grpc::ClientContext> context) noexcept;

private:
    mutable std::mutex mutex_{};
    bool cancelled_{};
    std::shared_ptr<::grpc::ClientContext> context_{};
};

/**
 * @brief opens a scratchpad transfer over gRPC client streaming
 * @param serialized_ticket serialized tsurugi.dispatch.experimental.v1.Ticket
 * @param cancellation the job cancellation
 * @return the transfer
 * @throws std::exception if the transfer cannot be opened
 */
std::unique_ptr<dds_transfer> open_dds_grpc_transfer(
    std::string_view serialized_ticket,
    std::shared_ptr<dds_transfer_cancellation> cancellation);

}  // namespace jogasaki::dispatch::grpc_adapter
