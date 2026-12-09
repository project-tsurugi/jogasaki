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

#include <chrono>
#include <memory>
#include <string>

#include <jogasaki/distributed_query/remote_catalog_information.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/error_code.h>

namespace jogasaki::distributed_query {

/**
 * @brief GetRemoteCatalog client (L3-07) used by remote_catalog_manager for CREATE FOREIGN CATALOG.
 * @details Sends one request over the given channel with the manager's deadline, validates and reassembles the
 * stream, and decodes the complete catalog. The result is set only if the stream ended with OK and every
 * fragment and the decoded catalog were valid; otherwise all received fragments are discarded.
 */
class rpc_remote_catalog_fetcher : public remote_catalog_fetcher {
public:
    /**
     * @return error_code::none, or the error code of the failure, which is also set to failure if not null:
     * the code mapped from the gRPC status by classify_remote_rpc_error(),
     * or the code of a wire contract violation detected here
     */
    [[nodiscard]] error_code fetch(
        remote_catalog_reference const& reference,
        std::shared_ptr<grpc::ChannelInterface> const& channel,
        std::chrono::system_clock::time_point deadline,
        remote_catalog_information& result,
        std::string& diagnostic,
        std::shared_ptr<error::error_info>* failure) override;
};

}  // namespace jogasaki::distributed_query
