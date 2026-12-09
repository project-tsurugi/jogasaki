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
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <jogasaki/distributed_query/remote_server_configuration.h>
#include <jogasaki/error_code.h>

namespace grpc {
class ChannelInterface;
} // namespace grpc

namespace tateyama::metrics {
class metrics_store;
} // namespace tateyama::metrics

namespace jogasaki::distributed_query {

class remote_server_channel_manager {
public:
    remote_server_channel_manager() = default;
    ~remote_server_channel_manager() = default;

    remote_server_channel_manager(remote_server_channel_manager const&) = delete;
    remote_server_channel_manager& operator=(remote_server_channel_manager const&) = delete;
    remote_server_channel_manager(remote_server_channel_manager&&) = delete;
    remote_server_channel_manager& operator=(remote_server_channel_manager&&) = delete;

    [[nodiscard]] error_code start(std::vector<remote_server_configuration> const& configurations);

    /**
     * @brief returns the channel registered for the remote server
     * @param remote_server_name the registered remote server name
     * @return the channel, or an empty shared pointer if the name is not registered
     * @note the caller serializes start() and stop() against this function. Multiple calls to this function may
     * run concurrently while the registered channels remain unchanged. A returned channel remains valid while
     * the caller retains its shared pointer, including after stop().
     */
    [[nodiscard]] std::shared_ptr<grpc::ChannelInterface> find_channel(std::string_view remote_server_name) const;

    void stop() noexcept;

    // Register during framework start, before calls can be accepted.
    void register_metrics(tateyama::metrics::metrics_store& store) const;

    struct channel_statistics {
        std::atomic_uint64_t channels{};
        std::atomic_uint64_t acquisitions{};
        std::atomic_uint64_t failures{};
    };

    [[nodiscard]] std::shared_ptr<channel_statistics const> statistics() const noexcept {
        return statistics_;
    }

private:
    std::shared_ptr<channel_statistics> statistics_{std::make_shared<channel_statistics>()};
    std::unordered_map<std::string, std::shared_ptr<grpc::ChannelInterface>> channels_{};
};

} // namespace jogasaki::distributed_query
