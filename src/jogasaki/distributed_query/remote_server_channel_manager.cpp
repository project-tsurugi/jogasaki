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

#include "remote_server_channel_manager.h"

#include <unordered_set>
#include <utility>

#include <grpcpp/create_channel.h>
#include <grpcpp/channel.h>
#include <grpcpp/security/credentials.h>
#include <tateyama/metrics/metrics_store.h>

#include <jogasaki/distributed_query/remote_server_configuration_validation.h>

namespace jogasaki::distributed_query {

namespace {

// Keep this aligned with the distributed query gRPC service limit in Tateyama.
constexpr int max_message_size = 64 * 1024 * 1024;

[[nodiscard]] std::shared_ptr<grpc::ChannelCredentials> create_credentials(
    remote_server_configuration const& configuration
) {
    if (!configuration.secure) {
        return grpc::InsecureChannelCredentials();
    }
    grpc::SslCredentialsOptions options{};
    if (configuration.root_certificate == root_certificate_source::pem) {
        options.pem_root_certs = configuration.pem_root_certs;
    }
    return grpc::SslCredentials(options);
}

} // namespace

error_code remote_server_channel_manager::start(std::vector<remote_server_configuration> const& configurations) {
    std::unordered_set<std::string> names{};
    for (auto const& configuration : configurations) {
        if (configuration.name.empty() || configuration.name == local_location_name ||
            !names.emplace(configuration.name).second ||
            !valid_remote_server_uri(configuration.uri, configuration.secure) ||
            !valid_remote_server_credentials(configuration)) {
            return error_code::sql_execution_exception;
        }
    }

    grpc::ChannelArguments arguments{};
    arguments.SetMaxSendMessageSize(max_message_size);
    arguments.SetMaxReceiveMessageSize(max_message_size);

    std::unordered_map<std::string, std::shared_ptr<grpc::ChannelInterface>> channels{};
    channels.reserve(configurations.size());
    for (auto const& configuration : configurations) {
        auto channel = grpc::CreateCustomChannel(configuration.uri, create_credentials(configuration), arguments);
        channels.emplace(configuration.name, std::move(channel));
    }

    channels_ = std::move(channels);
    statistics_->channels.store(channels_.size(), std::memory_order_relaxed);
    return error_code::none;
}

std::shared_ptr<grpc::ChannelInterface> remote_server_channel_manager::find_channel(
    std::string_view remote_server_name
) const {
    statistics_->acquisitions.fetch_add(1, std::memory_order_relaxed);
    if (auto it = channels_.find(std::string{remote_server_name}); it != channels_.end()) {
        return it->second;
    }
    statistics_->failures.fetch_add(1, std::memory_order_relaxed);
    return {};
}

void remote_server_channel_manager::stop() noexcept {
    channels_.clear();
    statistics_->channels.store(0, std::memory_order_relaxed);
}

void remote_server_channel_manager::register_metrics(tateyama::metrics::metrics_store& store) const {
    auto stats = statistics_;
    auto add = [&](char const* key, auto reader) {
        // A new database manager replaces this component's previous generation of metrics.
        store.unregister_element(key);
        store.register_item(tateyama::metrics::metrics_metadata{key, key, {}, {}}, std::move(reader));
    };
    add("distributed_query_channels", [stats] {
        return static_cast<double>(stats->channels.load(std::memory_order_relaxed));
    });
    add("distributed_query_channel_acquisitions_total", [stats] {
        return static_cast<double>(stats->acquisitions.load(std::memory_order_relaxed));
    });
    add("distributed_query_channel_failures_total", [stats] {
        return static_cast<double>(stats->failures.load(std::memory_order_relaxed));
    });
}

} // namespace jogasaki::distributed_query
