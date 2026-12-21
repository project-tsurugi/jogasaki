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
#include "bridge_distributed_query_support.h"

#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/algorithm/string/predicate.hpp>
#include <glog/logging.h>

#include <tateyama/api/configuration.h>
#include <tateyama/framework/environment.h>
#include <tateyama/framework/repository.h>
#include <tateyama/grpc/distributed_query/service_adapter.h>
#include <tateyama/metrics/metrics_store.h>

#include <jogasaki/api/database.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/configuration.h>
#include <jogasaki/distributed_query/local_catalog_handler.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_process_handler.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/remote_server_configuration_validation.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/status.h>

namespace jogasaki::api::resource {

namespace {

[[nodiscard]] std::optional<std::filesystem::path> resolve_root_certificate_path(
    tateyama::api::configuration::whole& cfg,
    std::string_view value)
{
    std::filesystem::path path{std::string{value}};
    if (path.is_absolute()) {
        return path;
    }
    if (auto base = cfg.base_path(); base) {
        return *base / path;
    }
    LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert contains relative path \""
                  << value << "\" but the configuration base path is empty";
    return std::nullopt;
}

[[nodiscard]] std::optional<std::string> read_root_certificate(
    tateyama::api::configuration::whole& cfg,
    std::string_view value)
{
    auto path = resolve_root_certificate_path(cfg, value);
    if (! path) {
        return std::nullopt;
    }
    std::ifstream input{*path, std::ios::binary};
    if (! input) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert file is not readable: "
                      << path->string();
        return std::nullopt;
    }
    std::string contents{
        std::istreambuf_iterator<char>{input},
        std::istreambuf_iterator<char>{}
    };
    if (contents.empty()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert file is empty: "
                      << path->string();
        return std::nullopt;
    }
    return contents;
}

template <class T, class Client>
void expand_scalar_default(
    std::vector<T>& values,
    Client const& configured_client,
    char const* key,
    std::size_t count)
{
    if (configured_client && ! configured_client->template get_optional<std::string>(key) && values.size() == 1) {
        T const default_value = values.front();
        values.assign(count, default_value);
    }
}

bool set_root_certificate(
    tateyama::api::configuration::whole& cfg,
    std::string const& value,
    distributed_query::remote_server_configuration& remote_server)
{
    if (boost::algorithm::iequals(value, "grpc_default")) {
        remote_server.root_certificate = distributed_query::root_certificate_source::grpc_default_roots;
        return true;
    }
    auto pem = read_root_certificate(cfg, value);
    if (! pem) {
        return false;
    }
    remote_server.root_certificate = distributed_query::root_certificate_source::pem;
    remote_server.pem_root_certs = std::move(*pem);
    return true;
}

bool valid_remote_server_names(std::vector<std::string> const& names) {
    std::unordered_set<std::string> seen_names{};
    for (auto const& name : names) {
        if (! distributed_query::valid_remote_catalog_identifier(name)) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name contains an invalid identifier";
            return false;
        }
        // the local location is the coordinator itself (L3-03)
        if (name == distributed_query::local_location_name) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name must not be local";
            return false;
        }
        if (! seen_names.emplace(name).second) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name contains a duplicate name:" << name;
            return false;
        }
    }
    return true;
}

bool process_distributed_query_client_config(
    std::shared_ptr<configuration>& ret,
    tateyama::api::configuration::whole& cfg)
{
    auto section = cfg.get_section("distributed_query_client");
    if (section == nullptr) {
        return true;
    }
    auto names = section->get_vector<std::string>("name", "|");
    auto uris = section->get_vector<std::string>("uri", "|");
    if (! names && ! uris) {
        return true;
    }
    if (! names || ! uris) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name and uri must be specified together";
        return false;
    }
    if (names->size() == 1 && uris->size() == 1 && names->front().empty() && uris->front().empty()) {
        return true;
    }
    if (names->size() != uris->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name and uri count mismatch";
        return false;
    }

    auto const configured_client = cfg.get_ptree().get_child_optional("distributed_query_client");
    auto secure_values = section->get_vector<bool>("secure", "|").value_or(std::vector<bool>(names->size(), false));
    expand_scalar_default(secure_values, configured_client, "secure", names->size());
    if (secure_values.size() != names->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.secure count mismatch";
        return false;
    }
    auto root_cert_values = section->get_vector<std::string>("root_cert", "|")
        .value_or(std::vector<std::string>(names->size(), "grpc_default"));
    expand_scalar_default(root_cert_values, configured_client, "root_cert", names->size());
    if (root_cert_values.size() != names->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert count mismatch";
        return false;
    }

    std::vector<distributed_query::remote_server_configuration> remote_servers{};
    remote_servers.reserve(names->size());
    if (! valid_remote_server_names(*names)) {
        return false;
    }
    for (std::size_t i = 0; i < names->size(); ++i) {
        if ((*uris)[i].empty() || ! distributed_query::valid_remote_server_uri((*uris)[i], secure_values[i])) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.uri contains unsupported value: scheme="
                          << distributed_query::remote_server_uri_scheme((*uris)[i]);
            return false;
        }
        distributed_query::remote_server_configuration remote_server{
            (*names)[i],
            (*uris)[i],
            secure_values[i],
            distributed_query::root_certificate_source::none,
            {},
        };
        if (remote_server.secure && ! set_root_certificate(cfg, root_cert_values[i], remote_server)) {
            return false;
        }
        remote_servers.emplace_back(std::move(remote_server));
    }
    ret->distributed_query_remote_servers(std::move(remote_servers));
    return true;
}

class enabled_bridge_distributed_query_support final : public bridge_distributed_query_support {
public:
    bool setup(tateyama::api::configuration::whole& cfg) override {
        try {
            auto remote = cfg.get_section("distributed_query_remote");
            remote_enabled_ = remote != nullptr && remote->get<bool>("enabled").value_or(false);
            LOG_LP(INFO) << "distributed_query_remote.enabled=" << remote_enabled_;
            return true;
        } catch (std::exception const& e) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_remote.enabled: " << e.what();
            return false;
        }
    }

    bool start(
        tateyama::framework::environment& env,
        api::database& db,
        configuration const& cfg,
        bool& started) override
    {
        if (cfg.distributed_query_coordinator_enabled()) {
            if (auto* store = tateyama::metrics::find_metrics_store(env)) {
                api::impl::get_impl(db).remote_server_channels().register_metrics(*store);
            }
        }
        if (! remote_enabled_) {
            return true;
        }
        auto adapter = env.resource_repository().find<tateyama::grpc::distributed_query::service_adapter>();
        if (! adapter) {
            LOG_LP(ERROR) << "distributed query remote service adapter is unavailable";
            if (db.stop() == status::ok) {
                started = false;
            }
            return false;
        }
        remote_service_adapter_ = adapter;
        catalog_handler_ = std::make_shared<distributed_query::local_catalog_handler>(db);
        adapter->set_remote_catalog_handler(catalog_handler_);
        remote_process_handler_ = std::make_shared<distributed_query::remote_process_handler>(db);
        adapter->set_remote_process_handler(remote_process_handler_);
        return true;
    }

    void shutdown() noexcept override {
        if (remote_process_handler_ || catalog_handler_) {
            auto adapter = remote_service_adapter_.lock();
            if (adapter && remote_process_handler_) adapter->set_remote_process_handler({});
            if (adapter && catalog_handler_) adapter->set_remote_catalog_handler({});
            remote_process_handler_.reset();
            catalog_handler_.reset();
        }
        remote_service_adapter_.reset();
    }

    bool process_config(
        std::shared_ptr<configuration>& ret,
        tateyama::api::configuration::whole& cfg,
        bool coordinator_enabled) override
    {
        if (! coordinator_enabled) {
            return true;
        }
        if (! process_distributed_query_client_config(ret, cfg)) {
            return false;
        }
        if (ret->distributed_query_remote_servers().empty()) {
            LOG_LP(ERROR) << "distributed_query_coordinator.enabled=true requires at least one remote server";
            return false;
        }
        auto const& servers = ret->distributed_query_remote_servers();
        LOG_LP(INFO) << "distributed query configuration event:validated server_count:" << servers.size();
        for (auto const& server : servers) {
            auto scheme = distributed_query::remote_server_uri_scheme(server.uri);
            LOG_LP(INFO) << "distributed query configuration event:server name:" << server.name
                         << " uri_scheme:" << scheme << " secure:" << std::boolalpha << server.secure;
        }
        return true;
    }

private:
    bool remote_enabled_{};
    std::weak_ptr<tateyama::grpc::distributed_query::service_adapter> remote_service_adapter_{};
    std::shared_ptr<distributed_query::remote_process_handler> remote_process_handler_{};
    std::shared_ptr<distributed_query::local_catalog_handler> catalog_handler_{};
};

}  // namespace

std::unique_ptr<bridge_distributed_query_support> create_bridge_distributed_query_support() {
    return std::make_unique<enabled_bridge_distributed_query_support>();
}

}  // namespace jogasaki::api::resource
