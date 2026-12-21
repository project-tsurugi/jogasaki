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
#include "database_distributed_query_support.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <utility>

#include <glog/logging.h>

#include <yugawara/aggregate/declaration.h>
#include <yugawara/function/declaration.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/configuration.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_function_id_generator.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/rpc_remote_catalog_fetcher.h>
#include <jogasaki/error_code.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/request_context.h>

namespace jogasaki::api::impl {

namespace {

class enabled_database_distributed_query_support final : public database_distributed_query_support {
public:
    status start(database& db) override {
        remote_server_channels_ = std::make_unique<distributed_query::remote_server_channel_manager>();
        if (! db.configuration()->distributed_query_coordinator_enabled()) {
            return status::ok;
        }
        if (db.configuration()->distributed_query_remote_servers().empty()) {
            LOG_LP(ERROR) << "distributed query coordinator requires at least one remote server";
            return status::err_invalid_argument;
        }
        if (remote_server_channels_->start(db.configuration()->distributed_query_remote_servers()) != error_code::none) {
            LOG_LP(ERROR) << "distributed query coordinator rejected the remote server configuration "
                             "(empty, reserved or duplicate name, or invalid uri or credentials)";
            return status::err_invalid_argument;
        }
        if (auto id = max_local_function_id(db); id >= distributed_query::remote_function_id_generator::minimum_id) {
            LOG_LP(ERROR) << "local function definition ID " << id
                          << " overlaps the ID space of remote function declarations";
            return status::err_invalid_state;
        }
        remote_catalogs_manager_ = std::make_shared<distributed_query::remote_catalog_manager>(
            std::make_shared<distributed_query::rpc_remote_catalog_fetcher>(),
            distributed_query::remote_catalog_manager::default_fetch_timeout,
            remote_function_ids_);
        if (remote_catalogs_manager_->start() != error_code::none) {
            return status::err_unknown;
        }
        return status::ok;
    }

    void shutdown() override {
        if (remote_catalogs_manager_) {
            (void) remote_catalogs_manager_->stop();
        }
        remote_catalogs_manager_.reset();
        if (remote_server_channels_) {
            remote_server_channels_->stop();
        }
    }

    void configure_request_context(request_context& context) override {
        context.remote_catalogs_manager(remote_catalogs_manager_);
        context.remote_server_channels(remote_server_channels_.get());
    }

    distributed_query::remote_server_channel_manager& remote_server_channels() noexcept override {
        return *remote_server_channels_;
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_manager>
    remote_catalogs_manager() const noexcept override {
        return remote_catalogs_manager_;
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_function_id_generator> const&
    remote_function_ids() const noexcept override {
        return remote_function_ids_;
    }

private:
    [[nodiscard]] static std::uint64_t max_local_function_id(database& db) {
        std::uint64_t ret{};
        db.regular_functions()->each([&](std::shared_ptr<yugawara::function::declaration const> const& function) {
            if (function) {
                ret = std::max<std::uint64_t>(ret, function->definition_id());
            }
        });
        db.aggregate_functions()->each([&](std::shared_ptr<yugawara::aggregate::declaration const> const& function) {
            if (function) {
                ret = std::max<std::uint64_t>(ret, function->definition_id());
            }
        });
        return ret;
    }

    std::unique_ptr<distributed_query::remote_server_channel_manager> remote_server_channels_{
        std::make_unique<distributed_query::remote_server_channel_manager>()};
    std::shared_ptr<distributed_query::remote_catalog_manager> remote_catalogs_manager_{};
    // kept across restarts so that IDs held by earlier declarations are never taken again
    std::shared_ptr<distributed_query::remote_function_id_generator> remote_function_ids_{
        std::make_shared<distributed_query::remote_function_id_generator>()};
};

}  // namespace

std::unique_ptr<database_distributed_query_support> create_database_distributed_query_support() {
    return std::make_unique<enabled_database_distributed_query_support>();
}

}  // namespace jogasaki::api::impl
