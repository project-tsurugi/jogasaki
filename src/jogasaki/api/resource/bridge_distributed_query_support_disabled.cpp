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

#include <exception>
#include <memory>

#include <glog/logging.h>

#include <tateyama/api/configuration.h>

#include <jogasaki/configuration.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>

namespace jogasaki::api::resource {

namespace {

class disabled_bridge_distributed_query_support final : public bridge_distributed_query_support {
public:
    bool setup(tateyama::api::configuration::whole& cfg) override {
        try {
            auto remote = cfg.get_section("distributed_query_remote");
            auto const enabled = remote != nullptr && remote->get<bool>("enabled").value_or(false);
            LOG_LP(INFO) << "distributed_query_remote.enabled=" << enabled;
            if (enabled) {
                LOG_LP(ERROR) << "distributed query requires ENABLE_GRPC=ON";
                return false;
            }
            return true;
        } catch (std::exception const& e) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_remote.enabled: " << e.what();
            return false;
        }
    }

    bool start(tateyama::framework::environment&, api::database&, configuration const&, bool&) override {
        return true;
    }

    void shutdown() noexcept override {}

    bool process_config(
        std::shared_ptr<configuration>&,
        tateyama::api::configuration::whole&,
        bool coordinator_enabled) override
    {
        if (coordinator_enabled) {
            LOG_LP(ERROR) << "distributed query requires ENABLE_GRPC=ON";
            return false;
        }
        return true;
    }
};

}  // namespace

std::unique_ptr<bridge_distributed_query_support> create_bridge_distributed_query_support() {
    return std::make_unique<disabled_bridge_distributed_query_support>();
}

}  // namespace jogasaki::api::resource
