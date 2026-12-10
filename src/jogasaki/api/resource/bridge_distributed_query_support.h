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

namespace tateyama::api::configuration {
class whole;
}

namespace tateyama::framework {
class environment;
}

namespace jogasaki {
class configuration;
}

namespace jogasaki::api {
class database;
}

namespace jogasaki::api::resource {

class bridge_distributed_query_support {
public:
    bridge_distributed_query_support() = default;
    virtual ~bridge_distributed_query_support() = default;
    bridge_distributed_query_support(bridge_distributed_query_support const&) = delete;
    bridge_distributed_query_support& operator=(bridge_distributed_query_support const&) = delete;
    bridge_distributed_query_support(bridge_distributed_query_support&&) = delete;
    bridge_distributed_query_support& operator=(bridge_distributed_query_support&&) = delete;

    /**
     * @brief validates resource-level distributed query configuration
     * @param cfg the whole server configuration
     * @return true if the configuration is valid for this build
     */
    virtual bool setup(tateyama::api::configuration::whole& cfg) = 0;

    /**
     * @brief starts resource-level distributed query integration
     * @param env the framework environment
     * @param db the started database
     * @param cfg the Jogasaki configuration
     * @param started database lifecycle state, cleared when startup rollback succeeds
     * @return true on success
     */
    virtual bool start(
        tateyama::framework::environment& env,
        api::database& db,
        configuration const& cfg,
        bool& started) = 0;

    /**
     * @brief releases resource-level distributed query integration
     */
    virtual void shutdown() noexcept = 0;

    /**
     * @brief applies coordinator-side distributed query configuration
     * @param ret the destination Jogasaki configuration
     * @param cfg the whole server configuration
     * @param coordinator_enabled whether coordinator mode is enabled
     * @return true if the configuration is valid
     */
    virtual bool process_config(
        std::shared_ptr<configuration>& ret,
        tateyama::api::configuration::whole& cfg,
        bool coordinator_enabled) = 0;
};

/**
 * @brief creates the distributed query support for the selected build configuration
 * @return the support object
 */
[[nodiscard]] std::unique_ptr<bridge_distributed_query_support> create_bridge_distributed_query_support();

}  // namespace jogasaki::api::resource
