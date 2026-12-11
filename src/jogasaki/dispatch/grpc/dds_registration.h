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

#include <tateyama/framework/environment.h>

namespace jogasaki::api {
class database;
}

namespace jogasaki::dispatch::grpc_adapter {

class dds_grpc_service;

/**
 * @brief registration of the data dispatch service to the Tateyama gRPC server (EXPERIMENTAL)
 * @details The service is enabled by the following properties of the sql section:
 * - dev_data_dispatch_enabled: true to publish the data dispatch service on the gRPC server
 * - dev_data_dispatch_dds_id: the data dispatch service ID used in the transfer tickets
 * - dev_data_dispatch_dummy_compiler: true to use the dummy DISPATCH compiler for internal verification
 *
 * These are temporary properties in the existing sql section, because the default configuration of
 * tateyama-bootstrap has no section for the data dispatch service yet. The server logs them as unknown
 * properties. They should move to a dedicated section when the configuration is designed in L3.
 */
class dds_registration {
public:
    dds_registration() = default;
    ~dds_registration();
    dds_registration(dds_registration const&) = delete;
    dds_registration& operator=(dds_registration const&) = delete;
    dds_registration(dds_registration&&) = delete;
    dds_registration& operator=(dds_registration&&) = delete;

    /**
     * @brief registers the data dispatch service if it is enabled
     * @param env the environment in setup phase
     * @param registration the registration of the previous setup, or nullptr
     * @return the registration, or nullptr if the service is disabled
     * @throws std::exception if the configuration is invalid
     */
    static std::shared_ptr<dds_registration> setup(
        tateyama::framework::environment& env,
        std::shared_ptr<dds_registration> registration);

    /**
     * @brief sets the running database
     * @param database the database, or nullptr if it is stopped
     */
    void database(std::shared_ptr<api::database> database) noexcept;

private:
    std::shared_ptr<std::shared_ptr<api::database>> database_{std::make_shared<std::shared_ptr<api::database>>()};
    std::unique_ptr<dds_grpc_service> service_{};
};

}  // namespace jogasaki::dispatch::grpc_adapter
