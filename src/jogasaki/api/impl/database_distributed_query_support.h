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

#include <jogasaki/status.h>

namespace jogasaki {
class request_context;
}

namespace jogasaki::distributed_query {
class remote_catalog_manager;
class remote_function_id_generator;
class remote_server_channel_manager;
}

namespace jogasaki::api::impl {

class database;

/**
 * @brief the distributed query resources owned by a database.
 * @details The implementation depends on gRPC, so that the build without gRPC links a variant that owns nothing and
 * rejects the coordinator role.
 */
class database_distributed_query_support {
public:
    database_distributed_query_support() = default;
    virtual ~database_distributed_query_support() = default;
    database_distributed_query_support(database_distributed_query_support const&) = delete;
    database_distributed_query_support& operator=(database_distributed_query_support const&) = delete;
    database_distributed_query_support(database_distributed_query_support&&) = delete;
    database_distributed_query_support& operator=(database_distributed_query_support&&) = delete;

    /**
     * @brief starts the resources of the coordinator role if the configuration enables it
     * @param db the database being started
     * @return status::ok on success, or if the coordinator role is disabled
     * @return any other status if the configuration is rejected or a resource fails to start
     */
    virtual status start(database& db) = 0;

    /**
     * @brief releases the resources. It can be called repeatedly, and after a failed start.
     */
    virtual void shutdown() = 0;

    /**
     * @brief hands the resources to a request, so that foreign catalog statements can use them
     * @param context the request context to configure
     */
    virtual void configure_request_context(request_context& context) = 0;

    /**
     * @return the channels to the configured remote servers
     */
    [[nodiscard]] virtual distributed_query::remote_server_channel_manager& remote_server_channels() noexcept = 0;

    /**
     * @return the remote catalog manager, or nullptr if the coordinator role is not running
     */
    [[nodiscard]] virtual std::shared_ptr<distributed_query::remote_catalog_manager>
    remote_catalogs_manager() const noexcept = 0;

    /**
     * @return the generator of coordinator-side definition IDs of remote function declarations
     */
    [[nodiscard]] virtual std::shared_ptr<distributed_query::remote_function_id_generator> const&
    remote_function_ids() const noexcept = 0;
};

/**
 * @return the variant for this build
 */
[[nodiscard]] std::unique_ptr<database_distributed_query_support> create_database_distributed_query_support();

}  // namespace jogasaki::api::impl
