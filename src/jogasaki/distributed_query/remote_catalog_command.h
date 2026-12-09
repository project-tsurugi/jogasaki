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

#include <string>

#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/error_code.h>

namespace jogasaki::distributed_query {

/**
 * @brief engine-side input of CREATE FOREIGN CATALOG.
 * @details Receives the names and options from takatori::statement::create_foreign_catalog.
 * The flags correspond to if_catalog_not_exists and if_server_exists of its option set.
 */
struct create_foreign_catalog_command {
    remote_catalog_reference reference{};
    bool if_catalog_not_exists{};
    bool if_server_exists{};
};

/**
 * @brief engine-side input of DROP FOREIGN CATALOG.
 * @details Receives the catalog name and options from takatori::statement::drop_foreign_catalog. The flag corresponds to if_catalog_exists.
 */
struct drop_foreign_catalog_command {
    std::string catalog_name{};
    bool if_catalog_exists{};
};

/**
 * @brief executes CREATE FOREIGN CATALOG against the runtime registry.
 * @details Evaluates the conditional clauses, which the compiler leaves to the engine, then calls
 * remote_catalog_manager::create(). As with CREATE TABLE / CREATE INDEX, checks the catalog before the server.
 * When both clauses are given the catalog is created only if both conditions hold.
 * @return error_code::none if created or skipped by a clause,
 * error_code::sql_execution_exception if a catalog or server name is invalid or reserved,
 * or if the manager is not available,
 * error_code::target_not_found_exception if the server is not configured,
 * error_code::target_already_exists_exception if the catalog exists, or if another creation of the same catalog
 * is in progress (even with IF NOT EXISTS),
 * otherwise the error code of remote_catalog_manager::create()
 */
[[nodiscard]] error_code execute_create_foreign_catalog(
    create_foreign_catalog_command const& command,
    remote_catalog_manager& catalogs,
    remote_server_channel_manager const& channels,
    std::string& diagnostic,
    std::shared_ptr<error::error_info>* failure = nullptr);

/**
 * @brief executes DROP FOREIGN CATALOG against the runtime registry.
 * @return error_code::none if dropped or skipped by the clause,
 * error_code::target_not_found_exception if the catalog does not exist,
 * error_code::sql_execution_exception if the manager is not available,
 * otherwise the error code of remote_catalog_manager::drop()
 */
[[nodiscard]] error_code execute_drop_foreign_catalog(
    drop_foreign_catalog_command const& command,
    remote_catalog_manager& catalogs,
    std::string& diagnostic);

}  // namespace jogasaki::distributed_query
