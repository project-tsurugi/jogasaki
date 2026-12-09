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
#include <optional>
#include <string>
#include <string_view>

#include <sharksfin/StorageOptions.h>

#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/status.h>
#include <jogasaki/storage/storage_list.h>

namespace jogasaki {
class request_context;
}

/**
 * @brief the SoS (storage of storages) adapter
 * @details the entry point for the SQL execution engine to access the storages of tables and indices.
 * The storages of partitioned tables are delegated to the SoS driver, and others to `kvs::storage`.
 */
namespace jogasaki::sos::adapter {

/**
 * @brief get the storage handle for the storage key
 * @param storage_key the storage key of the table or index
 * @return the storage handle
 * @return nullptr if the storage is not found
 */
std::unique_ptr<storage> get_storage(std::string_view storage_key);

/**
 * @brief create the storage for a table or an index
 * @param storage_key the storage key of the table or index
 * @param options the storage options
 * @return the storage handle of the newly created storage
 * @return nullptr if the storage already exists
 */
std::unique_ptr<storage> create_storage(std::string_view storage_key, sharksfin::StorageOptions const& options);

/**
 * @brief notify the beginning of the statement accessing the storages
 * @details this is called when the statement acquires the shared lock of the storages it accesses.
 * If the statement accesses partitioned tables, this sets the SoS request scope to the request context.
 * @param rctx the request context of the statement
 * @param storages the storages accessed by the statement
 * @return status::ok if successful
 * @return status::err_illegal_operation if the statement accesses partitioned tables without transaction
 * @return any other error
 */
status begin_statement(request_context& rctx, ::jogasaki::storage::storage_list_view storages);

struct partition_spec;

/**
 * @brief create the storage for a partitioned table and register it
 * @param storage_key the storage key of the partitioned table (the management table)
 * @param options the storage options
 * @param spec the partition spec of the table
 * @return the storage handle of the newly created storage
 * @return nullptr if the storage already exists
 */
std::unique_ptr<storage> create_partitioned_storage(
    std::string_view storage_key,
    sharksfin::StorageOptions const& options,
    partition_spec const& spec
);

/**
 * @brief open the existing partitioned storage and register it (on recovery)
 * @param storage_key the storage key of the partitioned table (the management table)
 * @param spec the partition spec of the table
 * @return status::ok if successful
 * @return status::not_found if the storage does not exist
 * @return status::err_already_exists if the storage is already registered
 */
status register_partitioned_table(std::string_view storage_key, partition_spec const& spec);

/**
 * @brief recover the state of the registered partitioned tables (on recovery)
 * @details this is called after all partitioned tables are registered by register_partitioned_table().
 * @return status::ok if successful
 * @return any other error
 */
status recover();

/**
 * @brief find the partitioned table that the kvs storage belongs to
 * @param storage_key the storage key of the kvs storage, either the management table or a child storage
 * @return the storage key of the partitioned table
 * @return std::nullopt if the storage does not belong to any partitioned table
 */
std::optional<std::string> find_partitioned_table(std::string_view storage_key);

/**
 * @brief clear the registry of partitioned tables (on database start)
 */
void reset_registry();

}  // namespace jogasaki::sos::adapter
