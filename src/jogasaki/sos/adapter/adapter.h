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
#include <vector>

#include <sharksfin/StorageOptions.h>
#include <takatori/statement/details/partition_criteria.h>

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
 * @brief get the storage handle of the partitioned table for the storage key
 * @details use this instead of get_storage() if the caller knows the storage is a partitioned table
 * @param storage_key the storage key of the partitioned table
 * @return the storage handle
 * @return nullptr if the partitioned table is not found
 */
std::unique_ptr<storage> get_partitioned_storage(std::string_view storage_key);

/**
 * @brief get the storage handle of the table or index other than partitioned tables for the storage key
 * @details use this instead of get_storage() if the caller knows the storage is not a partitioned table, so that
 * the registry of partitioned tables is not looked up
 * @param storage_key the storage key of the table or index
 * @return the storage handle
 * @return nullptr if the storage is not found
 */
std::unique_ptr<storage> get_ordinary_storage(std::string_view storage_key);

/**
 * @brief create the storage for a table or an index
 * @param storage_key the storage key of the table or index
 * @param options the storage options
 * @return the storage handle of the newly created storage
 * @return nullptr if the storage already exists
 */
std::unique_ptr<storage> create_storage(std::string_view storage_key, sharksfin::StorageOptions const& options);

/**
 * @brief returns whether the storage entry is a partitioned table
 * @details this is called when compiling the statement, so that the executor does not check it on every statement
 * execution. This looks at the flag of the storage entry (storage::impl::storage_control::partitioned()), not the
 * registry.
 * @param entry the storage entry of the table
 * @return true if the table is a partitioned table
 * @return false otherwise, or if the storage entry is not found
 */
[[nodiscard]] bool is_partitioned_table(::jogasaki::storage::storage_entry entry);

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
 * @param storage_keys the storage keys of all existing storages, which the metadata recovery has listed
 * @return status::ok if successful
 * @return any other error
 */
status recover(std::vector<std::string> const& storage_keys);

/**
 * @brief drop the partitions of the partitioned table
 * @details the partitions satisfying any of the criteria are locked exclusively until the end of the transaction, and
 * removed from the table in the transaction. After the transaction is committed, the storages of the partitions are
 * reclaimed by reclaim_partitions(). Criteria without partitions are ignored.
 * @param rctx the request context of the statement, which must have the transaction
 * @param storage_key the storage key of the partitioned table
 * @param criteria the partition criteria, the target partitions satisfy any of them
 * @return status::ok if successful
 * @return status::not_found if the storage is not a partitioned table
 * @return status::err_unsupported if a literal value of the criteria cannot be converted to the type of the partition
 * key column
 * @return status::err_illegal_operation if the request context has no transaction, or a target partition is used by
 * a running statement or being dropped by other transaction
 * @return status::err_missing_operation_target if a target partition is already dropped
 * @return any other error
 */
status drop_partitions(
    request_context& rctx,
    std::string_view storage_key,
    std::vector<takatori::statement::details::partition_criteria> const& criteria
);

/**
 * @brief reclaim the storages of the dropped partitions of all partitioned tables
 * @details this is called periodically by the maintenance thread. The storages still referred by transactions are
 * kept for the next call. Errors are logged and the other tables are processed.
 */
void reclaim_partitions();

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
