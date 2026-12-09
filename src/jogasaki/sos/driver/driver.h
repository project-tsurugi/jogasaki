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

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <sharksfin/StorageOptions.h>

#include <jogasaki/kvs/iterator.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/lob/lob_id.h>
#include <jogasaki/status.h>

/**
 * @brief the SoS (storage of storages) driver
 * @details the driver manages a partitioned table as a set of storages. The management table maps each blockid to the
 * partition id, and the rows of each block are stored in the child storage of the partition, keyed by the subkey.
 */
namespace jogasaki::sos::driver {

class instance;
class tx_scope;
class request_scope;

/**
 * @brief SoS instance (one partitioned table)
 */
class instance : public std::enable_shared_from_this<instance> {
public:
    /**
     * @brief create new object
     * @param id the id of the instance, whose big endian representation is the storage key of the management table
     * @param management the management table
     */
    instance(std::uint64_t id, std::unique_ptr<kvs::storage> management);

    /**
     * @brief accessor to the id of the instance
     * @details the id is the surrogate id of the partitioned table, so it is unique among the instances.
     */
    [[nodiscard]] std::uint64_t id() const noexcept;

    /**
     * @brief accessor to the storage key of the management table
     */
    [[nodiscard]] std::string_view storage_key() const noexcept;

    /**
     * @brief get the storage options of the partitioned table
     * @param options [out] the storage options
     * @return status::ok if successful
     * @return any other error
     */
    [[nodiscard]] status get_options(sharksfin::StorageOptions& options);

    /**
     * @brief set the storage options of the partitioned table
     * @param options the storage options
     * @return status::ok if successful
     * @return any other error
     */
    [[nodiscard]] status set_options(sharksfin::StorageOptions const& options);

    /**
     * @brief get the storage key of the child storage
     * @param partition_id the partition id
     * @return the storage key of the management table followed by the partition id (8 bytes, big endian)
     */
    [[nodiscard]] std::string child_storage_key(std::uint64_t partition_id) const;

    /**
     * @brief get the child storage
     * @param partition_id the partition id
     * @return the child storage
     * @return nullptr if the child storage does not exist
     */
    [[nodiscard]] std::unique_ptr<kvs::storage> child_storage(std::uint64_t partition_id) const;

    /**
     * @brief accessor to the management table
     */
    [[nodiscard]] kvs::storage& management() noexcept;

private:
    std::uint64_t id_{};
    std::string storage_key_{};
    std::unique_ptr<kvs::storage> management_{};
};

/**
 * @brief create new SoS instance
 * @param storage_key the storage key of the management table, which is the surrogate id of the partitioned table
 * @param options the storage options of the partitioned table
 * @param out [out] the created instance, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::err_already_exists if the management table already exists
 * @return status::err_invalid_argument if the storage key is not a surrogate id
 */
[[nodiscard]] status create_instance(
    std::string_view storage_key,
    sharksfin::StorageOptions const& options,
    std::shared_ptr<instance>& out
);

/**
 * @brief delete the SoS instance with its management table and all child storages
 * @param sos the instance to delete
 * @return status::ok if successful
 * @return any other error
 */
[[nodiscard]] status delete_instance(instance& sos);

}  // namespace jogasaki::sos::driver
