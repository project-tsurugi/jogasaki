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

#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <takatori/statement/details/partition_criteria.h>
#include <yugawara/storage/index.h>

#include <jogasaki/kvs/coder.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

/**
 * @brief configuration of the partition key mapper
 * @details the leading partition_key_count_ fields of the index key form the blockid, and the rest form the subkey.
 */
struct partition_spec {
    /**
     * @brief the field of the index key
     */
    struct key_field {
        meta::field_type type_{};
        kvs::coding_spec spec_{};
        bool nullable_{};
    };

    /**
     * @brief the fields of the index key, in the order of the key
     */
    std::vector<key_field> key_fields_{};

    /**
     * @brief the number of the leading key fields forming the partition key
     */
    std::size_t partition_key_count_{};
};

/**
 * @brief creates partition_spec from the index
 * @param index the primary index of the partitioned table
 * @param out [out] the created spec, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::err_unsupported if the index uses virtual columns
 */
[[nodiscard]] status make_partition_spec(yugawara::storage::index const& index, partition_spec& out);

/**
 * @brief splits index keys into (blockid, subkey) and converts the ranges
 */
class partition_key_mapper {
public:
    /**
     * @brief create new object
     * @param spec the partition spec
     */
    explicit partition_key_mapper(partition_spec spec) noexcept;

    /**
     * @brief split the index key
     * @param index_key the encoded index key
     * @param blockid [out] the leading part of the key holding the partition key
     * @param subkey [out] the rest of the key
     * @return true if the key contains the whole partition key
     * @return false if the key ends (or becomes invalid) before the partition key ends
     */
    [[nodiscard]] bool split(std::string_view index_key, std::string_view& blockid, std::string_view& subkey) const;

    /**
     * @brief convert the range of the index keys into the scan range of the SoS driver
     * @param begin_key the begin key of the range
     * @param begin_kind the end point kind of the begin key
     * @param end_key the end key of the range
     * @param end_kind the end point kind of the end key
     * @param out [out] the converted scan range, available only when status::ok is returned
     * @return status::ok if successful
     */
    [[nodiscard]] status to_scan_range(
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        driver::scan_range& out
    ) const;

    /**
     * @brief convert the partition criteria into the ranges of the blockids
     * @details the literal values of the criteria are converted to the types of the partition key columns without
     * changing the meaning of the comparisons. The criteria that no partitions satisfy have no corresponding ranges.
     * @param criteria the partition criteria, the target partitions satisfy any of them
     * @param out [out] the ranges of the blockids, available only when status::ok is returned
     * @return status::ok if successful
     * @return status::err_unsupported if a literal value cannot be converted to the type of the partition key column
     */
    [[nodiscard]] status to_block_ranges(
        std::vector<takatori::statement::details::partition_criteria> const& criteria,
        std::vector<driver::block_range>& out
    ) const;

private:
    partition_spec spec_{};
};

/**
 * @brief registry entry (one partitioned table)
 */
struct registry_entry {
    std::shared_ptr<driver::instance> instance_{};
    std::shared_ptr<partition_key_mapper const> mapper_{};
};

/**
 * @brief registry of partitioned tables, keyed by the storage key (thread-safe)
 */
class registry {
public:
    /**
     * @brief add the entry
     * @param storage_key the storage key of the partitioned table
     * @param entry the entry to add
     * @return true if successful
     * @return false if the entry for the storage key already exists
     */
    bool add(std::string_view storage_key, registry_entry entry);

    /**
     * @brief find the entry
     * @param storage_key the storage key of the partitioned table
     * @return the entry if found
     * @return std::nullopt if the storage key is not a partitioned table
     */
    [[nodiscard]] std::optional<registry_entry> find(std::string_view storage_key) const;

    /**
     * @brief remove the entry, or do nothing if not found
     * @param storage_key the storage key of the partitioned table
     */
    void remove(std::string_view storage_key);

    /**
     * @brief list all entries
     */
    [[nodiscard]] std::vector<registry_entry> entries() const;

    /**
     * @brief remove all entries
     */
    void clear();

private:
    /**
     * @brief mutex to protect map_
     */
    mutable std::mutex mutex_{};
    std::unordered_map<std::string, registry_entry> map_{};
};

/**
 * @brief accessor to the global registry of partitioned tables
 */
registry& global_registry();

/**
 * @brief iterator to join (blockid, subkey) into the index key
 */
class partitioned_iterator : public iterator {
public:
    /**
     * @brief create new object
     * @param it the iterator of the SoS driver
     */
    explicit partitioned_iterator(std::unique_ptr<driver::iterator> it) noexcept;

    [[nodiscard]] status next() override;
    [[nodiscard]] status read_key(std::string_view& key) const override;
    [[nodiscard]] status read_value(std::string_view& value) const override;

private:
    std::unique_ptr<driver::iterator> it_{};
    mutable std::string key_{};
};

/**
 * @brief storage handle of partitioned tables
 */
class partitioned_storage : public storage {
public:
    /**
     * @brief create new object
     * @param storage_key the storage key of the partitioned table
     * @param entry the registry entry of the table
     */
    partitioned_storage(std::string storage_key, registry_entry entry) noexcept;

    [[nodiscard]] status content_get(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view& value
    ) override;

    [[nodiscard]] status content_delete(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key
    ) override;

    [[nodiscard]] status set_options(sharksfin::StorageOptions const& options) override;

    [[nodiscard]] status get_options(sharksfin::StorageOptions& options) override;

    [[nodiscard]] status delete_storage() override;

protected:
    [[nodiscard]] status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        std::unique_ptr<iterator>& it,
        std::size_t limit,
        bool reverse
    ) override;

    [[nodiscard]] status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        kvs::scan_options const& options,
        std::unique_ptr<iterator>& it
    ) override;

    [[nodiscard]] status do_content_put(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view value,
        kvs::put_option option,
        std::vector<lob::lob_id_type> const& lobs
    ) override;

private:
    std::string storage_key_{};
    registry_entry entry_{};

    [[nodiscard]] status scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        std::size_t limit,
        kvs::scan_options const& options,
        std::unique_ptr<iterator>& it
    );
};

}  // namespace jogasaki::sos::adapter
