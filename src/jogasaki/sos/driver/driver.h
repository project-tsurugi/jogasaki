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
 * @brief range of blockids
 */
struct block_range {
    std::string begin_blockid_{};
    kvs::end_point_kind begin_kind_{kvs::end_point_kind::unbound};
    std::string end_blockid_{};
    kvs::end_point_kind end_kind_{kvs::end_point_kind::unbound};
};

/**
 * @brief scan range
 * @details the subkey lower bound applies only to the block whose blockid is equal to blocks_.begin_blockid_,
 * and the upper bound only to the block whose blockid is equal to blocks_.end_blockid_.
 */
struct scan_range {
    block_range blocks_{};
    std::string begin_subkey_{};
    kvs::end_point_kind begin_kind_{kvs::end_point_kind::unbound};
    std::string end_subkey_{};
    kvs::end_point_kind end_kind_{kvs::end_point_kind::unbound};
};

/**
 * @brief in-memory state of a block (partition)
 * @details lock_ holds the number of the statements sharing the block, with the exclusive bit and the tombstone bit.
 * refs_ holds the number of the transactions referring to the block.
 */
struct block_entry {
    static constexpr std::uint64_t exclusive_bit = 1ULL << 63U;
    static constexpr std::uint64_t tombstone_bit = 1ULL << 62U;
    std::atomic<std::uint64_t> lock_{0};
    std::atomic<std::uint64_t> refs_{0};
};

/**
 * @brief iterator over the entries of multiple blocks
 * @details the entries are ordered by blockid first, and then by subkey.
 */
class iterator {
public:
    /**
     * @brief block to iterate
     */
    struct block {
        std::string blockid_{};
        std::uint64_t partition_id_{};
    };

    /**
     * @brief create new object
     * @param inst the SoS instance
     * @param tx the transaction to scan the child storages
     * @param blocks the blocks to iterate, in the order of iteration
     * @param range the scan range
     * @param limit the maximum number of entries to iterate, or 0 if unlimited
     * @param options the scan options passed to the child storages
     */
    iterator(
        std::shared_ptr<instance> inst,
        kvs::transaction& tx,
        std::vector<block> blocks,
        scan_range range,
        std::size_t limit,
        kvs::scan_options options
    );

    /**
     * @brief proceed the iterator to the next entry
     * @return status::ok if successful
     * @return status::not_found if there is no more entry
     * @return any other error returned from the child storage
     */
    [[nodiscard]] status next();

    /**
     * @brief read the blockid of the current entry
     * @param blockid [out] the blockid, valid until the iterator proceeds
     * @return status::ok if successful
     * @return status::err_illegal_operation if the iterator is not on an entry
     */
    [[nodiscard]] status read_blockid(std::string_view& blockid) const;

    /**
     * @brief read the subkey of the current entry
     * @param subkey [out] the subkey, valid until the iterator proceeds
     * @return status::ok if successful
     * @return status::err_illegal_operation if the iterator is not on an entry
     * @return any other error returned from the child storage
     */
    [[nodiscard]] status read_subkey(std::string_view& subkey) const;

    /**
     * @brief read the value of the current entry
     * @param value [out] the value, valid until the iterator proceeds
     * @return status::ok if successful
     * @return status::err_illegal_operation if the iterator is not on an entry
     * @return any other error returned from the child storage
     */
    [[nodiscard]] status read_value(std::string_view& value) const;

private:
    std::shared_ptr<instance> inst_{};
    kvs::transaction* tx_{};
    std::vector<block> blocks_{};
    scan_range range_{};
    std::size_t limit_{};
    kvs::scan_options options_{};
    std::size_t index_{};
    std::size_t count_{};
    std::unique_ptr<kvs::storage> child_{};
    std::unique_ptr<kvs::iterator> it_{};

    status open_current();
};

/**
 * @brief request (statement) scope
 * @details the scope holds the shared locks of the blocks accessed by the statement, and releases them on destruction.
 */
class request_scope {
public:
    /**
     * @brief create new object
     * @param parent the transaction scope of the transaction executing the statement
     */
    explicit request_scope(tx_scope& parent) noexcept;
    request_scope(request_scope const&) = delete;
    request_scope& operator=(request_scope const&) = delete;
    request_scope(request_scope&&) = delete;
    request_scope& operator=(request_scope&&) = delete;
    ~request_scope() noexcept;

    /**
     * @brief acquire the shared lock (statement) and a reference (transaction) of the block
     * @details acquiring the same block again in the scope does nothing.
     * @param inst the SoS instance
     * @param partition_id the partition id of the block
     * @param created whether the block is created by the transaction
     * @return status::ok if successful
     * @return status::err_illegal_operation if the block is locked exclusively
     * @return error status if the block is dropped
     */
    [[nodiscard]] status acquire(std::shared_ptr<instance> const& inst, std::uint64_t partition_id, bool created);

private:
    tx_scope* parent_{};
    std::mutex mutex_{};
    std::vector<std::pair<std::shared_ptr<instance>, block_entry*>> locked_{};
    std::set<std::pair<instance*, std::uint64_t>> acquired_{};
};

/**
 * @brief transaction scope
 * @details the scope holds the references of the blocks accessed by the transaction. On the end of the transaction,
 * the references are released, and the blocks created by the transaction are discarded if it is not committed.
 */
class tx_scope {
public:
    tx_scope() = default;
    tx_scope(tx_scope const&) = delete;
    tx_scope& operator=(tx_scope const&) = delete;
    tx_scope(tx_scope&&) = delete;
    tx_scope& operator=(tx_scope&&) = delete;
    ~tx_scope() noexcept;

    /**
     * @brief create the request scope for a statement of the transaction
     * @return the created request scope, which must not outlive this object
     */
    [[nodiscard]] std::unique_ptr<request_scope> create_request_scope();

    /**
     * @brief notify the end of the transaction
     * @details this releases the references of the blocks accessed by the transaction. If the transaction is not
     * committed, the blocks created by the transaction are discarded. The object is kept alive after this call since
     * the request scopes of the finished statements may still refer to it. Calling this more than once does nothing.
     * If the object is destroyed without this notification, the transaction is treated as not committed.
     * @param committed whether the transaction is committed successfully
     */
    void notify_end_transaction(bool committed) noexcept;

    /**
     * @brief add the reference of the block to the transaction
     * @details adding the same block again does nothing except recording that the block is created.
     * @param inst the SoS instance
     * @param partition_id the partition id of the block
     * @param entry the block entry
     * @param created whether the block is created by the transaction
     */
    void add_reference(std::shared_ptr<instance> const& inst, std::uint64_t partition_id, block_entry* entry, bool created);

private:
    struct reference {
        std::shared_ptr<instance> inst_{};
        std::uint64_t partition_id_{};
        block_entry* entry_{};
        bool created_{};
    };
    std::mutex mutex_{};
    std::vector<reference> references_{};
    std::set<std::pair<instance*, std::uint64_t>> referenced_{};
    bool ended_{};
};

/**
 * @brief recover the state of the SoS instances from the existing storages
 * @details this initializes the partition id to be assigned next for each instance to the maximum partition id of
 * the existing child storages plus one, so that the new partitions do not collide with the existing ones.
 * @param instances the instances to recover
 * @return status::ok if successful
 * @return any other error
 */
[[nodiscard]] status recover(std::vector<std::shared_ptr<instance>> const& instances);

/**
 * @brief open the existing SoS instance (on recovery)
 * @param storage_key the storage key of the management table
 * @param out [out] the opened instance, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::not_found if the management table does not exist
 */
[[nodiscard]] status open_instance(std::string_view storage_key, std::shared_ptr<instance>& out);

/**
 * @brief SoS instance (one partitioned table)
 */
class instance : public std::enable_shared_from_this<instance> {
public:
    /**
     * @brief create new object
     * @param storage_key the storage key of the management table
     * @param management the management table
     */
    instance(std::string storage_key, std::unique_ptr<kvs::storage> management) noexcept;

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
     * @brief get the value of the entry
     * @param scope the request scope of the statement
     * @param tx the transaction
     * @param blockid the blockid of the entry
     * @param subkey the subkey of the entry
     * @param value [out] the value, invalidated after any other api call
     * @return status::ok if successful
     * @return status::not_found if the entry is not found
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error
     */
    [[nodiscard]] status content_get(
        request_scope& scope,
        kvs::transaction& tx,
        std::string_view blockid,
        std::string_view subkey,
        std::string_view& value
    );

    /**
     * @brief put the entry
     * @details if the block does not exist, the block and its partition are created in the transaction.
     * @param scope the request scope of the statement
     * @param tx the transaction
     * @param blockid the blockid of the entry
     * @param subkey the subkey of the entry
     * @param value the value of the entry
     * @param option the put option
     * @param lobs the lob ids referenced by the value
     * @return status::ok if successful
     * @return status::not_found if the entry is not found and the option is kvs::put_option::update
     * @return status::already_exists if the entry exists and the option is kvs::put_option::create
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error
     */
    [[nodiscard]] status content_put(
        request_scope& scope,
        kvs::transaction& tx,
        std::string_view blockid,
        std::string_view subkey,
        std::string_view value,
        kvs::put_option option,
        std::vector<lob::lob_id_type> const& lobs
    );

    /**
     * @brief delete the entry
     * @param scope the request scope of the statement
     * @param tx the transaction
     * @param blockid the blockid of the entry
     * @param subkey the subkey of the entry
     * @return status::ok if successful
     * @return status::not_found if the entry is not found
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error
     */
    [[nodiscard]] status content_delete(
        request_scope& scope,
        kvs::transaction& tx,
        std::string_view blockid,
        std::string_view subkey
    );

    /**
     * @brief scan the entries in the range
     * @details the blocks in the range are fixed and acquired by this call, and the blocks created afterwards are not
     * included in the result.
     * @param scope the request scope of the statement
     * @param tx the transaction
     * @param range the scan range
     * @param it [out] the iterator over the result, available only when status::ok is returned
     * @param limit the maximum number of entries to iterate, or 0 if unlimited
     * @param options the scan options
     * @return status::ok if successful
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error
     */
    [[nodiscard]] status content_scan(
        request_scope& scope,
        kvs::transaction& tx,
        scan_range const& range,
        std::unique_ptr<iterator>& it,
        std::size_t limit,
        kvs::scan_options const& options
    );

    /**
     * @brief reclaim the storages of the dropped partitions
     * @return status::ok if successful
     * @return any other error
     */
    [[nodiscard]] status reclaim();

    /**
     * @brief initialize the partition id to be assigned next (on recovery)
     * @param partition_id the next partition id
     */
    void init_next_partition_id(std::uint64_t partition_id) noexcept;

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
     * @brief find the block entry, or create it if it does not exist
     * @param partition_id the partition id
     * @return the block entry, valid until it is removed by remove_entry_if_unused()
     */
    [[nodiscard]] block_entry* find_or_create_entry(std::uint64_t partition_id);

    /**
     * @brief remove the block entry if it is neither locked nor referenced
     * @param partition_id the partition id
     */
    void remove_entry_if_unused(std::uint64_t partition_id) noexcept;

    /**
     * @brief check whether the block entry exists
     * @param partition_id the partition id
     * @return true if the block entry exists
     * @return false otherwise
     */
    [[nodiscard]] bool has_entry(std::uint64_t partition_id);

    /**
     * @brief accessor to the management table
     */
    [[nodiscard]] kvs::storage& management() noexcept;

private:
    std::string storage_key_{};
    std::unique_ptr<kvs::storage> management_{};
    std::atomic<std::uint64_t> next_partition_id_{1};
    std::mutex entries_mutex_{};
    std::unordered_map<std::uint64_t, std::unique_ptr<block_entry>> entries_{};

    [[nodiscard]] status find_block(kvs::transaction& tx, std::string_view blockid, std::uint64_t& out);
    [[nodiscard]] status list_blocks(kvs::transaction& tx, block_range const& range, std::vector<iterator::block>& out);
};

/**
 * @brief create new SoS instance
 * @param storage_key the storage key of the management table
 * @param options the storage options of the partitioned table
 * @param out [out] the created instance, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::err_already_exists if the management table already exists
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

/**
 * @brief create the transaction scope
 * @return the created transaction scope
 */
[[nodiscard]] std::unique_ptr<tx_scope> create_tx_scope();

}  // namespace jogasaki::sos::driver
