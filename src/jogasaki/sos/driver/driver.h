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
#include <map>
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

    /**
     * @brief destruct the object
     * @details this releases the shared locks. If the transaction has ended without commit, this also removes the
     * block entries of the blocks created by the transaction, which the transaction could not remove on its end since
     * the statement still locked them.
     */
    ~request_scope() noexcept;

    /**
     * @brief lock the block in shared mode (statement) and add a reference (transaction) to it
     * @details locking the same block again in the scope does nothing.
     * @param inst the SoS instance
     * @param partition_id the partition id of the block
     * @param created whether the block is created by the transaction
     * @return status::ok if successful
     * @return status::err_illegal_operation if the block is locked exclusively
     * @return status::err_missing_operation_target if the block is dropped
     */
    [[nodiscard]] status lock_shared(std::shared_ptr<instance> const& inst, std::uint64_t partition_id, bool created);

private:
    tx_scope* parent_{};
    struct locked_entry {
        // keeps the instance alive, and so the block entry, even after the transaction scope releases the references
        std::shared_ptr<instance> inst_{};
        block_entry* entry_{};
    };
    /**
     * @brief mutex to protect locked_
     */
    std::mutex mutex_{};
    /**
     * @brief the block entries locked by the statement
     * @details the key is the pair of the instance id and the partition id.
     */
    std::map<std::pair<std::uint64_t, std::uint64_t>, locked_entry> locked_{};
};

/**
 * @brief transaction scope
 * @details the scope holds the references of the blocks accessed by the transaction, and the exclusive locks of the
 * blocks dropped by the transaction. On the end of the transaction, the references are released. If the transaction
 * is committed, the dropped blocks become tombstones and their partitions are reclaimed later. Otherwise, the
 * exclusive locks are released and the block entries of the blocks created by the transaction are removed. The child
 * storages and the management table rows of such blocks are discarded by the abort of the transaction.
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
     * @details this releases the references of the blocks accessed by the transaction. If the transaction is
     * committed, the blocks locked exclusively become tombstones and their partitions are added to the reclaim
     * targets of the instance. Otherwise, the exclusive locks are released and the block entries of the blocks
     * created by the transaction are removed. If a statement still locks such a block, its entry is removed when the
     * request scope of the statement releases the lock. The object is kept alive after this call since the request
     * scopes of the finished statements may still refer to it. Calling this more than once does nothing. If the
     * object is destroyed without this notification, the transaction is treated as not committed.
     * @param committed whether the transaction is committed successfully
     */
    void notify_end_transaction(bool committed) noexcept;

    /**
     * @brief add the reference of the block to the transaction
     * @details adding the same block again does nothing. The block created by the transaction is always added first
     * with created = true, since its partition id is newly assigned on the creation.
     * @param inst the SoS instance
     * @param partition_id the partition id of the block
     * @param entry the block entry
     * @param created whether the block is created by the transaction
     * @throws std::logic_error if the end of the transaction is already notified, which should not happen since the
     * statements of the transaction finish before its end
     */
    void add_reference(std::shared_ptr<instance> const& inst, std::uint64_t partition_id, block_entry* entry, bool created);

    /**
     * @brief check whether the block is created by the transaction that has ended without commit
     * @details the request scope uses this to remove the block entry that the transaction could not remove on its end
     * since the statement still locked the block.
     * @param instance_id the id of the SoS instance
     * @param partition_id the partition id of the block
     * @return true if the transaction has ended without commit and the block is created by the transaction
     * @return false otherwise
     */
    [[nodiscard]] bool created_without_commit(std::uint64_t instance_id, std::uint64_t partition_id);

    /**
     * @brief acquire the exclusive lock of the block until the end of the transaction
     * @details acquiring the block already locked by this transaction does nothing.
     * @param inst the SoS instance
     * @param partition_id the partition id of the block
     * @return status::ok if successful
     * @return status::err_illegal_operation if the block is used by a running statement or locked by other transaction
     * @return status::err_missing_operation_target if the block is dropped
     * @return status::err_inactive_transaction if the end of the transaction is already notified
     */
    [[nodiscard]] status lock_exclusive(std::shared_ptr<instance> const& inst, std::uint64_t partition_id);

private:
    struct reference {
        std::shared_ptr<instance> inst_{};
        block_entry* entry_{};
        bool created_{};
    };
    /**
     * @brief mutex to protect references_, exclusives_ and ended_
     * @details references_ is read without the mutex after ended_ is set, since it is not modified then.
     */
    std::mutex mutex_{};
    /**
     * @brief the references of the blocks accessed by the transaction
     * @details the key is the pair of the instance id and the partition id. On the end of the transaction, this is
     * emptied if the transaction is committed, and kept otherwise so that created_without_commit() can find the
     * blocks created by the transaction.
     */
    std::map<std::pair<std::uint64_t, std::uint64_t>, reference> references_{};
    /**
     * @brief the references of the blocks locked exclusively by the transaction
     * @details the key is the pair of the instance id and the partition id.
     */
    std::map<std::pair<std::uint64_t, std::uint64_t>, reference> exclusives_{};
    bool ended_{};
};

/**
 * @brief recover the state of the SoS instances from the existing storages
 * @details this initializes the partition id to be assigned next for each instance to the maximum partition id of
 * the existing child storages plus one, so that the new partitions do not collide with the existing ones.
 *
 * This also deletes the orphan child storages, which no rows of the management tables refer to. The child storages
 * are grouped by the storage key of the management table: all child storages are deleted if the group has no
 * instance (the table is dropped or being dropped), and the child storages not referred by the management table are
 * deleted otherwise. Since this is called on startup before any transactions, no child storages are being created.
 * If reading the management table fails, the group is kept for the next startup. Failures of deleting the orphans
 * are logged and do not fail the recovery, since the orphans are never read or written.
 * @attention all instances of the existing partitioned tables must be given, otherwise their child storages are
 * deleted.
 * @param instances the instances to recover
 * @param storage_keys the storage keys of all existing storages
 * @return status::ok if successful
 * @return any other error
 */
[[nodiscard]] status recover(
    std::vector<std::shared_ptr<instance>> const& instances,
    std::vector<std::string> const& storage_keys
);

/**
 * @brief returns whether the storage key is of a child storage
 * @details the child storage key is the storage key (surrogate id) of the management table followed by the partition
 * id, so this checks the format only and does not check whether the management table exists.
 * @param storage_key the storage key to check
 * @return true if the storage key has the format of the child storage key
 * @return false otherwise
 */
[[nodiscard]] bool is_child_storage_key(std::string_view storage_key) noexcept;

/**
 * @brief open the existing SoS instance (on recovery)
 * @param storage_key the storage key of the management table, which is the surrogate id of the partitioned table
 * @param out [out] the opened instance, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::not_found if the management table does not exist
 * @return status::err_invalid_argument if the storage key is not a surrogate id
 */
[[nodiscard]] status open_instance(std::string_view storage_key, std::shared_ptr<instance>& out);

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
     * @details the blocks in the range are fixed and locked in shared mode by this call, and the blocks created
     * afterwards are not included in the result.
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
     * @brief drop the blocks in the ranges
     * @details this acquires the exclusive locks of the blocks in the ranges until the end of the transaction, and
     * deletes the rows of the management table. The blocks become tombstones and their partitions are reclaimed
     * after the transaction is committed. Ranges without blocks are ignored.
     * @param scope the transaction scope of the transaction
     * @param tx the transaction
     * @param ranges the ranges of the blocks to drop
     * @return status::ok if successful
     * @return status::err_illegal_operation if a block is used by a running statement or locked by other transaction
     * @return status::err_missing_operation_target if a block is already dropped
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error
     */
    [[nodiscard]] status drop_blocks(tx_scope& scope, kvs::transaction& tx, std::vector<block_range> const& ranges);

    /**
     * @brief reclaim the storages of the dropped partitions
     * @details the child storages of the dropped partitions are deleted if no transaction refers to them. The others
     * are kept for the next call. The block entries remain as tombstones.
     * @return status::ok if successful
     * @return any other error from deleting the child storages
     */
    [[nodiscard]] status reclaim();

    /**
     * @brief add the partition to the reclaim targets
     * @param partition_id the partition id of the dropped block
     */
    void add_reclaim_target(std::uint64_t partition_id);

    /**
     * @brief accessor to the partitions waiting to be reclaimed
     * @return the copy of the partition ids
     */
    [[nodiscard]] std::vector<std::uint64_t> reclaim_targets();

    /**
     * @brief initialize the partition id to be assigned next (on recovery)
     * @param partition_id the next partition id
     */
    void init_next_partition_id(std::uint64_t partition_id) noexcept;

    /**
     * @brief list the partition ids that the management table refers to (on recovery)
     * @param out [out] the partition ids, available only when status::ok is returned
     * @return status::ok if successful
     * @return any other error
     */
    [[nodiscard]] status list_partition_ids(std::set<std::uint64_t>& out);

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
     * @brief open the child storage of the block locked by the caller
     * @details the child storage exists while the block is locked, so its absence means a bug or an inconsistency
     * of the stored data. It is logged and reported as an error of the statement.
     * @param partition_id the partition id
     * @param out [out] the child storage, available only when status::ok is returned
     * @return status::ok if successful
     * @return status::err_unknown if the child storage does not exist
     */
    [[nodiscard]] status open_child_storage(std::uint64_t partition_id, std::unique_ptr<kvs::storage>& out) const;

    /**
     * @brief find the block entry, or create it if it does not exist
     * @param partition_id the partition id
     * @return the block entry, valid until it is removed by remove_entry_if_unused(). The caller uses it without the
     * lock of the entries, so see remove_entry_if_unused() for the condition to remove it.
     */
    [[nodiscard]] block_entry* find_or_create_entry(std::uint64_t partition_id);

    /**
     * @brief remove the block entry if it is neither locked nor referenced
     * @details checking the lock and the references is not enough to remove the entry safely, because the caller of
     * find_or_create_entry() uses the entry without the lock of the entries and may not have locked or referenced it
     * yet. The caller of this function must ensure that no one else can find the partition id, e.g. the partition
     * created by the transaction that is not committed.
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
    std::uint64_t id_{};
    std::string storage_key_{};
    std::unique_ptr<kvs::storage> management_{};
    std::atomic<std::uint64_t> next_partition_id_{1};
    /**
     * @brief mutex to protect entries_
     * @details it protects the map only. The block entries in it are updated atomically without the mutex.
     */
    std::mutex entries_mutex_{};
    /**
     * @brief the block entries keyed by the partition id
     */
    std::unordered_map<std::uint64_t, std::unique_ptr<block_entry>> entries_{};
    /**
     * @brief mutex to protect reclaim_targets_
     */
    std::mutex reclaim_mutex_{};
    std::vector<std::uint64_t> reclaim_targets_{};
    /**
     * @brief mutex to serialize the calls of reclaim()
     * @details it protects no member. reclaim_targets_ is protected by reclaim_mutex_.
     */
    std::mutex reclaiming_mutex_{};

    /**
     * @brief find the partition of the block from the management table
     * @param tx the transaction
     * @param blockid the blockid
     * @param out [out] the partition id, available only when status::ok is returned
     * @return status::ok if successful
     * @return status::not_found if the block does not exist
     * @return status::err_data_corruption if the management table has an invalid value
     * @return any other error from the read of the management table
     */
    [[nodiscard]] status find_block(kvs::transaction& tx, std::string_view blockid, std::uint64_t& out);

    /**
     * @brief find the existing block, lock it in shared mode, and open its child storage
     * @param scope the request scope of the statement
     * @param tx the transaction
     * @param blockid the blockid
     * @param out [out] the child storage, available only when status::ok is returned
     * @return status::ok if successful
     * @return any error from find_block(), request_scope::lock_shared() or open_child_storage()
     */
    [[nodiscard]] status open_block(
        request_scope& scope,
        kvs::transaction& tx,
        std::string_view blockid,
        std::unique_ptr<kvs::storage>& out
    );

    [[nodiscard]] bool referenced(std::uint64_t partition_id);
    [[nodiscard]] status list_blocks(kvs::transaction& tx, block_range const& range, std::vector<iterator::block>& out);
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

/**
 * @brief create the transaction scope
 * @return the created transaction scope
 */
[[nodiscard]] std::unique_ptr<tx_scope> create_tx_scope();

}  // namespace jogasaki::sos::driver
