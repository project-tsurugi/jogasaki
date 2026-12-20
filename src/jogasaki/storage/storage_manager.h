/*
 * Copyright 2018-2025 Project Tsurugi.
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
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <tbb/concurrent_hash_map.h>
#include <tbb/concurrent_queue.h>

#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index.h>

#include <jogasaki/auth/action_set.h>
#include <jogasaki/auth/authorized_users_action_set.h>
#include <jogasaki/request_context.h>
#include <jogasaki/storage/shared_lock.h>
#include <jogasaki/storage/storage_list.h>
#include <jogasaki/storage/unique_lock.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/hash_combine.h>

namespace jogasaki::storage {

// the source of index ids assigned for each index
// index id is not durable and assigned arbitrarily from this source on restart
inline std::atomic_size_t index_id_src = 100;  //NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

namespace impl {

struct lock_state {
    bool write_locked:1;
    std::size_t read_lock_count:63;
};

static_assert(sizeof(lock_state) == 8);

class cache_align storage_control {
public:

    /**
     * @brief create empty object
     */
    storage_control() = default;

    /**
     * @brief destruct the object
     */
    ~storage_control() = default;

    storage_control(storage_control const& other) = delete;
    storage_control& operator=(storage_control const& other) = delete;
    storage_control(storage_control&& other) noexcept = delete;
    storage_control& operator=(storage_control&& other) noexcept = delete;

    /**
     * @brief create named object
     * @param name the name of the index (storage), or std::nullopt if the entry is delete-reserved
     * @param is_primary whether this is a primary index (table) or secondary index
     * @param primary_entry storage entry of the primary index that owns this secondary index.
     * Must be set to std::nullopt for primary indices.
     * If the primary index is delete reserved, the primary_entry can be nullopt.
     * @param original_name the original name before deletion. Mandatory if `name` is std::nullopt.
     * @param partitioned whether this is a partitioned table
     */
    explicit storage_control(
        std::optional<std::string> name,
        bool is_primary = true,
        std::optional<storage_entry> primary_entry = std::nullopt,
        std::optional<std::string> original_name = std::nullopt,
        bool partitioned = false
    ) :
        name_(name),
        original_name_(original_name ? std::move(*original_name) : (name ? *name : std::string{})),
        is_primary_(is_primary),
        primary_entry_(primary_entry),
        partitioned_(partitioned)
    {
        assert_with_exception(name || original_name);
        assert_with_exception(! is_primary_ || ! primary_entry.has_value());
    }

    [[nodiscard]] std::optional<std::string_view> name() const noexcept {
        if (name_) {
            return std::string_view{*name_};
        }
        return std::nullopt;
    }

    /**
     * @brief getter for original name (always set, even after DROP clears name_)
     * @return the original name of this storage
     */
    [[nodiscard]] std::string_view original_name() const noexcept {
        return original_name_;
    }

    /**
     * @brief setter for name
     * @param n the name to set, or std::nullopt to clear (e.g. after DROP)
     */
    void name(std::optional<std::string> n) noexcept {
        name_ = std::move(n);
    }

    /**
     * @brief check whether this storage represents a primary index
     * @return true if this is a primary index (table)
     * @return false if this is a secondary index
     */
    [[nodiscard]] bool is_primary() const noexcept {
        return is_primary_;
    }

    bool lock() {
        auto cur = state_.load();
        if(cur.read_lock_count != 0 || cur.write_locked) {
            return false;
        }
        auto desired = cur;
        desired.write_locked = true;
        return state_.compare_exchange_strong(cur, desired);
    }

    bool can_lock() {
        auto cur = state_.load();
        return cur.read_lock_count == 0 && ! cur.write_locked;
    }

    bool lock_shared() {
        auto cur = state_.load();
        lock_state desired{};
        do {
            if(cur.write_locked) {
                return false;
            }
            desired = cur;
            ++desired.read_lock_count;
        } while(! state_.compare_exchange_weak(cur, desired));
        return true;
    }

    bool can_lock_shared() {
        return ! state_.load().write_locked;
    }

    void release() {
        auto cur = state_.load();
        lock_state desired{};
        do {
            assert_with_exception(cur.write_locked, static_cast<bool>(cur.write_locked));
            assert_with_exception(cur.read_lock_count == 0, static_cast<std::size_t>(cur.read_lock_count));
            desired = cur;
            desired.write_locked = false;
        } while(! state_.compare_exchange_weak(cur, desired));
    }

    void release_shared() {
        auto cur = state_.load();
        lock_state desired{};
        do {
            assert_with_exception(! cur.write_locked, static_cast<bool>(cur.write_locked));
            assert_with_exception(cur.read_lock_count > 0, static_cast<std::size_t>(cur.read_lock_count));
            desired = cur;
            --desired.read_lock_count;
        } while(! state_.compare_exchange_weak(cur, desired));
    }

    /**
     * @brief getter for reference to authorized actions
     * @return reference to authorized users' actions
     */
    auth::authorized_users_action_set& authorized_actions() {
        return authorized_actions_;
    }

    /**
     * @brief getter for reference to public actions
     * @return reference to actions that are allowed for all users
     */
    auth::action_set& public_actions() {
        return public_actions_;
    }

    /**
     * @brief check whether the given user is allowed to perform all the given actions on this storage
     * @param user the user to check
     * @param actions the actions to check
     * @details check both authorized_actions and public_actions and
     * return whether the given user is allowed to perform all the actions given in `actions`.
     */
    [[nodiscard]] bool allows_user_actions(std::string_view user, auth::action_set const& actions) const {
        auto& user_actions = authorized_actions_.find_user_actions(user);
        return std::all_of(actions.begin(), actions.end(), [&](auto&& a) {
            return public_actions_.action_allowed(a) || user_actions.action_allowed(a);
        });
    }

    /**
     * @brief getter for storage key (return name if storage key is not assigned)
     */
    [[nodiscard]] std::string_view derived_storage_key() const noexcept {
        if (storage_key_) {
            return *storage_key_;
        }
        if (name_) {
            return *name_;
        }
        return original_name_;
    }

    /**
     * @brief getter for storage key
     */
    [[nodiscard]] std::optional<std::string_view> storage_key() const noexcept {
        return storage_key_;
    }
    /**
     * @brief setter for storage key
     * @param key the storage key
     */
    void storage_key(std::optional<std::string_view> key) noexcept {
        storage_key_ = key;
    }

    /**
     * @brief return the storage entry of the primary index owning this secondary index
     * @return the primary index storage entry, or std::nullopt if this is a primary or the primary is unknown
     */
    [[nodiscard]] std::optional<storage_entry> primary_entry() const noexcept {
        return primary_entry_;
    }

    /**
     * @brief set the primary index storage entry for this secondary index
     * @param value the primary index storage entry, or std::nullopt for primary indices
     */
    void primary_entry(std::optional<storage_entry> value) noexcept {
        primary_entry_ = value;
    }

    /**
     * @brief return the number of transactions currently referencing this storage
     */
    [[nodiscard]] std::size_t ref_transaction_count() const noexcept {
        return ref_transaction_count_.load();
    }

    /**
     * @brief increment the transaction reference count
     */
    void increment_ref_transaction_count() noexcept {
        ref_transaction_count_.fetch_add(1);
    }

    /**
     * @brief decrement the transaction reference count
     */
    void decrement_ref_transaction_count() noexcept {
        ref_transaction_count_.fetch_sub(1);
    }

    /**
     * @brief return whether deletion of this storage is reserved for background processing
     */
    [[nodiscard]] bool delete_reserved() const noexcept {
        return delete_reserved_.load();
    }

    /**
     * @brief set the delete_reserved flag
     * @param value true to reserve deletion, false to clear
     */
    void delete_reserved(bool value) noexcept {
        delete_reserved_.store(value);
    }

    /**
     * @brief return whether this entry is a partitioned table
     */
    [[nodiscard]] bool partitioned() const noexcept {
        return partitioned_;
    }

    /**
     * @brief return whether this entry is the current one for its name, i.e. the name refers to this entry
     * @details the flag is changed only while this entry (or its primary entry if this is a secondary index) is
     * exclusively locked, or before this entry becomes visible by name. So it's stable while the caller holds
     * the shared lock on the entry. See storage_manager for the details.
     */
    [[nodiscard]] bool current() const noexcept {
        return current_.load();
    }

    /**
     * @brief set whether this entry is the current one for its name
     * @details this is called only by storage_manager, which is responsible for keeping the flag consistent with
     * its name map. See storage_manager for when the flag may be changed.
     * @param value true if the name refers to this entry
     */
    void current(bool value) noexcept {
        current_.store(value);
    }

private:
    std::atomic<lock_state> state_{};
    std::optional<std::string> name_{};
    std::string original_name_{};
    std::optional<std::string> storage_key_{};
    bool is_primary_{true};
    std::optional<storage_entry> primary_entry_{};
    auth::authorized_users_action_set authorized_actions_{};
    auth::action_set public_actions_{};
    std::atomic_size_t ref_transaction_count_{};
    std::atomic_bool delete_reserved_{false};
    std::atomic_bool current_{false};
    bool partitioned_{false};
};

} // namespace impl

/**
 * @brief storage manager to manage storage entries, their names, storage keys and locks
 * @details the storage manager is responsible for the `current` flag of each entry (impl::storage_control::current()),
 * which tells whether the name of the entry refers to the entry. The flag is changed only by the storage manager
 * together with the name map (storage_names_) as follows so that it matches the name map.
 * - set to true when the name is registered to refer to the entry (add_entry(), replace_entry()), before the name
 *   becomes visible
 * - set to false when the name stops referring to the entry, i.e. the name is re-pointed to another entry
 *   (replace_entry()), or the entry is delete-reserved (reserve_delete_entry()) or removed (remove_entry())
 *
 * The flag may be changed only while the entry (or its primary entry if the entry is a secondary index) is
 * exclusively locked by the caller (e.g. the DDL transaction), or before the entry becomes reachable by name.
 * Then the flag is stable while the shared lock on the entry is held, so lock acquisition can check the flag to
 * verify that the locked entry is still the one the caller resolved by name (see is_current_entry()).
 */
class storage_manager {
public:
    /**
     * @brief create empty object
     */
    storage_manager() = default;

    /**
     * @brief destruct the object
     */
    ~storage_manager() = default;

    storage_manager(storage_manager const& other) = delete;
    storage_manager& operator=(storage_manager const& other) = delete;
    storage_manager(storage_manager&& other) noexcept = delete;
    storage_manager& operator=(storage_manager&& other) noexcept = delete;

    /**
     * @brief return the storage entry count
     * @return the number of storage entries in the manager
     */
    [[nodiscard]] std::size_t size() const noexcept;

    /**
     * @brief add new storage entry with name
     * @param entry new storage entry to add
     * @param name name of the storage. Pass std::nullopt to add an entry that is already
     * marked for deletion (delete-reserved), in which case the entry is not registered in the name lookup map.
     * If the name is already registered for another entry, the name is not registered for the new entry. Use
     * replace_entry() to replace the existing entry.
     * @param storage_key optional storage key for the index. if not provided, the name is used as the storage key
     * @param is_primary whether this is a primary index (table) or secondary index. default is true
     * @param primary_entry the storage entry of the primary index owning this secondary index. std::nullopt for primary indices.
     * @param original_name the original name of the storage before deletion. Used only when name is std::nullopt.
     * If both name and original_name are std::nullopt, original_name in storage_control will be empty.
     * @param lock optional unique lock to hold the new entry. If provided, the exclusive lock on the new entry is
     * acquired and added to `lock` before the entry becomes visible by name, so that no other operation can lock the
     * entry found by the name before `lock` is released.
     * @param partitioned whether the storage is a partitioned table. The flag is set before the entry becomes visible.
     * @details the `current` flag of the new entry is set before the name becomes visible, so this function
     * requires no lock for the flag.
     * @return true if the entry was added successfully
     * @return false is the entry already exists
     */
    bool add_entry(
        storage_entry entry,
        std::optional<std::string_view> name,
        std::optional<std::string_view> storage_key = std::nullopt,
        bool is_primary = true,
        std::optional<storage_entry> primary_entry = std::nullopt,
        std::optional<std::string_view> original_name = std::nullopt,
        unique_lock* lock = nullptr,
        bool partitioned = false
    );

    /**
     * @brief add new storage entry replacing the existing one with the same name (TRUNCATE TABLE)
     * @details the name is re-pointed directly from the replaced entry to the new entry, so that the name always
     * refers to either of them. The replaced entry is left as it is, so the caller should reserve its deletion.
     * If the new entry is primary, it's exclusively locked by `lock` before its name is registered.
     * @pre `replaced` (or its primary entry if it's a secondary index) is exclusively locked by `lock`, since this
     * function changes the `current` flag of `replaced` to false
     * @param entry new storage entry to add
     * @param replaced the existing storage entry to be replaced. The name must refer to it.
     * @param name name of the storage
     * @param storage_key optional storage key for the index. if not provided, the name is used as the storage key
     * @param is_primary whether this is a primary index (table) or secondary index
     * @param primary_entry the storage entry of the primary index owning this secondary index. std::nullopt for primary indices.
     * @param lock the unique lock of the transaction replacing the entry
     * @param partitioned whether the storage is a partitioned table. The flag is set before the entry becomes visible.
     * @return true if the entry was added successfully
     * @return false if the entry already exists, or the preconditions for `replaced` are not satisfied
     */
    bool replace_entry(
        storage_entry entry,
        storage_entry replaced,
        std::string_view name,
        std::optional<std::string_view> storage_key,
        bool is_primary,
        std::optional<storage_entry> primary_entry,
        unique_lock& lock,
        bool partitioned = false
    );

    /**
     * @brief remove storage entry
     * @pre the entry is delete-reserved (so its `current` flag is already false), or the entry (or its primary entry
     * if it's a secondary index) is exclusively locked by the caller, or no other operation accesses the entry
     * concurrently
     * @param entry storage entry to remove
     * @return true if the entry was removed successfully
     * @return false is the entry doesn't exist
     */
    bool remove_entry(storage_entry entry);

    /**
     * @brief reserve deletion of a storage entry
     * @pre the entry (or its primary entry if it's a secondary index) is exclusively locked by the caller (e.g. the
     * DDL transaction), or no other operation accesses the entry concurrently, since this function changes the
     * `current` flag of the entry to false
     * @param entry the storage entry to reserve for deletion
     * @details removes the entry from the name lookup map (only if the name still refers to this entry), sets
     * delete_reserved flag, but keeps the entry in storages_ for the maintenance thread to complete the deletion.
     * @return true if the entry was found and reserved
     * @return false if the entry was not found
     */
    bool reserve_delete_entry(storage_entry entry);

    /**
     * @brief return all storage entries that have their delete_reserved flag set
     * @details drains candidate_entries_, checks each against storages_, returns those with
     * delete_reserved set, then re-queues entries that are still present in storages_.
     * @return the list of delete-reserved storage entries
     */
    [[nodiscard]] std::vector<storage_entry> get_delete_reserved_entries();

    /**
     * @brief find storage entry by its identifier
     * @param entry
     * @return the storage control object for the entry
     * @return nullptr if the entry is not found
     */
    std::shared_ptr<impl::storage_control> find_entry(storage_entry entry);

    /**
     * @brief find storage key by the name
     * @param name the name of the storage to find
     * @return the storage key if found
     * @return nullopt if the entry is not found
     */
    std::optional<storage_entry> find_by_name(std::string_view name);

    /**
     * @brief create new unique lock object
     * @return new unique lock object with empty storage list (i.e. no storages locked yet)
     */
    std::unique_ptr<unique_lock> create_unique_lock();

    /**
     * @brief acquire unique locks for given storages and add them to the existing unique_lock object
     * @param storages list of storages to lock
     * @param lock unique lock RAII object to add more storages.
     * @details The unique locks are acquired for the storage entries and the storage list held by `lock` is updated with the new ones.
     * @return true if all storages were successfully locked and added to the lock
     * @return false if one of the storages failed to lock
     */
    bool add_locked_storages(storage_list_view storages, unique_lock& lock);

    /**
     * @brief release unique locks for given storages and remove them from the existing unique_lock object
     * @param storages list of storages to release
     * @param lock unique lock RAII object to remove storages.
     * @pre `lock` must hold locks for all storages in `storages`
     * @details The unique locks are release for the storage entries and the storage list held by `lock` is updated with the removed ones.
     * The behavior is undefined if `lock` does not hold locks for all storages in `storages`.
     */
    void remove_locked_storages(storage_list_view storages, unique_lock& lock);

    /**
     * @brief acquire locks for given storages and return RAII object to release them
     * @param storages list of storages to lock
     * @param parent optional unique lock to inherit from. If provided, shared locks are acquired for the
     * storage entries except ones included in the parent lock, assuming caller already own locks from parent.
     * @return shared_lock object that will release the locks
     * @return nullptr if acquiring one of the storages failed (including the case the storage entry is no longer
     * the one its name refers to, i.e. it was dropped or replaced by DDL after the caller resolved the entry)
     */
    std::unique_ptr<shared_lock> create_shared_lock(storage_list_view storages, unique_lock* parent = nullptr);

    /**
     * @brief clear all storage entries
     */
    void clear();

    /**
     * @brief generate a new unique surrogate ID for an index
     * @return the newly generated surrogate ID
     * @details this function is thread-safe
     */
    [[nodiscard]] std::uint64_t generate_surrogate_id();

    /**
     * @brief initialize the next surrogate ID counter
     * @param value the value to set for the next surrogate ID
     * @details this function should only be called during database initialization/recovery.
     * it is not thread-safe and should not be called concurrently with generate_surrogate_id().
     */
    void init_next_surrogate_id(std::uint64_t value);

    /**
     * @brief get the storage key for the given index name
     * @param name the name of the index
     * @return the storage key if found
     * @return nullopt if the entry is not found
     */
    [[nodiscard]] std::optional<std::string> get_storage_key(std::string_view name) const;

    /**
     * @brief get the storage key for the given index name, and whether it is a partitioned table
     * @param name the name of the index
     * @param partitioned filled with whether the storage is a partitioned table if found
     * @return the storage key if found
     * @return nullopt if the entry is not found
     */
    [[nodiscard]] std::optional<std::string> get_storage_key_and_partitioned(
        std::string_view name,
        bool& partitioned
    ) const;

    /**
     * @brief get the storage key for the given storage entry
     * @param entry the storage entry
     * @return the storage key if found
     * @return nullopt if the entry is not found
     */
    [[nodiscard]] std::optional<std::string> get_storage_key(storage_entry entry) const;

    /**
     * @brief get the index name for the given storage key
     * @param storage_key the storage key
     * @return the index name if found
     * @return nullopt if the entry is not found
     */
    [[nodiscard]] std::optional<std::string> get_index_name(std::string_view storage_key) const;

    /**
     * @brief return whether the entry is the current one for its name
     * @param entry the storage entry to check
     * @return true if the entry exists, is not delete-reserved, and its name refers to the entry
     * @return false otherwise, e.g. the entry has been dropped or replaced by DDL
     */
    [[nodiscard]] bool is_current_entry(storage_entry entry) const;

private:
    // Lock order of the accessors of the maps below: the accessor of storages_ may be held while acquiring
    // the accessor of storage_names_ or storage_keys_ (e.g. removing the name of the entry), but not the reverse.
    // Erasing an element waits for the accessors to the element to be released, so lookups by name or storage key
    // must release the accessor of storage_names_ or storage_keys_ before accessing storages_. Otherwise they
    // deadlock with the removal. Accessors of storage_names_ and storage_keys_ must not be held at the same time.
    tbb::concurrent_hash_map<storage_entry, std::shared_ptr<impl::storage_control>> storages_{};
    tbb::concurrent_hash_map<std::string, storage_entry> storage_names_{};
    tbb::concurrent_hash_map<std::string, storage_entry> storage_keys_{};
    tbb::concurrent_queue<storage_entry> candidate_entries_{};
    std::atomic<std::uint64_t> next_surrogate_id_{1000};

    std::pair<bool, storage_list> lock_internal(bool shared, storage_list_view storages, unique_lock* lock);

    bool add_entry_internal(
        storage_entry entry,
        std::optional<std::string_view> name,
        std::optional<std::string_view> storage_key,
        bool is_primary,
        std::optional<storage_entry> primary_entry,
        std::optional<std::string_view> original_name,
        unique_lock* lock,
        std::optional<storage_entry> replaced,
        bool partitioned
    );

    // return whether the name refers to `replaced`, and `replaced` (or its primary) is locked by `lock`
    [[nodiscard]] bool can_replace(std::string_view name, storage_entry replaced, unique_lock& lock) const;
};

};
