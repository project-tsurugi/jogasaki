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
#include "driver.h"

#include <algorithm>
#include <iterator>
#include <map>
#include <set>
#include <unordered_map>

#include <glog/logging.h>

#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/binary_printer.h>
#include <jogasaki/utils/modify_status.h>
#include <jogasaki/utils/surrogate_id_utils.h>

namespace jogasaki::sos::driver {

// ---------------------------------------------------------------- iterator

iterator::iterator(
    std::shared_ptr<instance> inst,
    kvs::transaction& tx,
    std::vector<block> blocks,
    scan_range range,
    std::size_t limit,
    kvs::scan_options options
) :
    inst_(std::move(inst)),
    tx_(std::addressof(tx)),
    blocks_(std::move(blocks)),
    range_(std::move(range)),
    limit_(limit),
    options_(options)
{}

status iterator::open_current() {
    auto const& b = blocks_[index_];
    if(auto res = inst_->open_child_storage(b.partition_id_, child_); res != status::ok) {
        return res;
    }
    std::string_view begin{};
    auto begin_kind = kvs::end_point_kind::unbound;
    std::string_view end{};
    auto end_kind = kvs::end_point_kind::unbound;
    if(range_.begin_kind_ != kvs::end_point_kind::unbound && b.blockid_ == range_.blocks_.begin_blockid_) {
        begin = range_.begin_subkey_;
        begin_kind = range_.begin_kind_;
    }
    if(range_.end_kind_ != kvs::end_point_kind::unbound && b.blockid_ == range_.blocks_.end_blockid_) {
        end = range_.end_subkey_;
        end_kind = range_.end_kind_;
    }
    if(limit_ == 0) {
        return child_->content_scan(*tx_, begin, begin_kind, end, end_kind, options_, it_);
    }
    return child_->content_scan(*tx_, begin, begin_kind, end, end_kind, it_, limit_ - count_, options_.reverse_);
}

status iterator::next() {
    while(true) {
        if(limit_ != 0 && count_ >= limit_) {
            return status::not_found;
        }
        if(! it_) {
            if(index_ >= blocks_.size()) {
                return status::not_found;
            }
            if(auto res = open_current(); res != status::ok) {
                if(res == status::not_found) {
                    // empty range in this block
                    it_.reset();
                    ++index_;
                    continue;
                }
                return res;
            }
        }
        auto res = it_->next();
        if(res == status::ok) {
            ++count_;
            return res;
        }
        if(res != status::not_found) {
            return res;
        }
        it_.reset();
        child_.reset();
        ++index_;
    }
}

status iterator::read_blockid(std::string_view& blockid) const {
    if(! it_) {
        return status::err_illegal_operation;
    }
    blockid = blocks_[index_].blockid_;
    return status::ok;
}

status iterator::read_subkey(std::string_view& subkey) const {
    if(! it_) {
        return status::err_illegal_operation;
    }
    return it_->read_key(subkey);
}

status iterator::read_value(std::string_view& value) const {
    if(! it_) {
        return status::err_illegal_operation;
    }
    return it_->read_value(value);
}

// ---------------------------------------------------------------- request_scope

request_scope::request_scope(tx_scope& parent) noexcept :
    parent_(std::addressof(parent))
{}

request_scope::~request_scope() noexcept {
    for(auto&& [key, l] : locked_) {
        l.entry_->lock_.fetch_sub(1);
        if(parent_->created_without_commit(key.first, key.second)) {
            // the transaction has ended while the statement locked the block, so remove the entry instead of it
            l.inst_->remove_entry_if_unused(key.second);
        }
    }
}

status request_scope::lock_shared(std::shared_ptr<instance> const& inst, std::uint64_t partition_id, bool created) {
    std::lock_guard lk{mutex_};
    std::pair key{inst->id(), partition_id};
    if(locked_.count(key) != 0) {
        return status::ok;
    }
    auto* e = inst->find_or_create_entry(partition_id);
    auto cur = e->lock_.load();
    while(true) {
        if((cur & block_entry::tombstone_bit) != 0) {
            return status::err_missing_operation_target;
        }
        if((cur & block_entry::exclusive_bit) != 0) {
            return status::err_illegal_operation;
        }
        if(e->lock_.compare_exchange_weak(cur, cur + 1)) {
            break;
        }
    }
    locked_.emplace(key, locked_entry{inst, e});
    parent_->add_reference(inst, partition_id, e, created);
    return status::ok;
}

// ---------------------------------------------------------------- tx_scope

tx_scope::~tx_scope() noexcept {
    // not notified - treat it as not committed
    notify_end_transaction(false);
}

std::unique_ptr<request_scope> tx_scope::create_request_scope() {
    return std::make_unique<request_scope>(*this);
}

void tx_scope::notify_end_transaction(bool committed) noexcept {
    decltype(references_) refs{};
    decltype(exclusives_) exclusives{};
    {
        std::lock_guard lk{mutex_};
        if(ended_) {
            return;
        }
        ended_ = true;
        if(committed) {
            refs = std::move(references_);
        }
        exclusives = std::move(exclusives_);
    }
    for(auto&& [key, r] : exclusives) {
        auto partition_id = key.second;
        if(committed) {
            // no statement holds the shared lock while the exclusive lock is held, so overwrite it
            r.entry_->lock_.store(block_entry::tombstone_bit);
            try {
                r.inst_->add_reclaim_target(partition_id);
            } catch(std::exception const& e) {
                // the partition is left until the orphan child storages are reclaimed on the next startup
                LOG_LP(ERROR) << "failed to add the reclaim target partition_id:" << partition_id << " " << e.what();
            }
        } else {
            // keep the entry since other transactions may have found it to lock
            r.entry_->lock_.store(0);
        }
    }
    // references_ is not modified after ended_ is set, so read it without the mutex
    for(auto&& [key, r] : committed ? refs : references_) {
        r.entry_->refs_.fetch_sub(1);
    }
    if(! committed) {
        for(auto&& [key, r] : references_) {
            if(r.created_) {
                // other transactions cannot find the partition since the management table row is not committed.
                // If a statement still locks the block, the request scope removes the entry on releasing the lock.
                r.inst_->remove_entry_if_unused(key.second);
            }
        }
    }
}

void tx_scope::add_reference(
    std::shared_ptr<instance> const& inst,
    std::uint64_t partition_id,
    block_entry* entry,
    bool created
) {
    std::lock_guard lk{mutex_};
    assert_with_exception(! ended_, partition_id);
    std::pair key{inst->id(), partition_id};
    if(references_.count(key) != 0) {
        return;
    }
    entry->refs_.fetch_add(1);
    references_.emplace(key, reference{inst, entry, created});
}

bool tx_scope::created_without_commit(std::uint64_t instance_id, std::uint64_t partition_id) {
    std::lock_guard lk{mutex_};
    if(! ended_) {
        return false;
    }
    // references_ is emptied on the end of the committed transaction
    auto it = references_.find({instance_id, partition_id});
    return it != references_.end() && it->second.created_;
}

status tx_scope::lock_exclusive(std::shared_ptr<instance> const& inst, std::uint64_t partition_id) {
    std::lock_guard lk{mutex_};
    if(ended_) {
        return status::err_inactive_transaction;
    }
    std::pair key{inst->id(), partition_id};
    if(exclusives_.count(key) != 0) {
        return status::ok;
    }
    auto* e = inst->find_or_create_entry(partition_id);
    auto cur = e->lock_.load();
    while(true) {
        if((cur & block_entry::tombstone_bit) != 0) {
            return status::err_missing_operation_target;
        }
        if(cur != 0) {
            // used by a running statement, or locked exclusively by other transaction
            return status::err_illegal_operation;
        }
        if(e->lock_.compare_exchange_weak(cur, block_entry::exclusive_bit)) {
            break;
        }
    }
    exclusives_.emplace(key, reference{inst, e, false});
    return status::ok;
}

// ---------------------------------------------------------------- instance

instance::instance(std::uint64_t id, std::unique_ptr<kvs::storage> management) :
    id_(id),
    storage_key_(utils::to_big_endian(id)),
    management_(std::move(management))
{}

std::uint64_t instance::id() const noexcept {
    return id_;
}

std::string_view instance::storage_key() const noexcept {
    return storage_key_;
}

kvs::storage& instance::management() noexcept {
    return *management_;
}

status instance::get_options(sharksfin::StorageOptions& options) {
    return management_->get_options(options);
}

status instance::set_options(sharksfin::StorageOptions const& options) {
    return management_->set_options(options);
}

/**
 * @brief decode the value of the management table row into the partition id
 * @details the value is the partition id (8 bytes, big endian).
 * @return status::ok if successful
 * @return status::err_data_corruption if the value is in any other format (e.g. the one with the protobuf part
 * following the partition id)
 */
static status decode_management_value(std::string_view value, std::uint64_t& out) {
    // report it as data corruption rather than ignoring the rest, which would treat the block as the default state
    if(value.size() != sizeof(std::uint64_t)) {
        LOG_LP(ERROR) << "unexpected management table value size:" << value.size();
        return status::err_data_corruption;
    }
    out = utils::from_big_endian(value);
    return status::ok;
}

std::string instance::child_storage_key(std::uint64_t partition_id) const {
    std::string ret{storage_key_};
    ret.append(utils::to_big_endian(partition_id));
    return ret;
}

std::unique_ptr<kvs::storage> instance::child_storage(std::uint64_t partition_id) const {
    return global::db()->get_storage(child_storage_key(partition_id));
}

status instance::open_child_storage(std::uint64_t partition_id, std::unique_ptr<kvs::storage>& out) const {
    out = child_storage(partition_id);
    if(! out) {
        LOG_LP(ERROR) << "child storage not found partition_id:" << partition_id;
        return status::err_unknown;
    }
    return status::ok;
}

block_entry* instance::find_or_create_entry(std::uint64_t partition_id) {
    std::lock_guard lk{entries_mutex_};
    auto& p = entries_[partition_id];
    if(! p) {
        p = std::make_unique<block_entry>();
    }
    return p.get();
}

void instance::remove_entry_if_unused(std::uint64_t partition_id) noexcept {
    std::lock_guard lk{entries_mutex_};
    auto it = entries_.find(partition_id);
    if(it == entries_.end()) {
        return;
    }
    if(it->second->lock_.load() != 0 || it->second->refs_.load() != 0) {
        return;
    }
    entries_.erase(it);
}

bool instance::has_entry(std::uint64_t partition_id) {
    std::lock_guard lk{entries_mutex_};
    return entries_.count(partition_id) != 0;
}

status instance::find_block(kvs::transaction& tx, std::string_view blockid, std::uint64_t& out) {
    std::string_view v{};
    if(auto res = management_->content_get(tx, blockid, v); res != status::ok) {
        // same as the point read on the primary index (e.g. the block is being created by other transaction)
        utils::modify_concurrent_operation_status(tx, res, false);
        return res;
    }
    return decode_management_value(v, out);
}

status instance::open_block(
    request_scope& scope,
    kvs::transaction& tx,
    std::string_view blockid,
    std::unique_ptr<kvs::storage>& out
) {
    std::uint64_t pid{};
    if(auto res = find_block(tx, blockid, pid); res != status::ok) {
        return res;
    }
    if(auto res = scope.lock_shared(shared_from_this(), pid, false); res != status::ok) {
        return res;
    }
    return open_child_storage(pid, out);
}

status instance::content_get(
    request_scope& scope,
    kvs::transaction& tx,
    std::string_view blockid,
    std::string_view subkey,
    std::string_view& value
) {
    std::unique_ptr<kvs::storage> child{};
    if(auto res = open_block(scope, tx, blockid, child); res != status::ok) {
        return res;
    }
    return child->content_get(tx, subkey, value);
}

status instance::content_put(
    request_scope& scope,
    kvs::transaction& tx,
    std::string_view blockid,
    std::string_view subkey,
    std::string_view value,
    kvs::put_option option,
    std::vector<lob::lob_id_type> const& lobs
) {
    std::uint64_t pid{};
    bool created = false;
    std::unique_ptr<kvs::storage> created_child{};
    auto res = find_block(tx, blockid, pid);
    if(res == status::not_found) {
        if(option == kvs::put_option::update) {
            return status::not_found;
        }
        pid = next_partition_id_++;
        // the child storage is created in the transaction so that it is discarded on abort (TS7)
        if(auto r = global::db()->create_storage(tx, child_storage_key(pid), {}, created_child); r != status::ok) {
            // already_exists should not happen since the partition id is not reused
            return r == status::already_exists ? status::err_unknown : r;
        }
        if(auto r = management_->content_put(tx, blockid, utils::to_big_endian(pid), kvs::put_option::create);
           r != status::ok) {
            return r;
        }
        created = true;
    } else if(res != status::ok) {
        return res;
    }
    if(auto r = scope.lock_shared(shared_from_this(), pid, created); r != status::ok) {
        return r;
    }
    auto child = std::move(created_child);
    if(! created) {
        if(auto r = open_child_storage(pid, child); r != status::ok) {
            return r;
        }
    }
    return child->content_put(tx, subkey, value, option, lobs);
}

status instance::content_delete(
    request_scope& scope,
    kvs::transaction& tx,
    std::string_view blockid,
    std::string_view subkey
) {
    std::unique_ptr<kvs::storage> child{};
    if(auto res = open_block(scope, tx, blockid, child); res != status::ok) {
        return res;
    }
    return child->content_delete(tx, subkey);
}

// read the current entry of the management table, returning not_found if the entry is concurrently removed
static status read_management_entry(
    kvs::transaction& tx,
    kvs::iterator& it,
    std::string_view& key,
    std::string_view& value
) {
    if(auto res = it.read_key(key); res != status::ok) {
        utils::modify_concurrent_operation_status(tx, res, true);
        return res;
    }
    if(auto res = it.read_value(value); res != status::ok) {
        utils::modify_concurrent_operation_status(tx, res, true);
        return res;
    }
    return status::ok;
}

status instance::list_blocks(kvs::transaction& tx, block_range const& range, std::vector<iterator::block>& out) {
    std::unique_ptr<kvs::iterator> mit{};
    if(auto res = management_->content_scan(
           tx,
           range.begin_blockid_,
           range.begin_kind_,
           range.end_blockid_,
           range.end_kind_,
           mit
       );
       res != status::ok) {
        return res == status::not_found ? status::ok : res;
    }
    while(true) {
        if(auto res = mit->next(); res != status::ok) {
            return res == status::not_found ? status::ok : res;
        }
        std::string_view k{};
        std::string_view v{};
        if(auto res = read_management_entry(tx, *mit, k, v); res != status::ok) {
            if(res == status::not_found) {
                continue;
            }
            return res;
        }
        std::uint64_t pid{};
        if(auto res = decode_management_value(v, pid); res != status::ok) {
            return res;
        }
        out.emplace_back(iterator::block{std::string{k}, pid});
    }
}

status instance::content_scan(
    request_scope& scope,
    kvs::transaction& tx,
    scan_range const& range,
    std::unique_ptr<iterator>& it,
    std::size_t limit,
    kvs::scan_options const& options
) {
    // phase 1: fix the target blocks and lock them in shared mode
    std::vector<iterator::block> blocks{};
    if(auto res = list_blocks(tx, range.blocks_, blocks); res != status::ok) {
        return res;
    }
    for(auto&& b : blocks) {
        if(auto res = scope.lock_shared(shared_from_this(), b.partition_id_, false); res != status::ok) {
            return res;
        }
    }
    if(options.reverse_) {
        std::reverse(blocks.begin(), blocks.end());
    }
    // phase 2: scan each child storage lazily
    it = std::make_unique<iterator>(shared_from_this(), tx, std::move(blocks), range, limit, options);
    return status::ok;
}

void instance::init_next_partition_id(std::uint64_t partition_id) noexcept {
    next_partition_id_.store(partition_id);
}

status instance::drop_blocks(tx_scope& scope, kvs::transaction& tx, std::vector<block_range> const& ranges) {
    for(auto&& r : ranges) {
        std::vector<iterator::block> blocks{};
        if(auto res = list_blocks(tx, r, blocks); res != status::ok) {
            return res;
        }
        for(auto&& b : blocks) {
            if(auto res = scope.lock_exclusive(shared_from_this(), b.partition_id_); res != status::ok) {
                return res;
            }
            if(auto res = management_->content_delete(tx, b.blockid_); res != status::ok && res != status::not_found) {
                return res;
            }
        }
    }
    return status::ok;
}

void instance::add_reclaim_target(std::uint64_t partition_id) {
    std::lock_guard lk{reclaim_mutex_};
    reclaim_targets_.emplace_back(partition_id);
}

bool instance::referenced(std::uint64_t partition_id) {
    std::lock_guard lk{entries_mutex_};
    auto it = entries_.find(partition_id);
    // tombstone entries are never removed, so missing entry should not happen
    return it != entries_.end() && it->second->refs_.load() != 0;
}

status instance::reclaim() {
    // serialize the reclaim calls, while adding the targets may run concurrently
    std::lock_guard rk{reclaiming_mutex_};
    std::vector<std::uint64_t> targets{};
    {
        std::lock_guard lk{reclaim_mutex_};
        targets = reclaim_targets_;
    }
    // tombstone entries accept no new references, so the child storage is not accessed once the references are gone
    std::vector<std::uint64_t> done{};
    status ret = status::ok;
    for(auto pid : targets) {
        if(referenced(pid)) {
            continue;
        }
        if(auto child = child_storage(pid); child) {
            if(auto res = child->delete_storage(); res != status::ok) {
                LOG_LP(ERROR) << "failed to delete the child storage partition_id:" << pid << " status:" << res;
                ret = res;
                continue;
            }
        }
        done.emplace_back(pid);
    }
    std::lock_guard lk{reclaim_mutex_};
    auto& v = reclaim_targets_;
    v.erase(
        std::remove_if(v.begin(), v.end(), [&](auto pid) { return std::find(done.begin(), done.end(), pid) != done.end(); }),
        v.end()
    );
    return ret;
}

status instance::list_partition_ids(std::set<std::uint64_t>& out) {
    std::unique_ptr<kvs::transaction> tx{};
    if(auto res = kvs::transaction::create_transaction(*global::db(), tx); res != status::ok) {
        return res;
    }
    std::vector<iterator::block> blocks{};
    auto res = list_blocks(*tx, block_range{}, blocks);
    // read only, so the result of the transaction does not matter
    (void) tx->abort_transaction();
    if(res != status::ok) {
        return res;
    }
    std::set<std::uint64_t> ret{};
    for(auto&& b : blocks) {
        ret.emplace(b.partition_id_);
    }
    out = std::move(ret);
    return status::ok;
}

std::vector<std::uint64_t> instance::reclaim_targets() {
    std::lock_guard lk{reclaim_mutex_};
    return reclaim_targets_;
}

// ---------------------------------------------------------------- free functions

status create_instance(
    std::string_view storage_key,
    sharksfin::StorageOptions const& options,
    std::shared_ptr<instance>& out
) {
    if(! utils::is_surrogate_id(storage_key)) {
        return status::err_invalid_argument;
    }
    auto stg = global::db()->create_storage(storage_key, options);
    if(! stg) {
        return status::err_already_exists;
    }
    out = std::make_shared<instance>(utils::from_big_endian(storage_key), std::move(stg));
    return status::ok;
}

bool is_child_storage_key(std::string_view storage_key) noexcept {
    return storage_key.size() == 2 * sizeof(std::uint64_t) && storage_key[0] == '\0';
}

namespace {

// deletes the orphan child storages of the management table, logging failures
void delete_orphans(std::string_view management_key, std::vector<std::uint64_t> const& partition_ids) {
    for(auto pid : partition_ids) {
        auto key = std::string{management_key} + utils::to_big_endian(pid);
        auto stg = global::db()->get_storage(key);
        if(! stg) {
            continue;
        }
        if(auto res = stg->delete_storage(); res != status::ok) {
            LOG_LP(WARNING) << "failed to delete the orphan child storage:"
                            << utils::binary_printer{key}.show_hyphen(false) << " status:" << res;
            continue;
        }
        VLOG_LP(log_info) << "deleted the orphan child storage:" << utils::binary_printer{key}.show_hyphen(false);
    }
}

}  // namespace

status recover(
    std::vector<std::shared_ptr<instance>> const& instances,
    std::vector<std::string> const& storage_keys
) {
    // group the partition ids of the child storages by the storage key of the management table
    std::map<std::string_view, std::vector<std::uint64_t>> groups{};
    for(auto&& n : storage_keys) {
        if(! is_child_storage_key(n)) {
            continue;
        }
        std::string_view name{n};
        auto prefix = name.substr(0, sizeof(std::uint64_t));
        groups[prefix].emplace_back(utils::from_big_endian(name.substr(prefix.size())));
    }
    std::unordered_map<std::string_view, instance*> owners{};
    for(auto&& inst : instances) {
        std::uint64_t max_id{};
        if(auto it = groups.find(inst->storage_key()); it != groups.end()) {
            max_id = *std::max_element(it->second.begin(), it->second.end());
        }
        inst->init_next_partition_id(max_id + 1);
        owners.emplace(inst->storage_key(), inst.get());
    }
    for(auto&& [prefix, pids] : groups) {
        auto it = owners.find(prefix);
        if(it == owners.end()) {
            // the management table is dropped or being dropped
            delete_orphans(prefix, pids);
            continue;
        }
        std::set<std::uint64_t> referenced{};
        if(auto res = it->second->list_partition_ids(referenced); res != status::ok) {
            // judging with incomplete references would delete the partitions in use
            LOG_LP(WARNING) << "skipped deleting the orphan child storages of the partitioned table:"
                            << utils::binary_printer{prefix}.show_hyphen(false) << " status:" << res;
            continue;
        }
        std::vector<std::uint64_t> orphans{};
        std::copy_if(pids.begin(), pids.end(), std::back_inserter(orphans), [&](auto pid) {
            return referenced.count(pid) == 0;
        });
        delete_orphans(prefix, orphans);
    }
    return status::ok;
}

status open_instance(std::string_view storage_key, std::shared_ptr<instance>& out) {
    if(! utils::is_surrogate_id(storage_key)) {
        return status::err_invalid_argument;
    }
    auto stg = global::db()->get_storage(storage_key);
    if(! stg) {
        return status::not_found;
    }
    out = std::make_shared<instance>(utils::from_big_endian(storage_key), std::move(stg));
    return status::ok;
}

status delete_instance(instance& sos) {
    std::vector<std::string> names{};
    if(auto res = global::db()->list_storages(names); res != status::ok) {
        return res;
    }
    auto prefix = sos.storage_key();
    for(auto&& n : names) {
        if(n.size() == prefix.size() + sizeof(std::uint64_t) && std::string_view{n}.substr(0, prefix.size()) == prefix) {
            if(auto stg = global::db()->get_storage(n); stg) {
                if(auto res = stg->delete_storage(); res != status::ok) {
                    return res;
                }
            }
        }
    }
    return sos.management().delete_storage();
}

std::unique_ptr<tx_scope> create_tx_scope() {
    return std::make_unique<tx_scope>();
}

}  // namespace jogasaki::sos::driver
