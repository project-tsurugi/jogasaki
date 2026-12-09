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

#include <glog/logging.h>

#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/utils/modify_status.h>
#include <jogasaki/utils/surrogate_id_utils.h>

namespace jogasaki::sos::driver {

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

std::string instance::child_storage_key(std::uint64_t partition_id) const {
    std::string ret{storage_key_};
    ret.append(utils::to_big_endian(partition_id));
    return ret;
}

std::unique_ptr<kvs::storage> instance::child_storage(std::uint64_t partition_id) const {
    return global::db()->get_storage(child_storage_key(partition_id));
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

}  // namespace jogasaki::sos::driver
