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
#include "adapter.h"

#include <cstdint>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/kvs_storage.h>
#include <jogasaki/sos/adapter/partitioned.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/binary_printer.h>

namespace jogasaki::sos::adapter {

std::unique_ptr<storage> get_storage(std::string_view storage_key) {
    if(auto stg = get_partitioned_storage(storage_key)) {
        return stg;
    }
    return get_ordinary_storage(storage_key);
}

std::unique_ptr<storage> get_partitioned_storage(std::string_view storage_key) {
    if(auto e = global_registry().find(storage_key); e.has_value()) {
        return std::make_unique<partitioned_storage>(std::string{storage_key}, std::move(*e));
    }
    return nullptr;
}

std::unique_ptr<storage> get_ordinary_storage(std::string_view storage_key) {
    auto stg = global::db()->get_storage(storage_key);
    if(! stg) {
        return nullptr;
    }
    return std::make_unique<kvs_storage>(std::move(stg));
}

std::unique_ptr<storage> create_storage(std::string_view storage_key, sharksfin::StorageOptions const& options) {
    auto stg = global::db()->create_storage(storage_key, options);
    if(! stg) {
        return nullptr;
    }
    return std::make_unique<kvs_storage>(std::move(stg));
}

bool is_partitioned_table(::jogasaki::storage::storage_entry entry) {
    auto ctrl = global::storage_manager()->find_entry(entry);
    return ctrl && ctrl->partitioned();
}

std::unique_ptr<storage> create_partitioned_storage(
    std::string_view storage_key,
    sharksfin::StorageOptions const& options,
    partition_spec const& spec
) {
    std::shared_ptr<driver::instance> inst{};
    if(auto res = driver::create_instance(storage_key, options, inst); res != status::ok) {
        return nullptr;
    }
    registry_entry entry{std::move(inst), std::make_shared<partition_key_mapper const>(spec)};
    if(! global_registry().add(storage_key, entry)) {
        return nullptr;
    }
    return std::make_unique<partitioned_storage>(std::string{storage_key}, std::move(entry));
}

status register_partitioned_table(std::string_view storage_key, partition_spec const& spec) {
    std::shared_ptr<driver::instance> inst{};
    if(auto res = driver::open_instance(storage_key, inst); res != status::ok) {
        return res;
    }
    registry_entry entry{std::move(inst), std::make_shared<partition_key_mapper const>(spec)};
    if(! global_registry().add(storage_key, entry)) {
        return status::err_already_exists;
    }
    return status::ok;
}

status recover(std::vector<std::string> const& storage_keys) {
    std::vector<std::shared_ptr<driver::instance>> instances{};
    for(auto&& e : global_registry().entries()) {
        instances.emplace_back(e.instance_);
    }
    return driver::recover(instances, storage_keys);
}

status drop_partitions(
    request_context& rctx,
    std::string_view storage_key,
    std::vector<takatori::statement::details::partition_criteria> const& criteria
) {
    auto e = global_registry().find(storage_key);
    if(! e) {
        return status::not_found;
    }
    std::vector<driver::block_range> ranges{};
    if(auto res = e->mapper_->to_block_ranges(criteria, ranges); res != status::ok) {
        return res;
    }
    auto const& tx = rctx.transaction();
    if(! tx) {
        return status::err_illegal_operation;
    }
    return e->instance_->drop_blocks(tx->sos_tx_scope(), *tx->object(), ranges);
}

void reclaim_partitions() {
    for(auto&& e : global_registry().entries()) {
        if(auto res = e.instance_->reclaim(); res != status::ok) {
            LOG_LP(ERROR) << "failed to reclaim the dropped partitions of the partitioned table:"
                          << utils::binary_printer{e.instance_->storage_key()}.show_hyphen(false) << " status:" << res;
        }
    }
}

std::optional<std::string> find_partitioned_table(std::string_view storage_key) {
    if(global_registry().find(storage_key).has_value()) {
        return std::string{storage_key};
    }
    // child storage key is the storage key of the partitioned table followed by the partition id
    if(storage_key.size() <= sizeof(std::uint64_t)) {
        return std::nullopt;
    }
    auto prefix = storage_key.substr(0, storage_key.size() - sizeof(std::uint64_t));
    if(global_registry().find(prefix).has_value()) {
        return std::string{prefix};
    }
    return std::nullopt;
}

void reset_registry() {
    global_registry().clear();
}

}  // namespace jogasaki::sos::adapter
