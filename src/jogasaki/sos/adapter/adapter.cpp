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

#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/kvs_storage.h>
#include <jogasaki/sos/adapter/partitioned.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/transaction_context.h>

namespace jogasaki::sos::adapter {

std::unique_ptr<storage> get_storage(std::string_view storage_key) {
    if(auto e = global_registry().find(storage_key); e.has_value()) {
        return std::make_unique<partitioned_storage>(std::string{storage_key}, std::move(*e));
    }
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

status begin_statement(request_context& rctx, ::jogasaki::storage::storage_list_view storages) {
    bool partitioned = false;
    auto& smgr = *global::storage_manager();
    for(auto&& e : storages) {
        auto ctrl = smgr.find_entry(e);
        if(! ctrl) {
            continue;
        }
        if(global_registry().find(ctrl->derived_storage_key()).has_value()) {
            partitioned = true;
            break;
        }
    }
    if(! partitioned) {
        return status::ok;
    }
    auto tx = rctx.transaction();
    if(! tx) {
        return status::err_illegal_operation;
    }
    auto& txs = tx->sos_tx_scope();
    rctx.sos_request_scope(txs.create_request_scope());
    return status::ok;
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

status recover() {
    std::vector<std::shared_ptr<driver::instance>> instances{};
    for(auto&& e : global_registry().entries()) {
        instances.emplace_back(e.instance_);
    }
    return driver::recover(instances);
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
