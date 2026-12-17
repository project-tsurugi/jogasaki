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
#include "partitioned.h"

#include <exception>

#include <glog/logging.h>

#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/index/field_factory.h>
#include <jogasaki/kvs/coding_context.h>
#include <jogasaki/kvs/readable_stream.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/request_context.h>
#include <jogasaki/utils/handle_kvs_errors.h>

namespace jogasaki::sos::adapter {

// ---------------------------------------------------------------- partition_spec

status make_partition_spec(yugawara::storage::index const& index, partition_spec& out) {
    auto&& pkeys = index.partition_key_columns();
    for(auto&& e : pkeys) {
        if(e.prefix_extractor()) {
            return status::err_unsupported;
        }
    }
    auto fields = index::index_fields(index, true);
    partition_spec ret{};
    ret.key_fields_.reserve(fields.size());
    for(auto&& f : fields) {
        ret.key_fields_.emplace_back(partition_spec::key_field{f.type_, f.spec_, f.nullable_});
    }
    ret.partition_key_count_ = pkeys.size();
    out = std::move(ret);
    return status::ok;
}

// ---------------------------------------------------------------- partition_key_mapper

partition_key_mapper::partition_key_mapper(partition_spec spec) noexcept :
    spec_(std::move(spec))
{}

bool partition_key_mapper::split(std::string_view index_key, std::string_view& blockid, std::string_view& subkey) const {
    // the index key is not always aligned to the field boundaries (e.g. pivots of the parallel scan)
    kvs::readable_stream s{index_key.data(), index_key.size()};
    kvs::coding_context ctx{};
    for(std::size_t i = 0; i < spec_.partition_key_count_; ++i) {
        auto const& f = spec_.key_fields_[i];
        if(! kvs::try_consume_stream(s, f.type_, f.spec_, f.nullable_, ctx)) {
            return false;
        }
    }
    blockid = index_key.substr(0, s.size());
    subkey = index_key.substr(s.size());
    return true;
}

status partition_key_mapper::to_scan_range(
    std::string_view begin_key,
    kvs::end_point_kind begin_kind,
    std::string_view end_key,
    kvs::end_point_kind end_kind,
    driver::scan_range& out
) const {
    using kind = kvs::end_point_kind;
    driver::scan_range ret{};
    if(begin_kind != kind::unbound) {
        std::string_view b{};
        std::string_view s{};
        if(split(begin_key, b, s)) {
            if(begin_kind == kind::prefixed_exclusive && s.empty()) {
                ret.blocks_.begin_blockid_ = b;
                ret.blocks_.begin_kind_ = kind::exclusive;
            } else {
                ret.blocks_.begin_blockid_ = b;
                ret.blocks_.begin_kind_ = kind::inclusive;
                ret.begin_subkey_ = s;
                ret.begin_kind_ = begin_kind;
            }
        } else {
            ret.blocks_.begin_blockid_ = begin_key;
            ret.blocks_.begin_kind_ = begin_kind;
        }
    }
    if(end_kind != kind::unbound) {
        std::string_view b{};
        std::string_view s{};
        if(split(end_key, b, s)) {
            if(end_kind == kind::prefixed_exclusive && s.empty()) {
                ret.blocks_.end_blockid_ = b;
                ret.blocks_.end_kind_ = kind::exclusive;
            } else if(end_kind == kind::prefixed_inclusive && s.empty()) {
                ret.blocks_.end_blockid_ = b;
                ret.blocks_.end_kind_ = kind::inclusive;
            } else {
                ret.blocks_.end_blockid_ = b;
                ret.blocks_.end_kind_ = kind::inclusive;
                ret.end_subkey_ = s;
                ret.end_kind_ = end_kind;
            }
        } else {
            ret.blocks_.end_blockid_ = end_key;
            ret.blocks_.end_kind_ = end_kind;
        }
    }
    out = std::move(ret);
    return status::ok;
}

// ---------------------------------------------------------------- registry

bool registry::add(std::string_view storage_key, registry_entry entry) {
    std::lock_guard lk{mutex_};
    return map_.emplace(std::string{storage_key}, std::move(entry)).second;
}

std::optional<registry_entry> registry::find(std::string_view storage_key) const {
    std::lock_guard lk{mutex_};
    if(auto it = map_.find(std::string{storage_key}); it != map_.end()) {
        return it->second;
    }
    return std::nullopt;
}

void registry::remove(std::string_view storage_key) {
    std::lock_guard lk{mutex_};
    map_.erase(std::string{storage_key});
}

std::vector<registry_entry> registry::entries() const {
    std::lock_guard lk{mutex_};
    std::vector<registry_entry> ret{};
    ret.reserve(map_.size());
    for(auto&& [k, v] : map_) {
        ret.emplace_back(v);
    }
    return ret;
}

void registry::clear() {
    std::lock_guard lk{mutex_};
    map_.clear();
}

registry& global_registry() {
    static registry r{};
    return r;
}

// ---------------------------------------------------------------- partitioned_iterator

partitioned_iterator::partitioned_iterator(std::unique_ptr<driver::iterator> it) noexcept :
    it_(std::move(it))
{}

status partitioned_iterator::next() {
    return it_->next();
}

status partitioned_iterator::read_key(std::string_view& key) const {
    std::string_view b{};
    std::string_view s{};
    if(auto res = it_->read_blockid(b); res != status::ok) {
        return res;
    }
    if(auto res = it_->read_subkey(s); res != status::ok) {
        return res;
    }
    key_.assign(b);
    key_.append(s);
    key = key_;
    return status::ok;
}

status partitioned_iterator::read_value(std::string_view& value) const {
    return it_->read_value(value);
}

// ---------------------------------------------------------------- partitioned_storage

namespace {

driver::request_scope* scope_of(request_context& rctx) {
    auto* ret = rctx.sos_request_scope();
    if(ret == nullptr) {
        // the executor did not set the request scope on this path - should not happen
        LOG_LP(ERROR) << "request scope is not available for the partitioned table";
    }
    return ret;
}

// set the error info for the errors specific to the driver, otherwise the caller reports them as unexpected errors
// - the driver converts status::concurrent_operation on its internal reads into err_serialization_failure (aborting
//   the transaction) unless it is treated as not_found, so report it as the primary index read does
// - err_illegal_operation means the partition is locked by DROP PARTITION, and err_missing_operation_target means the
//   partition is already dropped by DROP PARTITION (tombstone). Both are reported in the same way as the table locked
//   by DDL, since the DML is interrupted by the DDL.
status report_error(request_context& rctx, status res) {
    if(res == status::err_serialization_failure) {
        handle_kvs_errors(rctx, res);
    } else if(res == status::err_missing_operation_target) {
        set_error_context(
            rctx,
            error_code::sql_execution_exception,
            "DML operation accessed the partition dropped by DROP PARTITION operation",
            res
        );
    } else if(res == status::err_illegal_operation) {
        set_error_context(
            rctx,
            error_code::sql_execution_exception,
            "DML operation was blocked by DROP PARTITION operation on the partition",
            res
        );
    }
    return res;
}

}  // namespace

partitioned_storage::partitioned_storage(std::string storage_key, registry_entry entry) noexcept :
    storage_key_(std::move(storage_key)),
    entry_(std::move(entry))
{}

status partitioned_storage::scan(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view begin_key,
    kvs::end_point_kind begin_kind,
    std::string_view end_key,
    kvs::end_point_kind end_kind,
    std::size_t limit,
    kvs::scan_options const& options,
    std::unique_ptr<iterator>& it
) {
    auto* scope = scope_of(rctx);
    if(scope == nullptr) {
        return status::err_illegal_operation;
    }
    driver::scan_range range{};
    if(auto res = entry_.mapper_->to_scan_range(begin_key, begin_kind, end_key, end_kind, range); res != status::ok) {
        return res;
    }
    std::unique_ptr<driver::iterator> dit{};
    if(auto res = entry_.instance_->content_scan(*scope, tx, range, dit, limit, options); res != status::ok) {
        return report_error(rctx, res);
    }
    it = std::make_unique<partitioned_iterator>(std::move(dit));
    return status::ok;
}

status partitioned_storage::do_content_scan(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view begin_key,
    kvs::end_point_kind begin_kind,
    std::string_view end_key,
    kvs::end_point_kind end_kind,
    std::unique_ptr<iterator>& it,
    std::size_t limit,
    bool reverse
) {
    kvs::scan_options opts{};
    opts.reverse_ = reverse;
    return scan(rctx, tx, begin_key, begin_kind, end_key, end_kind, limit, opts, it);
}

status partitioned_storage::do_content_scan(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view begin_key,
    kvs::end_point_kind begin_kind,
    std::string_view end_key,
    kvs::end_point_kind end_kind,
    kvs::scan_options const& options,
    std::unique_ptr<iterator>& it
) {
    return scan(rctx, tx, begin_key, begin_kind, end_key, end_kind, 0, options, it);
}

status partitioned_storage::content_get(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key,
    std::string_view& value
) {
    auto* scope = scope_of(rctx);
    if(scope == nullptr) {
        return status::err_illegal_operation;
    }
    std::string_view b{};
    std::string_view s{};
    if(! entry_.mapper_->split(key, b, s)) {
        return status::err_invalid_key_length;
    }
    return report_error(rctx, entry_.instance_->content_get(*scope, tx, b, s, value));
}

status partitioned_storage::do_content_put(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key,
    std::string_view value,
    kvs::put_option option,
    std::vector<lob::lob_id_type> const& lobs
) {
    auto* scope = scope_of(rctx);
    if(scope == nullptr) {
        return status::err_illegal_operation;
    }
    std::string_view b{};
    std::string_view s{};
    if(! entry_.mapper_->split(key, b, s)) {
        return status::err_invalid_key_length;
    }
    return report_error(rctx, entry_.instance_->content_put(*scope, tx, b, s, value, option, lobs));
}

status partitioned_storage::content_delete(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key
) {
    auto* scope = scope_of(rctx);
    if(scope == nullptr) {
        return status::err_illegal_operation;
    }
    std::string_view b{};
    std::string_view s{};
    if(! entry_.mapper_->split(key, b, s)) {
        return status::err_invalid_key_length;
    }
    return report_error(rctx, entry_.instance_->content_delete(*scope, tx, b, s));
}

status partitioned_storage::set_options(sharksfin::StorageOptions const& options) {
    return entry_.instance_->set_options(options);
}

status partitioned_storage::get_options(sharksfin::StorageOptions& options) {
    return entry_.instance_->get_options(options);
}

status partitioned_storage::delete_storage() {
    if(auto res = driver::delete_instance(*entry_.instance_); res != status::ok) {
        return res;
    }
    global_registry().remove(storage_key_);
    return status::ok;
}

}  // namespace jogasaki::sos::adapter
