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
#include "kvs_storage.h"

#include <utility>

#include <jogasaki/kvs/iterator.h>
#include <jogasaki/sos/adapter/kvs_iterator.h>

namespace jogasaki::sos::adapter {

namespace {

status wrap_iterator(status res, std::unique_ptr<kvs::iterator>& src, std::unique_ptr<iterator>& out) {
    if(res != status::ok) {
        return res;
    }
    out = std::make_unique<kvs_iterator>(std::move(src));
    return status::ok;
}

}  // namespace

kvs_storage::kvs_storage(std::unique_ptr<kvs::storage> stg) noexcept :
    stg_(std::move(stg))
{}

status kvs_storage::do_content_scan(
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
    (void) rctx;
    std::unique_ptr<kvs::iterator> kvs_it{};
    auto res = stg_->content_scan(tx, begin_key, begin_kind, end_key, end_kind, kvs_it, limit, reverse);
    return wrap_iterator(res, kvs_it, it);
}

status kvs_storage::do_content_scan(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view begin_key,
    kvs::end_point_kind begin_kind,
    std::string_view end_key,
    kvs::end_point_kind end_kind,
    kvs::scan_options const& options,
    std::unique_ptr<iterator>& it
) {
    (void) rctx;
    std::unique_ptr<kvs::iterator> kvs_it{};
    auto res = stg_->content_scan(tx, begin_key, begin_kind, end_key, end_kind, options, kvs_it);
    return wrap_iterator(res, kvs_it, it);
}

status kvs_storage::content_get(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key,
    std::string_view& value
) {
    (void) rctx;
    return stg_->content_get(tx, key, value);
}

status kvs_storage::do_content_put(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key,
    std::string_view value,
    kvs::put_option option,
    std::vector<lob::lob_id_type> const& lobs
) {
    (void) rctx;
    return stg_->content_put(tx, key, value, option, lobs);
}

status kvs_storage::content_delete(
    request_context& rctx,
    kvs::transaction& tx,
    std::string_view key
) {
    (void) rctx;
    return stg_->content_delete(tx, key);
}

status kvs_storage::set_options(sharksfin::StorageOptions const& options) {
    return stg_->set_options(options);
}

status kvs_storage::get_options(sharksfin::StorageOptions& options) {
    return stg_->get_options(options);
}

status kvs_storage::delete_storage() {
    return stg_->delete_storage();
}

}  // namespace jogasaki::sos::adapter
