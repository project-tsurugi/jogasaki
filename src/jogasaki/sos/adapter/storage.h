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
#include <string_view>
#include <vector>

#include <sharksfin/StorageOptions.h>

#include <jogasaki/kvs/storage.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/lob/lob_id.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/status.h>

namespace jogasaki {
class request_context;
}

namespace jogasaki::sos::adapter {

/**
 * @brief storage handle used by the SQL execution engine
 * @details the common interface to access the storage of a table or an index. The SQL execution engine
 * accesses the storages through this interface without knowing whether the table is partitioned or not.
 * The semantics of the member functions are same as the corresponding functions of `kvs::storage`, except that
 * the data access functions receive the request context in addition to the transaction.
 * @note the transaction passed to the data access functions is the one actually used for the access.
 * It can be a strand of the transaction held by the request context (see `kvs::transaction::acquire_strand()`),
 * so it is passed separately from the request context.
 */
class storage {
public:
    storage() = default;
    virtual ~storage() = default;
    storage(storage const& other) = delete;
    storage& operator=(storage const& other) = delete;
    storage(storage&& other) noexcept = delete;
    storage& operator=(storage&& other) noexcept = delete;

    /**
     * @brief scan the storage with given key conditions
     * @param rctx the request context of the statement accessing the storage
     * @param tx transaction used for the scan
     * @param begin_key the begin key
     * @param begin_kind endpoint of the begin key
     * @param end_key the end key
     * @param end_kind endpoint of the end key
     * @param it[out] iterator for the scan result
     * @param limit the maximum number of entries to scan
     * @param reverse if true, the scan is done in reverse order (from end to begin)
     * @return status code same as `kvs::storage::content_scan()`
     */
    [[nodiscard]] status content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        std::unique_ptr<iterator>& it,
        std::size_t limit = 0,
        bool reverse = false
    ) {
        return do_content_scan(rctx, tx, begin_key, begin_kind, end_key, end_kind, it, limit, reverse);
    }

    /**
     * @brief scan the storage with given key conditions and scan options
     * @param rctx the request context of the statement accessing the storage
     * @param tx transaction used for the scan
     * @param begin_key the begin key
     * @param begin_kind endpoint of the begin key
     * @param end_key the end key
     * @param end_kind endpoint of the end key
     * @param options the scan options
     * @param it[out] iterator for the scan result
     * @return status code same as `kvs::storage::content_scan()`
     */
    [[nodiscard]] status content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        kvs::scan_options const& options,
        std::unique_ptr<iterator>& it
    ) {
        return do_content_scan(rctx, tx, begin_key, begin_kind, end_key, end_kind, options, it);
    }

    /**
     * @brief get the value for the given key
     * @param rctx the request context of the statement accessing the storage
     * @param tx transaction used for the point query
     * @param key key for searching
     * @param value[out] the value of the entry matching the key
     * @return status code same as `kvs::storage::content_get()`
     */
    [[nodiscard]] virtual status content_get(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view& value
    ) = 0;

    /**
     * @brief put the value for the given key
     * @param rctx the request context of the statement accessing the storage
     * @param tx transaction used
     * @param key the key for the entry
     * @param value the value for the entry
     * @param option option to set put mode
     * @param lobs the lob ids referenced by the value
     * @return status code same as `kvs::storage::content_put()`
     */
    [[nodiscard]] status content_put(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view value,
        kvs::put_option option = kvs::put_option::create_or_update,
        std::vector<lob::lob_id_type> const& lobs = {}
    ) {
        return do_content_put(rctx, tx, key, value, option, lobs);
    }

    /**
     * @brief remove the entry for the given key
     * @param rctx the request context of the statement accessing the storage
     * @param tx transaction used for the delete operation
     * @param key the key for searching
     * @return status code same as `kvs::storage::content_delete()`
     */
    [[nodiscard]] virtual status content_delete(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key
    ) = 0;

    /**
     * @brief set the storage options
     * @param options storage options to set
     * @return status code same as `kvs::storage::set_options()`
     */
    [[nodiscard]] virtual status set_options(sharksfin::StorageOptions const& options) = 0;

    /**
     * @brief get the storage options
     * @param options[out] storage options
     * @return status code same as `kvs::storage::get_options()`
     */
    [[nodiscard]] virtual status get_options(sharksfin::StorageOptions& options) = 0;

    /**
     * @brief delete the storage
     * @return status code same as `kvs::storage::delete_storage()`
     */
    [[nodiscard]] virtual status delete_storage() = 0;

protected:
    // the functions with default arguments are non-virtual and delegate to these, as default arguments of virtual
    // functions are resolved by the static type

    [[nodiscard]] virtual status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        std::unique_ptr<iterator>& it,
        std::size_t limit,
        bool reverse
    ) = 0;

    [[nodiscard]] virtual status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        kvs::scan_options const& options,
        std::unique_ptr<iterator>& it
    ) = 0;

    [[nodiscard]] virtual status do_content_put(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view value,
        kvs::put_option option,
        std::vector<lob::lob_id_type> const& lobs
    ) = 0;
};

}  // namespace jogasaki::sos::adapter
