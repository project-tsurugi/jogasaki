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
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

/**
 * @brief storage handle delegating to `kvs::storage`
 * @details the storage handle for a non-partitioned table or an index. The request context is not used.
 */
class kvs_storage : public storage {
public:
    /**
     * @brief create new object
     * @param stg the storage to delegate to (must not be nullptr)
     */
    explicit kvs_storage(std::unique_ptr<kvs::storage> stg) noexcept;

    [[nodiscard]] status content_get(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view& value
    ) override;

    [[nodiscard]] status content_delete(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key
    ) override;

    [[nodiscard]] status set_options(sharksfin::StorageOptions const& options) override;

    [[nodiscard]] status get_options(sharksfin::StorageOptions& options) override;

    [[nodiscard]] status delete_storage() override;

protected:
    [[nodiscard]] status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        std::unique_ptr<iterator>& it,
        std::size_t limit,
        bool reverse
    ) override;

    [[nodiscard]] status do_content_scan(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view begin_key,
        kvs::end_point_kind begin_kind,
        std::string_view end_key,
        kvs::end_point_kind end_kind,
        kvs::scan_options const& options,
        std::unique_ptr<iterator>& it
    ) override;

    [[nodiscard]] status do_content_put(
        request_context& rctx,
        kvs::transaction& tx,
        std::string_view key,
        std::string_view value,
        kvs::put_option option,
        std::vector<lob::lob_id_type> const& lobs
    ) override;

private:
    std::unique_ptr<kvs::storage> stg_{};
};

}  // namespace jogasaki::sos::adapter
