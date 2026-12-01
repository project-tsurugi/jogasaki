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

#include <string_view>

#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

/**
 * @brief iterator over the scan result of the storage handle
 * @details the common interface of the scan result returned by `adapter::storage::content_scan()`.
 * The semantics of the member functions are same as `kvs::iterator`.
 */
class iterator {
public:
    iterator() = default;
    virtual ~iterator() = default;
    iterator(iterator const& other) = delete;
    iterator& operator=(iterator const& other) = delete;
    iterator(iterator&& other) noexcept = delete;
    iterator& operator=(iterator&& other) noexcept = delete;

    /**
     * @brief proceed the iterator to the next entry
     * @return status::ok if the iterator successfully proceeded
     * @return status::not_found if the iterator reached the end of the scan range
     * @return otherwise, other status code (see `kvs::iterator::next()`)
     */
    [[nodiscard]] virtual status next() = 0;

    /**
     * @brief read the key of the current entry
     * @param k[out] the key of the current entry. The data pointed by this view gets invalidated after
     * the iterator is changed (e.g. `next()` is called) or destroyed.
     * @return status::ok if the operation is successful
     * @return otherwise, other status code (see `kvs::iterator::read_key()`)
     */
    [[nodiscard]] virtual status read_key(std::string_view& k) const = 0;

    /**
     * @brief read the value of the current entry
     * @param v[out] the value of the current entry. The data pointed by this view gets invalidated after
     * the iterator is changed (e.g. `next()` is called) or destroyed.
     * @return status::ok if the operation is successful
     * @return otherwise, other status code (see `kvs::iterator::read_value()`)
     */
    [[nodiscard]] virtual status read_value(std::string_view& v) const = 0;
};

}  // namespace jogasaki::sos::adapter
