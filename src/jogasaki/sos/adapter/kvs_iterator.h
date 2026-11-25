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

#include <memory>
#include <string_view>

#include <jogasaki/kvs/iterator.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

/**
 * @brief iterator delegating to `kvs::iterator`
 * @details the iterator returned from the storage handle of a non-partitioned table or an index
 */
class kvs_iterator : public iterator {
public:
    /**
     * @brief create new object
     * @param it the iterator to delegate to (must not be nullptr)
     */
    explicit kvs_iterator(std::unique_ptr<kvs::iterator> it) noexcept;

    [[nodiscard]] status next() override;

    [[nodiscard]] status read_key(std::string_view& k) const override;

    [[nodiscard]] status read_value(std::string_view& v) const override;

private:
    std::unique_ptr<kvs::iterator> it_{};
};

}  // namespace jogasaki::sos::adapter
