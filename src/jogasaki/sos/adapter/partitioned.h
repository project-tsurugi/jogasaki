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
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <yugawara/storage/index.h>

#include <jogasaki/kvs/coder.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

/**
 * @brief configuration of the partition key mapper
 * @details the leading partition_key_count_ fields of the index key form the blockid, and the rest form the subkey.
 */
struct partition_spec {
    /**
     * @brief the field of the index key
     */
    struct key_field {
        meta::field_type type_{};
        kvs::coding_spec spec_{};
        bool nullable_{};
    };

    /**
     * @brief the fields of the index key, in the order of the key
     */
    std::vector<key_field> key_fields_{};

    /**
     * @brief the number of the leading key fields forming the partition key
     */
    std::size_t partition_key_count_{};
};

/**
 * @brief creates partition_spec from the index
 * @param index the primary index of the partitioned table
 * @param out [out] the created spec, available only when status::ok is returned
 * @return status::ok if successful
 * @return status::err_unsupported if the index uses virtual columns
 */
[[nodiscard]] status make_partition_spec(yugawara::storage::index const& index, partition_spec& out);

}  // namespace jogasaki::sos::adapter
