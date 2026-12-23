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

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <jogasaki/transaction_type_kind.h>

namespace jogasaki::dispatch {

/**
 * @brief transaction options of the dispatched query (EXPERIMENTAL)
 */
struct dds_transaction_options {
    transaction_type_kind type{transaction_type_kind::rtx};
    std::string label{};
    std::vector<std::string> read_areas_inclusive{};
    std::vector<std::string> read_areas_exclusive{};
    std::optional<std::uint32_t> scan_parallel{};
    std::vector<std::string> write_preserves{};
    bool modifies_definitions{};
};

/**
 * @brief Arrow type of CHAR columns of the dispatched query
 */
enum class dds_character_field_type {
    string,
    fixed_size_binary,
};

/**
 * @brief unit of TIMESTAMP columns of the dispatched query
 */
enum class dds_timestamp_unit {
    nanosecond,
    microsecond,
    millisecond,
};

/**
 * @brief type conversion options of the dispatched query (EXPERIMENTAL)
 * @details The same as the type-related options of the Arrow dump. A value that the Arrow type cannot represent
 * makes the job fail.
 */
struct dds_type_conversion {
    dds_character_field_type character_field_type{dds_character_field_type::string};
    dds_timestamp_unit timestamp_unit{dds_timestamp_unit::nanosecond};
};

}  // namespace jogasaki::dispatch
