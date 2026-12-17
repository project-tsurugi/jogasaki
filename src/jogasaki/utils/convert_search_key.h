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

#include <jogasaki/data/any.h>
#include <jogasaki/meta/field_type.h>

namespace jogasaki::utils {

/**
 * @brief how a value of the search key is compared with the key column.
 */
enum class search_key_side {
    /// @brief the key column must be equal to the value.
    equal,
    /// @brief the value is the lower limit of the key column.
    lower,
    /// @brief the value is the upper limit of the key column.
    upper,
};

/**
 * @brief the result of convert_search_key().
 */
enum class search_key_conversion {
    /// @brief the converted value can be used with the original end point kind.
    converted,
    /// @brief the converted value is the end of the column type, and the end point must be inclusive.
    clamped,
    /// @brief no values of the column type satisfy the condition.
    no_match,
    /// @brief the conversion is not supported.
    unsupported,
};

/**
 * @brief converts a value to the type of the key column with keeping the meaning of the comparison.
 * @details the value may not be representable in the column type. In such case, the value must not be truncated,
 * because the search key decides which rows are read, updated, or deleted.
 * - equal: nothing matches
 * - lower/upper: moves to the nearest value in the range, or nothing matches if the range has no column values.
 *   If the comparison holds for all values on the side, the value becomes the end of the column type (clamped).
 *
 * The exact numeric values (int4, int8 and decimal) are converted to any numeric column types, and the approximate
 * numeric values (float4 and float8) only to the approximate numeric column types.
 * The values of other types are not converted, and must have the type of the column.
 * NaN is greater than any other values.
 * @param a the value, which is replaced with the converted one unless no_match or unsupported is returned
 * @param type the key column type
 * @param side how the value is compared
 * @param inclusive whether the end point is inclusive. This is ignored if `side` is equal.
 * @return the conversion result
 */
search_key_conversion convert_search_key(
    data::any& a,
    meta::field_type const& type,
    search_key_side side,
    bool inclusive
);

}  // namespace jogasaki::utils
