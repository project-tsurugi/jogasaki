/*
 * Copyright 2018-2024 Project Tsurugi.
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
#include <cstdint>
#include <optional>

#include <takatori/decimal/triple.h>

#include <jogasaki/executor/file/time_unit_kind.h>
#include <jogasaki/meta/field_type_traits.h>

namespace jogasaki::executor::file {

/**
 * @brief convert time point runtime value to integer represented in the specified time unit
 * @details the sub-unit part of the value is truncated toward negative infinity.
 * This function does not depend on Apache Arrow so that callers built with any C++ standard can use it.
 * @param v the time point value
 * @param kind the time unit: `second`, `millisecond`, `microsecond` or `nanosecond`.
 * `unspecified` and values other than these four are treated as `nanosecond`.
 * @return the number of the time units since epoch
 * @return std::nullopt if the result cannot be represented in 64-bit signed integer
 */
[[nodiscard]] std::optional<std::int64_t> value_in_time_unit(
    runtime_t<meta::field_type_kind::time_point> v,
    time_unit_kind kind
);

/**
 * @brief convert decimal runtime value to the representation of DECIMAL(precision, scale)
 * @details the result has the exponent `-scale`, so that its coefficient can be written as the unscaled value
 * of a fixed-scale decimal (e.g. Arrow Decimal128 or Parquet DECIMAL).
 * This function does not depend on Apache Arrow so that callers built with any C++ standard can use it.
 * @param v the decimal value
 * @param precision the precision of the destination type
 * @param scale the scale of the destination type
 * @return the rescaled value
 * @return std::nullopt if the value needs rounding or its coefficient exceeds `precision` digits
 */
[[nodiscard]] std::optional<takatori::decimal::triple> rescale_decimal(
    runtime_t<meta::field_type_kind::decimal> v,
    std::size_t precision,
    std::size_t scale
);

}  // namespace jogasaki::executor::file
