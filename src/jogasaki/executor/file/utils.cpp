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
#include "utils.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <decimal.hh>

#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>

#include <jogasaki/executor/expr/details/decimal_context.h>
#include <jogasaki/executor/file/time_unit_kind.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/field_type_traits.h>

namespace jogasaki::executor::file {

std::optional<std::int64_t> value_in_time_unit(
    runtime_t<meta::field_type_kind::time_point> v,
    time_unit_kind kind
) {
    std::int64_t secs = v.seconds_since_epoch().count();
    std::int64_t subsecs_ns = v.subsecond().count();  // [0, 1'000'000'000)
    std::int64_t units_per_sec{};
    std::int64_t ns_per_unit{};
    using k = time_unit_kind;
    switch(kind) {
        case k::second: units_per_sec = 1; ns_per_unit = 1'000'000'000; break;
        case k::millisecond: units_per_sec = 1'000; ns_per_unit = 1'000'000; break;
        case k::microsecond: units_per_sec = 1'000'000; ns_per_unit = 1'000; break;
        case k::nanosecond: [[fallthrough]];
        default: units_per_sec = 1'000'000'000; ns_per_unit = 1; break;
    }
    std::int64_t subsecs = subsecs_ns / ns_per_unit;
    if(secs < 0 && subsecs > 0) {
        // borrow one second so that the intermediate product stays in range near the lower limit
        secs += 1;
        subsecs -= units_per_sec;
    }
    std::int64_t ret{};
    if(__builtin_mul_overflow(secs, units_per_sec, &ret)) {
        return std::nullopt;
    }
    if(__builtin_add_overflow(ret, subsecs, &ret)) {
        return std::nullopt;
    }
    return ret;
}

std::optional<takatori::decimal::triple> rescale_decimal(
    runtime_t<meta::field_type_kind::decimal> v,
    std::size_t precision,
    std::size_t scale
) {
    // this can run on threads that never evaluated expressions, so set up decimal context here
    expr::details::ensure_decimal_context();
    // decimal::context is thread local and may retain the flags raised by previous operations
    decimal::context.clear_status();
    decimal::Decimal x{v};
    auto y = x.rescale(-static_cast<std::int64_t>(scale));
    if((decimal::context.status() & (MPD_Inexact | MPD_IEEE_Invalid_operation)) != 0) {
        return std::nullopt;
    }
    if(static_cast<std::int64_t>(precision) < y.get()->digits) {
        return std::nullopt;
    }
    return takatori::decimal::triple{y};
}

namespace {

enum class dump_support {
    none,
    arrow_only,
    arrow_and_parquet,
};

// lists every kind without default, so that adding a kind fails to compile until its dump support is decided
dump_support dump_support_of(meta::field_type_kind kind) noexcept {
    using k = meta::field_type_kind;
    switch(kind) {
        case k::boolean:
        case k::int4:
        case k::int8:
        case k::float4:
        case k::float8:
        case k::decimal:
        case k::character:
        case k::octet:
        case k::date:
        case k::time_of_day:
        case k::time_point:
            return dump_support::arrow_and_parquet;
        case k::int1:
        case k::int2:
            return dump_support::arrow_only;
        case k::undefined:
        case k::bit:
        case k::blob:
        case k::clob:
        case k::time_interval:
        case k::array:
        case k::record:
        case k::unknown:
        case k::row_reference:
        case k::row_id:
        case k::declared:
        case k::extension:
        case k::reference_column_position:
        case k::reference_column_name:
        case k::pointer:
            return dump_support::none;
    }
    return dump_support::none;
}

}  // namespace

bool arrow_dump_supported(meta::field_type_kind kind) noexcept {
    return dump_support_of(kind) != dump_support::none;
}

bool parquet_dump_supported(meta::field_type_kind kind) noexcept {
    return dump_support_of(kind) == dump_support::arrow_and_parquet;
}

}  // namespace jogasaki::executor::file
