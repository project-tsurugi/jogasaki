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
#include "convert_search_key.h"

#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <decimal.hh>

#include <takatori/decimal/triple.h>

#include <jogasaki/executor/expr/details/decimal_context.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/utils/convert_any.h>

namespace jogasaki::utils {

using data::any;

namespace {

// enough to represent any finite double value exactly in decimal
constexpr mpd_ssize_t exact_precision = 1200;
constexpr mpd_ssize_t exact_emax = 4000;

decimal::Context make_context(int round) {
    // no traps - the status flags are checked instead
    return decimal::Context{exact_precision, exact_emax, -exact_emax, round, 0};
}

// x (not representable) is replaced with a nearest value without changing the end point kind:
// "c >= 1.5" is "c >= 2", "c > 1.5" is "c > 1", "c <= 1.5" is "c <= 1", and "c < 1.5" is "c < 2"
bool round_up(search_key_side side, bool inclusive) {
    return (side == search_key_side::lower) == inclusive;
}

int round_mode(search_key_side side, bool inclusive) {
    return round_up(side, inclusive) ? MPD_ROUND_CEILING : MPD_ROUND_FLOOR;
}

// whether no column values satisfy the condition when the value is above (or below) the range of the column type
bool no_values(bool above, search_key_side side) {
    return side == search_key_side::equal || side == (above ? search_key_side::lower : search_key_side::upper);
}

int compare(decimal::Decimal const& x, decimal::Decimal const& y, decimal::Context& c) {
    return static_cast<int>(x.compare(y, c).i64());
}

template<class T>
search_key_conversion clamp_integer(any& a, bool above, search_key_side side) {
    if(no_values(above, side)) {
        return search_key_conversion::no_match;
    }
    // use the end of the type instead of opening the end point, in order not to include nulls
    a = any{std::in_place_type<T>, above ? std::numeric_limits<T>::max() : std::numeric_limits<T>::min()};
    return search_key_conversion::clamped;
}

template<class T>
search_key_conversion integer_from_integer(any& a, std::int64_t value, search_key_side side) {
    if(value > std::numeric_limits<T>::max()) {
        return clamp_integer<T>(a, true, side);
    }
    if(value < std::numeric_limits<T>::min()) {
        return clamp_integer<T>(a, false, side);
    }
    a = any{std::in_place_type<T>, static_cast<T>(value)};
    return search_key_conversion::converted;
}

template<class T>
search_key_conversion integer_from_exact(any& a, decimal::Decimal const& x, search_key_side side, bool inclusive) {
    auto c = make_context(round_mode(side, inclusive));
    auto r = x.rescale(0, c);
    if((c.status() & MPD_Inexact) != 0 && side == search_key_side::equal) {
        return search_key_conversion::no_match;
    }
    if(compare(r, decimal::Decimal{static_cast<std::int64_t>(std::numeric_limits<T>::max())}, c) > 0) {
        return clamp_integer<T>(a, true, side);
    }
    if(compare(r, decimal::Decimal{static_cast<std::int64_t>(std::numeric_limits<T>::min())}, c) < 0) {
        return clamp_integer<T>(a, false, side);
    }
    a = any{std::in_place_type<T>, static_cast<T>(r.i64())};
    return search_key_conversion::converted;
}

search_key_conversion decimal_from_exact(
    any& a,
    decimal::Decimal const& x,
    meta::field_type const& type,
    search_key_side side,
    bool inclusive
) {
    auto const& opt = type.option<meta::field_type_kind::decimal>();
    if(! opt || ! opt->precision_.has_value() || ! opt->scale_.has_value()) {
        return search_key_conversion::unsupported;
    }
    auto precision = static_cast<mpd_ssize_t>(opt->precision_.value());
    auto scale = static_cast<std::int64_t>(opt->scale_.value());
    auto c = make_context(round_mode(side, inclusive));
    auto r = x.rescale(-scale, c);
    if((c.status() & MPD_Inexact) != 0 && side == search_key_side::equal) {
        return search_key_conversion::no_match;
    }
    if(! r.iszero() && r.getconst()->digits > precision) {
        bool above = ! r.issigned();
        if(no_values(above, side)) {
            return search_key_conversion::no_match;
        }
        // the largest (or smallest) value of DECIMAL(p, s) is (10^p - 1) * 10^-s
        decimal::Decimal m{std::string(static_cast<std::size_t>(precision), '9') + "E-" + std::to_string(scale), c};
        if(! above) {
            m = m.minus(c);
        }
        a = any{std::in_place_type<takatori::decimal::triple>, takatori::decimal::triple{m}};
        return search_key_conversion::clamped;
    }
    a = any{std::in_place_type<takatori::decimal::triple>, takatori::decimal::triple{r}};
    return search_key_conversion::converted;
}

template<class T>
T parse_floating_point(std::string const& s) {
    if constexpr (std::is_same_v<T, float>) {
        return std::strtof(s.c_str(), nullptr);
    } else {
        return std::strtod(s.c_str(), nullptr);
    }
}

// compares the finite or infinite floating point value with the decimal value exactly
template<class T>
int compare_exact(T value, decimal::Decimal const& x, decimal::Context& c) {
    if(std::isinf(value)) {
        return value > 0 ? 1 : -1;
    }
    int exp{};
    auto fraction = std::frexp(static_cast<double>(value), &exp);
    constexpr int digits = std::numeric_limits<double>::digits;
    auto mantissa = static_cast<std::int64_t>(std::ldexp(fraction, digits));
    exp -= digits;
    decimal::Decimal d{mantissa};
    auto p = decimal::Decimal{2}.pow(decimal::Decimal{static_cast<std::int64_t>(std::abs(exp))}, c);
    d = exp >= 0 ? d.mul(p, c) : d.div(p, c);
    return compare(d, x, c);
}

template<class T>
search_key_conversion floating_point_from_exact(
    any& a,
    decimal::Decimal const& x,
    search_key_side side,
    bool inclusive
) {
    auto c = make_context(MPD_ROUND_HALF_EVEN);
    auto value = parse_floating_point<T>(x.to_sci());
    if(auto cmp = compare_exact(value, x, c); cmp != 0) {
        if(side == search_key_side::equal) {
            return search_key_conversion::no_match;
        }
        auto infinity = std::numeric_limits<T>::infinity();
        if(round_up(side, inclusive)) {
            if(cmp < 0) {
                value = std::nextafter(value, infinity);
            }
        } else if(cmp > 0) {
            value = std::nextafter(value, -infinity);
        }
    }
    a = any{std::in_place_type<T>, value};
    return search_key_conversion::converted;
}

search_key_conversion float4_from_float8(any& a, double value, search_key_side side, bool inclusive) {
    auto result = static_cast<float>(value);
    if(! std::isnan(value) && static_cast<double>(result) != value) {
        if(side == search_key_side::equal) {
            return search_key_conversion::no_match;
        }
        auto infinity = std::numeric_limits<float>::infinity();
        if(round_up(side, inclusive)) {
            if(static_cast<double>(result) < value) {
                result = std::nextafter(result, infinity);
            }
        } else if(static_cast<double>(result) > value) {
            result = std::nextafter(result, -infinity);
        }
    }
    a = any{std::in_place_type<float>, result};
    return search_key_conversion::converted;
}

search_key_conversion from_approximate(any& a, meta::field_type const& type, search_key_side side, bool inclusive) {
    using k = meta::field_type_kind;
    bool is_float = a.type_index() == any::index<float>;
    switch(type.kind()) {
        case k::float4:
            if(is_float) {
                return search_key_conversion::converted;
            }
            return float4_from_float8(a, a.to<double>(), side, inclusive);
        case k::float8:
            if(is_float) {
                a = any{std::in_place_type<double>, static_cast<double>(a.to<float>())};
            }
            return search_key_conversion::converted;
        default:
            return search_key_conversion::unsupported;
    }
}

std::optional<decimal::Decimal> exact_value(any const& a) {
    switch(a.type_index()) {
        case any::index<std::int32_t>: return decimal::Decimal{static_cast<std::int64_t>(a.to<std::int32_t>())};
        case any::index<std::int64_t>: return decimal::Decimal{a.to<std::int64_t>()};
        case any::index<takatori::decimal::triple>: return decimal::Decimal{a.to<takatori::decimal::triple>()};
        default: return std::nullopt;
    }
}

search_key_conversion from_exact(any& a, meta::field_type const& type, search_key_side side, bool inclusive) {
    using k = meta::field_type_kind;
    if(a.type_index() == any::index<std::int32_t> || a.type_index() == any::index<std::int64_t>) {
        auto value = a.type_index() == any::index<std::int32_t> ? a.to<std::int32_t>() : a.to<std::int64_t>();
        if(type.kind() == k::int4) {
            return integer_from_integer<std::int32_t>(a, value, side);
        }
        if(type.kind() == k::int8) {
            return integer_from_integer<std::int64_t>(a, value, side);
        }
    }
    // the triple is converted to Decimal with the thread local context
    executor::expr::details::ensure_decimal_context();
    auto x = exact_value(a);
    if(! x) {
        return search_key_conversion::unsupported;
    }
    switch(type.kind()) {
        case k::int4: return integer_from_exact<std::int32_t>(a, *x, side, inclusive);
        case k::int8: return integer_from_exact<std::int64_t>(a, *x, side, inclusive);
        case k::decimal: return decimal_from_exact(a, *x, type, side, inclusive);
        case k::float4: return floating_point_from_exact<float>(a, *x, side, inclusive);
        case k::float8: return floating_point_from_exact<double>(a, *x, side, inclusive);
        default: return search_key_conversion::unsupported;
    }
}

}  // namespace

search_key_conversion convert_search_key(
    any& a,
    meta::field_type const& type,
    search_key_side side,
    bool inclusive
) {
    using k = meta::field_type_kind;
    if(a) {
        switch(type.kind()) {
            case k::int4:
            case k::int8:
            case k::decimal:
            case k::float4:
            case k::float8:
                if(a.type_index() == any::index<float> || a.type_index() == any::index<double>) {
                    return from_approximate(a, type, side, inclusive);
                }
                return from_exact(a, type, side, inclusive);
            default:
                break;
        }
    }
    return convert_any(a, type) ? search_key_conversion::converted : search_key_conversion::unsupported;
}

}  // namespace jogasaki::utils
