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
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/decimal/triple.h>

#include <jogasaki/accessor/text.h>
#include <jogasaki/data/any.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/utils/convert_search_key.h>

namespace jogasaki::utils {

using data::any;
using takatori::decimal::triple;
using kind = meta::field_type_kind;
using side = search_key_side;
using result = search_key_conversion;

class convert_search_key_test : public ::testing::Test {
public:
    static meta::field_type int4() {
        return meta::field_type{meta::field_enum_tag<kind::int4>};
    }
    static meta::field_type int8() {
        return meta::field_type{meta::field_enum_tag<kind::int8>};
    }
    static meta::field_type float4() {
        return meta::field_type{meta::field_enum_tag<kind::float4>};
    }
    static meta::field_type float8() {
        return meta::field_type{meta::field_enum_tag<kind::float8>};
    }
    static meta::field_type decimal(std::size_t precision, std::size_t scale) {
        return meta::field_type{std::make_shared<meta::decimal_field_option>(precision, scale)};
    }
    static any i4(std::int32_t v) {
        return any{std::in_place_type<std::int32_t>, v};
    }
    static any i8(std::int64_t v) {
        return any{std::in_place_type<std::int64_t>, v};
    }
    static any f4(float v) {
        return any{std::in_place_type<float>, v};
    }
    static any f8(double v) {
        return any{std::in_place_type<double>, v};
    }
    static any dec(char const* v) {
        return any{std::in_place_type<triple>, triple{v}};
    }

    // converts the value, and returns the result
    static result convert(any& a, meta::field_type const& type, side s, bool inclusive = true) {
        return convert_search_key(a, type, s, inclusive);
    }
};

TEST_F(convert_search_key_test, integer_to_int4) {
    auto a = i8(10);
    EXPECT_EQ(result::converted, convert(a, int4(), side::equal));
    EXPECT_EQ(i4(10), a);

    // out of range
    a = i8(4294967297LL);
    EXPECT_EQ(result::no_match, convert(a, int4(), side::equal));
    a = i8(3000000000LL);
    EXPECT_EQ(result::no_match, convert(a, int4(), side::lower, false));
    a = i8(3000000000LL);
    EXPECT_EQ(result::clamped, convert(a, int4(), side::upper, false));
    EXPECT_EQ(i4(std::numeric_limits<std::int32_t>::max()), a);
    a = i8(-3000000000LL);
    EXPECT_EQ(result::clamped, convert(a, int4(), side::lower, false));
    EXPECT_EQ(i4(std::numeric_limits<std::int32_t>::min()), a);
    a = i8(-3000000000LL);
    EXPECT_EQ(result::no_match, convert(a, int4(), side::upper, true));
}

TEST_F(convert_search_key_test, integer_to_int8) {
    auto a = i4(10);
    EXPECT_EQ(result::converted, convert(a, int8(), side::equal));
    EXPECT_EQ(i8(10), a);
}

TEST_F(convert_search_key_test, decimal_to_int4) {
    auto a = dec("2.0");
    EXPECT_EQ(result::converted, convert(a, int4(), side::equal));
    EXPECT_EQ(i4(2), a);

    a = dec("1.5");
    EXPECT_EQ(result::no_match, convert(a, int4(), side::equal));
    a = dec("1.5");  // c >= 1.5 is c >= 2
    EXPECT_EQ(result::converted, convert(a, int4(), side::lower, true));
    EXPECT_EQ(i4(2), a);
    a = dec("1.5");  // c > 1.5 is c > 1
    EXPECT_EQ(result::converted, convert(a, int4(), side::lower, false));
    EXPECT_EQ(i4(1), a);
    a = dec("1.5");  // c <= 1.5 is c <= 1
    EXPECT_EQ(result::converted, convert(a, int4(), side::upper, true));
    EXPECT_EQ(i4(1), a);
    a = dec("1.5");  // c < 1.5 is c < 2
    EXPECT_EQ(result::converted, convert(a, int4(), side::upper, false));
    EXPECT_EQ(i4(2), a);
    a = dec("-1.5");  // c >= -1.5 is c >= -1
    EXPECT_EQ(result::converted, convert(a, int4(), side::lower, true));
    EXPECT_EQ(i4(-1), a);
    a = dec("-1.5");  // c <= -1.5 is c <= -2
    EXPECT_EQ(result::converted, convert(a, int4(), side::upper, true));
    EXPECT_EQ(i4(-2), a);
}

TEST_F(convert_search_key_test, decimal_to_int4_out_of_range) {
    // c < 2147483647.5 holds for all values
    auto a = dec("2147483647.5");
    EXPECT_EQ(result::clamped, convert(a, int4(), side::upper, false));
    EXPECT_EQ(i4(std::numeric_limits<std::int32_t>::max()), a);
    a = dec("2147483647.5");
    EXPECT_EQ(result::converted, convert(a, int4(), side::upper, true));
    EXPECT_EQ(i4(std::numeric_limits<std::int32_t>::max()), a);
    a = dec("2147483647.5");
    EXPECT_EQ(result::no_match, convert(a, int4(), side::lower, true));
    a = dec("-99999999999999999999999999999999999999");
    EXPECT_EQ(result::clamped, convert(a, int4(), side::lower, false));
    EXPECT_EQ(i4(std::numeric_limits<std::int32_t>::min()), a);
}

TEST_F(convert_search_key_test, decimal_to_int8) {
    auto a = dec("9223372036854775807.5");
    EXPECT_EQ(result::no_match, convert(a, int8(), side::equal));
    a = dec("9223372036854775806.5");
    EXPECT_EQ(result::converted, convert(a, int8(), side::lower, true));
    EXPECT_EQ(i8(std::numeric_limits<std::int64_t>::max()), a);
}

TEST_F(convert_search_key_test, to_decimal) {
    auto a = i4(12);
    EXPECT_EQ(result::converted, convert(a, decimal(5, 2), side::equal));
    EXPECT_EQ(any(std::in_place_type<triple>, triple{"12.00"}), a);

    a = dec("1.234");
    EXPECT_EQ(result::no_match, convert(a, decimal(5, 2), side::equal));
    a = dec("1.234");
    EXPECT_EQ(result::converted, convert(a, decimal(5, 2), side::lower, true));
    EXPECT_EQ(dec("1.24"), a);
    a = dec("1.234");
    EXPECT_EQ(result::converted, convert(a, decimal(5, 2), side::upper, true));
    EXPECT_EQ(dec("1.23"), a);
    a = dec("-1.234");
    EXPECT_EQ(result::converted, convert(a, decimal(5, 2), side::upper, true));
    EXPECT_EQ(dec("-1.24"), a);
}

TEST_F(convert_search_key_test, to_decimal_out_of_range) {
    auto a = i4(1000);
    EXPECT_EQ(result::no_match, convert(a, decimal(5, 2), side::equal));
    a = i4(1000);
    EXPECT_EQ(result::no_match, convert(a, decimal(5, 2), side::lower, true));
    a = i4(1000);
    EXPECT_EQ(result::clamped, convert(a, decimal(5, 2), side::upper, false));
    EXPECT_EQ(dec("999.99"), a);
    a = i4(-1000);
    EXPECT_EQ(result::clamped, convert(a, decimal(5, 2), side::lower, false));
    EXPECT_EQ(dec("-999.99"), a);
    // rounding makes the value out of range
    a = dec("999.995");
    EXPECT_EQ(result::converted, convert(a, decimal(5, 2), side::upper, true));
    EXPECT_EQ(dec("999.99"), a);
    a = dec("999.995");
    EXPECT_EQ(result::no_match, convert(a, decimal(5, 2), side::lower, true));
}

TEST_F(convert_search_key_test, exact_to_float8) {
    auto a = dec("0.5");
    EXPECT_EQ(result::converted, convert(a, float8(), side::equal));
    EXPECT_EQ(f8(0.5), a);

    // the nearest double of 0.1 is greater than 0.1
    a = dec("0.1");
    EXPECT_EQ(result::no_match, convert(a, float8(), side::equal));
    a = dec("0.1");
    EXPECT_EQ(result::converted, convert(a, float8(), side::lower, true));
    EXPECT_EQ(f8(0.1), a);
    a = dec("0.1");
    EXPECT_EQ(result::converted, convert(a, float8(), side::upper, true));
    EXPECT_EQ(f8(std::nextafter(0.1, 0.0)), a);

    // 2^53 + 1 is not representable
    a = i8((1LL << 53) + 1);
    EXPECT_EQ(result::no_match, convert(a, float8(), side::equal));
    a = i8((1LL << 53) + 1);
    EXPECT_EQ(result::converted, convert(a, float8(), side::upper, true));
    EXPECT_EQ(f8(static_cast<double>(1LL << 53)), a);
    a = i8((1LL << 53) + 1);
    EXPECT_EQ(result::converted, convert(a, float8(), side::lower, true));
    EXPECT_EQ(f8(static_cast<double>((1LL << 53) + 2)), a);
}

TEST_F(convert_search_key_test, exact_to_float4) {
    auto a = dec("0.1");
    EXPECT_EQ(result::converted, convert(a, float4(), side::lower, true));
    EXPECT_LE(0.1, static_cast<double>(a.to<float>()));
    EXPECT_GT(0.1, static_cast<double>(std::nextafter(a.to<float>(), 0.0F)));
    a = i4(16777217);  // 2^24 + 1
    EXPECT_EQ(result::no_match, convert(a, float4(), side::equal));
}

TEST_F(convert_search_key_test, approximate) {
    auto a = f4(1.5F);
    EXPECT_EQ(result::converted, convert(a, float8(), side::equal));
    EXPECT_EQ(f8(1.5), a);

    a = f8(0.1);
    EXPECT_EQ(result::no_match, convert(a, float4(), side::equal));
    a = f8(0.1);
    EXPECT_EQ(result::converted, convert(a, float4(), side::lower, true));
    EXPECT_LE(0.1, static_cast<double>(a.to<float>()));
    a = f8(std::numeric_limits<double>::quiet_NaN());
    EXPECT_EQ(result::converted, convert(a, float4(), side::equal));
    EXPECT_TRUE(std::isnan(a.to<float>()));

    // approximate values are not compared with exact numeric columns
    a = f8(1.0);
    EXPECT_EQ(result::unsupported, convert(a, int4(), side::equal));
}

TEST_F(convert_search_key_test, other_types) {
    auto a = any{std::in_place_type<accessor::text>, accessor::text{"abc"}};
    meta::field_type varchar{std::make_shared<meta::character_field_option>()};
    EXPECT_EQ(result::converted, convert(a, varchar, side::equal));
    a = any{std::in_place_type<takatori::datetime::date>, takatori::datetime::date{2000, 1, 1}};
    EXPECT_EQ(result::unsupported, convert(a, int4(), side::equal));
}

}  // namespace jogasaki::utils
