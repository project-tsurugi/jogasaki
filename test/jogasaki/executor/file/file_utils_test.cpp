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
#include <cstdint>
#include <limits>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>

#include <jogasaki/executor/file/time_unit_kind.h>
#include <jogasaki/executor/file/utils.h>

namespace jogasaki::executor::file {

using takatori::datetime::date;
using takatori::datetime::time_of_day;
using takatori::datetime::time_point;
using takatori::decimal::triple;

class file_utils_test : public ::testing::Test {};

// returns the converted value, or -1 with a test failure if it is not representable
static std::int64_t unit(time_point tp, time_unit_kind kind) {
    auto r = value_in_time_unit(tp, kind);
    EXPECT_TRUE(r) << tp << " " << kind;
    return r.value_or(-1);
}

TEST_F(file_utils_test, time_unit_basic) {
    // 1970-01-01 00:00:01.123456789
    time_point tp{date{1970, 1, 1}, time_of_day{0, 0, 1, std::chrono::nanoseconds{123456789}}};
    EXPECT_EQ(1, unit(tp, time_unit_kind::second));
    EXPECT_EQ(1123, unit(tp, time_unit_kind::millisecond));
    EXPECT_EQ(1123456, unit(tp, time_unit_kind::microsecond));
    EXPECT_EQ(1123456789, unit(tp, time_unit_kind::nanosecond));
    EXPECT_EQ(1123456789, unit(tp, time_unit_kind::unspecified));
}

TEST_F(file_utils_test, time_unit_before_epoch) {
    // 1969-12-31 23:59:59.5 is -0.5 seconds; the sub-unit part is truncated toward negative infinity
    time_point tp{date{1969, 12, 31}, time_of_day{23, 59, 59, std::chrono::nanoseconds{500'000'000}}};
    EXPECT_EQ(-1, unit(tp, time_unit_kind::second));
    EXPECT_EQ(-500, unit(tp, time_unit_kind::millisecond));
    EXPECT_EQ(-500'000'000, unit(tp, time_unit_kind::nanosecond));
}

TEST_F(file_utils_test, time_unit_nanosecond_range) {
    // int64 nanoseconds cover 1677-09-21 00:12:43.145224192 .. 2262-04-11 23:47:16.854775807
    time_point max{date{2262, 4, 11}, time_of_day{23, 47, 16, std::chrono::nanoseconds{854775807}}};
    EXPECT_EQ(std::numeric_limits<std::int64_t>::max(), unit(max, time_unit_kind::nanosecond));
    time_point over_max{date{2262, 4, 11}, time_of_day{23, 47, 16, std::chrono::nanoseconds{854775808}}};
    EXPECT_FALSE(value_in_time_unit(over_max, time_unit_kind::nanosecond));

    time_point min{date{1677, 9, 21}, time_of_day{0, 12, 43, std::chrono::nanoseconds{145224192}}};
    EXPECT_EQ(std::numeric_limits<std::int64_t>::min(), unit(min, time_unit_kind::nanosecond));
    time_point under_min{date{1677, 9, 21}, time_of_day{0, 12, 43, std::chrono::nanoseconds{145224191}}};
    EXPECT_FALSE(value_in_time_unit(under_min, time_unit_kind::nanosecond));
}

TEST_F(file_utils_test, time_unit_outside_nanosecond_range) {
    time_point tp{date{2300, 1, 1}, time_of_day{0, 0, 0}};
    EXPECT_FALSE(value_in_time_unit(tp, time_unit_kind::nanosecond));
    EXPECT_EQ(tp.seconds_since_epoch().count() * 1'000'000, unit(tp, time_unit_kind::microsecond));
}

TEST_F(file_utils_test, rescale_decimal_extends_scale) {
    // 1.5 to DECIMAL(38, 5) is 150000 * 10^-5
    auto r = rescale_decimal(triple{1, 0, 15, -1}, 38, 5);
    ASSERT_TRUE(r);
    EXPECT_EQ(triple(1, 0, 150000, -5), *r);
}

TEST_F(file_utils_test, rescale_decimal_negative) {
    auto r = rescale_decimal(triple{-1, 0, 15, -1}, 5, 3);
    ASSERT_TRUE(r);
    EXPECT_EQ(triple(-1, 0, 1500, -3), *r);
}

TEST_F(file_utils_test, rescale_decimal_zero) {
    auto r = rescale_decimal(triple{0, 0, 0, 0}, 5, 3);
    ASSERT_TRUE(r);
    EXPECT_EQ(0, r->sign());
    EXPECT_EQ(-3, r->exponent());
}

TEST_F(file_utils_test, rescale_decimal_rounding_required) {
    // 1.234567 cannot be represented with scale 5 without rounding
    EXPECT_FALSE(rescale_decimal(triple{1, 0, 1234567, -6}, 38, 5));
}

TEST_F(file_utils_test, rescale_decimal_precision_exceeded) {
    // 12345.6 needs 8 digits with scale 3
    EXPECT_FALSE(rescale_decimal(triple{1, 0, 123456, -1}, 7, 3));
    auto r = rescale_decimal(triple{1, 0, 123456, -1}, 8, 3);
    ASSERT_TRUE(r);
    EXPECT_EQ(triple(1, 0, 12345600, -3), *r);
}

TEST_F(file_utils_test, rescale_decimal_positive_exponent) {
    // 1.5E+3 to DECIMAL(10, 2)
    auto r = rescale_decimal(triple{1, 0, 15, 2}, 10, 2);
    ASSERT_TRUE(r);
    EXPECT_EQ(triple(1, 0, 150000, -2), *r);
}

}  // namespace jogasaki::executor::file
