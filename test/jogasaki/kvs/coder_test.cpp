/*
 * Copyright 2018-2025 Project Tsurugi.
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
#include <chrono>
#include <cmath>
#include <cstdint>
#include <decimal.hh>
#include <initializer_list>
#include <iomanip>
#include <memory>
#include <optional>
#include <ostream>
#include <ratio>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>
#include <boost/container/container_fwd.hpp>
#include <boost/move/utility_core.hpp>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>
#include <takatori/util/maybe_shared_ptr.h>

#include <jogasaki/accessor/binary.h>
#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/data/any.h>
#include <jogasaki/executor/expr/details/decimal_context.h>
#include <jogasaki/executor/expr/error.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/kvs/readable_stream.h>
#include <jogasaki/kvs/writable_stream.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/field_type_traits.h>
#include <jogasaki/meta/time_of_day_field_option.h>
#include <jogasaki/meta/time_point_field_option.h>
#include <jogasaki/meta/type_helper.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/mock_memory_resource.h>
#include <jogasaki/status.h>
#include <jogasaki/test_root.h>
#include <jogasaki/test_utils/record.h>
#include <jogasaki/test_utils/types.h>
#include <jogasaki/utils/coder.h>

namespace jogasaki::kvs {

using namespace executor;
using namespace accessor;
using namespace takatori::util;
using namespace std::string_view_literals;
using namespace std::string_literals;
using namespace std::chrono_literals;

using namespace jogasaki::memory;
using namespace boost::container::pmr;
using namespace kvs::details;

class coder_test : public test_root {
public:
    using kind = meta::field_type_kind;
};

constexpr kvs::order asc = kvs::order::ascending;
constexpr kvs::order desc = kvs::order::descending;

constexpr kvs::coding_spec spec_asc = kvs::spec_key_ascending;
constexpr kvs::coding_spec spec_desc = kvs::spec_key_descending;
constexpr kvs::coding_spec spec_val = kvs::spec_value;

TEST_F(coder_test, simple) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<32> i32{1};
    int_t<64> i64{2};
    float_t<32> f32{3};
    float_t<64> f64{4};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    accessor::text txt2{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(i32, asc));
    EXPECT_EQ(status::ok, s.write(f32, asc));
    EXPECT_EQ(status::ok, s.write(i64, asc));
    EXPECT_EQ(status::ok, s.write(f64, asc));
    EXPECT_EQ(status::ok, s.write(txt, asc, meta::character_field_option{true, 3}));

    auto rs = s.readable();
    ASSERT_EQ(i32, rs.read<std::int32_t>(asc, false));
    ASSERT_EQ(f32, rs.read<float>(asc, false));
    ASSERT_EQ(i64, rs.read<std::int64_t>(asc, false));
    ASSERT_EQ(f64, rs.read<double>(asc, false));
    ASSERT_EQ(txt2, rs.read<accessor::text>(asc, false, &resource));
}

TEST_F(coder_test, descendant) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<32> i32{1};
    int_t<64> i64{2};
    float_t<32> f32{3};
    float_t<64> f64{4};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    accessor::text txt2{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(i32, desc));
    EXPECT_EQ(status::ok, s.write(f32, desc));
    EXPECT_EQ(status::ok, s.write(i64, desc));
    EXPECT_EQ(status::ok, s.write(f64, desc));
    EXPECT_EQ(status::ok, s.write(txt, desc, meta::character_field_option{true, 3}));

    auto rs = s.readable();
    ASSERT_EQ(i32, rs.read<std::int32_t>(desc, false));
    ASSERT_EQ(f32, rs.read<float>(desc, false));
    ASSERT_EQ(i64, rs.read<std::int64_t>(desc, false));
    ASSERT_EQ(f64, rs.read<double>(desc, false));
    ASSERT_EQ(txt, rs.read<accessor::text>(desc, false, &resource));
}

TEST_F(coder_test, i32_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<32> i1{2};
    int_t<32> i2{-2};
    EXPECT_EQ(status::ok, s.write(i1, asc));
    EXPECT_EQ(status::ok, s.write(i2, asc));

    auto rs = s.readable();
    ASSERT_EQ(i1, rs.read<std::int32_t>(asc, false));
    ASSERT_EQ(i2, rs.read<std::int32_t>(asc, false));
    EXPECT_EQ('\x80', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x02', buf[3]);
    EXPECT_EQ('\x7F', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xFE', buf[7]);
}

TEST_F(coder_test, i32_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<32> i1{2};
    int_t<32> i2{-2};
    EXPECT_EQ(status::ok, s.write(i1, desc));
    EXPECT_EQ(status::ok, s.write(i2, desc));

    auto rs = s.readable();

    ASSERT_EQ(i1, rs.read<std::int32_t>(desc, false));
    ASSERT_EQ(i2, rs.read<std::int32_t>(desc, false));
    EXPECT_EQ('\x7F', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFD', buf[3]);
    EXPECT_EQ('\x80', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x01', buf[7]);
}

TEST_F(coder_test, i64_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<64> i1{2};
    int_t<64> i2{-2};
    EXPECT_EQ(status::ok, s.write(i1, asc));
    EXPECT_EQ(status::ok, s.write(i2, asc));

    auto rs = s.readable();

    ASSERT_EQ(i1, rs.read<std::int64_t>(asc, false));
    ASSERT_EQ(i2, rs.read<std::int64_t>(asc, false));
    EXPECT_EQ('\x80', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x00', buf[3]);
    EXPECT_EQ('\x00', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x02', buf[7]);

    EXPECT_EQ('\x7F', buf[8]);
    EXPECT_EQ('\xFF', buf[9]);
    EXPECT_EQ('\xFF', buf[10]);
    EXPECT_EQ('\xFF', buf[11]);
    EXPECT_EQ('\xFF', buf[12]);
    EXPECT_EQ('\xFF', buf[13]);
    EXPECT_EQ('\xFF', buf[14]);
    EXPECT_EQ('\xFE', buf[15]);
}

TEST_F(coder_test, i16_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<16> i1{2};
    int_t<16> i2{-2};
    EXPECT_EQ(status::ok, s.write(i1, asc));
    EXPECT_EQ(status::ok, s.write(i2, asc));

    auto rs = s.readable();

    ASSERT_EQ(i1, rs.read<std::int16_t>(asc, false));
    ASSERT_EQ(i2, rs.read<std::int16_t>(asc, false));
    EXPECT_EQ('\x80', buf[0]);
    EXPECT_EQ('\x02', buf[1]);
    EXPECT_EQ('\x7F', buf[2]);
    EXPECT_EQ('\xFE', buf[3]);
}

TEST_F(coder_test, i8_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    int_t<8> i1{2};
    int_t<8> i2{-2};
    EXPECT_EQ(status::ok, s.write(i1, asc));
    EXPECT_EQ(status::ok, s.write(i2, asc));

    auto rs = s.readable();

    ASSERT_EQ(i1, rs.read<std::int8_t>(asc, false));
    ASSERT_EQ(i2, rs.read<std::int8_t>(asc, false));
    EXPECT_EQ('\x82', buf[0]);
    EXPECT_EQ('\x7E', buf[1]);
}

TEST_F(coder_test, boolean_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    uint_t<8> false0{0};
    uint_t<8> true1{1};
    EXPECT_EQ(status::ok, s.write(false0, asc));
    EXPECT_EQ(status::ok, s.write(true1, asc));

    auto rs = s.readable();

    ASSERT_EQ(false0, rs.read<std::uint8_t>(asc, false));
    ASSERT_EQ(true1, rs.read<std::uint8_t>(asc, false));
    EXPECT_EQ('\x00', buf[0]);
    EXPECT_EQ('\x01', buf[1]);
}

TEST_F(coder_test, boolean_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    uint_t<8> false0{0};
    uint_t<8> true1{1};
    EXPECT_EQ(status::ok, s.write(false0, desc));
    EXPECT_EQ(status::ok, s.write(true1, desc));

    auto rs = s.readable();

    ASSERT_EQ(false0, rs.read<std::uint8_t>(desc, false));
    ASSERT_EQ(true1, rs.read<std::uint8_t>(desc, false));
    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFE', buf[1]);
}

TEST_F(coder_test, f32_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    float_t<32> f1{2};
    float_t<32> f2{-2};
    EXPECT_EQ(status::ok, s.write(f1, asc));
    EXPECT_EQ(status::ok, s.write(f2, asc));

    auto rs = s.readable();

    ASSERT_EQ(f1, rs.read<float>(asc, false));
    ASSERT_EQ(f2, rs.read<float>(asc, false));
    EXPECT_EQ('\xC0', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x00', buf[3]);
    EXPECT_EQ('\x3F', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xFF', buf[7]);
}

TEST_F(coder_test, f32_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    float_t<32> f1{2};
    float_t<32> f2{-2};
    EXPECT_EQ(status::ok, s.write(f1, desc));
    EXPECT_EQ(status::ok, s.write(f2, desc));

    auto rs = s.readable();

    ASSERT_EQ(f1, rs.read<float>(desc, false));
    ASSERT_EQ(f2, rs.read<float>(desc, false));
    EXPECT_EQ('\x3F', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFF', buf[3]);
    EXPECT_EQ('\xC0', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x00', buf[7]);
}

TEST_F(coder_test, blob_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto u64max = std::numeric_limits<std::uint64_t>::max();
    EXPECT_EQ(status::ok, s.write(lob::blob_reference{10, lob::lob_data_provider::datastore}, desc));
    EXPECT_EQ(status::ok, s.write(lob::blob_reference{u64max, lob::lob_data_provider::datastore}, desc));

    auto rs = s.readable();
    auto ref0 =  rs.read<lob::blob_reference>(desc, false);
    EXPECT_EQ(10, ref0.object_id());
    auto ref1 =  rs.read<lob::blob_reference>(desc, false);
    EXPECT_EQ(u64max, ref1.object_id());

    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFF', buf[3]);
    EXPECT_EQ('\xFF', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xF5', buf[7]);

    EXPECT_EQ('\x00', buf[8]);
    EXPECT_EQ('\x00', buf[9]);
    EXPECT_EQ('\x00', buf[10]);
    EXPECT_EQ('\x00', buf[11]);
    EXPECT_EQ('\x00', buf[12]);
    EXPECT_EQ('\x00', buf[13]);
    EXPECT_EQ('\x00', buf[14]);
    EXPECT_EQ('\x00', buf[15]);
}

TEST_F(coder_test, clob_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto u64max = std::numeric_limits<std::uint64_t>::max();
    EXPECT_EQ(status::ok, s.write(lob::clob_reference{10, lob::lob_data_provider::datastore}, desc));
    EXPECT_EQ(status::ok, s.write(lob::blob_reference{u64max, lob::lob_data_provider::datastore}, desc));

    auto rs = s.readable();
    auto ref0 =  rs.read<lob::clob_reference>(desc, false);
    EXPECT_EQ(10, ref0.object_id());
    auto ref1 =  rs.read<lob::clob_reference>(desc, false);
    EXPECT_EQ(u64max, ref1.object_id());

    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFF', buf[3]);
    EXPECT_EQ('\xFF', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xF5', buf[7]);

    EXPECT_EQ('\x00', buf[8]);
    EXPECT_EQ('\x00', buf[9]);
    EXPECT_EQ('\x00', buf[10]);
    EXPECT_EQ('\x00', buf[11]);
    EXPECT_EQ('\x00', buf[12]);
    EXPECT_EQ('\x00', buf[13]);
    EXPECT_EQ('\x00', buf[14]);
    EXPECT_EQ('\x00', buf[15]);
}

std::string to_hex(float f) {
    std::uint32_t tmp{};
    std::memcpy(&tmp, &f, sizeof(tmp));
    std::stringstream ss{};
    ss << std::setprecision(8) << std::hex;
    ss << tmp;
    return ss.str();
}

std::string to_hex(double f) {
    std::uint64_t tmp{};
    std::memcpy(&tmp, &f, sizeof(tmp));
    std::stringstream ss{};
    ss << std::setprecision(16) << std::hex;
    ss << tmp;
    return ss.str();
}

TEST_F(coder_test, float_nan) {
    // verify nan are normaliezed and diagnostic code are removed
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    float_t<32> f1{std::nanf("1")};
    float_t<32> f2{std::nanf("2")};
    float_t<64> f3{std::nan("3")};
    float_t<64> f4{std::nan("4")};
    EXPECT_EQ(status::ok, s.write(f1, asc));
    EXPECT_EQ(status::ok, s.write(f2, desc));
    EXPECT_EQ(status::ok, s.write(f3, asc));
    EXPECT_EQ(status::ok, s.write(f4, desc));

    auto rs = s.readable();
    {
        auto f = rs.read<float>(asc, false);
        EXPECT_TRUE(std::isnan(f));
        EXPECT_EQ("7fc00000", to_hex(f));
    }
    {
        auto f = rs.read<float>(desc, false);
        EXPECT_TRUE(std::isnan(f));
        EXPECT_EQ("7fc00000", to_hex(f));
    }
    {
        auto f = rs.read<double>(asc, false);
        EXPECT_TRUE(std::isnan(f));
        EXPECT_EQ("7ff8000000000000", to_hex(f));
    }
    {
        auto f = rs.read<double>(desc, false);
        EXPECT_TRUE(std::isnan(f));
        EXPECT_EQ("7ff8000000000000", to_hex(f));
    }
}

TEST_F(coder_test, f64_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    float_t<64> f1{2};
    float_t<64> f2{-2};
    EXPECT_EQ(status::ok, s.write(f1, asc));
    EXPECT_EQ(status::ok, s.write(f2, asc));

    auto rs = s.readable();

    ASSERT_EQ(f1, rs.read<double>(asc, false));
    ASSERT_EQ(f2, rs.read<double>(asc, false));
    EXPECT_EQ('\xC0', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x00', buf[3]);
    EXPECT_EQ('\x00', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x00', buf[7]);
    EXPECT_EQ('\x3F', buf[8]);
    EXPECT_EQ('\xFF', buf[9]);
    EXPECT_EQ('\xFF', buf[10]);
    EXPECT_EQ('\xFF', buf[11]);
    EXPECT_EQ('\xFF', buf[12]);
    EXPECT_EQ('\xFF', buf[13]);
    EXPECT_EQ('\xFF', buf[14]);
    EXPECT_EQ('\xFF', buf[15]);
}

TEST_F(coder_test, text_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(txt, asc, meta::character_field_option{true, 3}));

    auto rs = s.readable();

    ASSERT_EQ(txt, rs.read<accessor::text>(asc, false, &resource));
    EXPECT_EQ('A', buf[0]);
    EXPECT_EQ('B', buf[1]);
    EXPECT_EQ('C', buf[2]);
    EXPECT_EQ('\x00', buf[3]);
    EXPECT_EQ('\x00', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
}

char invert(unsigned char ch) {
    return static_cast<unsigned char>(-1)^ch;
}

TEST_F(coder_test, text_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(txt, desc, meta::character_field_option{true, 3}));
    auto rs = s.readable();

    ASSERT_EQ(txt, rs.read<accessor::text>(desc, false, &resource));
    EXPECT_EQ(invert('A'), buf[0]);
    EXPECT_EQ(invert('B'), buf[1]);
    EXPECT_EQ(invert('C'), buf[2]);
    EXPECT_EQ('\xFF', buf[3]);
    EXPECT_EQ('\xFF', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
}

TEST_F(coder_test, empty_text_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, ""sv};
    EXPECT_EQ(status::ok, s.write(txt, asc, meta::character_field_option{true, 3}));

    auto rs = s.readable();
    auto result = rs.read<accessor::text>(asc, false, &resource);
    ASSERT_EQ(txt, result);
    ASSERT_EQ(0, result.size());
    EXPECT_EQ('\x00', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x00', buf[3]);
}

TEST_F(coder_test, empty_text_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, ""sv};
    EXPECT_EQ(status::ok, s.write(txt, desc, meta::character_field_option{true, 3}));

    auto rs = s.readable();
    auto result = rs.read<accessor::text>(desc, false, &resource);
    ASSERT_EQ(txt, result);
    ASSERT_EQ(0, result.size());
    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFF', buf[3]);
}

TEST_F(coder_test, text_non_variant_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(txt, asc, meta::character_field_option{false, 6}));
    auto rs = s.readable();

    accessor::text exp{&resource, "ABC   "sv};
    EXPECT_EQ(exp, rs.read<accessor::text>(asc, false, &resource));
    EXPECT_EQ('A', buf[0]);
    EXPECT_EQ('B', buf[1]);
    EXPECT_EQ('C', buf[2]);
    EXPECT_EQ('\x20', buf[3]);
    EXPECT_EQ('\x20', buf[4]);
    EXPECT_EQ('\x20', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x00', buf[7]);
    EXPECT_EQ('\x00', buf[8]);
    EXPECT_EQ('\x00', buf[9]);
}

TEST_F(coder_test, text_non_variant_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::text txt{&resource, "ABC"sv};
    EXPECT_EQ(status::ok, s.write(txt, desc, meta::character_field_option{false, 6}));
    auto rs = s.readable();

    accessor::text exp{&resource, "ABC   "sv};
    EXPECT_EQ(exp, rs.read<accessor::text>(desc, false, &resource));
    EXPECT_EQ(invert('A'), buf[0]);
    EXPECT_EQ(invert('B'), buf[1]);
    EXPECT_EQ(invert('C'), buf[2]);
    EXPECT_EQ(invert('\x20'), buf[3]);
    EXPECT_EQ(invert('\x20'), buf[4]);
    EXPECT_EQ(invert('\x20'), buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xFF', buf[7]);
    EXPECT_EQ('\xFF', buf[8]);
    EXPECT_EQ('\xFF', buf[9]);
}

TEST_F(coder_test, varbinary_asc) {
    // actually varbinary key encoding is not used because varbinary encoding is not compatible with memcmp
    // This is just to verify key encoding as the source of payload encoding.
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::binary bin{&resource, "\x00\x01\x02\x03"sv};
    meta::octet_field_option opt{true, 10};
    EXPECT_EQ(status::ok, s.write(bin, asc, opt));

    auto rs = s.readable();
    auto result = rs.read<accessor::binary>(asc, false, opt, &resource);
    EXPECT_EQ(4, result.size());
    ASSERT_EQ(bin, result);
    EXPECT_EQ('\x00', buf[0]);
    EXPECT_EQ('\x00', buf[1]);
    EXPECT_EQ('\x00', buf[2]);
    EXPECT_EQ('\x04', buf[3]);
    EXPECT_EQ('\x00', buf[4]);
    EXPECT_EQ('\x01', buf[5]);
    EXPECT_EQ('\x02', buf[6]);
    EXPECT_EQ('\x03', buf[7]);
}

TEST_F(coder_test, varbinary_desc) {
    // varbinary payload encoding
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::binary bin{&resource, "\x00\x01\x02\x03"sv};
    meta::octet_field_option opt{true, 10};
    EXPECT_EQ(status::ok, s.write(bin, desc, opt));

    auto rs = s.readable();
    auto result = rs.read<accessor::binary>(desc, false, opt, &resource);
    EXPECT_EQ(4, result.size());
    ASSERT_EQ(bin, result);
    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFF', buf[1]);
    EXPECT_EQ('\xFF', buf[2]);
    EXPECT_EQ('\xFB', buf[3]);
    EXPECT_EQ('\xFF', buf[4]);
    EXPECT_EQ('\xFE', buf[5]);
    EXPECT_EQ('\xFD', buf[6]);
    EXPECT_EQ('\xFC', buf[7]);
}

TEST_F(coder_test, binary_asc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::binary bin{&resource, "\x00\x01\x02\x03"sv};
    meta::octet_field_option opt{false, 10};
    EXPECT_EQ(status::ok, s.write(bin, asc, opt));

    auto rs = s.readable();
    auto result = rs.read<accessor::binary>(asc, false, opt, &resource);
    EXPECT_EQ(10, result.size());
    accessor::binary exp{&resource, "\x00\x01\x02\x03\x00\x00\x00\x00\x00\x00"sv};
    ASSERT_EQ(exp, result);
    EXPECT_EQ('\x00', buf[0]);
    EXPECT_EQ('\x01', buf[1]);
    EXPECT_EQ('\x02', buf[2]);
    EXPECT_EQ('\x03', buf[3]);
    EXPECT_EQ('\x00', buf[4]);
    EXPECT_EQ('\x00', buf[5]);
    EXPECT_EQ('\x00', buf[6]);
    EXPECT_EQ('\x00', buf[7]);
    EXPECT_EQ('\x00', buf[8]);
    EXPECT_EQ('\x00', buf[9]);
}

TEST_F(coder_test, binary_desc) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    mock_memory_resource resource{};
    accessor::binary bin{&resource, "\x00\x01\x02\x03"sv};
    meta::octet_field_option opt{false, 10};
    EXPECT_EQ(status::ok, s.write(bin, desc, opt));

    auto rs = s.readable();
    auto result = rs.read<accessor::binary>(desc, false, opt, &resource);
    EXPECT_EQ(10, result.size());
    accessor::binary exp{&resource, "\x00\x01\x02\x03\x00\x00\x00\x00\x00\x00"sv};
    ASSERT_EQ(exp, result);
    EXPECT_EQ('\xFF', buf[0]);
    EXPECT_EQ('\xFE', buf[1]);
    EXPECT_EQ('\xFD', buf[2]);
    EXPECT_EQ('\xFC', buf[3]);
    EXPECT_EQ('\xFF', buf[4]);
    EXPECT_EQ('\xFF', buf[5]);
    EXPECT_EQ('\xFF', buf[6]);
    EXPECT_EQ('\xFF', buf[7]);
    EXPECT_EQ('\xFF', buf[8]);
    EXPECT_EQ('\xFF', buf[9]);
}


TEST_F(coder_test, encode_decode) {
    std::string src(100, 0);
    std::string tgt(100, 0);
    kvs::writable_stream s{src};
    kvs::writable_stream t{tgt};

    mock_memory_resource resource{};

    test::record source_record{2, 2.0};
    test::record target_record{1, 1.0};
    auto src_meta = source_record.record_meta();
    kvs::coding_context ctx{};
    EXPECT_EQ(status::ok, encode(source_record.ref(), src_meta->value_offset(0), src_meta->at(0), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode(source_record.ref(), src_meta->value_offset(1), src_meta->at(1), spec_asc, ctx, s));
    auto rs = s.readable();
    auto tgt_meta = target_record.record_meta();
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(0), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(0), &resource));
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(1), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(1), &resource));

    ASSERT_EQ(2, target_record.ref().get_value<std::int64_t>(tgt_meta->value_offset(0)));
    ASSERT_EQ(2.0, target_record.ref().get_value<double>(tgt_meta->value_offset(1)));
}

TEST_F(coder_test, encode_decode_any) {
    std::string src(100, 0);
    std::string tgt(100, 0);
    kvs::writable_stream s{src};
    kvs::writable_stream t{tgt};

    mock_memory_resource resource{};

    test::record source_record{2, 2.0};
    test::record target_record{1, 1.0};
    auto src_meta = source_record.record_meta();

    data::any src0{std::in_place_type<std::int64_t>, 2};
    data::any src1{std::in_place_type<double>, 2.0};
    kvs::coding_context ctx{};
    EXPECT_EQ(status::ok, encode(src0, src_meta->at(0), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode(src1, src_meta->at(1), spec_asc, ctx, s));
    auto rs = s.readable();
    auto tgt_meta = target_record.record_meta();
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(0), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(0), &resource));
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(1), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(1), &resource));

    ASSERT_EQ(2, target_record.ref().get_value<std::int64_t>(tgt_meta->value_offset(0)));
    ASSERT_EQ(2.0, target_record.ref().get_value<double>(tgt_meta->value_offset(1)));

    rs = s.readable();
    data::any res{};
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(0), spec_asc, ctx, res, &resource));
    EXPECT_EQ(2, res.to<std::int64_t>());
    EXPECT_EQ(status::ok, decode(rs, tgt_meta->at(1), spec_asc, ctx, res, &resource));
    EXPECT_EQ(2.0, res.to<double>());
}

TEST_F(coder_test, nullity_bit) {
    // verify encoded value of nullity bit
    // originally, the byte for nullity bit is defined to store std::uint8_t,
    // but it's accidentally implemented using std::int8_t.
    // We cannot change the encoding, so this is to verify the current behavior.
    mock_memory_resource resource{};

    std::string src(100, 0);
    kvs::writable_stream s{src};
    auto source_record = mock::create_nullable_record<kind::int4, kind::int4>(3, std::nullopt);
    auto src_meta = source_record.record_meta();
    kvs::coding_context ctx{};
    EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(0), src_meta->nullity_offset(0), src_meta->at(0), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(1), src_meta->nullity_offset(1), src_meta->at(1), spec_asc, ctx, s));

    ASSERT_EQ(s.size(), 6);

    EXPECT_EQ('\x81', src[0]);  // nullity bit (MSB is flipped because this is signed)
    EXPECT_EQ('\x80', src[1]);
    EXPECT_EQ('\x00', src[2]);
    EXPECT_EQ('\x00', src[3]);
    EXPECT_EQ('\x03', src[4]);
    EXPECT_EQ('\x80', src[5]);  // nullity bit
}

TEST_F(coder_test, nullable) {
    mock_memory_resource resource{};
    {
        std::string src(100, 0);
        std::string tgt(100, 0);
        kvs::writable_stream s{src};
        kvs::writable_stream t{tgt};
        test::record source_record{2, 2.0};
        test::record target_record{1, 1.0};
        auto src_meta = source_record.record_meta();
        kvs::coding_context ctx{};
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(0), src_meta->nullity_offset(0), src_meta->at(0), spec_asc, ctx, s));
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(1), src_meta->nullity_offset(1), src_meta->at(1), spec_asc, ctx, s));
        auto rs = s.readable();
        auto tgt_meta = target_record.record_meta();
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(0), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(0), tgt_meta->nullity_offset(0), &resource));
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(1), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(1), tgt_meta->nullity_offset(1), &resource));

        ASSERT_EQ(2, *target_record.ref().get_if<std::int64_t>(tgt_meta->nullity_offset(0), tgt_meta->value_offset(0)));
        ASSERT_EQ(2.0, *target_record.ref().get_if<double>(tgt_meta->nullity_offset(1), tgt_meta->value_offset(1)));
    }
    {
        std::string src(100, 0);
        std::string tgt(100, 0);
        kvs::writable_stream s{src};
        kvs::writable_stream t{tgt};
        mock::basic_record source_record{mock::create_nullable_record<kind::int4, kind::int4, kind::float8, kind::float8>(2, std::nullopt, 2.0, std::nullopt)};
        mock::basic_record target_record{mock::create_nullable_record<kind::int4, kind::int4, kind::float8, kind::float8>(1, 1, 1.0, 1.0)};
        auto src_meta = source_record.record_meta();

        kvs::coding_context ctx{};
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(0), src_meta->nullity_offset(0), src_meta->at(0), spec_asc, ctx, s));
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(1), src_meta->nullity_offset(1), src_meta->at(1), spec_asc, ctx, s));
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(2), src_meta->nullity_offset(2), src_meta->at(2), spec_asc, ctx, s));
        EXPECT_EQ(status::ok, encode_nullable(source_record.ref(), src_meta->value_offset(3), src_meta->nullity_offset(3), src_meta->at(3), spec_asc, ctx, s));
        auto rs = s.readable();
        auto tgt_meta = target_record.record_meta();
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(0), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(0), tgt_meta->nullity_offset(0), &resource));
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(1), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(1), tgt_meta->nullity_offset(1), &resource));
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(2), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(2), tgt_meta->nullity_offset(2), &resource));
        EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(3), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(3), tgt_meta->nullity_offset(3), &resource));

        ASSERT_EQ(2, *target_record.ref().get_if<std::int64_t>(tgt_meta->nullity_offset(0), tgt_meta->value_offset(0)));
        ASSERT_FALSE(target_record.ref().get_if<std::int64_t>(tgt_meta->nullity_offset(1), tgt_meta->value_offset(1)));
        ASSERT_EQ(2.0, *target_record.ref().get_if<double>(tgt_meta->nullity_offset(2), tgt_meta->value_offset(2)));
        ASSERT_FALSE(target_record.ref().get_if<double>(tgt_meta->nullity_offset(3), tgt_meta->value_offset(3)));
    }
}

TEST_F(coder_test, encode_decode_any_nullable) {
    mock_memory_resource resource{};
    std::string src(100, 0);
    std::string tgt(100, 0);
    kvs::writable_stream s{src};
    kvs::writable_stream t{tgt};
    mock::basic_record source_record{mock::create_nullable_record<kind::int4, kind::int4, kind::float8, kind::float8>(0, std::nullopt, 0.0, std::nullopt)};
    mock::basic_record target_record{mock::create_nullable_record<kind::int4, kind::int4, kind::float8, kind::float8>(1, 1, 1.0, 1.0)};

    auto src_meta = source_record.record_meta();
    data::any src0{std::in_place_type<std::int32_t>, 2};
    data::any src1{};
    data::any src2{std::in_place_type<double>, 2.0};
    data::any src3{};

    kvs::coding_context ctx{};
    EXPECT_EQ(status::ok, encode_nullable(src0, src_meta->at(0), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode_nullable(src1, src_meta->at(1), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode_nullable(src2, src_meta->at(2), spec_asc, ctx, s));
    EXPECT_EQ(status::ok, encode_nullable(src3, src_meta->at(3), spec_asc, ctx, s));
    auto rs = s.readable();
    auto tgt_meta = target_record.record_meta();
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(0), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(0), tgt_meta->nullity_offset(0), &resource));
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(1), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(1), tgt_meta->nullity_offset(1), &resource));
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(2), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(2), tgt_meta->nullity_offset(2), &resource));
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(3), spec_asc, ctx, target_record.ref(), tgt_meta->value_offset(3), tgt_meta->nullity_offset(3), &resource));

    ASSERT_EQ(2, *target_record.ref().get_if<std::int32_t>(tgt_meta->nullity_offset(0), tgt_meta->value_offset(0)));
    ASSERT_FALSE(target_record.ref().get_if<std::int32_t>(tgt_meta->nullity_offset(1), tgt_meta->value_offset(1)));
    ASSERT_EQ(2.0, *target_record.ref().get_if<double>(tgt_meta->nullity_offset(2), tgt_meta->value_offset(2)));
    ASSERT_FALSE(target_record.ref().get_if<double>(tgt_meta->nullity_offset(3), tgt_meta->value_offset(3)));

    rs = s.readable();
    data::any res{};
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(0), spec_asc, ctx, res, &resource));
    EXPECT_EQ(2, res.to<std::int32_t>());
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(1), spec_asc, ctx, res, &resource));
    EXPECT_FALSE(res);
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(2), spec_asc, ctx, res, &resource));
    EXPECT_EQ(2.0, res.to<double>());
    EXPECT_EQ(status::ok, decode_nullable(rs, tgt_meta->at(3), spec_asc, ctx, res, &resource));
    EXPECT_FALSE(res);
}

TEST_F(coder_test, streams) {
    std::string src(100, 0);
    kvs::writable_stream s{src};
    ASSERT_EQ(100, s.capacity());
}

class bin {
public:
    bin(void* data, std::size_t len) : data_(data), len_(len) {}

    bool operator<(bin const& other) const noexcept {
        std::vector<unsigned char> a{static_cast<unsigned char*>(data_), static_cast<unsigned char*>(data_)+len_};
        std::vector<unsigned char> b{static_cast<unsigned char*>(other.data_), static_cast<unsigned char*>(other.data_)+other.len_};
        return a < b;
    }

    bool operator>(bin const& other) const noexcept {
        return other < *this;
    }

    void* data_{};
    std::size_t len_{};

    friend std::ostream& operator<<(std::ostream& out, bin const& b) {
        out << "length " << b.len_ << " data: ";
        for(std::size_t i=0; i < b.len_; ++i) {
            out << std::hex << std::setw(2) << std::setfill('0') << static_cast<int>(*(static_cast<unsigned char*>(b.data_)+i)) << " ";
        }
        return out;
    }
};

using kind = meta::field_type_kind;

void verify_order(meta::field_type type, data::any a, data::any b, bool only_nullable = false) {
    std::string src0(100, 0);
    std::string src1(100, 0);
    kvs::writable_stream s0{src0};
    kvs::writable_stream s1{src1};
    kvs::coding_context ctx{};
    ctx.coding_for_write(true);
    if (! only_nullable) {
        {
            // ascending non nullable
            auto spec = spec_asc;
            EXPECT_EQ(status::ok, encode(a, type, spec_asc, ctx, s0));
            EXPECT_EQ(status::ok, encode(b, type, spec_asc, ctx, s1));
            EXPECT_LT(bin(src0.data(), s0.size()), bin(src1.data(), s1.size()));
        }
        s0.reset();
        s1.reset();
        {
            // descending non nullable
            EXPECT_EQ(status::ok, encode(a, type, spec_desc, ctx, s0));
            EXPECT_EQ(status::ok, encode(b, type, spec_desc, ctx, s1));
            EXPECT_GT(bin(src0.data(), s0.size()), bin(src1.data(), s1.size()));
        }
        s0.reset();
        s1.reset();
    }

    {
        // ascending nullable
        EXPECT_EQ(status::ok, encode_nullable(a, type, spec_asc, ctx, s0));
        EXPECT_EQ(status::ok, encode_nullable(b, type, spec_asc, ctx, s1));
        EXPECT_LT(bin(src0.data(), s0.size()), bin(src1.data(), s1.size()));
    }
    s0.reset();
    s1.reset();
    {
        // descending nullable
        EXPECT_EQ(status::ok, encode_nullable(a, type, spec_desc, ctx, s0));
        EXPECT_EQ(status::ok, encode_nullable(b, type, spec_desc, ctx, s1));
        EXPECT_GT(bin(src0.data(), s0.size()), bin(src1.data(), s1.size()));
    }
}

template <kind Kind>
void test_ordering() {
    data::any null{};
    data::any n1{std::in_place_type<runtime_t<Kind>>, -1};
    data::any z0{std::in_place_type<runtime_t<Kind>>, 0};
    data::any p1{std::in_place_type<runtime_t<Kind>>, 1};
    meta::field_type type{meta::field_enum_tag<Kind>};
    { SCOPED_TRACE("null < n1"); verify_order(type, null, n1, true); }
    { SCOPED_TRACE("n1 < z0"); verify_order(type, n1, z0); }
    { SCOPED_TRACE("z0 < p1"); verify_order(type, z0, p1); }
}

TEST_F(coder_test, boolean_ordering) {
    data::any null{};
    data::any false0{std::in_place_type<runtime_t<kind::boolean>>, 0};
    data::any true1{std::in_place_type<runtime_t<kind::boolean>>, 1};
    meta::field_type type = meta::boolean_type();
    { SCOPED_TRACE("null < false0"); verify_order(type, null, false0, true); }
    { SCOPED_TRACE("false0 < true1"); verify_order(type, false0, true1); }
}

TEST_F(coder_test, i1_ordering) {
    test_ordering<kind::int1>();
}

TEST_F(coder_test, i2_ordering) {
    test_ordering<kind::int2>();
}

TEST_F(coder_test, i4_ordering) {
    test_ordering<kind::int4>();
}

TEST_F(coder_test, i8_ordering) {
    test_ordering<kind::int8>();
}

TEST_F(coder_test, f4_ordering) {
    test_ordering<kind::float4>();
}

TEST_F(coder_test, f8_ordering) {
    test_ordering<kind::float8>();
}

TEST_F(coder_test, text_ordering) {
    data::any c0{std::in_place_type<accessor::text>, text{""}};
    data::any c2{std::in_place_type<accessor::text>, text{"AA"}};
    data::any c3a{std::in_place_type<accessor::text>, text{"AAA"}};
    data::any c3b{std::in_place_type<accessor::text>, text{"AAB"}};
    data::any c5{std::in_place_type<accessor::text>, text{"BB"}};

    auto type = meta::character_type();
    { SCOPED_TRACE("c0 < c2"); verify_order(type, c0, c2); }
    { SCOPED_TRACE("c2 < c3a"); verify_order(type, c2, c3a); }
    { SCOPED_TRACE("c3a < c3b"); verify_order(type, c3a, c3b); }
    { SCOPED_TRACE("c3b < c5"); verify_order(type, c3b, c5); }
}

TEST_F(coder_test, binary_ordering) {
    data::any c0{std::in_place_type<accessor::binary>, binary{""sv}};
    data::any c2{std::in_place_type<accessor::binary>, binary{"\x01\x01"sv}};
    data::any c3a{std::in_place_type<accessor::binary>, binary{"\x01\x01\x01"sv}};
    data::any c3b{std::in_place_type<accessor::binary>, binary{"\x01\x01\x02"sv}};
    data::any c5{std::in_place_type<accessor::binary>, binary{"\x02\x02"sv}};

    auto type = meta::octet_type(false, 5);
    { SCOPED_TRACE("c0 < c2"); verify_order(type, c0, c2); }
    { SCOPED_TRACE("c2 < c3a"); verify_order(type, c2, c3a); }
    { SCOPED_TRACE("c3a < c3b"); verify_order(type, c3a, c3b); }
    { SCOPED_TRACE("c3b < c5"); verify_order(type, c3b, c5); }
}

TEST_F(coder_test, date_ordering) {
    data::any c0{std::in_place_type<rtype<ft::date>>, rtype<ft::date>{-2}};
    data::any c1{std::in_place_type<rtype<ft::date>>, rtype<ft::date>{-1}};
    data::any c2{std::in_place_type<rtype<ft::date>>, rtype<ft::date>{0}};
    data::any c3{std::in_place_type<rtype<ft::date>>, rtype<ft::date>{1}};
    data::any c4{std::in_place_type<rtype<ft::date>>, rtype<ft::date>{2}};
    auto type = meta::date_type();
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
}

TEST_F(coder_test, time_of_day_ordering) {
    data::any c0{std::in_place_type<rtype<ft::time_of_day>>, rtype<ft::time_of_day>{0ns}};
    data::any c1{std::in_place_type<rtype<ft::time_of_day>>, rtype<ft::time_of_day>{1ns}};
    data::any c2{std::in_place_type<rtype<ft::time_of_day>>, rtype<ft::time_of_day>{1ns*(24L*60*60*1000*1000*1000-2)}};
    data::any c3{std::in_place_type<rtype<ft::time_of_day>>, rtype<ft::time_of_day>{1ns*(24L*60*60*1000*1000*1000-1)}};

    auto type = meta::time_of_day_type();
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
}

TEST_F(coder_test, time_point_ordering) {
    data::any c0{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-2ns}};
    data::any c1{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-1ns}};
    data::any c2{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{0ns}};
    data::any c3{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{1ns}};
    data::any c4{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{2ns}};

    auto type = meta::time_point_type();
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
}

TEST_F(coder_test, time_point_ordering_with_only_secs) {
    data::any c0{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-2s, 0ns}};
    data::any c1{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-1s, 0ns}};
    data::any c2{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{0s, 0ns}};
    data::any c3{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{1s, 0ns}};
    data::any c4{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{2s, 0ns}};

    auto type = meta::time_point_type();
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
}

TEST_F(coder_test, time_point_ordering_with_subsecs) {
    data::any c0{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-1s, 100ms}};
    data::any c1{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-1s, 200ms}};
    data::any c2{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{-1s, 900ms}};
    data::any c3{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{0s, 0ms}};
    data::any c4{std::in_place_type<rtype<ft::time_point>>, rtype<ft::time_point>{0s, 100ms}};
    auto type = meta::time_point_type();
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
}

TEST_F(coder_test, decimal_ordering_simple) {
    auto type = meta::decimal_type(6, 3);
    data::any c0{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0, 1, 2}}; // -100
    data::any c1{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0, 10, 0}};  // -10
    data::any c2{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{0, 0, 0, 0}}; // 0
    data::any c3{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 10, 0}};  // 10
    data::any c4{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 1, 2}}; // 100

    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
}

TEST_F(coder_test, decimal_simple) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(6, 3);
    auto v0 = rtype<ft::decimal>{-1, 0, 1, 2}; // -100
    auto v1 = rtype<ft::decimal>{-1, 0, 10, 0}; // -10
    auto v2 = rtype<ft::decimal>{0, 0, 0, 0}; // 0
    auto v3 = rtype<ft::decimal>{1, 0, 10, 0}; // 10
    auto v4 = rtype<ft::decimal>{1, 0, 1, 2}; // 100

    EXPECT_EQ(status::ok, s.write(v0, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v1, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v2, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v3, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v4, asc, *opt));

    ASSERT_EQ(3, utils::bytes_required_for_digits(6));
    std::size_t base = 0;
    EXPECT_EQ('\x7E', buf[base+0]);
    EXPECT_EQ('\x79', buf[base+1]);
    EXPECT_EQ('\x60', buf[base+2]);

    base = 3;
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\xD8', buf[base+1]);
    EXPECT_EQ('\xF0', buf[base+2]);

    base = 6;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\x00', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);

    base = 9;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\x27', buf[base+1]);
    EXPECT_EQ('\x10', buf[base+2]);

    base = 12;
    EXPECT_EQ('\x81', buf[base+0]);
    EXPECT_EQ('\x86', buf[base+1]);
    EXPECT_EQ('\xA0', buf[base+2]);

    auto rs = s.readable();
    // writing and reading triple is not round-trip equal. Create Decimal to check equivalence.
    EXPECT_EQ(decimal::Decimal{v0}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v1}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v2}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v3}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v4}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(0, decimal::context.status());
}

TEST_F(coder_test, decimal_write_ignores_stale_status) {
    // regression test for tsurugi-issues #1634
    // flags left in thread-local decimal::context by previous operations should not fail encoding
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(5, 2);
    auto v = rtype<ft::decimal>{1, 0, 15, -1}; // 1.5

    // emulate failed operation such as MOD(x, 0) that leaves invalid operation flag
    executor::expr::details::ensure_decimal_context(); // use the context without traps as in sql execution
    decimal::context.clear_status();
    (void) (decimal::Decimal{"7.5"} % decimal::Decimal{0});
    ASSERT_NE(0, decimal::context.status() & MPD_IEEE_Invalid_operation);

    EXPECT_EQ(status::ok, s.write(v, asc, *opt));
    auto rs = s.readable();
    EXPECT_EQ(decimal::Decimal{v}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    decimal::context.clear_status();
}

TEST_F(coder_test, decimal_64bit_boundary_values) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(20, 0);

    auto v0 = rtype<ft::decimal>{-1, 1, 0, 0}; // -18446744073709551616
    auto v1 = rtype<ft::decimal>{-1, 0, 0xFFFFFFFFFFFFFFFFUL, 0}; // -18446744073709551615
    auto v2 = rtype<ft::decimal>{1, 0, 0x7FFFFFFFFFFFFFFFUL, 0}; // 9223372036854775807
    auto v3 = rtype<ft::decimal>{1, 0, 0xFFFFFFFFFFFFFFFFUL, 0}; // 18446744073709551615
    auto v4 = rtype<ft::decimal>{1, 1, 0, 0}; // 18446744073709551616
    EXPECT_EQ(status::ok, s.write(v0, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v1, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v2, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v3, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v4, asc, *opt));

    ASSERT_EQ(9, utils::bytes_required_for_digits(20));
    std::size_t base = 0;
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\x00', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);

    base = 9;
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\x00', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x01', buf[base+8]);

    base = 18;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\x7F', buf[base+1]);
    EXPECT_EQ('\xFF', buf[base+2]);
    EXPECT_EQ('\xFF', buf[base+3]);
    EXPECT_EQ('\xFF', buf[base+4]);
    EXPECT_EQ('\xFF', buf[base+5]);
    EXPECT_EQ('\xFF', buf[base+6]);
    EXPECT_EQ('\xFF', buf[base+7]);
    EXPECT_EQ('\xFF', buf[base+8]);

    base = 27;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\xFF', buf[base+1]);
    EXPECT_EQ('\xFF', buf[base+2]);
    EXPECT_EQ('\xFF', buf[base+3]);
    EXPECT_EQ('\xFF', buf[base+4]);
    EXPECT_EQ('\xFF', buf[base+5]);
    EXPECT_EQ('\xFF', buf[base+6]);
    EXPECT_EQ('\xFF', buf[base+7]);
    EXPECT_EQ('\xFF', buf[base+8]);

    base = 36;
    EXPECT_EQ('\x81', buf[base+0]);
    EXPECT_EQ('\x00', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);

    auto rs = s.readable();
    // writing and reading triple is not round-trip equal. Create Decimal to check equivalence.
    EXPECT_EQ(decimal::Decimal{v0}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v1}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v2}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v3}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v4}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(0, decimal::context.status());
}

TEST_F(coder_test, decimal_ordering_64bit_boundary_values) {
    auto type = meta::decimal_type(20, 0);
    data::any c0{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 1, 1, 0}}; // -18446744073709551617
    data::any c1{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 1, 0, 0}}; // -18446744073709551616
    data::any c2{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0, 0xFFFFFFFFFFFFFFFFUL, 0}};  // -18446744073709551615
    data::any c3{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0, 0xFFFFFFFFFFFFFFFEUL, 0}};  // -18446744073709551614
    data::any c4{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 0, 0}};  // 0
    data::any c5{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 0x7FFFFFFFFFFFFFFFUL, 0}}; // 9223372036854775807
    data::any c6{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 0x8000000000000000UL, 0}}; // 9223372036854775808
    data::any c7{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 0xFFFFFFFFFFFFFFFEUL, 0}};  // 18446744073709551614
    data::any c8{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0, 0xFFFFFFFFFFFFFFFFUL, 0}};  // 18446744073709551615
    data::any c9{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 1, 0, 0}}; // 18446744073709551616
    data::any c10{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 1, 1, 0}}; // 18446744073709551617

    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
    { SCOPED_TRACE("c4 < c5"); verify_order(type, c4, c5); }
    { SCOPED_TRACE("c5 < c6"); verify_order(type, c5, c6); }
    { SCOPED_TRACE("c6 < c7"); verify_order(type, c6, c7); }
    { SCOPED_TRACE("c7 < c8"); verify_order(type, c7, c8); }
    { SCOPED_TRACE("c8 < c9"); verify_order(type, c8, c9); }
    { SCOPED_TRACE("c9 < c10"); verify_order(type, c9, c10); }
}

TEST_F(coder_test, decimal_ordering_128bit_boundary_values) {
    auto type = meta::decimal_type(39, 0);
    data::any c0{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0}};
    data::any c1{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFEUL, 0}};
    data::any c2{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0x8000000000000000UL, 0x0000000000000001UL, 0}};
    data::any c3{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0x8000000000000000UL, 0x0000000000000000UL, 0}};
    data::any c4{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0x7FFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0}};
    data::any c5{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{-1, 0x7FFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFEUL, 0}};
    data::any c6{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1,  0, 0, 0}};
    data::any c7{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1,  0x7FFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFEUL, 0}};
    data::any c8{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1,  0x7FFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0}};
    data::any c9{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1,  0x8000000000000000UL, 0x0000000000000000UL, 0}};
    data::any c10{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFEUL, 0}};
    data::any c11{std::in_place_type<rtype<ft::decimal>>, rtype<ft::decimal>{1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0}};
    { SCOPED_TRACE("c0 < c1"); verify_order(type, c0, c1); }
    { SCOPED_TRACE("c1 < c2"); verify_order(type, c1, c2); }
    { SCOPED_TRACE("c2 < c3"); verify_order(type, c2, c3); }
    { SCOPED_TRACE("c3 < c4"); verify_order(type, c3, c4); }
    { SCOPED_TRACE("c4 < c5"); verify_order(type, c4, c5); }
    { SCOPED_TRACE("c5 < c6"); verify_order(type, c5, c6); }
    { SCOPED_TRACE("c6 < c7"); verify_order(type, c6, c7); }
    { SCOPED_TRACE("c7 < c8"); verify_order(type, c7, c8); }
    { SCOPED_TRACE("c8 < c9"); verify_order(type, c8, c9); }
    { SCOPED_TRACE("c9 < c10"); verify_order(type, c9, c10); }
    { SCOPED_TRACE("c10 < c11"); verify_order(type, c10, c11); }
}

TEST_F(coder_test, decimal_128bit_boundary_values) {
    // not all 39-digit values are supported, but part of them can be realized by decimal triple
    // these values are internal use for now
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(39, 0);

    auto v0 = rtype<ft::decimal>{-1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0};
    auto v1 = rtype<ft::decimal>{-1, 0x8000000000000000UL, 0x0000000000000000UL, 0};
    auto v2 = rtype<ft::decimal>{-1, 0x7FFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0};
    auto v3 = rtype<ft::decimal>{1, 0x8000000000000000UL,  0x0000000000000000UL, 0};
    auto v4 = rtype<ft::decimal>{1, 0xFFFFFFFFFFFFFFFFUL, 0xFFFFFFFFFFFFFFFFUL, 0};

    EXPECT_EQ(status::ok, s.write(v0, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v1, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v2, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v3, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v4, asc, *opt));

    std::size_t base = 0;
    ASSERT_EQ(17, utils::bytes_required_for_digits(39));
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\x00', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);
    EXPECT_EQ('\x00', buf[base+9]);
    EXPECT_EQ('\x00', buf[base+10]);
    EXPECT_EQ('\x00', buf[base+11]);
    EXPECT_EQ('\x00', buf[base+12]);
    EXPECT_EQ('\x00', buf[base+13]);
    EXPECT_EQ('\x00', buf[base+14]);
    EXPECT_EQ('\x00', buf[base+15]);
    EXPECT_EQ('\x01', buf[base+16]);

    base = 17;
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\x80', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);
    EXPECT_EQ('\x00', buf[base+9]);
    EXPECT_EQ('\x00', buf[base+10]);
    EXPECT_EQ('\x00', buf[base+11]);
    EXPECT_EQ('\x00', buf[base+12]);
    EXPECT_EQ('\x00', buf[base+13]);
    EXPECT_EQ('\x00', buf[base+14]);
    EXPECT_EQ('\x00', buf[base+15]);
    EXPECT_EQ('\x00', buf[base+16]);

    base = 34;
    EXPECT_EQ('\x7F', buf[base+0]);
    EXPECT_EQ('\x80', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);
    EXPECT_EQ('\x00', buf[base+9]);
    EXPECT_EQ('\x00', buf[base+10]);
    EXPECT_EQ('\x00', buf[base+11]);
    EXPECT_EQ('\x00', buf[base+12]);
    EXPECT_EQ('\x00', buf[base+13]);
    EXPECT_EQ('\x00', buf[base+14]);
    EXPECT_EQ('\x00', buf[base+15]);
    EXPECT_EQ('\x01', buf[base+16]);

    base = 51;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\x80', buf[base+1]);
    EXPECT_EQ('\x00', buf[base+2]);
    EXPECT_EQ('\x00', buf[base+3]);
    EXPECT_EQ('\x00', buf[base+4]);
    EXPECT_EQ('\x00', buf[base+5]);
    EXPECT_EQ('\x00', buf[base+6]);
    EXPECT_EQ('\x00', buf[base+7]);
    EXPECT_EQ('\x00', buf[base+8]);
    EXPECT_EQ('\x00', buf[base+9]);
    EXPECT_EQ('\x00', buf[base+10]);
    EXPECT_EQ('\x00', buf[base+11]);
    EXPECT_EQ('\x00', buf[base+12]);
    EXPECT_EQ('\x00', buf[base+13]);
    EXPECT_EQ('\x00', buf[base+14]);
    EXPECT_EQ('\x00', buf[base+15]);
    EXPECT_EQ('\x00', buf[base+16]);

    base = 68;
    EXPECT_EQ('\x80', buf[base+0]);
    EXPECT_EQ('\xFF', buf[base+1]);
    EXPECT_EQ('\xFF', buf[base+2]);
    EXPECT_EQ('\xFF', buf[base+3]);
    EXPECT_EQ('\xFF', buf[base+4]);
    EXPECT_EQ('\xFF', buf[base+5]);
    EXPECT_EQ('\xFF', buf[base+6]);
    EXPECT_EQ('\xFF', buf[base+7]);
    EXPECT_EQ('\xFF', buf[base+8]);
    EXPECT_EQ('\xFF', buf[base+9]);
    EXPECT_EQ('\xFF', buf[base+10]);
    EXPECT_EQ('\xFF', buf[base+11]);
    EXPECT_EQ('\xFF', buf[base+12]);
    EXPECT_EQ('\xFF', buf[base+13]);
    EXPECT_EQ('\xFF', buf[base+14]);
    EXPECT_EQ('\xFF', buf[base+15]);
    EXPECT_EQ('\xFF', buf[base+16]);

    auto rs = s.readable();
    // writing and reading triple is not round-trip equal. Create Decimal to check equivalence.
    EXPECT_EQ(decimal::Decimal{v0}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v1}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v2}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v3}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v4}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(0, decimal::context.status());
}

TEST_F(coder_test, decimal_max_boundary_values) {
    // test boundary values around 38-digits decimal maximum
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(38, 0);

    auto v0 = rtype<ft::decimal>{-1, 0x4B3B4CA85A86C47AUL, 0x098A223FFFFFFFFFUL, 0}; // -999....9 (38 digits)
    auto v1 = rtype<ft::decimal>{-1, 0x4B3B4CA85A86C47AUL, 0x098A223FFFFFFFFEUL, 0}; // -999....8 (38 digits)
    auto v2 = rtype<ft::decimal>{0, 0, 0, 0}; // 0
    auto v3 = rtype<ft::decimal>{1, 0x4B3B4CA85A86C47AUL, 0x098A223FFFFFFFFEUL, 0}; // +999....8 (38 digits)
    auto v4 = rtype<ft::decimal>{1, 0x4B3B4CA85A86C47AUL, 0x098A223FFFFFFFFFUL, 0}; // +999....9 (38 digits)

    EXPECT_EQ(status::ok, s.write(v0, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v1, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v2, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v3, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v4, asc, *opt));

    auto rs = s.readable();
    // writing and reading triple is not round-trip equal. Create Decimal to check equivalence.
    EXPECT_EQ(decimal::Decimal{v0}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v1}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v2}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v3}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(decimal::Decimal{v4}, decimal::Decimal{rs.read<rtype<ft::decimal>>(asc, false, *opt)});
    EXPECT_EQ(0, decimal::context.status());
}

TEST_F(coder_test, different_triple_for_same_value) {
    // triple has multiple representations for the same value, but they will be same after serialization
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    auto opt = std::make_shared<meta::decimal_field_option>(6, 3);
    auto v0 = rtype<ft::decimal>{-1, 0, 1, 2}; // -100
    auto v1 = rtype<ft::decimal>{-1, 0, 10, 1};
    auto v2 = rtype<ft::decimal>{-1, 0, 100, 0};

    EXPECT_EQ(status::ok, s.write(v0, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v1, asc, *opt));
    EXPECT_EQ(status::ok, s.write(v2, asc, *opt));

    auto rs = s.readable();
    // writing and reading triple is not round-trip equal. Create Decimal to check equivalence.
    auto r0 = rs.read<rtype<ft::decimal>>(asc, false, *opt);
    auto r1 = rs.read<rtype<ft::decimal>>(asc, false, *opt);
    auto r2 = rs.read<rtype<ft::decimal>>(asc, false, *opt);
    EXPECT_EQ(r0, r1);
    EXPECT_EQ(r1, r2);
    EXPECT_EQ(0, decimal::context.status());
}

namespace {

std::string encode_for_test(data::any const& v, meta::field_type const& type, bool nullable) {
    std::string buf(100, 0);
    kvs::writable_stream s{buf};
    kvs::coding_context ctx{};
    ctx.coding_for_write(true);
    auto st = nullable ? encode_nullable(v, type, spec_asc, ctx, s) : encode(v, type, spec_asc, ctx, s);
    EXPECT_EQ(status::ok, st);
    return buf.substr(0, s.size());
}

// try_consume_stream() over the given input, returning the consumed length or nullopt if it fails
std::optional<std::size_t> try_consume_for_test(std::string_view in, meta::field_type const& type, bool nullable) {
    kvs::readable_stream s{in.data(), in.size()};
    kvs::coding_context ctx{};
    if(! try_consume_stream(s, type, spec_asc, nullable, ctx)) {
        return std::nullopt;
    }
    return s.size();
}

void verify_try_consume(data::any const& v, meta::field_type const& type, bool nullable) {
    auto enc = encode_for_test(v, type, nullable);
    ASSERT_FALSE(enc.empty());
    for(std::size_t n = 0; n < enc.size(); ++n) {
        SCOPED_TRACE("length " + std::to_string(n));
        EXPECT_FALSE(try_consume_for_test(enc.substr(0, n), type, nullable));
    }
    EXPECT_EQ(enc.size(), try_consume_for_test(enc, type, nullable));

    // the bytes following the field are left in the stream
    auto with_rest = enc + "\x01\x02"s;
    EXPECT_EQ(enc.size(), try_consume_for_test(with_rest, type, nullable));
}

}  // namespace

TEST_F(coder_test, try_consume_stream_int4) {
    data::any v{std::in_place_type<runtime_t<kind::int4>>, 1};
    {
        SCOPED_TRACE("non nullable");
        verify_try_consume(v, meta::field_type{meta::field_enum_tag<kind::int4>}, false);
    }
    {
        SCOPED_TRACE("nullable");
        verify_try_consume(v, meta::field_type{meta::field_enum_tag<kind::int4>}, true);
    }
}

TEST_F(coder_test, try_consume_stream_character) {
    data::any v{std::in_place_type<accessor::text>, text{"ABC"}};
    {
        SCOPED_TRACE("non nullable");
        verify_try_consume(v, meta::character_type(), false);
    }
    {
        SCOPED_TRACE("nullable");
        verify_try_consume(v, meta::character_type(), true);
    }
}

TEST_F(coder_test, try_consume_stream_empty_character) {
    // the encoded empty text consists of only the terminator
    data::any v{std::in_place_type<accessor::text>, text{""}};
    verify_try_consume(v, meta::character_type(), false);
}

TEST_F(coder_test, try_consume_stream_null) {
    auto type = meta::character_type();
    auto enc = encode_for_test(data::any{}, type, true);
    ASSERT_EQ(1, enc.size());
    EXPECT_EQ(1, try_consume_for_test(enc, type, true));
    EXPECT_EQ(1, try_consume_for_test(enc + "\x01"s, type, true));
}

TEST_F(coder_test, try_consume_stream_invalid_nullity_flag) {
    auto type = meta::character_type();
    EXPECT_FALSE(try_consume_for_test("\x02"sv, type, true));
}

}
