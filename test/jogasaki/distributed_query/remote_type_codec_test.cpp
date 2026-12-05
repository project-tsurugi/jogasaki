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
#include <gtest/gtest.h>

#include <limits>

#include <takatori/type/bit.h>
#include <takatori/type/character.h>
#include <takatori/type/date.h>
#include <takatori/type/datetime_interval.h>
#include <takatori/type/decimal.h>
#include <takatori/type/octet.h>
#include <takatori/type/primitive.h>
#include <takatori/type/time_of_day.h>
#include <takatori/type/time_point.h>
#include <takatori/value/bit.h>
#include <takatori/value/character.h>
#include <takatori/value/date.h>
#include <takatori/value/datetime_interval.h>
#include <takatori/value/decimal.h>
#include <takatori/value/octet.h>
#include <takatori/value/primitive.h>
#include <takatori/value/time_of_day.h>
#include <takatori/value/time_point.h>

#include <jogasaki/distributed_query/remote_type_codec.h>
#include <jogasaki/proto/distributed_query/portable_type.pb.h>

namespace jogasaki::testing {
namespace {
namespace t = takatori::type;
namespace v = takatori::value;
struct sample { std::shared_ptr<t::data const> type; std::unique_ptr<v::data> value; };
std::vector<sample> samples() {
    std::vector<sample> result{};
    result.push_back({std::make_shared<t::boolean>(), std::make_unique<v::boolean>(true)});
    result.push_back({std::make_shared<t::int4>(), std::make_unique<v::int4>(123456)});
    result.push_back({std::make_shared<t::int8>(), std::make_unique<v::int8>(123456789012LL)});
    result.push_back({std::make_shared<t::float4>(), std::make_unique<v::float4>(1.25F)});
    result.push_back({std::make_shared<t::float8>(), std::make_unique<v::float8>(1.125)});
    result.push_back({std::make_shared<t::decimal>(10, 2), std::make_unique<v::decimal>("12.34")});
    result.push_back({std::make_shared<t::character>(t::varying, 40), std::make_unique<v::character>("abc-日本語")});
    result.push_back({std::make_shared<t::octet>(t::varying, 40), std::make_unique<v::octet>(std::string{"a\0b", 3})});
    result.push_back({std::make_shared<t::date>(), std::make_unique<v::date>(takatori::datetime::date{2024, 1, 2})});
    result.push_back({std::make_shared<t::time_of_day>(), std::make_unique<v::time_of_day>(takatori::datetime::time_of_day{12, 34, 56})});
    result.push_back({std::make_shared<t::time_point>(), std::make_unique<v::time_point>(takatori::datetime::time_point{takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}})});
    result.push_back({std::make_shared<t::unknown>(), std::make_unique<v::unknown>(v::unknown_kind::null)});
    return result;
}
} // namespace
TEST(remote_type_codec_test, preserves_all_expression_types_and_literals) {
    for (auto const& sample : samples()) {
        auto type = distributed_query::decode_remote_type(distributed_query::encode_remote_type(*sample.type));
        ASSERT_TRUE(type) << *sample.type;
        EXPECT_EQ(*sample.type, *type);
        auto value = distributed_query::decode_remote_literal(distributed_query::encode_remote_literal(*sample.value), *type);
        ASSERT_TRUE(value) << *sample.value;
        EXPECT_EQ(*sample.value, *value);
    }
}
TEST(remote_type_codec_test, preserves_timezone_and_fixed_length_parameters) {
    for (auto const& type : std::vector<std::shared_ptr<t::data const>>{
        std::make_shared<t::time_point>(t::with_time_zone),
        std::make_shared<t::time_of_day>(t::with_time_zone),
        std::make_shared<t::character>(17), std::make_shared<t::octet>(9)}) {
        auto decoded = distributed_query::decode_remote_type(distributed_query::encode_remote_type(*type));
        ASSERT_TRUE(decoded);
        EXPECT_EQ(*type, *decoded);
    }
}
TEST(remote_type_codec_test, preserves_literals_declared_with_timezone_types) {
    {
        t::time_of_day type{t::with_time_zone};
        v::time_of_day value{takatori::datetime::time_of_day{12, 34, 56}};
        auto decoded = distributed_query::decode_remote_literal(distributed_query::encode_remote_literal(value), type);
        ASSERT_TRUE(decoded);
        EXPECT_EQ(value, *decoded);
    }
    {
        t::time_point type{t::with_time_zone};
        v::time_point value{takatori::datetime::time_point{
            takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}}};
        auto decoded = distributed_query::decode_remote_literal(distributed_query::encode_remote_literal(value), type);
        ASSERT_TRUE(decoded);
        EXPECT_EQ(value, *decoded);
    }
}
TEST(remote_type_codec_test, rejects_invalid_type_and_trailing_literal_data) {
    proto::distributed_query::PortableType type{};
    type.set_kind("int8");
    type.set_length(3);
    EXPECT_FALSE(distributed_query::decode_remote_type(type.SerializeAsString()));

    type.Clear();
    type.set_kind("decimal");
    type.set_precision(0);
    EXPECT_FALSE(distributed_query::decode_remote_type(type.SerializeAsString()));

    type.set_precision(2);
    type.set_scale(3);
    EXPECT_FALSE(distributed_query::decode_remote_type(type.SerializeAsString()));

    auto payload = distributed_query::encode_remote_literal(v::int8{10});
    payload += payload;
    EXPECT_FALSE(distributed_query::decode_remote_literal(payload, t::int8{}));
    EXPECT_FALSE(distributed_query::decode_remote_literal(distributed_query::encode_remote_literal(v::int8{2}), t::boolean{}));
    EXPECT_FALSE(distributed_query::decode_remote_literal(
        distributed_query::encode_remote_literal(v::int8{std::numeric_limits<std::int64_t>::max()}), t::int4{}));
}
TEST(remote_type_codec_test, rejects_unsupported_types_and_literals_including_null) {
    for (auto const& type : std::vector<std::shared_ptr<t::data const>>{
        std::make_shared<t::int1>(), std::make_shared<t::int2>(),
        std::make_shared<t::bit>(t::varying, 9), std::make_shared<t::datetime_interval>()}) {
        EXPECT_THROW((void) distributed_query::encode_remote_type(*type), std::invalid_argument);
        proto::distributed_query::PortableType wire{};
        wire.set_kind(std::string{t::to_string_view(type->kind())});
        EXPECT_FALSE(distributed_query::decode_remote_type(wire.SerializeAsString()));
        auto null = distributed_query::encode_remote_literal(v::unknown{v::unknown_kind::null});
        EXPECT_FALSE(distributed_query::decode_remote_literal(null, *type));
    }
    EXPECT_THROW((void) distributed_query::encode_remote_literal(v::bit{"1010101"}), std::invalid_argument);
    EXPECT_THROW((void) distributed_query::encode_remote_literal(v::datetime_interval{takatori::datetime::datetime_interval{}}), std::invalid_argument);
}

TEST(remote_type_codec_test, distinguishes_unsupported_type_from_malformed_payload) {
    proto::distributed_query::PortableType wire{};
    wire.set_kind("future_type");
    bool unsupported{};
    EXPECT_FALSE(distributed_query::decode_remote_type(wire.SerializeAsString(), &unsupported));
    EXPECT_TRUE(unsupported);

    unsupported = true;
    EXPECT_FALSE(distributed_query::decode_remote_type("malformed", &unsupported));
    EXPECT_FALSE(unsupported);
}

TEST(remote_type_codec_test, checks_literal_fit_without_casting) {
    EXPECT_TRUE(distributed_query::remote_literal_fits_declared_type(v::character{"abc"}, t::character{t::varying, 3}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::character{"abcd"}, t::character{t::varying, 3}));
    EXPECT_TRUE(distributed_query::remote_literal_fits_declared_type(v::octet{"abc"}, t::octet{t::varying, 3}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::octet{"abcd"}, t::octet{t::varying, 3}));
    EXPECT_TRUE(distributed_query::remote_literal_fits_declared_type(v::decimal{"1.10"}, t::decimal{3, 1}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::decimal{"12.345"}, t::decimal{5, 2}));
    EXPECT_TRUE(distributed_query::remote_literal_fits_declared_type(v::unknown{v::unknown_kind::null}, t::decimal{1, 0}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::int8{1}, t::character{t::varying, 3}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::character{"1"}, t::decimal{1, 0}));
    EXPECT_FALSE(distributed_query::remote_literal_fits_declared_type(v::int8{1}, t::unknown{}));
}


} // namespace jogasaki::testing
