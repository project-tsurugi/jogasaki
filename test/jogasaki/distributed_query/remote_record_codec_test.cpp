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

#include <memory>
#include <string>
#include <vector>

#include <boost/dynamic_bitset.hpp>
#include <takatori/type/character.h>
#include <takatori/type/date.h>
#include <takatori/type/decimal.h>
#include <takatori/type/octet.h>
#include <takatori/type/primitive.h>
#include <takatori/type/time_of_day.h>
#include <takatori/type/time_point.h>
#include <takatori/value/character.h>
#include <takatori/value/date.h>
#include <takatori/value/decimal.h>
#include <takatori/value/octet.h>
#include <takatori/value/primitive.h>
#include <takatori/value/time_of_day.h>
#include <takatori/value/time_point.h>

#include <jogasaki/configuration.h>
#include <jogasaki/data/small_record_store.h>
#include <jogasaki/distributed_query/remote_record_codec.h>
#include <jogasaki/distributed_query/remote_type_codec.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/serializer/value_writer.h>
#include <jogasaki/utils/field_types.h>
#include <jogasaki/utils/finally.h>

namespace jogasaki::testing {
namespace {
namespace t = takatori::type;
namespace v = takatori::value;

struct sample {
    std::shared_ptr<t::data const> type;
    std::unique_ptr<v::data> value;
};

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
    result.push_back({std::make_shared<t::time_point>(), std::make_unique<v::time_point>(takatori::datetime::time_point{
        takatori::datetime::date{2024, 1, 2}, takatori::datetime::time_of_day{12, 34, 56}})});
    return result;
}

struct buffer_writer {
    std::string bytes{};
    bool write(char const* data, std::size_t length) {
        bytes.append(data, length);
        return true;
    }
};

} // namespace

TEST(remote_record_codec_test, round_trips_every_supported_output) {
    for (auto const& sample : samples()) {
        auto meta = std::make_shared<meta::record_meta>(
            std::vector<meta::field_type>{utils::type_for(*sample.type)},
            boost::dynamic_bitset<std::uint64_t>{1, 1});
        buffer_writer buffer{};
        serializer::value_writer<buffer_writer> writer{buffer};
        writer.write_row_begin(1);
        buffer.bytes += distributed_query::encode_remote_literal(*sample.value);
        data::small_record_store record{meta};
        std::string error{};
        ASSERT_TRUE(distributed_query::decode_remote_record(buffer.bytes, *meta, record.ref(), error))
            << *sample.type << ": " << error;
        EXPECT_EQ(buffer.bytes, distributed_query::encode_remote_record(record.ref(), *meta));

        buffer.bytes.clear();
        writer.write_row_begin(1);
        writer.write_null();
        ASSERT_TRUE(distributed_query::decode_remote_record(buffer.bytes, *meta, record.ref(), error)) << error;
        EXPECT_EQ(buffer.bytes, distributed_query::encode_remote_record(record.ref(), *meta));
    }
}

TEST(remote_record_codec_test, rejects_invalid_boolean_int4_overflow_and_nonnullable_null) {
    for (int sample = 0; sample != 3; ++sample) {
        SCOPED_TRACE(sample);
        auto type = sample == 0 ? utils::type_for(t::boolean{}) : utils::type_for(t::int4{});
        meta::record_meta meta{
            std::vector<meta::field_type>{type},
            boost::dynamic_bitset<std::uint64_t>{1, 0}};
        buffer_writer buffer{};
        serializer::value_writer<buffer_writer> writer{buffer};
        writer.write_row_begin(1);
        if (sample == 0) writer.write_int(2);
        if (sample == 1) writer.write_int(std::int64_t{2147483648LL});
        if (sample == 2) writer.write_null();
        data::small_record_store record{std::make_shared<meta::record_meta>(meta)};
        std::string error{};
        EXPECT_FALSE(distributed_query::decode_remote_record(buffer.bytes, meta, record.ref(), error));
        EXPECT_FALSE(error.empty());
    }
}

TEST(remote_record_codec_test, rejects_field_count_mismatch_and_trailing_data) {
    auto meta = std::make_shared<meta::record_meta>(
        std::vector<meta::field_type>{utils::type_for(t::int8{})},
        boost::dynamic_bitset<std::uint64_t>{1, 0});
    data::small_record_store record{meta};
    std::string error{};

    buffer_writer wrong_count{};
    serializer::value_writer<buffer_writer> count_writer{wrong_count};
    count_writer.write_row_begin(2);
    count_writer.write_int(1);
    count_writer.write_int(2);
    EXPECT_FALSE(distributed_query::decode_remote_record(wrong_count.bytes, *meta, record.ref(), error));

    buffer_writer trailing{};
    serializer::value_writer<buffer_writer> trailing_writer{trailing};
    trailing_writer.write_row_begin(1);
    trailing_writer.write_int(1);
    trailing.bytes.push_back('\0');
    EXPECT_FALSE(distributed_query::decode_remote_record(trailing.bytes, *meta, record.ref(), error));
}

TEST(remote_record_codec_test, timezone_rows_preserve_values_with_different_local_offsets) {
    auto previous = global::config_pool();
    auto reset = utils::finally([&] { global::config_pool(previous); });
    auto config = std::make_shared<configuration>();
    global::config_pool(config);
    for (auto const& type : std::vector<std::shared_ptr<t::data const>>{
             std::make_shared<t::time_of_day>(t::with_time_zone),
             std::make_shared<t::time_point>(t::with_time_zone)}) {
        auto meta = std::make_shared<meta::record_meta>(
            std::vector<meta::field_type>{utils::type_for(*type)},
            boost::dynamic_bitset<std::uint64_t>{1, 0});
        data::small_record_store source{meta};
        auto ref = source.ref();
        if (type->kind() == t::type_kind::time_of_day) {
            ref.set_value(meta->value_offset(0), takatori::datetime::time_of_day{12, 34, 56});
        } else {
            ref.set_value(meta->value_offset(0), takatori::datetime::time_point{
                takatori::datetime::date{2026, 10, 27}, takatori::datetime::time_of_day{12, 34, 56}});
        }
        config->zone_offset(540);
        auto encoded = distributed_query::encode_remote_record(ref, *meta);
        config->zone_offset(-300);
        data::small_record_store decoded{meta};
        std::string error{};
        ASSERT_TRUE(distributed_query::decode_remote_record(encoded, *meta, decoded.ref(), error)) << error;
        EXPECT_NE(encoded, distributed_query::encode_remote_record(decoded.ref(), *meta));
        if (type->kind() == t::type_kind::time_of_day) {
            EXPECT_EQ(ref.get_value<takatori::datetime::time_of_day>(meta->value_offset(0)),
                      decoded.ref().get_value<takatori::datetime::time_of_day>(meta->value_offset(0)));
        } else {
            EXPECT_EQ(ref.get_value<takatori::datetime::time_point>(meta->value_offset(0)),
                      decoded.ref().get_value<takatori::datetime::time_point>(meta->value_offset(0)));
        }
    }
}

} // namespace jogasaki::testing
