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
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/scalar/comparison_operator.h>
#include <takatori/statement/details/partition_criteria.h>
#include <takatori/statement/details/partition_key_element.h>
#include <takatori/value/date.h>
#include <takatori/value/decimal.h>
#include <takatori/value/int.h>
#include <yugawara/binding/factory.h>

#include <jogasaki/data/any.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/kvs/coding_context.h>
#include <jogasaki/kvs/writable_stream.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/sos/adapter/partitioned.h>
#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::adapter {

using kind = kvs::end_point_kind;
using op = takatori::scalar::comparison_operator;
using takatori::statement::details::partition_criteria;
using takatori::statement::details::partition_key_element;

// tests for converting the partition criteria into the ranges of the blockids
class sos_adapter_block_ranges_test : public ::testing::Test {
public:
    using predicate = partition_key_element::predicate_type;

    // the index key (k0 INT, k1 INT, s INT), whose leading `count` fields are the partition key
    static partition_key_mapper mapper(std::size_t count, kvs::coding_spec spec0 = kvs::spec_key_ascending) {
        partition_spec spec{};
        meta::field_type t{meta::field_enum_tag<meta::field_type_kind::int4>};
        spec.key_fields_.emplace_back(partition_spec::key_field{t, spec0, false});
        spec.key_fields_.emplace_back(partition_spec::key_field{t, kvs::spec_key_ascending, false});
        spec.key_fields_.emplace_back(partition_spec::key_field{t, kvs::spec_key_ascending, false});
        spec.partition_key_count_ = count;
        return partition_key_mapper{std::move(spec)};
    }

    static std::string enc(std::int32_t v, kvs::coding_spec spec = kvs::spec_key_ascending) {
        std::string buf(16, '\0');
        kvs::writable_stream s{buf.data(), buf.size()};
        kvs::coding_context ctx{};
        auto res = kvs::encode(
            data::any{std::in_place_type<std::int32_t>, v},
            meta::field_type{meta::field_enum_tag<meta::field_type_kind::int4>},
            spec,
            ctx,
            s
        );
        EXPECT_EQ(status::ok, res);
        buf.resize(s.size());
        return buf;
    }

    static predicate pred(op o, std::int32_t v) {
        return {o, std::make_shared<takatori::value::int4>(v)};
    }

    static predicate pred(op o, std::int64_t v) {
        return {o, std::make_shared<takatori::value::int8>(v)};
    }

    static predicate pred(op o, char const* decimal) {
        return {o, std::make_shared<takatori::value::decimal>(takatori::decimal::triple{decimal})};
    }

    static partition_key_element element(std::vector<predicate> predicates) {
        return partition_key_element{yugawara::binding::factory{}.stream_variable("c"), "c", std::move(predicates)};
    }

    static std::vector<driver::block_range> convert(
        partition_key_mapper const& m,
        std::vector<partition_criteria> const& criteria
    ) {
        std::vector<driver::block_range> ret{};
        EXPECT_EQ(status::ok, m.to_block_ranges(criteria, ret));
        return ret;
    }

    static std::vector<driver::block_range> convert(
        partition_key_mapper const& m,
        std::vector<partition_key_element> elements
    ) {
        std::vector<partition_criteria> criteria{};
        criteria.emplace_back(std::move(elements));
        return convert(m, criteria);
    }

    static void expect_range(
        driver::block_range const& r,
        std::string const& begin,
        kind begin_kind,
        std::string const& end,
        kind end_kind
    ) {
        EXPECT_EQ(begin_kind, r.begin_kind_);
        EXPECT_EQ(end_kind, r.end_kind_);
        if(begin_kind != kind::unbound) {
            EXPECT_EQ(begin, r.begin_blockid_);
        }
        if(end_kind != kind::unbound) {
            EXPECT_EQ(end, r.end_blockid_);
        }
    }
};

TEST_F(sos_adapter_block_ranges_test, equal) {
    auto r = convert(mapper(1), {element({pred(op::equal, 20)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(20), kind::inclusive, enc(20), kind::inclusive);
}

TEST_F(sos_adapter_block_ranges_test, range) {
    auto r = convert(mapper(1), {element({pred(op::greater_equal, 20), pred(op::less, 40)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(20), kind::inclusive, enc(40), kind::exclusive);

    r = convert(mapper(1), {element({pred(op::greater, 20), pred(op::less_equal, 40)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(20), kind::exclusive, enc(40), kind::inclusive);
}

TEST_F(sos_adapter_block_ranges_test, one_side) {
    auto r = convert(mapper(1), {element({pred(op::greater, 20)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(20), kind::exclusive, {}, kind::unbound);

    r = convert(mapper(1), {element({pred(op::less_equal, 20)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], {}, kind::unbound, enc(20), kind::inclusive);
}

TEST_F(sos_adapter_block_ranges_test, multiple_criteria) {
    std::vector<partition_criteria> criteria{};
    criteria.emplace_back(std::vector{element({pred(op::equal, 10)})});
    criteria.emplace_back(std::vector{element({pred(op::greater_equal, 30)})});
    auto r = convert(mapper(1), criteria);
    ASSERT_EQ(2, r.size());
    expect_range(r[0], enc(10), kind::inclusive, enc(10), kind::inclusive);
    expect_range(r[1], enc(30), kind::inclusive, {}, kind::unbound);
}

TEST_F(sos_adapter_block_ranges_test, decimal_literal) {
    // c < 20.5 is c < 21
    auto r = convert(mapper(1), {element({pred(op::less, "20.5")})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], {}, kind::unbound, enc(21), kind::exclusive);

    // c = 20.5 has no partitions
    r = convert(mapper(1), {element({pred(op::equal, "20.5")})});
    EXPECT_TRUE(r.empty());
}

TEST_F(sos_adapter_block_ranges_test, out_of_range) {
    // c < 3000000000 holds for all values, and the end becomes the max value inclusively
    auto r = convert(mapper(1), {element({pred(op::less, std::int64_t{3000000000})})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], {}, kind::unbound, enc(std::numeric_limits<std::int32_t>::max()), kind::inclusive);

    r = convert(mapper(1), {element({pred(op::greater, std::int64_t{3000000000})})});
    EXPECT_TRUE(r.empty());

    // the other criteria are still effective
    std::vector<partition_criteria> criteria{};
    criteria.emplace_back(std::vector{element({pred(op::equal, std::int64_t{4294967297})})});
    criteria.emplace_back(std::vector{element({pred(op::equal, 1)})});
    r = convert(mapper(1), criteria);
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1), kind::inclusive, enc(1), kind::inclusive);
}

TEST_F(sos_adapter_block_ranges_test, descending) {
    auto desc = kvs::spec_key_descending;
    auto r = convert(mapper(1, desc), {element({pred(op::greater_equal, 20), pred(op::less, 40)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(40, desc), kind::exclusive, enc(20, desc), kind::inclusive);

    r = convert(mapper(1, desc), {element({pred(op::greater, 20)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], {}, kind::unbound, enc(20, desc), kind::exclusive);
}

TEST_F(sos_adapter_block_ranges_test, multi_column_whole) {
    auto r = convert(mapper(2), {element({pred(op::equal, 1)}), element({pred(op::equal, 5)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1) + enc(5), kind::inclusive, enc(1) + enc(5), kind::inclusive);

    r = convert(mapper(2), {element({pred(op::equal, 1)}), element({pred(op::greater, 5)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1) + enc(5), kind::exclusive, enc(1), kind::prefixed_inclusive);

    r = convert(mapper(2), {element({pred(op::equal, 1)}), element({pred(op::less, 5)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1), kind::prefixed_inclusive, enc(1) + enc(5), kind::exclusive);
}

TEST_F(sos_adapter_block_ranges_test, multi_column_leading) {
    // the trailing partition key columns are omitted
    auto r = convert(mapper(2), {element({pred(op::equal, 1)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1), kind::inclusive, enc(1), kind::prefixed_inclusive);

    r = convert(mapper(2), {element({pred(op::greater, 1), pred(op::less_equal, 3)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1), kind::prefixed_exclusive, enc(3), kind::prefixed_inclusive);

    r = convert(mapper(2), {element({pred(op::greater_equal, 1), pred(op::less, 3)})});
    ASSERT_EQ(1, r.size());
    expect_range(r[0], enc(1), kind::inclusive, enc(3), kind::exclusive);
}

TEST_F(sos_adapter_block_ranges_test, multi_column_no_match) {
    auto r = convert(mapper(2), {element({pred(op::equal, "1.5")}), element({pred(op::equal, 5)})});
    EXPECT_TRUE(r.empty());
}

TEST_F(sos_adapter_block_ranges_test, unsupported) {
    std::vector<partition_criteria> criteria{};
    criteria.emplace_back(std::vector{element({
        {op::equal, std::make_shared<takatori::value::date>(takatori::datetime::date{2000, 1, 1})}
    })});
    std::vector<driver::block_range> r{};
    EXPECT_EQ(status::err_unsupported, mapper(1).to_block_ranges(criteria, r));
}

}  // namespace jogasaki::sos::adapter
