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
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include <boost/dynamic_bitset.hpp>
#include <boost/filesystem/path.hpp>
#include <gtest/gtest.h>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/executor/file/arrow_writer.h>
#include <jogasaki/executor/file/parquet_writer.h>
#include <jogasaki/executor/file/utils.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/octet_field_option.h>
#include <jogasaki/meta/record_meta.h>
#include <jogasaki/meta/time_of_day_field_option.h>
#include <jogasaki/meta/time_point_field_option.h>
#include <jogasaki/test_utils/temporary_folder.h>

namespace jogasaki::executor::file {

using kind = meta::field_type_kind;

/**
 * @brief checks that the writers accept every type that the dump support functions report as supported
 * @details execute_dump rejects the other types before execution, so a type reported as supported but missing in
 * the writers would reach the writers.
 */
class dump_type_support_test : public ::testing::Test {
public:
    void SetUp() override {
        temporary_.prepare();
    }

    void TearDown() override {
        temporary_.clean();
    }

    std::string file_path(kind k, std::string_view ext) {
        boost::filesystem::path p{temporary_.path()};
        p /= std::string{"kind_"} + std::to_string(static_cast<std::size_t>(k)) + std::string{ext};
        return p.string();
    }

    test::temporary_folder temporary_{};  //NOLINT
};

// returns a field type of the kind, or nullopt if this test does not know how to create it
static std::optional<meta::field_type> create_field_type(kind k) {
    switch(k) {
        case kind::boolean: return meta::field_type{meta::field_enum_tag<kind::boolean>};
        case kind::int1: return meta::field_type{meta::field_enum_tag<kind::int1>};
        case kind::int2: return meta::field_type{meta::field_enum_tag<kind::int2>};
        case kind::int4: return meta::field_type{meta::field_enum_tag<kind::int4>};
        case kind::int8: return meta::field_type{meta::field_enum_tag<kind::int8>};
        case kind::float4: return meta::field_type{meta::field_enum_tag<kind::float4>};
        case kind::float8: return meta::field_type{meta::field_enum_tag<kind::float8>};
        case kind::decimal: return meta::field_type{std::make_shared<meta::decimal_field_option>(5, 2)};
        case kind::character: return meta::field_type{std::make_shared<meta::character_field_option>(true, 10)};
        case kind::octet: return meta::field_type{std::make_shared<meta::octet_field_option>(true, 10)};
        case kind::date: return meta::field_type{meta::field_enum_tag<kind::date>};
        case kind::time_of_day: return meta::field_type{std::make_shared<meta::time_of_day_field_option>(false)};
        case kind::time_point: return meta::field_type{std::make_shared<meta::time_point_field_option>(false)};
        default: return std::nullopt;
    }
}

static std::shared_ptr<meta::external_record_meta> create_meta(meta::field_type const& type) {
    auto m = std::make_shared<meta::record_meta>(
        std::vector<meta::field_type>{type},
        boost::dynamic_bitset<std::uint64_t>{1}.flip()
    );
    return std::make_shared<meta::external_record_meta>(m, std::vector<std::optional<std::string>>{"C0"});
}

// opens the writer of the format and writes a null row, which goes through the schema and the column writers
template <class Writer, class Option>
static void verify_writer(std::shared_ptr<meta::external_record_meta> const& meta, std::string const& path) {
    auto writer = Writer::open(meta, path, Option{});
    ASSERT_TRUE(writer);
    std::vector<std::max_align_t> buf((meta->record_size() + sizeof(std::max_align_t) - 1) / sizeof(std::max_align_t));
    accessor::record_ref ref{buf.data(), meta->record_size()};
    ref.set_null(meta->nullity_offset(0), true);
    EXPECT_TRUE(writer->write(ref));
    EXPECT_TRUE(writer->close());
}

// kinds from undefined to pointer, the last one
static std::vector<kind> all_kinds() {
    std::vector<kind> ret{};
    for(std::size_t i = 0; i <= static_cast<std::size_t>(kind::pointer); ++i) {
        ret.emplace_back(static_cast<kind>(i));
    }
    return ret;
}

TEST_F(dump_type_support_test, supported_kinds) {
    EXPECT_TRUE(arrow_dump_supported(kind::boolean));
    EXPECT_TRUE(arrow_dump_supported(kind::int1));
    EXPECT_TRUE(arrow_dump_supported(kind::time_point));
    EXPECT_FALSE(arrow_dump_supported(kind::unknown));
    EXPECT_FALSE(arrow_dump_supported(kind::blob));

    EXPECT_TRUE(parquet_dump_supported(kind::boolean));
    EXPECT_TRUE(parquet_dump_supported(kind::time_point));
    EXPECT_FALSE(parquet_dump_supported(kind::int1));
    EXPECT_FALSE(parquet_dump_supported(kind::unknown));
    EXPECT_FALSE(parquet_dump_supported(kind::blob));
}

TEST_F(dump_type_support_test, arrow_writer_accepts_supported_kinds) {
    for(auto k : all_kinds()) {
        if(! arrow_dump_supported(k)) {
            continue;
        }
        auto type = create_field_type(k);
        ASSERT_TRUE(type) << "unknown how to create the type: " << k;
        SCOPED_TRACE(::testing::Message() << "kind=" << k);
        verify_writer<arrow_writer, arrow_writer_option>(create_meta(*type), file_path(k, ".arrow"));
    }
}

TEST_F(dump_type_support_test, parquet_writer_accepts_supported_kinds) {
    for(auto k : all_kinds()) {
        if(! parquet_dump_supported(k)) {
            continue;
        }
        auto type = create_field_type(k);
        ASSERT_TRUE(type) << "unknown how to create the type: " << k;
        SCOPED_TRACE(::testing::Message() << "kind=" << k);
        verify_writer<parquet_writer, parquet_writer_option>(create_meta(*type), file_path(k, ".parquet"));
    }
}

}  // namespace jogasaki::executor::file
