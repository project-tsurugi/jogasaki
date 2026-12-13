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

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <boost/dynamic_bitset.hpp>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/file/arrow_reader.h>
#include <jogasaki/executor/io/dump_config.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/mock/test_channel.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/msgbuf_utils.h>

#include "api_test_base.h"

namespace jogasaki::api {

using takatori::datetime::date;
using takatori::datetime::time_of_day;
using takatori::datetime::time_point;
using takatori::decimal::triple;
using jogasaki::api::impl::get_impl;
using ftk = meta::field_type_kind;

/**
 * @brief checks the types and values written by the Arrow dump of SQL query results.
 */
class dump_arrow_value_test :
    public ::testing::Test,
    public testing::api_test_base {
public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        db_setup(cfg);
        temporary_.prepare();
    }

    void TearDown() override {
        db_teardown();
        temporary_.clean();
    }

    // dumps the query in Arrow format and returns the path of the first dump file (empty on failure)
    std::string dump(std::string_view sql) {
        std::unique_ptr<api::executable_statement> stmt{};
        EXPECT_EQ(status::ok, db_->create_executable(sql, stmt));
        if (! stmt) {
            return {};
        }
        auto transaction = utils::create_transaction(*db_);
        auto tx = get_impl(*db_).find_transaction(*transaction);
        status st{};
        std::string message{};
        std::atomic_bool done{false};
        test_channel ch{};
        executor::io::dump_config opts{};
        opts.file_format_ = executor::io::dump_file_format_kind::arrow;
        EXPECT_TRUE(executor::execute_dump(
            get_impl(*db_),
            tx,
            maybe_shared_ptr{stmt.get()},
            maybe_shared_ptr{&ch},
            path(),
            [&](status s, std::shared_ptr<jogasaki::error::error_info> info) {
                st = s;
                message = info ? std::string{info->message()} : std::string{};
                done.store(true);
            },
            opts
        ));
        while (! done.load()) {}
        EXPECT_EQ(status::ok, st) << message;
        if (st != status::ok || ch.writers_.empty()) {
            return {};
        }
        auto& wrt = ch.writers_[0];
        meta::record_meta file_meta{
            std::vector<meta::field_type>{meta::field_type(std::make_shared<meta::character_field_option>())},
            boost::dynamic_bitset<std::uint64_t>{1}.flip()
        };
        auto recs = utils::deserialize_msg(std::string_view{wrt->data_.data(), wrt->size_}, file_meta);
        EXPECT_EQ(status::ok, executor::commit(get_impl(*db_), tx));
        if (recs.empty()) {
            ADD_FAILURE() << "no dump file";
            return {};
        }
        auto name = recs[0].get_value<accessor::text>(0);
        return std::string{static_cast<std::string_view>(name)};
    }
};

// control: a DECIMAL(p,s) column whose values already have the column scale
TEST_F(dump_arrow_value_test, decimal_column) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 DECIMAL(5,3))");
    execute_statement("INSERT INTO T VALUES (1, CAST('1.2' AS DECIMAL(5,3)))");
    auto file = dump("SELECT C0 FROM T");
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(ftk::decimal, meta->at(0).kind());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    auto value = ref.get_value<triple>(meta->value_offset(0));
    EXPECT_EQ(1, value.sign());
    EXPECT_EQ(1200, value.coefficient_low());
    EXPECT_EQ(-3, value.exponent());
}

// INT / DECIMAL(5) gives DECIMAL(*, *); the value 1.5 must stay 1.5 in the written scale
TEST_F(dump_arrow_value_test, decimal_flexible_scale) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 INT)");
    execute_statement("INSERT INTO T VALUES (1, 3)");
    auto file = dump("SELECT C0 / CAST(2 AS DECIMAL(5)) FROM T");
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(ftk::decimal, meta->at(0).kind());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    auto value = ref.get_value<triple>(meta->value_offset(0));
    // 1.5 is 15 * 10^-1; with the written scale s, the coefficient must be 15 * 10^(s-1)
    ASSERT_LT(value.exponent(), 0);
    std::uint64_t expected = 15;
    for (std::int32_t i = -1; i > value.exponent(); --i) {
        expected *= 10;
    }
    EXPECT_EQ(1, value.sign());
    EXPECT_EQ(expected, value.coefficient_low()) << "exponent=" << value.exponent();
}

// BOOLEAN appears in query results from literals and comparisons
TEST_F(dump_arrow_value_test, boolean_expression) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1)");
    auto file = dump("SELECT TRUE, PK < 2 FROM T");
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(2, meta->field_count());
    ASSERT_EQ(ftk::boolean, meta->at(0).kind());
    ASSERT_EQ(ftk::boolean, meta->at(1).kind());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    EXPECT_EQ(1, ref.get_value<std::int8_t>(meta->value_offset(0)));
    EXPECT_EQ(1, ref.get_value<std::int8_t>(meta->value_offset(1)));
}

// NULL literal gives a column of unknown type
TEST_F(dump_arrow_value_test, null_literal) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1)");
    auto file = dump("SELECT PK, NULL FROM T");
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(2, meta->field_count());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    EXPECT_TRUE(ref.is_null(meta->nullity_offset(1)));
}

// TIMESTAMP is written in nanoseconds by default; 2300-01-01 is outside the int64 nanosecond range
TEST_F(dump_arrow_value_test, timestamp_outside_nanosecond_range) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 TIMESTAMP)");
    std::unordered_map<std::string, api::field_type_kind> variables{
        {"p0", api::field_type_kind::time_point},
    };
    auto tp = time_point{date{2300, 1, 1}, time_of_day{0, 0, 0}};
    auto ps = api::create_parameter_set();
    ps->set_time_point("p0", tp);
    execute_statement("INSERT INTO T VALUES (1, :p0)", variables, *ps);
    auto file = dump("SELECT C0 FROM T");
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(ftk::time_point, meta->at(0).kind());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    auto value = ref.get_value<time_point>(meta->value_offset(0));
    EXPECT_EQ(tp.seconds_since_epoch().count(), value.seconds_since_epoch().count());
}

}  // namespace jogasaki::api
