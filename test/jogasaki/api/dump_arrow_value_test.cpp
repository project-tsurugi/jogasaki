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
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <arrow/ipc/reader.h>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>

#include <jogasaki/accessor/text.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/io/dump_config.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/mock/test_channel.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/msgbuf_utils.h>

#include "../test_utils/temporary_folder.h"
#include "api_test_base.h"

namespace jogasaki::api {

using takatori::datetime::date;
using takatori::datetime::time_of_day;
using takatori::datetime::time_point;
using jogasaki::api::impl::get_impl;

/**
 * @brief checks the values written by the Arrow dump, reading the file with Apache Arrow directly.
 */
class dump_arrow_value_test :
    public ::testing::Test,
    public testing::api_test_base {
public:
    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        db_setup(cfg);
        temporary_.prepare();
    }

    void TearDown() override {
        db_teardown();
        temporary_.clean();
    }

    // dumps the query in Arrow format and returns the first record batch of the first file
    std::shared_ptr<arrow::RecordBatch> dump(std::string_view sql) {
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
        auto meta = std::make_shared<meta::record_meta>(
            std::vector<meta::field_type>{meta::field_type(std::make_shared<meta::character_field_option>())},
            boost::dynamic_bitset<std::uint64_t>{1}.flip()
        );
        auto recs = utils::deserialize_msg(std::string_view{wrt->data_.data(), wrt->size_}, *meta);
        EXPECT_EQ(status::ok, executor::commit(get_impl(*db_), tx));
        if (recs.empty()) {
            ADD_FAILURE() << "no dump file";
            return {};
        }
        auto file = std::string{static_cast<std::string_view>(recs[0].get_value<accessor::text>(0))};
        auto input = arrow::io::ReadableFile::Open(file);
        if (! input.ok()) {
            ADD_FAILURE() << input.status().ToString();
            return {};
        }
        auto reader = arrow::ipc::RecordBatchFileReader::Open(*input);
        if (! reader.ok()) {
            ADD_FAILURE() << reader.status().ToString();
            return {};
        }
        if ((*reader)->num_record_batches() < 1) {
            ADD_FAILURE() << "no record batch";
            return {};
        }
        auto batch = (*reader)->ReadRecordBatch(0);
        if (! batch.ok()) {
            ADD_FAILURE() << batch.status().ToString();
            return {};
        }
        return *batch;
    }
};

// control: a DECIMAL(p,s) column whose values already have the column scale
TEST_F(dump_arrow_value_test, decimal_column) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 DECIMAL(5,3))");
    execute_statement("INSERT INTO T VALUES (1, CAST('1.2' AS DECIMAL(5,3)))");
    auto batch = dump("SELECT C0 FROM T");
    ASSERT_TRUE(batch);
    ASSERT_EQ(arrow::Type::DECIMAL128, batch->column(0)->type_id());
    auto& array = static_cast<arrow::Decimal128Array&>(*batch->column(0));  //NOLINT
    EXPECT_EQ("1.200", array.FormatValue(0));
}

// INT / DECIMAL(5) is DECIMAL(*, *): the value 1.5 must keep its value in the written scale
TEST_F(dump_arrow_value_test, decimal_flexible_scale) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 INT)");
    execute_statement("INSERT INTO T VALUES (1, 3)");
    auto batch = dump("SELECT C0 / CAST(2 AS DECIMAL(5)) FROM T");
    ASSERT_TRUE(batch);
    ASSERT_EQ(arrow::Type::DECIMAL128, batch->column(0)->type_id());
    auto const& type = static_cast<arrow::Decimal128Type const&>(*batch->column(0)->type());  //NOLINT
    auto& array = static_cast<arrow::Decimal128Array&>(*batch->column(0));  //NOLINT
    auto expected = "1." + std::string(static_cast<std::size_t>(type.scale()), '0').replace(0, 1, "5");
    EXPECT_EQ(expected, array.FormatValue(0)) << "scale=" << type.scale();
}

// BOOLEAN appears in query results from literals and comparisons
TEST_F(dump_arrow_value_test, boolean_expression) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1)");
    auto batch = dump("SELECT TRUE, PK < 2 FROM T");
    ASSERT_TRUE(batch);
    ASSERT_EQ(arrow::Type::BOOL, batch->column(0)->type_id());
    ASSERT_EQ(arrow::Type::BOOL, batch->column(1)->type_id());
    EXPECT_TRUE(static_cast<arrow::BooleanArray&>(*batch->column(0)).Value(0));  //NOLINT
    EXPECT_TRUE(static_cast<arrow::BooleanArray&>(*batch->column(1)).Value(0));  //NOLINT
}

// NULL literal gives a column of unknown type
TEST_F(dump_arrow_value_test, null_literal) {
    execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY)");
    execute_statement("INSERT INTO T VALUES (1)");
    auto batch = dump("SELECT PK, NULL FROM T");
    ASSERT_TRUE(batch);
    ASSERT_EQ(2, batch->num_columns());
    EXPECT_TRUE(batch->column(1)->IsNull(0));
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
    auto batch = dump("SELECT C0 FROM T");
    ASSERT_TRUE(batch);
    ASSERT_EQ(arrow::Type::TIMESTAMP, batch->column(0)->type_id());
    auto const& type = static_cast<arrow::TimestampType const&>(*batch->column(0)->type());  //NOLINT
    auto value = static_cast<arrow::TimestampArray&>(*batch->column(0)).Value(0);  //NOLINT
    std::int64_t per_second = 1;
    switch (type.unit()) {
        case arrow::TimeUnit::SECOND: per_second = 1; break;
        case arrow::TimeUnit::MILLI: per_second = 1000; break;
        case arrow::TimeUnit::MICRO: per_second = 1000 * 1000; break;
        case arrow::TimeUnit::NANO: per_second = 1000 * 1000 * 1000; break;
    }
    auto expected_seconds = static_cast<std::int64_t>(tp.seconds_since_epoch().count());
    EXPECT_EQ(expected_seconds, value / per_second) << "unit=" << type.ToString() << " raw=" << value;
}

}  // namespace jogasaki::api
