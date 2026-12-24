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
#include <string_view>
#include <unordered_map>
#include <gtest/gtest.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/io/dump_config.h>
#include <jogasaki/mock/test_channel.h>
#include <jogasaki/utils/create_tx.h>

#include "api_test_base.h"

namespace jogasaki::api {

using takatori::datetime::date;
using takatori::datetime::time_of_day;
using takatori::datetime::time_point;
using jogasaki::api::impl::get_impl;
using executor::io::dump_file_format_kind;

/**
 * @brief checks the error message returned to the client when the dump fails during execution
 */
class dump_error_message_test :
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

    // runs the dump expecting failure, and returns the error message
    std::string dump_error(std::string_view sql, dump_file_format_kind format, std::string const& directory) {
        std::unique_ptr<api::executable_statement> stmt{};
        EXPECT_EQ(status::ok, db_->create_executable(sql, stmt));
        if (! stmt) {
            return {};
        }
        auto transaction = utils::create_transaction(*db_);
        auto tx = get_impl(*db_).find_transaction(*transaction);
        status st{};
        error_code code{};
        std::string message{};
        std::atomic_bool done{false};
        test_channel ch{};
        executor::io::dump_config opts{};
        opts.file_format_ = format;
        EXPECT_TRUE(executor::execute_dump(
            get_impl(*db_),
            tx,
            maybe_shared_ptr{stmt.get()},
            maybe_shared_ptr{&ch},
            directory,
            [&](status s, std::shared_ptr<jogasaki::error::error_info> info) {
                st = s;
                code = info ? info->code() : error_code::none;
                message = info ? std::string{info->message()} : std::string{};
                done.store(true);
            },
            opts
        ));
        while (! done.load()) {}
        EXPECT_EQ(status::err_io_error, st);
        EXPECT_EQ(error_code::sql_execution_exception, code);
        EXPECT_EQ(status::err_inactive_transaction, executor::commit(get_impl(*db_), tx));
        return message;
    }

    // 2300-01-01 is outside the int64 nanosecond range, which is the default time unit of the dump
    void prepare_timestamp_outside_nanosecond_range() {
        execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 TIMESTAMP)");
        std::unordered_map<std::string, api::field_type_kind> variables{
            {"p0", api::field_type_kind::time_point},
        };
        auto ps = api::create_parameter_set();
        ps->set_time_point("p0", time_point{date{2300, 1, 1}, time_of_day{0, 0, 0}});
        execute_statement("INSERT INTO T VALUES (1, :p0)", variables, *ps);
    }

    void test_timestamp_outside_range(dump_file_format_kind format) {
        prepare_timestamp_outside_nanosecond_range();
        auto msg = dump_error("SELECT PK, C0 AS ts FROM T", format, path());
        EXPECT_NE(std::string::npos, msg.find("timestamp value cannot be represented in the time unit")) << msg;
        EXPECT_NE(std::string::npos, msg.find("column=1")) << msg;
        EXPECT_NE(std::string::npos, msg.find("time_unit=nanosecond")) << msg;
        EXPECT_EQ(std::string::npos, msg.find("buffer overflow")) << msg;
    }

    // SUM of DECIMAL(38,0) gives DECIMAL(*,*), which is written as DECIMAL(38,5).
    // a value with 34 integral digits needs 39 digits in that type
    void test_decimal_exceeding_precision(dump_file_format_kind format) {
        execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 DECIMAL(38,0))");
        execute_statement("INSERT INTO T VALUES (1, 1000000000000000000000000000000000)");
        auto msg = dump_error("SELECT SUM(C0) AS total FROM T", format, path());
        EXPECT_NE(std::string::npos, msg.find("decimal value cannot be represented in the dumped type")) << msg;
        EXPECT_NE(std::string::npos, msg.find("column=0")) << msg;
        EXPECT_NE(std::string::npos, msg.find("precision=38")) << msg;
        EXPECT_NE(std::string::npos, msg.find("scale=5")) << msg;
    }

    // the largest 34 integral digits value; this used to fail with "decimal tag must be normal" in Parquet
    void test_decimal_far_exceeding_precision(dump_file_format_kind format) {
        execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 DECIMAL(38,0))");
        execute_statement("INSERT INTO T VALUES (1, 9999999999999999999999999999999999)");
        auto msg = dump_error("SELECT SUM(C0) AS total FROM T", format, path());
        EXPECT_NE(std::string::npos, msg.find("decimal value cannot be represented in the dumped type")) << msg;
        EXPECT_NE(std::string::npos, msg.find("precision=38")) << msg;
        EXPECT_EQ(std::string::npos, msg.find("decimal tag must be normal")) << msg;
    }

    void test_missing_directory(dump_file_format_kind format) {
        execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY)");
        execute_statement("INSERT INTO T VALUES (1)");
        auto msg = dump_error("SELECT PK FROM T", format, path() + "/no_such_directory");
        EXPECT_NE(std::string::npos, msg.find("failed to create dump file")) << msg;
        EXPECT_NE(std::string::npos, msg.find("no_such_directory")) << msg;
        EXPECT_EQ(std::string::npos, msg.find("buffer overflow")) << msg;
    }
};

TEST_F(dump_error_message_test, timestamp_outside_range_arrow) {
    test_timestamp_outside_range(dump_file_format_kind::arrow);
}

TEST_F(dump_error_message_test, timestamp_outside_range_parquet) {
    test_timestamp_outside_range(dump_file_format_kind::parquet);
}

TEST_F(dump_error_message_test, decimal_exceeding_precision_arrow) {
    test_decimal_exceeding_precision(dump_file_format_kind::arrow);
}

TEST_F(dump_error_message_test, decimal_exceeding_precision_parquet) {
    test_decimal_exceeding_precision(dump_file_format_kind::parquet);
}

TEST_F(dump_error_message_test, decimal_far_exceeding_precision_arrow) {
    test_decimal_far_exceeding_precision(dump_file_format_kind::arrow);
}

TEST_F(dump_error_message_test, decimal_far_exceeding_precision_parquet) {
    test_decimal_far_exceeding_precision(dump_file_format_kind::parquet);
}

TEST_F(dump_error_message_test, missing_directory_arrow) {
    test_missing_directory(dump_file_format_kind::arrow);
}

TEST_F(dump_error_message_test, missing_directory_parquet) {
    test_missing_directory(dump_file_format_kind::parquet);
}

}  // namespace jogasaki::api
