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
#include <vector>
#include <boost/dynamic_bitset.hpp>
#include <gtest/gtest.h>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/executor/file/arrow_reader.h>
#include <jogasaki/executor/file/parquet_reader.h>
#include <jogasaki/executor/io/dump_config.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/mock/test_channel.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/msgbuf_utils.h>

#include "api_test_base.h"

namespace jogasaki::api {

using jogasaki::api::impl::get_impl;
using executor::io::dump_file_format_kind;
using ftk = meta::field_type_kind;

/**
 * @brief checks the dump of query results whose column types need care (BOOLEAN, unknown)
 */
class dump_type_test :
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

    // dumps the query and returns the path of the first dump file (empty on failure)
    std::string dump(std::string_view sql, dump_file_format_kind format, bool expect_success = true) {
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
            path(),
            [&](status s, std::shared_ptr<jogasaki::error::error_info> info) {
                st = s;
                code = info ? info->code() : error_code::none;
                message = info ? std::string{info->message()} : std::string{};
                done.store(true);
            },
            opts
        ));
        while (! done.load()) {}
        if (! expect_success) {
            // unsupported types are rejected before execution
            EXPECT_EQ(status::err_unsupported, st);
            EXPECT_EQ(error_code::unsupported_runtime_feature_exception, code);
            last_message_ = message;
            EXPECT_TRUE(ch.writers_.empty());
            EXPECT_EQ(transaction_state_kind::aborted, tx->state());
            EXPECT_EQ(status::err_inactive_transaction, executor::commit(get_impl(*db_), tx));
            return {};
        }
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

    template <class Reader>
    void verify_boolean(std::string const& file) {
        auto reader = Reader::open(file);
        ASSERT_TRUE(reader);
        auto meta = reader->meta();
        ASSERT_EQ(3, meta->field_count());
        for(std::size_t i = 0; i < 3; ++i) {
            ASSERT_EQ(ftk::boolean, meta->at(i).kind()) << i;
        }
        accessor::record_ref ref{};
        ASSERT_TRUE(reader->next(ref));
        ASSERT_FALSE(ref.is_null(meta->nullity_offset(0)));
        EXPECT_EQ(1, ref.get_value<std::int8_t>(meta->value_offset(0)));
        ASSERT_FALSE(ref.is_null(meta->nullity_offset(1)));
        EXPECT_EQ(0, ref.get_value<std::int8_t>(meta->value_offset(1)));
        EXPECT_TRUE(ref.is_null(meta->nullity_offset(2)));
        EXPECT_FALSE(reader->next(ref));
    }

    std::string last_message_{};  //NOLINT

    void prepare_table() {
        execute_statement("CREATE TABLE T(PK INT NOT NULL PRIMARY KEY, C0 INT)");
        execute_statement("INSERT INTO T VALUES (1, NULL)");
    }
};

// BOOLEAN appears in query results from literals and comparisons even if BOOLEAN columns are not supported
TEST_F(dump_type_test, boolean_arrow) {
    prepare_table();
    auto file = dump("SELECT TRUE, PK > 2, PK < C0 FROM T", dump_file_format_kind::arrow);
    ASSERT_FALSE(file.empty());
    verify_boolean<executor::file::arrow_reader>(file);
}

TEST_F(dump_type_test, boolean_parquet) {
    prepare_table();
    auto file = dump("SELECT TRUE, PK > 2, PK < C0 FROM T", dump_file_format_kind::parquet);
    ASSERT_FALSE(file.empty());
    verify_boolean<executor::file::parquet_reader>(file);
}

// NULL literal gives a column of unknown type, which is not supported by dump
TEST_F(dump_type_test, null_literal_arrow) {
    prepare_table();
    dump("SELECT PK, NULL FROM T", dump_file_format_kind::arrow, false);
    EXPECT_NE(std::string::npos, last_message_.find("Arrow dump")) << last_message_;
    EXPECT_NE(std::string::npos, last_message_.find("column=1")) << last_message_;
}

TEST_F(dump_type_test, null_literal_parquet) {
    prepare_table();
    dump("SELECT PK, NULL FROM T", dump_file_format_kind::parquet, false);
    EXPECT_NE(std::string::npos, last_message_.find("Parquet dump")) << last_message_;
    EXPECT_NE(std::string::npos, last_message_.find("column=1")) << last_message_;
}

// the types are checked before execution, so the query with no result rows is rejected as well
TEST_F(dump_type_test, null_literal_empty_result_arrow) {
    prepare_table();
    dump("SELECT PK, NULL FROM T WHERE PK < 0", dump_file_format_kind::arrow, false);
    EXPECT_NE(std::string::npos, last_message_.find("column=1")) << last_message_;
}

// typed NULL can be dumped
TEST_F(dump_type_test, typed_null_arrow) {
    prepare_table();
    auto file = dump("SELECT PK, CAST(NULL AS INT) FROM T", dump_file_format_kind::arrow);
    ASSERT_FALSE(file.empty());
    auto reader = executor::file::arrow_reader::open(file);
    ASSERT_TRUE(reader);
    auto meta = reader->meta();
    ASSERT_EQ(2, meta->field_count());
    ASSERT_EQ(ftk::int4, meta->at(1).kind());
    accessor::record_ref ref{};
    ASSERT_TRUE(reader->next(ref));
    EXPECT_TRUE(ref.is_null(meta->nullity_offset(1)));
}

}  // namespace jogasaki::api
