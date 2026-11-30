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
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/accessor/text.h>
#include <jogasaki/configuration.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/error_code.h>
#include <jogasaki/kvs/id.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/runner.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace std::string_view_literals;

/**
 * @brief verify any error in DML statement aborts the transaction (tsurugi-issues#1667)
 * @details the test parameter is true for LTX and false for OCC.
 */
class dml_error_abort_test :
    public ::testing::TestWithParam<bool>,
    public api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        if (kvs::implementation_id() == "memory") {
            GTEST_SKIP() << "jogasaki-memory cannot rollback on abort";
        }
        auto cfg = std::make_shared<configuration>();
        db_setup(cfg);
        execute_statement("CREATE TABLE t (k INT PRIMARY KEY, v VARCHAR(10))");
        // the second row fails on CAST(v AS INT), after the first row is processed
        execute_statement("INSERT INTO t VALUES (1, '1'), (2, 'x'), (3, '3')");
    }

    void TearDown() override {
        if (db_) {
            db_teardown();
        }
    }

    std::shared_ptr<api::transaction_handle> begin() {
        bool is_long = GetParam();
        return utils::create_transaction(*db_, false, is_long, is_long ? std::vector<std::string>{"t"} : std::vector<std::string>{});
    }

    // execute the statement on the given transaction and verify it fails with the expected error code
    void execute_error(api::transaction_handle tx, std::string_view sql, error_code expected) {
        status st{};
        std::shared_ptr<error::error_info> err{};
        builder().text(sql).tx(tx).st(st).error(err).expect_error(true).run();
        ASSERT_NE(status::ok, st);
        ASSERT_TRUE(err);
        EXPECT_EQ(expected, err->code());
    }

    std::vector<std::pair<std::int32_t, std::string>> table_contents() {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT k, v FROM t ORDER BY k", result);
        std::vector<std::pair<std::int32_t, std::string>> ret{};
        for(auto&& rec : result) {
            auto v = rec.get_value<accessor::text>(1);
            ret.emplace_back(rec.get_value<std::int32_t>(0), static_cast<std::string_view>(v));
        }
        return ret;
    }

    std::vector<std::pair<std::int32_t, std::string>> const initial_{{1, "1"}, {2, "x"}, {3, "3"}};
};

INSTANTIATE_TEST_SUITE_P(
    dml_error_abort,
    dml_error_abort_test,
    ::testing::Bool(),
    [](auto const& info) {
        return std::string{info.param ? "ltx" : "occ"};
    }
);

TEST_P(dml_error_abort_test, update_with_evaluation_error) {
    // the error occurs on evaluating SET expression in project operator
    auto tx = begin();
    execute_error(*tx, "UPDATE t SET v = CAST(CAST(v AS INT) + 100 AS VARCHAR(10))", error_code::value_evaluation_exception);
    EXPECT_EQ(status::err_inactive_transaction, tx->commit());
    EXPECT_EQ(initial_, table_contents());
}

TEST_P(dml_error_abort_test, update_with_evaluation_error_in_filter) {
    auto tx = begin();
    execute_error(*tx, "UPDATE t SET v = 'updated' WHERE CAST(v AS INT) <> 0", error_code::value_evaluation_exception);
    EXPECT_EQ(status::err_inactive_transaction, tx->commit());
    EXPECT_EQ(initial_, table_contents());
}

TEST_P(dml_error_abort_test, insert_select_with_evaluation_error) {
    auto tx = begin();
    execute_error(*tx, "INSERT INTO t SELECT k + 10, CAST(CAST(v AS INT) AS VARCHAR(10)) FROM t", error_code::value_evaluation_exception);
    EXPECT_EQ(status::err_inactive_transaction, tx->commit());
    EXPECT_EQ(initial_, table_contents());
}

TEST_P(dml_error_abort_test, query_with_evaluation_error) {
    // query has no write, but the transaction is aborted as well
    auto tx = begin();
    execute_statement("INSERT INTO t VALUES (4, '4')", *tx);
    execute_error(*tx, "SELECT CAST(v AS INT) FROM t", error_code::value_evaluation_exception);
    EXPECT_EQ(status::err_inactive_transaction, tx->commit());
    EXPECT_EQ(initial_, table_contents());
}

TEST_P(dml_error_abort_test, insert_with_unique_constraint_violation) {
    // the write operation aborted the transaction even before the fix - verify the behavior is kept
    auto tx = begin();
    execute_statement("INSERT INTO t VALUES (4, '4')", *tx);
    execute_error(*tx, "INSERT INTO t VALUES (1, 'dup')", error_code::unique_constraint_violation_exception);
    EXPECT_EQ(status::err_inactive_transaction, tx->commit());
    EXPECT_EQ(initial_, table_contents());
}

}  // namespace jogasaki::testing
