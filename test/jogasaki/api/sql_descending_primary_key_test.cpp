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

#include <algorithm>
#include <cstdint>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/configuration.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/utils/create_tx.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;
using namespace jogasaki::mock;
using namespace std::string_view_literals;

/**
 * @brief tests for the tables whose primary key is descending
 * @details the same data is stored in the table with ascending primary key (suffix `_a`) and the one with
 * descending primary key (suffix `_d`), and the query results are compared. The parameters are
 * (enable_topn_features, use_rtx).
 */
class sql_descending_primary_key_test :
    public ::testing::TestWithParam<std::tuple<bool, bool>>,
    public api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        cfg_ = std::make_shared<configuration>();
        bool topn = std::get<0>(GetParam());
        cfg_->enable_scan_limit(topn);
        cfg_->enable_ordered_scan(topn);
        cfg_->enable_backward_scan(topn);
        // enable rtx parallel scan to verify the key range split
        cfg_->scan_default_parallel(4);
        db_setup(cfg_);
        create_tables("_a", "");
        create_tables("_d", " DESC");
    }

    void TearDown() override {
        db_teardown();
    }

    bool use_rtx() {
        return std::get<1>(GetParam());
    }

    // s: single column primary key, with the secondary index on v
    // c: composite primary key (a, b) where b is the direction under test
    // x: the table to join with s and c
    void create_tables(std::string_view suffix, std::string_view direction) {
        std::string s{suffix};
        std::string d{direction};
        execute_statement("CREATE TABLE s" + s + " (k INT, v INT, w INT, PRIMARY KEY (k" + d + "))");
        execute_statement("CREATE INDEX s" + s + "_v ON s" + s + " (v)");
        execute_statement("CREATE TABLE c" + s + " (a INT, b INT, x INT, PRIMARY KEY (a, b" + d + "))");
        execute_statement("CREATE TABLE x" + s + " (k INT PRIMARY KEY, f INT)");
        std::string s_values{};
        for(std::int32_t i = 0; i < 40; ++i) {
            auto k = (i * 17) % 40;
            s_values += (i == 0 ? "" : ", ");
            s_values += "(" + std::to_string(k) + ", " + std::to_string(k % 5) + ", " + std::to_string(k * 3) + ")";
        }
        execute_statement("INSERT INTO s" + s + " VALUES " + s_values);
        std::string c_values{};
        for(std::int32_t a = 0; a < 4; ++a) {
            for(std::int32_t b = 0; b < 10; ++b) {
                c_values += (c_values.empty() ? "" : ", ");
                c_values += "(" + std::to_string(a) + ", " + std::to_string(b) + ", " + std::to_string(a * 100 + b) + ")";
            }
        }
        execute_statement("INSERT INTO c" + s + " VALUES " + c_values);
        std::string x_values{};
        for(std::int32_t k = 0; k < 20; ++k) {
            x_values += (k == 0 ? "" : ", ");
            x_values += "(" + std::to_string(k * 2) + ", " + std::to_string(k % 4) + ")";
        }
        execute_statement("INSERT INTO x" + s + " VALUES " + x_values);
    }

    // replaces `{}` in the query with the suffix
    static std::string with_suffix(std::string_view query, std::string_view suffix) {
        std::string ret{};
        for(std::size_t i = 0; i < query.size(); ++i) {
            if(query.substr(i, 2) == "{}") {
                ret += suffix;
                ++i;
                continue;
            }
            ret += query[i];
        }
        return ret;
    }

    std::vector<basic_record> query(std::string const& sql) {
        std::vector<basic_record> result{};
        if(use_rtx()) {
            auto tx = utils::create_transaction(*db_, true, false);
            execute_query(sql, *tx, result);
            EXPECT_EQ(status::ok, tx->commit());
        } else {
            execute_query(sql, result);
        }
        return result;
    }

    static std::string to_string(std::vector<basic_record> const& records) {
        std::stringstream ss{};
        for(auto&& rec : records) {
            ss << rec << "\n";
        }
        return ss.str();
    }

    // verifies the query has the same result on the tables with ascending and descending primary key
    // (the order is compared only if `ordered` is true)
    void verify(std::string_view query_template, bool ordered = false) {
        auto asc = with_suffix(query_template, "_a");
        auto desc = with_suffix(query_template, "_d");
        SCOPED_TRACE(desc);
        auto expected = query(asc);
        auto actual = query(desc);
        if(! ordered) {
            std::sort(expected.begin(), expected.end());
            std::sort(actual.begin(), actual.end());
        }
        EXPECT_FALSE(expected.empty());
        EXPECT_EQ(expected, actual) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(actual);
    }

    // executes the statement on both tables, and verifies the table contents are the same
    void verify_write(std::string_view statement_template, std::string_view contents_template) {
        if(use_rtx()) {
            GTEST_SKIP() << "write statement is not available in rtx";
        }
        execute_statement(with_suffix(statement_template, "_a"));
        execute_statement(with_suffix(statement_template, "_d"));
        verify(contents_template);
    }

    std::shared_ptr<configuration> cfg_{};  //NOLINT
};

INSTANTIATE_TEST_SUITE_P(
    descending_primary_key,
    sql_descending_primary_key_test,
    ::testing::Combine(::testing::Bool(), ::testing::Bool()),
    [](auto const& info) {
        return std::string{std::get<0>(info.param) ? "topn" : "no_topn"} + (std::get<1>(info.param) ? "_rtx" : "_occ");
    }
);

TEST_P(sql_descending_primary_key_test, find) {
    verify("SELECT * FROM s{} WHERE k = 17");
    verify("SELECT * FROM c{} WHERE a = 2 AND b = 3");
}

TEST_P(sql_descending_primary_key_test, range) {
    verify("SELECT * FROM s{} WHERE k > 3 AND k < 8");
    verify("SELECT * FROM s{} WHERE k >= 3 AND k <= 8");
    verify("SELECT * FROM s{} WHERE k < 4");
    verify("SELECT * FROM s{} WHERE k > 35");
    verify("SELECT * FROM s{} WHERE k BETWEEN 10 AND 20");
    verify("SELECT * FROM c{} WHERE a = 1");
    verify("SELECT * FROM c{} WHERE a = 1 AND b > 6");
    verify("SELECT * FROM c{} WHERE a = 1 AND b <= 2");
    verify("SELECT * FROM c{} WHERE a = 1 AND b > 2 AND b < 7");
    verify("SELECT * FROM c{} WHERE a >= 2");
    verify("SELECT * FROM c{} WHERE a > 0 AND a < 3 AND b = 5");
}

TEST_P(sql_descending_primary_key_test, aggregate) {
    verify("SELECT COUNT(*), SUM(w) FROM s{}");
    verify("SELECT COUNT(*), SUM(w) FROM s{} WHERE k >= 10");
    verify("SELECT a, COUNT(*), MIN(b), MAX(b) FROM c{} GROUP BY a");
}

TEST_P(sql_descending_primary_key_test, ordered) {
    verify("SELECT * FROM s{} ORDER BY k", true);
    verify("SELECT * FROM s{} ORDER BY k DESC", true);
    verify("SELECT * FROM s{} ORDER BY k LIMIT 5", true);
    verify("SELECT * FROM s{} ORDER BY k DESC LIMIT 5", true);
    verify("SELECT * FROM s{} WHERE k < 20 ORDER BY k DESC LIMIT 5", true);
    verify("SELECT * FROM s{} WHERE w > 30 ORDER BY k LIMIT 5", true);
    verify("SELECT * FROM c{} WHERE a = 2 ORDER BY b LIMIT 3", true);
    verify("SELECT * FROM c{} WHERE a = 2 ORDER BY b DESC LIMIT 3", true);
    verify("SELECT * FROM c{} ORDER BY a, b LIMIT 15", true);
    verify("SELECT * FROM c{} ORDER BY a DESC, b DESC LIMIT 15", true);
}

TEST_P(sql_descending_primary_key_test, secondary_index) {
    verify("SELECT * FROM s{} WHERE v = 3");
    verify("SELECT * FROM s{} WHERE v = 3 ORDER BY k", true);
    verify("SELECT * FROM s{} WHERE v = 3 ORDER BY k DESC LIMIT 3", true);
    verify("SELECT * FROM s{} ORDER BY v, k LIMIT 12", true);
}

TEST_P(sql_descending_primary_key_test, join) {
    // join_find on the primary key
    verify("SELECT x{}.k, s{}.w FROM x{} JOIN s{} ON x{}.k = s{}.k");
    verify("SELECT x{}.k, s{}.w FROM x{} LEFT OUTER JOIN s{} ON x{}.f = s{}.k");
    // join_scan on the prefix of the composite primary key
    verify("SELECT x{}.k, c{}.b, c{}.x FROM x{} JOIN c{} ON x{}.f = c{}.a");
    verify("SELECT x{}.k, c{}.b FROM x{} JOIN c{} ON x{}.f = c{}.a AND c{}.b > 5");
    verify("SELECT x{}.k, c{}.b, c{}.x FROM x{} JOIN c{} ON x{}.f = c{}.a ORDER BY x{}.k, c{}.b LIMIT 10", true);
    verify("SELECT * FROM x{} WHERE EXISTS (SELECT * FROM s{} WHERE s{}.k = x{}.f)");
}

TEST_P(sql_descending_primary_key_test, update_and_delete) {
    verify_write("UPDATE s{} SET w = w + 1000 WHERE k = 17", "SELECT * FROM s{}");
    verify_write("UPDATE s{} SET w = w + 1 WHERE k > 30", "SELECT * FROM s{}");
    verify_write("DELETE FROM s{} WHERE k < 5", "SELECT * FROM s{}");
    verify_write("UPDATE c{} SET x = x + 1000 WHERE a = 1 AND b > 7", "SELECT * FROM c{}");
    verify_write("DELETE FROM c{} WHERE a = 3 AND b <= 2", "SELECT * FROM c{}");
    verify_write("UPDATE s{} SET v = 9 WHERE k = 11", "SELECT * FROM s{} WHERE v = 9");
}

TEST_P(sql_descending_primary_key_test, insert) {
    verify_write("INSERT INTO s{} VALUES (100, 1, 2), (-1, 3, 4)", "SELECT * FROM s{}");
    verify_write("INSERT OR REPLACE INTO s{} VALUES (7, 4, 4444)", "SELECT * FROM s{}");
    verify_write("INSERT OR IGNORE INTO s{} VALUES (8, 4, 5555)", "SELECT * FROM s{}");
    verify_write("INSERT INTO c{} SELECT a + 10, b, x FROM c{} WHERE a = 0", "SELECT * FROM c{}");
    if(! use_rtx()) {
        // duplicate primary key is detected
        test_stmt_err("INSERT INTO s_d VALUES (7, 0, 0)", error_code::unique_constraint_violation_exception);
        test_stmt_err("INSERT INTO c_d VALUES (1, 1, 0)", error_code::unique_constraint_violation_exception);
    }
}

TEST_P(sql_descending_primary_key_test, update_primary_key) {
    // updating the key column moves the record to another position in the storage, possibly to the range not scanned
    // yet in the direction of the storage order
    verify_write("UPDATE s{} SET k = k + 100", "SELECT * FROM s{}");
    verify_write("UPDATE s{} SET k = k - 200 WHERE k >= 120", "SELECT * FROM s{}");
    verify_write("UPDATE s{} SET k = k + 1000 WHERE k = 117", "SELECT * FROM s{}");
    verify_write("UPDATE c{} SET b = b + 10 WHERE a = 1", "SELECT * FROM c{}");
    verify_write("UPDATE c{} SET b = b - 10 WHERE a = 1 AND b >= 15", "SELECT * FROM c{}");
    // the moved keys do not overlap the existing ones: a statement whose intermediate state violates uniqueness
    // (e.g. SET a = a + 1) fails regardless of the direction
    verify_write("UPDATE c{} SET a = a + 10 WHERE a >= 2", "SELECT * FROM c{}");
    verify("SELECT * FROM s{} ORDER BY k DESC LIMIT 5", true);
    verify("SELECT * FROM c{} WHERE a = 1 ORDER BY b LIMIT 5", true);
    if(! use_rtx()) {
        // moving onto an existing key is detected
        test_stmt_err("UPDATE s_d SET k = k + 1 WHERE k = 100", error_code::unique_constraint_violation_exception);
        test_stmt_err("UPDATE c_d SET b = 1 WHERE a = 0 AND b = 0", error_code::unique_constraint_violation_exception);
    }
}

}  // namespace jogasaki::testing
