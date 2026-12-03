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
#include <initializer_list>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/configuration.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;
using namespace jogasaki::mock;
using kind = meta::field_type_kind;

/**
 * @brief DDL on the table with DESC primary key
 * @details the direction of the primary key is a part of the table metadata, which must be kept by the DDL that
 * re-creates the storages (the recovery is tested in recovery_descending_primary_key_test).
 */
class sql_descending_primary_key_ddl_test :
    public ::testing::Test,
    public api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        db_setup(cfg);
    }

    void TearDown() override {
        db_teardown();
    }

    static bool contains(std::string_view whole, std::string_view part) {
        return whole.find(part) != std::string_view::npos;
    }

    std::string plan(std::string_view query) {
        std::string ret{};
        explain_statement(query, ret);
        return ret;
    }

    static std::vector<basic_record> markers(std::initializer_list<std::int32_t> values) {
        std::vector<basic_record> ret{};
        for(auto v : values) {
            ret.emplace_back(create_nullable_record<kind::int4>(v));
        }
        return ret;
    }

    static std::string to_string(std::vector<basic_record> const& records) {
        std::stringstream ss{};
        for(auto&& rec : records) {
            ss << rec << "\n";
        }
        return ss.str();
    }

    void verify(std::string_view query, std::vector<basic_record> expected, bool ordered = false) {
        SCOPED_TRACE(query);
        std::vector<basic_record> result{};
        execute_query(query, result);
        if(! ordered) {
            std::sort(result.begin(), result.end());
            std::sort(expected.begin(), expected.end());
        }
        EXPECT_EQ(expected, result) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(result);
    }

    // verifies the table T is still the one with the primary key (C0 DESC, C1) and its content is C0 in {1, 2, 3}
    void verify_table_t() {
        EXPECT_TRUE(contains(
            plan("SELECT * FROM T WHERE C0 > 1"),
            R"("keys":[{"column":"C0","direction":"descendant"},{"column":"C1","direction":"ascendant"}])"
        ));
        verify("SELECT C2 FROM T WHERE C0 > 1", markers({20, 21, 30}));
        verify("SELECT C2 FROM T WHERE C0 = 2", markers({20, 21}));
        verify("SELECT C2 FROM T WHERE C0 = 2 AND C1 = 1", markers({21}));
        verify("SELECT C2 FROM T WHERE C0 <= 2 AND C1 >= 1", markers({11, 21}));
        verify("SELECT C2 FROM T ORDER BY C0, C1", markers({10, 11, 20, 21, 30}), true);
        verify("SELECT C2 FROM T ORDER BY C0 DESC, C1 DESC LIMIT 3", markers({30, 21, 20}), true);
    }

    void create_and_fill_table_t() {
        execute_statement("CREATE TABLE T (C0 INT, C1 INT, C2 INT, PRIMARY KEY (C0 DESC, C1))");
        execute_statement("INSERT INTO T VALUES (1, 0, 10), (1, 1, 11), (2, 0, 20), (2, 1, 21), (3, 0, 30)");
    }
};

TEST_F(sql_descending_primary_key_ddl_test, truncate) {
    // TRUNCATE re-creates the storage, which must keep the primary key direction
    create_and_fill_table_t();
    execute_statement("TRUNCATE TABLE T");
    verify("SELECT C2 FROM T", markers({}));
    execute_statement("INSERT INTO T VALUES (1, 0, 10), (1, 1, 11), (2, 0, 20), (2, 1, 21), (3, 0, 30)");
    verify_table_t();
}

TEST_F(sql_descending_primary_key_ddl_test, drop_and_create_with_other_direction) {
    // the table re-created with the same name and the other direction does not see the old encoding
    create_and_fill_table_t();
    execute_statement("DROP TABLE T");
    execute_statement("CREATE TABLE T (C0 INT, C1 INT, C2 INT, PRIMARY KEY (C0, C1 DESC))");
    execute_statement("INSERT INTO T VALUES (1, 0, 10), (1, 1, 11), (2, 0, 20)");
    verify("SELECT C2 FROM T ORDER BY C0, C1", markers({10, 11, 20}), true);
    verify("SELECT C2 FROM T WHERE C0 = 1 AND C1 > 0", markers({11}));
    execute_statement("DROP TABLE T");
    create_and_fill_table_t();
    verify_table_t();
}

TEST_F(sql_descending_primary_key_ddl_test, unsupported_key_types) {
    // the types or lengths that cannot be the primary key are rejected regardless of the direction
    test_stmt_err(
        "CREATE TABLE T (C0 VARBINARY(5) NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_runtime_feature_exception,
        "data type used for column \"C0\" is unsupported for primary/secondary index key"
    );
    test_stmt_err(
        "CREATE TABLE T (C0 BINARY(30717) NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_runtime_feature_exception,
        "binary type on column \"C0\" is unsupported (invalid length)"
    );
    test_stmt_err(
        "CREATE TABLE T (C0 CHAR(30717) NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_runtime_feature_exception,
        "character type on column \"C0\" is unsupported (invalid length)"
    );
    test_stmt_err(
        "CREATE TABLE T (C0 VARCHAR(30717) NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_runtime_feature_exception,
        "character type on column \"C0\" is unsupported (invalid length)"
    );
    test_stmt_err(
        "CREATE TABLE T (C0 BLOB NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_compiler_feature_exception
    );
    test_stmt_err(
        "CREATE TABLE T (C0 CLOB NOT NULL, C1 INT, PRIMARY KEY (C0 DESC))",
        error_code::unsupported_compiler_feature_exception
    );
    // the table is not created by the failed statements
    execute_statement("CREATE TABLE T (C0 INT, C1 INT, PRIMARY KEY (C0 DESC))");
}

}  // namespace jogasaki::testing
