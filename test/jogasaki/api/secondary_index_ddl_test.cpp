/*
 * Copyright 2018-2024 Project Tsurugi.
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

#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <boost/move/utility_core.hpp>
#include <gtest/gtest.h>

#include <takatori/decimal/triple.h>
#include <takatori/util/downcast.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <yugawara/storage/basic_configurable_provider.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/model/port.h>
#include <jogasaki/scheduler/hybrid_execution_mode.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/test_utils/secondary_index.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace std::literals::string_literals;
using namespace jogasaki;
using namespace jogasaki::model;
using namespace jogasaki::executor;
using namespace jogasaki::scheduler;
using namespace jogasaki::mock;

using takatori::decimal::triple;
using takatori::util::unsafe_downcast;

using kind = meta::field_type_kind;
using api::impl::get_impl;

class secondary_index_ddl_test :
    public ::testing::Test,
    public api_test_base {

public:
    // change this flag to debug with explain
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

    [[nodiscard]] std::string index_binding_fragment(
        std::string_view table_name,
        std::string_view index_name
    ) const {
        auto index = get_impl(*db_).tables()->find_index(index_name);
        if (!index || !index->definition_id()) {
            return {};
        }
        return R"("source":{"kind":"relation","binding":{"kind":"index","definition_id":)" +
               std::to_string(*index->definition_id()) + R"(,"table":")" + std::string{table_name} +
               R"(","simple_name":")" + std::string{index_name} + R"(")";
    }
};

using namespace std::string_view_literals;

bool contains(std::string_view whole, std::string_view part) {
    return whole.find(part) != std::string_view::npos;
}

TEST_F(secondary_index_ddl_test, basic) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1,10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify 1. find op exists 2. with target index I
        auto binding = index_binding_fragment("T", "I");
        ASSERT_FALSE(binding.empty());
        EXPECT_TRUE(contains(plan, R"({"kind":"find","this":"@2",)" + binding));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

TEST_F(secondary_index_ddl_test, pkless_table) {
    execute_statement("CREATE TABLE T (C0 INT, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1, 10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify 1. find op exists 2. with target index I
        auto binding = index_binding_fragment("T", "I");
        ASSERT_FALSE(binding.empty());
        EXPECT_TRUE(contains(plan, R"({"kind":"find","this":"@2",)" + binding));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int8>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int8>(0)), entries[0].second);  // 0 is the generated rowid, can be changed
    }
}

TEST_F(secondary_index_ddl_test, descending) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1 DESC)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1,10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify column C1 is defined as key in descending order
        EXPECT_TRUE(contains(plan,
            R"({"column":"C1","direction":"descendant"})"
        ));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

TEST_F(secondary_index_ddl_test, drop) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("DROP INDEX I");
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify the removed index is not used
        EXPECT_FALSE(contains(plan,
            R"("table":"T","simple_name":"I")"
        ));
    }
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1,10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify 1. find op exists 2. with target index I
        auto binding = index_binding_fragment("T", "I");
        ASSERT_FALSE(binding.empty());
        EXPECT_TRUE(contains(plan, R"({"kind":"find","this":"@2",)" + binding));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

TEST_F(secondary_index_ddl_test, cascading_drop_secondary) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("DROP TABLE T");

    // recreate to verify no problem
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify the removed index is not used
        EXPECT_FALSE(contains(plan,
            R"("table":"T","simple_name":"I")"
        ));
    }
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1,10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify 1. find op exists 2. with target index I
        auto binding = index_binding_fragment("T", "I");
        ASSERT_FALSE(binding.empty());
        EXPECT_TRUE(contains(plan, R"({"kind":"find","this":"@2",)" + binding));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

TEST_F(secondary_index_ddl_test, non_nullable_index_key) {
    // currently non-nullable field is treated as nullable as far as record_ref/record_meta is concerned
    // Simply check non-nullable index key matches and search successful
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT NOT NULL)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1,10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1,10)), result[0]);
    }
    {
        std::string plan{};
        explain_statement("SELECT * FROM T WHERE C1=10", plan);
        // verify 1. find op exists 2. with target index I
        auto binding = index_binding_fragment("T", "I");
        ASSERT_FALSE(binding.empty());
        EXPECT_TRUE(contains(plan, R"({"kind":"find","this":"@2",)" + binding));
    }
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),  // TODO fix to create_record when non-nullable is supported
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(10)), entries[0].first);  //TODO fix to create_record
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

TEST_F(secondary_index_ddl_test, drop_index_on_primary_index) {
    // Regression: DROP INDEX with a table name must not silently delete the primary index.
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");

    test_stmt_err("DROP INDEX T", error_code::target_not_found_exception);

    execute_statement("INSERT INTO T (C0, C1) VALUES(1, 10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C1=10", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1, 10)), result[0]);
    }
    execute_statement("DROP TABLE T");
}

TEST_F(secondary_index_ddl_test, create_index_with_table_name) {
    // verify creating index with existing table name fails because primary index already exists
    execute_statement("CREATE TABLE T0 (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE TABLE T1 (C0 INT NOT NULL PRIMARY KEY, C1 INT)");

    test_stmt_err("CREATE INDEX T0 ON T1 (C1)", error_code::symbol_analyze_exception);

    execute_statement("DROP TABLE T0");
    execute_statement("DROP TABLE T1");
}

TEST_F(secondary_index_ddl_test, create_index_with_duplicate_key_column) {
    // the same column must not appear twice in the index key elements
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");

    test_stmt_err("CREATE INDEX I ON T (C1, C1)", error_code::symbol_analyze_exception);
    test_stmt_err("CREATE INDEX I ON T (C1, C2, C1)", error_code::symbol_analyze_exception);

    execute_statement("DROP TABLE T");
}

TEST_F(secondary_index_ddl_test, create_index_with_duplicate_key_column_in_different_direction) {
    // the duplication is detected regardless of the sort direction, so the engine never sees an
    // index whose key elements refer to the same column with conflicting directions
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");

    test_stmt_err("CREATE INDEX I ON T (C1, C1 DESC)", error_code::symbol_analyze_exception);
    test_stmt_err("CREATE INDEX I ON T (C1 DESC, C1)", error_code::symbol_analyze_exception);

    execute_statement("DROP TABLE T");
}

TEST_F(secondary_index_ddl_test, create_index_with_duplicate_primary_key_column) {
    // same as above, but the duplicated column is a primary key column, whose key element is
    // resolved against the primary index by secondary_target
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");

    test_stmt_err("CREATE INDEX I ON T (C0, C0)", error_code::symbol_analyze_exception);
    test_stmt_err("CREATE INDEX I ON T (C0, C0 DESC)", error_code::symbol_analyze_exception);

    execute_statement("DROP TABLE T");
}

TEST_F(secondary_index_ddl_test, create_table_with_duplicate_primary_key_column) {
    // the primary index key elements are checked in the same way as the secondary ones
    test_stmt_err(
        "CREATE TABLE T (C0 INT NOT NULL, C1 INT, PRIMARY KEY(C0, C0))",
        error_code::symbol_analyze_exception);
}

}
