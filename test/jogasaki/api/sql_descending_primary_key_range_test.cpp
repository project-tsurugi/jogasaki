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
#include <unordered_map>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/api/field_type_kind.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/configuration.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;
using namespace jogasaki::meta;
using namespace jogasaki::mock;
using namespace std::string_view_literals;

using kind = meta::field_type_kind;

/**
 * @brief range search on the primary key with DESC columns
 * @details the secondary index with DESC columns had the issue that the range endpoints were not encoded
 * with the column direction (tsurugi-issues#1484). This verifies the same query shapes against the primary key
 * defined with DESC columns. Each query is checked to be compiled to the range scan (or join_scan) on the
 * primary index without residual filter, so that the endpoints are actually evaluated by the scan.
 */
class sql_descending_primary_key_range_test :
    public ::testing::Test,
    public api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        cfg->enable_join_scan(true);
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

    // verifies the query is a range scan on the primary index (no secondary index exists in these tests)
    void expect_range_scan(std::string_view query) {
        auto p = plan(query);
        EXPECT_TRUE(contains(p, "\"scan\"")) << p;
        EXPECT_TRUE(! contains(p, "join_scan")) << p;
        EXPECT_TRUE(! contains(p, "\"filter\"")) << p;
        // at least one of the endpoints is bound
        EXPECT_TRUE(contains(p, "\"lower\":{\"keys\":[{") || contains(p, "\"upper\":{\"keys\":[{")) << p;
    }

    // verifies the primary key directions are passed to the plan as defined
    void expect_key_directions(std::string_view query, std::vector<std::string> const& dirs) {
        auto p = plan(query);
        std::string keys{};
        for(auto&& d : dirs) {
            keys += keys.empty() ? "" : ",";
            keys += "{\"column\":\"c" + std::to_string(&d - dirs.data()) + "\",\"direction\":\"" +
                (d == "DESC" ? "descendant" : "ascendant") + "\"}";
        }
        EXPECT_TRUE(contains(p, "\"keys\":[" + keys + "]")) << p;
    }

    void expect_join_scan(std::string_view query) {
        auto p = plan(query);
        EXPECT_TRUE(contains(p, "join_scan")) << p;
        EXPECT_TRUE(! contains(p, "\"filter\"")) << p;
    }

    static std::string to_string(std::vector<basic_record> const& records) {
        std::stringstream ss{};
        for(auto&& rec : records) {
            ss << rec << "\n";
        }
        return ss.str();
    }

    // runs the query and compares the result with expected (ignoring order)
    void verify(std::string_view query, std::vector<basic_record> expected) {
        SCOPED_TRACE(query);
        std::vector<basic_record> result{};
        execute_query(query, result);
        std::sort(result.begin(), result.end());
        std::sort(expected.begin(), expected.end());
        EXPECT_EQ(expected, result) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(result);
    }

    void verify_range_scan(std::string_view query, std::vector<basic_record> expected) {
        SCOPED_TRACE(query);
        expect_range_scan(query);
        verify(query, std::move(expected));
    }

    static basic_record r1(std::int32_t c0) {
        return create_nullable_record<kind::int4>(c0);
    }

    static basic_record r2(std::int32_t c0, std::int32_t c1) {
        return create_nullable_record<kind::int4, kind::int4>(c0, c1);
    }

    static basic_record r3(std::int32_t c0, std::int32_t c1, std::int32_t c2) {
        return create_nullable_record<kind::int4, kind::int4, kind::int4>(c0, c1, c2);
    }

    // the records of a single int4 column, used to identify the rows by their marker column
    static std::vector<basic_record> markers(std::initializer_list<std::int32_t> values) {
        std::vector<basic_record> ret{};
        for(auto v : values) {
            ret.emplace_back(r1(v));
        }
        return ret;
    }

    // runs the query and compares the result with expected including the order
    void verify_ordered(std::string_view query, std::vector<basic_record> const& expected) {
        SCOPED_TRACE(query);
        std::vector<basic_record> result{};
        execute_query(query, result);
        EXPECT_EQ(expected, result) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(result);
    }

    void run_range_both_bounded(std::string const& dir);
    void run_range_half_open(std::string const& dir);
    void run_composite_leading_column(std::string const& c0_dir, std::string const& c1_dir);
    void run_composite_trailing_column(std::string const& c0_dir, std::string const& c1_dir);
    void run_join_scan(std::string const& c0_dir, std::string const& c1_dir);
    void run_boundary_values(std::string const& type, std::string const& min, std::string const& max, std::string const& dir);
    void run_composite_boundary_values(std::string const& c0_dir, std::string const& c1_dir);
    void run_typed_key(std::string const& type, std::vector<std::string> const& literals, std::string const& dir);
    void run_varchar_prefix(std::string const& dir);
    void run_composite_varchar_prefix(std::string const& c0_dir, std::string const& c1_dir);
    void run_endpoint_with_conversion(std::string const& dir);
};

void sql_descending_primary_key_range_test::run_range_both_bounded(std::string const& dir) {
    // same data and queries as the reproduction of tsurugi-issues#1484, but with the primary key
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, PRIMARY KEY (c0 " + dir + "))");
    execute_statement("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
    expect_key_directions("SELECT * FROM t WHERE c0 > 2", {dir});

    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 > 2 AND c0 < 4", {r2(3, 3)});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 >= 2 AND c0 < 4", {r2(2, 2), r2(3, 3)});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 > 2 AND c0 <= 4", {r2(3, 3), r2(4, 4)});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 >= 2 AND c0 <= 4", {r2(2, 2), r2(3, 3), r2(4, 4)});
    // empty range
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 > 2 AND c0 < 3", {});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 >= 4 AND c0 <= 2", {});
}

void sql_descending_primary_key_range_test::run_range_half_open(std::string const& dir) {
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, PRIMARY KEY (c0 " + dir + "))");
    execute_statement("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
    expect_key_directions("SELECT * FROM t WHERE c0 > 2", {dir});

    verify_range_scan("SELECT c0 FROM t WHERE c0 > 2", {r1(3), r1(4), r1(5)});
    verify_range_scan("SELECT c0 FROM t WHERE c0 >= 2", {r1(2), r1(3), r1(4), r1(5)});
    verify_range_scan("SELECT c0 FROM t WHERE c0 < 4", {r1(1), r1(2), r1(3)});
    verify_range_scan("SELECT c0 FROM t WHERE c0 <= 4", {r1(1), r1(2), r1(3), r1(4)});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 > 2", {r2(3, 3), r2(4, 4), r2(5, 5)});
    verify_range_scan("SELECT c0, c1 FROM t WHERE c0 < 4", {r2(1, 1), r2(2, 2), r2(3, 3)});
    // boundary beyond the stored keys
    verify_range_scan("SELECT c0 FROM t WHERE c0 > 5", {});
    verify_range_scan("SELECT c0 FROM t WHERE c0 < 1", {});
    verify_range_scan("SELECT c0 FROM t WHERE c0 >= 0", {r1(1), r1(2), r1(3), r1(4), r1(5)});
    verify_range_scan("SELECT c0 FROM t WHERE c0 <= 6", {r1(1), r1(2), r1(3), r1(4), r1(5)});
}

// table with composite primary key (c0, c1); rows with the same c0 are adjacent, which makes the prefixed
// endpoints (the ones that include/exclude all entries sharing the prefix) matter
static constexpr std::string_view composite_rows =
    "(0, 0, 0), (0, 1, 1), (0, 2, 2), "
    "(1, 0, 10), (1, 1, 11), (1, 2, 12), "
    "(2, 0, 20), (2, 1, 21), (2, 2, 22)";

void sql_descending_primary_key_range_test::run_composite_leading_column(
    std::string const& c0_dir,
    std::string const& c1_dir
) {
    // range on the leading key column only
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, c2 INT, PRIMARY KEY (c0 " + c0_dir + ", c1 " + c1_dir + "))");
    execute_statement("INSERT INTO t VALUES " + std::string{composite_rows});
    expect_key_directions("SELECT * FROM t WHERE c0 > 0", {c0_dir, c1_dir});

    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1", {r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 > 1", {r3(2, 0, 20), r3(2, 1, 21), r3(2, 2, 22)});
    verify_range_scan(
        "SELECT c0, c1, c2 FROM t WHERE c0 >= 1",
        {r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12), r3(2, 0, 20), r3(2, 1, 21), r3(2, 2, 22)}
    );
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 < 1", {r3(0, 0, 0), r3(0, 1, 1), r3(0, 2, 2)});
    verify_range_scan(
        "SELECT c0, c1, c2 FROM t WHERE c0 <= 1",
        {r3(0, 0, 0), r3(0, 1, 1), r3(0, 2, 2), r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12)}
    );
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 > 0 AND c0 < 2", {r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12)});
    verify_range_scan(
        "SELECT c0, c1, c2 FROM t WHERE c0 >= 0 AND c0 < 2",
        {r3(0, 0, 0), r3(0, 1, 1), r3(0, 2, 2), r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12)}
    );
    verify_range_scan(
        "SELECT c0, c1, c2 FROM t WHERE c0 > 0 AND c0 <= 2",
        {r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12), r3(2, 0, 20), r3(2, 1, 21), r3(2, 2, 22)}
    );
}

void sql_descending_primary_key_range_test::run_composite_trailing_column(
    std::string const& c0_dir,
    std::string const& c1_dir
) {
    // equivalence on the leading key column and range on the trailing one
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, c2 INT, PRIMARY KEY (c0 " + c0_dir + ", c1 " + c1_dir + "))");
    execute_statement("INSERT INTO t VALUES " + std::string{composite_rows});
    expect_key_directions("SELECT * FROM t WHERE c0 > 0", {c0_dir, c1_dir});

    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 > 0", {r3(1, 1, 11), r3(1, 2, 12)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 >= 1", {r3(1, 1, 11), r3(1, 2, 12)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 < 2", {r3(1, 0, 10), r3(1, 1, 11)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 <= 1", {r3(1, 0, 10), r3(1, 1, 11)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 > 0 AND c1 < 2", {r3(1, 1, 11)});
    verify_range_scan(
        "SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 >= 0 AND c1 <= 2",
        {r3(1, 0, 10), r3(1, 1, 11), r3(1, 2, 12)}
    );
    // the range must not leak into the neighbor prefixes (c0 = 0 or c0 = 2)
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 0 AND c1 > 1", {r3(0, 2, 2)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 2 AND c1 < 1", {r3(2, 0, 20)});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 > 2", {});
    verify_range_scan("SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 < 0", {});
}

void sql_descending_primary_key_range_test::run_join_scan(std::string const& c0_dir, std::string const& c1_dir) {
    // t0 drives the join; join condition on the leading key column of t1 makes join_scan with prefixed endpoints
    execute_statement("CREATE TABLE t0 (k INT PRIMARY KEY, c0 INT)");
    execute_statement("INSERT INTO t0 VALUES (100, 0), (101, 2), (102, 3)");
    execute_statement("CREATE TABLE t1 (c0 INT, c1 INT, c2 INT, PRIMARY KEY (c0 " + c0_dir + ", c1 " + c1_dir + "))");
    execute_statement("INSERT INTO t1 VALUES " + std::string{composite_rows});
    expect_key_directions("SELECT * FROM t1 WHERE c0 > 0", {c0_dir, c1_dir});
    {
        // range on the trailing key column is also part of the join_scan endpoints
        auto query = "SELECT t0.k, t1.c1, t1.c2 FROM t0 JOIN t1 ON t0.c0 = t1.c0 AND t1.c1 > 0";
        SCOPED_TRACE(query);
        expect_join_scan(query);
        verify(query, {r3(100, 1, 1), r3(100, 2, 2), r3(101, 1, 21), r3(101, 2, 22)});
    }
    {
        auto query = "SELECT t0.k, t1.c1, t1.c2 FROM t0 JOIN t1 ON t0.c0 = t1.c0 AND t1.c1 <= 1";
        SCOPED_TRACE(query);
        expect_join_scan(query);
        verify(query, {r3(100, 0, 0), r3(100, 1, 1), r3(101, 0, 20), r3(101, 1, 21)});
    }
    {
        auto query = "SELECT t0.k, t1.c1, t1.c2 FROM t0 JOIN t1 ON t0.c0 = t1.c0";
        SCOPED_TRACE(query);
        expect_join_scan(query);
        verify(query, {r3(100, 0, 0), r3(100, 1, 1), r3(100, 2, 2), r3(101, 0, 20), r3(101, 1, 21), r3(101, 2, 22)});
    }
    {
        auto query = "SELECT t0.k, t1.c1, t1.c2 FROM t0 LEFT OUTER JOIN t1 ON t0.c0 = t1.c0";
        SCOPED_TRACE(query);
        expect_join_scan(query);
        verify(query, {
            r3(100, 0, 0), r3(100, 1, 1), r3(100, 2, 2), r3(101, 0, 20), r3(101, 1, 21), r3(101, 2, 22),
            create_nullable_record<kind::int4, kind::int4, kind::int4>(102, std::nullopt, std::nullopt),
        });
    }
    {
        auto query = "SELECT t0.k FROM t0 WHERE t0.c0 IN (SELECT c0 FROM t1)";
        SCOPED_TRACE(query);
        expect_join_scan(query);
        verify(query, {r1(100), r1(101)});
    }
}

TEST_F(sql_descending_primary_key_range_test, range_both_bounded_asc) {
    run_range_both_bounded("ASC");
}

TEST_F(sql_descending_primary_key_range_test, range_both_bounded_desc) {
    run_range_both_bounded("DESC");
}

TEST_F(sql_descending_primary_key_range_test, range_half_open_asc) {
    run_range_half_open("ASC");
}

TEST_F(sql_descending_primary_key_range_test, range_half_open_desc) {
    run_range_half_open("DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_leading_column_asc_asc) {
    run_composite_leading_column("ASC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_leading_column_asc_desc) {
    run_composite_leading_column("ASC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_leading_column_desc_asc) {
    run_composite_leading_column("DESC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_leading_column_desc_desc) {
    run_composite_leading_column("DESC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_trailing_column_asc_asc) {
    run_composite_trailing_column("ASC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_trailing_column_asc_desc) {
    run_composite_trailing_column("ASC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_trailing_column_desc_asc) {
    run_composite_trailing_column("DESC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_trailing_column_desc_desc) {
    run_composite_trailing_column("DESC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, join_scan_asc_asc) {
    run_join_scan("ASC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, join_scan_asc_desc) {
    run_join_scan("ASC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, join_scan_desc_asc) {
    run_join_scan("DESC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, join_scan_desc_desc) {
    run_join_scan("DESC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, find_desc) {
    // find on the whole primary key (the endpoints of scan are not used, but the key is encoded with direction)
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, c2 INT, PRIMARY KEY (c0 DESC, c1 DESC))");
    execute_statement("INSERT INTO t VALUES " + std::string{composite_rows});
    auto query = "SELECT c0, c1, c2 FROM t WHERE c0 = 1 AND c1 = 2";
    auto p = plan(query);
    EXPECT_TRUE(contains(p, "\"find\"")) << p;
    verify(query, {r3(1, 2, 12)});
}

void sql_descending_primary_key_range_test::run_boundary_values(
    std::string const& type,
    std::string const& min,
    std::string const& max,
    std::string const& dir
) {
    // the minimum/maximum values are encoded to the bytes all 0x00 or 0xFF depending on the direction, and the end of
    // the range sharing such prefix needs carry propagation (cf. tsurugi-issues#1672 for the secondary index)
    execute_statement("CREATE TABLE t (c0 " + type + ", c1 INT, PRIMARY KEY (c0 " + dir + "))");
    execute_statement(
        "INSERT INTO t VALUES (" + min + ", 0), (" + min + " + 1, 1), (0, 2), (" + max + " - 1, 3), (" + max + ", 4)"
    );
    expect_key_directions("SELECT * FROM t WHERE c0 > 0", {dir});

    verify_range_scan("SELECT c1 FROM t WHERE c0 >= " + min, markers({0, 1, 2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > " + min, markers({1, 2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= " + min, markers({0}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 < " + min, markers({}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= " + max, markers({0, 1, 2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 < " + max, markers({0, 1, 2, 3}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= " + max, markers({4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > " + max, markers({}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= " + min + " AND c0 <= " + max, markers({0, 1, 2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > " + min + " AND c0 < " + max, markers({1, 2, 3}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0", markers({0, 1, 2, 3, 4}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0 DESC", markers({4, 3, 2, 1, 0}));
    verify_ordered("SELECT MIN(c0) = " + min + ", MAX(c0) = " + max + " FROM t",
        {create_nullable_record<kind::boolean, kind::boolean>(true, true)});
}

static constexpr std::string_view int4_min = "(-2147483647 - 1)";
static constexpr std::string_view int4_max = "2147483647";
static constexpr std::string_view int8_min = "(-9223372036854775807 - 1)";
static constexpr std::string_view int8_max = "9223372036854775807";

void sql_descending_primary_key_range_test::run_composite_boundary_values(
    std::string const& c0_dir,
    std::string const& c1_dir
) {
    // the prefix of the leading column with minimum/maximum value is followed by the trailing column
    std::string min{int4_min};
    std::string max{int4_max};
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, c2 INT, PRIMARY KEY (c0 " + c0_dir + ", c1 " + c1_dir + "))");
    std::string values{};
    std::int32_t marker = 0;
    for(auto&& v0 : {min, std::string{"0"}, max}) {
        for(auto&& v1 : {min, std::string{"0"}, max}) {
            values += values.empty() ? "" : ", ";
            values += "(" + v0 + ", " + v1 + ", " + std::to_string(marker++) + ")";
        }
    }
    // markers: (min, min)=0, (min, 0)=1, (min, max)=2, (0, *)=3..5, (max, min)=6, (max, 0)=7, (max, max)=8
    execute_statement("INSERT INTO t VALUES " + values);
    expect_key_directions("SELECT * FROM t WHERE c0 > 0", {c0_dir, c1_dir});

    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + min, markers({0, 1, 2}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + max, markers({6, 7, 8}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 <= " + min, markers({0, 1, 2}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 >= " + max, markers({6, 7, 8}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 > " + min, markers({3, 4, 5, 6, 7, 8}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 < " + max, markers({0, 1, 2, 3, 4, 5}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + min + " AND c1 >= " + min, markers({0, 1, 2}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + min + " AND c1 > " + min, markers({1, 2}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + min + " AND c1 <= " + min, markers({0}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + max + " AND c1 <= " + max, markers({6, 7, 8}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + max + " AND c1 < " + max, markers({6, 7}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = " + max + " AND c1 >= " + max, markers({8}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 0 AND c1 >= " + max, markers({5}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 0 AND c1 <= " + min, markers({3}));
}

void sql_descending_primary_key_range_test::run_typed_key(
    std::string const& type,
    std::vector<std::string> const& literals,
    std::string const& dir
) {
    // literals are given in ascending order, and the row with literals[i] has marker i
    ASSERT_EQ(5, literals.size());
    execute_statement("CREATE TABLE t (c0 " + type + ", c1 INT, PRIMARY KEY (c0 " + dir + "))");
    for(std::size_t i = 0; i < literals.size(); ++i) {
        execute_statement("INSERT INTO t VALUES (" + literals[i] + ", " + std::to_string(i) + ")");
    }
    expect_key_directions("SELECT * FROM t WHERE c0 > " + literals[2], {dir});
    auto& mid = literals[2];
    verify_range_scan("SELECT c1 FROM t WHERE c0 > " + mid, markers({3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= " + mid, markers({2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 < " + mid, markers({0, 1}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= " + mid, markers({0, 1, 2}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > " + literals[0] + " AND c0 < " + literals[4], markers({1, 2, 3}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= " + literals[1] + " AND c0 <= " + literals[3], markers({1, 2, 3}));
    verify("SELECT c1 FROM t WHERE c0 = " + mid, markers({2}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0", markers({0, 1, 2, 3, 4}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0 DESC LIMIT 2", markers({4, 3}));
}

void sql_descending_primary_key_range_test::run_varchar_prefix(std::string const& dir) {
    // the variable length strings, one of which is a prefix of another, are compared with the terminator,
    // whose encoding is also inverted for DESC
    execute_statement("CREATE TABLE t (c0 VARCHAR(10), c1 INT, PRIMARY KEY (c0 " + dir + "))");
    execute_statement("INSERT INTO t VALUES ('', 0), ('a', 1), ('ab', 2), ('abc', 3), ('abd', 4), ('b', 5)");
    expect_key_directions("SELECT * FROM t WHERE c0 > 'a'", {dir});

    verify_range_scan("SELECT c1 FROM t WHERE c0 > 'ab'", markers({3, 4, 5}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= 'ab'", markers({2, 3, 4, 5}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 < 'ab'", markers({0, 1}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= 'ab'", markers({0, 1, 2}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > 'a' AND c0 < 'b'", markers({2, 3, 4}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= 'ab' AND c0 <= 'abc'", markers({2, 3}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 > ''", markers({1, 2, 3, 4, 5}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= ''", markers({0}));
    verify("SELECT c1 FROM t WHERE c0 = 'ab'", markers({2}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0", markers({0, 1, 2, 3, 4, 5}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0 DESC", markers({5, 4, 3, 2, 1, 0}));
}

void sql_descending_primary_key_range_test::run_composite_varchar_prefix(
    std::string const& c0_dir,
    std::string const& c1_dir
) {
    // the prefix of the leading string column must not match the longer strings sharing the same characters
    execute_statement(
        "CREATE TABLE t (c0 VARCHAR(10), c1 INT, c2 INT, PRIMARY KEY (c0 " + c0_dir + ", c1 " + c1_dir + "))"
    );
    execute_statement(
        "INSERT INTO t VALUES ('a', 1, 0), ('a', 2, 1), ('ab', 1, 2), ('ab', 2, 3), ('abc', 1, 4), ('b', 1, 5)"
    );
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 'a'", markers({0, 1}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 'ab'", markers({2, 3}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 'ab' AND c1 > 1", markers({3}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 = 'ab' AND c1 <= 1", markers({2}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 > 'a' AND c0 < 'abc'", markers({2, 3}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 >= 'ab'", markers({2, 3, 4, 5}));
    verify_range_scan("SELECT c2 FROM t WHERE c0 <= 'ab'", markers({0, 1, 2, 3}));
}

TEST_F(sql_descending_primary_key_range_test, boundary_values_int4_asc) {
    run_boundary_values("INT", std::string{int4_min}, std::string{int4_max}, "ASC");
}

TEST_F(sql_descending_primary_key_range_test, boundary_values_int4_desc) {
    run_boundary_values("INT", std::string{int4_min}, std::string{int4_max}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, boundary_values_int8_asc) {
    run_boundary_values("BIGINT", std::string{int8_min}, std::string{int8_max}, "ASC");
}

TEST_F(sql_descending_primary_key_range_test, boundary_values_int8_desc) {
    run_boundary_values("BIGINT", std::string{int8_min}, std::string{int8_max}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_boundary_values_asc_asc) {
    run_composite_boundary_values("ASC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_boundary_values_asc_desc) {
    run_composite_boundary_values("ASC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_boundary_values_desc_asc) {
    run_composite_boundary_values("DESC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_boundary_values_desc_desc) {
    run_composite_boundary_values("DESC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, varchar_prefix_asc) {
    run_varchar_prefix("ASC");
}

TEST_F(sql_descending_primary_key_range_test, varchar_prefix_desc) {
    run_varchar_prefix("DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_varchar_prefix_asc_asc) {
    run_composite_varchar_prefix("ASC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_varchar_prefix_asc_desc) {
    run_composite_varchar_prefix("ASC", "DESC");
}

TEST_F(sql_descending_primary_key_range_test, composite_varchar_prefix_desc_asc) {
    run_composite_varchar_prefix("DESC", "ASC");
}

TEST_F(sql_descending_primary_key_range_test, composite_varchar_prefix_desc_desc) {
    run_composite_varchar_prefix("DESC", "DESC");
}

// the column types whose encodings differ from int4
// (CHAR literals are padded to the column length so that the comparison does not depend on the padding semantics)

TEST_F(sql_descending_primary_key_range_test, char_asc) {
    run_typed_key("CHAR(5)", {"CAST('a' AS CHAR(5))", "CAST('ab' AS CHAR(5))", "CAST('abc' AS CHAR(5))",
        "CAST('b' AS CHAR(5))", "CAST('c' AS CHAR(5))"}, "ASC");
}

TEST_F(sql_descending_primary_key_range_test, char_desc) {
    run_typed_key("CHAR(5)", {"CAST('a' AS CHAR(5))", "CAST('ab' AS CHAR(5))", "CAST('abc' AS CHAR(5))",
        "CAST('b' AS CHAR(5))", "CAST('c' AS CHAR(5))"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, decimal_asc) {
    run_typed_key("DECIMAL(5, 2)", {"-123.45", "-0.01", "0.00", "0.01", "123.45"}, "ASC");
}

TEST_F(sql_descending_primary_key_range_test, decimal_desc) {
    run_typed_key("DECIMAL(5, 2)", {"-123.45", "-0.01", "0.00", "0.01", "123.45"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, double_desc) {
    run_typed_key("DOUBLE", {"-1.0e10", "-0.5e0", "0.0e0", "0.5e0", "1.0e10"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, real_desc) {
    run_typed_key("REAL", {"CAST(-1.0e10 AS REAL)", "CAST(-0.5e0 AS REAL)", "CAST(0.0e0 AS REAL)",
        "CAST(0.5e0 AS REAL)", "CAST(1.0e10 AS REAL)"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, date_desc) {
    run_typed_key("DATE", {"DATE'1900-01-01'", "DATE'1969-12-31'", "DATE'1970-01-01'", "DATE'2000-02-29'",
        "DATE'2100-12-31'"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, time_desc) {
    run_typed_key("TIME", {"TIME'00:00:00'", "TIME'00:00:00.000000001'", "TIME'12:00:00'", "TIME'23:59:59'",
        "TIME'23:59:59.999999999'"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, timestamp_desc) {
    run_typed_key("TIMESTAMP", {"TIMESTAMP'1969-12-31 23:59:59.999999999'", "TIMESTAMP'1970-01-01 00:00:00'",
        "TIMESTAMP'1970-01-01 00:00:00.000000001'", "TIMESTAMP'2000-01-01 12:00:00'",
        "TIMESTAMP'2100-01-01 00:00:00'"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, float_desc) {
    run_typed_key("FLOAT", {"CAST(-1.0e10 AS FLOAT)", "CAST(-0.5e0 AS FLOAT)", "CAST(0.0e0 AS FLOAT)",
        "CAST(0.5e0 AS FLOAT)", "CAST(1.0e10 AS FLOAT)"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, decimal_max_precision_desc) {
    run_typed_key("DECIMAL(38, 0)", {"-99999999999999999999999999999999999999", "CAST(-1 AS DECIMAL(38, 0))", "CAST(0 AS DECIMAL(38, 0))",
        "CAST(1 AS DECIMAL(38, 0))",
        "99999999999999999999999999999999999999"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, varchar_unlimited_length_desc) {
    run_typed_key("VARCHAR(*)", {"''", "'a'", "'ab'", "'b'", "'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'"},
        "DESC");
}

TEST_F(sql_descending_primary_key_range_test, binary_desc) {
    run_typed_key("BINARY(3)", {"CAST('000000' AS BINARY(3))", "CAST('00007F' AS BINARY(3))",
        "CAST('010203' AS BINARY(3))", "CAST('7F0000' AS BINARY(3))", "CAST('FFFFFF' AS BINARY(3))"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, time_with_time_zone_desc) {
    // no literal is available for the type, and the cast from string accepts the values without offset (i.e. UTC)
    run_typed_key("TIME WITH TIME ZONE", {"CAST('00:00:00' AS TIME WITH TIME ZONE)",
        "CAST('00:00:00.000000001' AS TIME WITH TIME ZONE)", "CAST('12:00:00' AS TIME WITH TIME ZONE)",
        "CAST('23:59:59' AS TIME WITH TIME ZONE)", "CAST('23:59:59.999999999' AS TIME WITH TIME ZONE)"}, "DESC");
}

TEST_F(sql_descending_primary_key_range_test, timestamp_with_time_zone_desc) {
    // the values are compared after normalized to UTC
    run_typed_key("TIMESTAMP WITH TIME ZONE", {"TIMESTAMP WITH TIME ZONE'1999-12-31 23:00:00+00:00'",
        "TIMESTAMP WITH TIME ZONE'2000-01-01 08:30:00+09:00'", "TIMESTAMP WITH TIME ZONE'2000-01-01 00:00:00+00:00'",
        "TIMESTAMP WITH TIME ZONE'2000-01-01 10:00:00+09:00'", "TIMESTAMP WITH TIME ZONE'2000-01-02 00:00:00+00:00'"},
        "DESC");
}

TEST_F(sql_descending_primary_key_range_test, max_length_key_desc) {
    // the longest key accepted for the character type, compared with a key sharing its prefix
    // (the shared prefix is kept short: yakushima scans the storage recursively per 8 bytes of the shared prefix,
    // and the prefix of 30715 bytes overflowed the stack of shirakami GC and fin on clang/ASan builds)
    std::string const a(30716, 'a');
    std::string const ab = std::string(1023, 'a') + "b";
    execute_statement("CREATE TABLE t (c0 VARCHAR(30716), c1 INT, PRIMARY KEY (c0 DESC))");
    execute_statement("INSERT INTO t VALUES ('" + a + "', 0), ('" + ab + "', 1), ('b', 2)");
    verify_range_scan("SELECT c1 FROM t WHERE c0 > '" + a + "'", markers({1, 2}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 >= '" + ab + "'", markers({1, 2}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 < '" + ab + "'", markers({0}));
    verify_range_scan("SELECT c1 FROM t WHERE c0 <= '" + a + "'", markers({0}));
    verify("SELECT c1 FROM t WHERE c0 = '" + ab + "'", markers({1}));
    verify_ordered("SELECT c1 FROM t ORDER BY c0 DESC", markers({2, 1, 0}));
}

TEST_F(sql_descending_primary_key_range_test, host_variables) {
    // the endpoints come from the host variables, evaluated at run time
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, PRIMARY KEY (c0 DESC))");
    execute_statement("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
    std::unordered_map<std::string, api::field_type_kind> variables{
        {"p0", api::field_type_kind::int4},
        {"p1", api::field_type_kind::int4},
    };
    auto query = "SELECT c1 FROM t WHERE c0 > :p0 AND c0 <= :p1";
    struct param {
        std::int32_t p0;
        std::int32_t p1;
        std::vector<basic_record> expected;
    };
    for(auto&& [p0, p1, expected] : std::vector<param>{
        {2, 4, markers({3, 4})},
        {0, 5, markers({1, 2, 3, 4, 5})},
        {4, 4, markers({})},
        {4, 2, markers({})},
        {5, 10, markers({})},
    }) {
        SCOPED_TRACE("p0=" + std::to_string(p0) + " p1=" + std::to_string(p1));
        auto ps = api::create_parameter_set();
        ps->set_int4("p0", p0);
        ps->set_int4("p1", p1);
        {
            std::string p{};
            explain_statement(query, p, *ps, variables);
            EXPECT_TRUE(contains(p, "\"lower\":{\"keys\":[{") && contains(p, "\"upper\":{\"keys\":[{")) << p;
            EXPECT_TRUE(! contains(p, "\"filter\"")) << p;
        }
        std::vector<basic_record> result{};
        execute_query(query, variables, *ps, result);
        std::sort(result.begin(), result.end());
        auto exp = expected;
        EXPECT_EQ(exp, result) << "expected:\n" << to_string(exp) << "actual:\n" << to_string(result);
    }
}

void sql_descending_primary_key_range_test::run_endpoint_with_conversion(std::string const& dir) {
    // the endpoint values of a wider type than the key column are converted for the comparison
    // (the values out of the range of the key type are not tested here, see tsurugi-issues#1613)
    execute_statement("CREATE TABLE t (c0 INT, c1 INT, PRIMARY KEY (c0 " + dir + "))");
    execute_statement("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)");
    verify("SELECT c1 FROM t WHERE c0 > CAST(2 AS BIGINT)", markers({3, 4, 5}));
    verify("SELECT c1 FROM t WHERE c0 >= CAST(2 AS BIGINT)", markers({2, 3, 4, 5}));
    verify("SELECT c1 FROM t WHERE c0 < CAST(2 AS BIGINT)", markers({1}));
    verify("SELECT c1 FROM t WHERE c0 <= CAST(2 AS BIGINT)", markers({1, 2}));
}

TEST_F(sql_descending_primary_key_range_test, endpoint_with_conversion_asc) {
    run_endpoint_with_conversion("ASC");
}

TEST_F(sql_descending_primary_key_range_test, endpoint_with_conversion_desc) {
    run_endpoint_with_conversion("DESC");
}

}  // namespace jogasaki::testing
