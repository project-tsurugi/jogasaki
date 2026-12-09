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

// DML on partitioned tables, compared with the normal table having the same rows

#include <algorithm>
#include <atomic>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <chrono>
#include <thread>
#include <gtest/gtest.h>

#include <jogasaki/api/error_info.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/id.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/kvs/iterator.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/runner.h>
#include <jogasaki/error/error_info.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace std::literals::string_literals;
using namespace jogasaki;
using namespace jogasaki::mock;

class sql_partitioned_table_test :
    public ::testing::Test,
    public api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        cfg_ = std::make_shared<configuration>();
        cfg_->enable_partitioned_table(true);
        // the test harness uses LTX with write preserve on the tables by default, but LTX does not cover the child
        // storages (see ltx_and_rtx test)
        utils::set_global_tx_option(utils::create_tx_option{false, true});
        db_setup(cfg_);
    }

    void TearDown() override {
        db_teardown();
        utils::set_global_tx_option(utils::create_tx_option{});
    }

    // number of child storages (16 bytes, beginning with 0x00)
    std::size_t child_storages() {
        std::vector<std::string> names{};
        EXPECT_EQ(status::ok, global::db()->list_storages(names));
        return std::count_if(names.begin(), names.end(), [](auto const& n) {
            return n.size() == 16 && n[0] == '\0';
        });
    }

    // commit the transaction and return the error message (empty if successful)
    static std::string commit_and_get_message(api::transaction_handle tx) {
        std::atomic_bool done{false};
        std::string msg{};
        tx.commit_async([&](status, std::shared_ptr<api::error_info> info) {
            if(info) {
                msg = info->message();
            }
            done.store(true);
        });
        while(! done.load()) {}
        return msg;
    }

    static std::string to_string(std::vector<basic_record> const& records) {
        std::stringstream ss{};
        for(auto&& rec : records) {
            ss << rec << "\n";
        }
        return ss.str();
    }

    std::vector<basic_record> query(std::string_view sql) {
        std::vector<basic_record> result{};
        execute_query(sql, result);
        return result;
    }

    // run the same query on the partitioned table (p) and the normal table (n) and compare the results
    // the query uses "{}" for the table name
    void verify(std::string sql, bool sort = true) {
        SCOPED_TRACE(sql);
        auto replace = [&](std::string_view name) {
            std::string ret{sql};
            for(std::size_t pos{}; (pos = ret.find("{}", pos)) != std::string::npos;) {
                ret.replace(pos, 2, name);
            }
            return ret;
        };
        auto expected = query(replace("n"));
        auto actual = query(replace("p"));
        if(sort) {
            std::sort(expected.begin(), expected.end());
            std::sort(actual.begin(), actual.end());
        }
        EXPECT_EQ(expected, actual) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(actual);
    }

    void exec_both(std::string sql) {
        SCOPED_TRACE(sql);
        for(auto name : {"n"s, "p"s}) {
            std::string s{sql};
            for(std::size_t pos{}; (pos = s.find("{}", pos)) != std::string::npos;) {
                s.replace(pos, 2, name);
            }
            execute_statement(s);
        }
    }

    void create_tables(std::string_view columns, std::string_view partition) {
        execute_statement("CREATE TABLE n (" + std::string{columns} + ")");
        execute_statement("CREATE TABLE p (" + std::string{columns} + ") PARTITION BY RANGE (" + std::string{partition} + ")");
    }

    void concurrent_creation_of_same_partition();

    void fill_basic() {
        create_tables("d INT, s INT, v INT, PRIMARY KEY(d, s)", "d");
        std::string values{};
        for(std::int32_t d = 0; d < 5; ++d) {
            for(std::int32_t s = 0; s < 4; ++s) {
                values += (values.empty() ? "" : ", ");
                values += "(" + std::to_string(d * 10) + ", " + std::to_string(s) + ", " + std::to_string(d * 100 + s) + ")";
            }
        }
        exec_both("INSERT INTO {} VALUES " + values);
    }

    void verify_basic_queries() {
        verify("SELECT * FROM {}");
        verify("SELECT * FROM {} ORDER BY d, s", false);
        verify("SELECT * FROM {} WHERE d = 20 AND s = 2");      // find
        verify("SELECT * FROM {} WHERE d = 25 AND s = 2");      // find in absent partition
        verify("SELECT * FROM {} WHERE d = 20");                // prefix scan
        verify("SELECT * FROM {} WHERE d = 25");                // prefix scan of absent partition
        verify("SELECT * FROM {} WHERE d >= 20");
        verify("SELECT * FROM {} WHERE d > 20");
        verify("SELECT * FROM {} WHERE d < 20");
        verify("SELECT * FROM {} WHERE d <= 20");
        verify("SELECT * FROM {} WHERE d > 5 AND d < 35");
        verify("SELECT * FROM {} WHERE d = 20 AND s > 1");
        verify("SELECT * FROM {} WHERE d = 20 AND s >= 1 AND s < 3");
        verify("SELECT * FROM {} WHERE d >= 10 AND d <= 30 AND s = 1");
        verify("SELECT * FROM {} WHERE v > 200");
        verify("SELECT COUNT(*), SUM(v) FROM {}");
        verify("SELECT * FROM {} ORDER BY d DESC, s DESC LIMIT 3", false);
        verify("SELECT * FROM {} ORDER BY d, s LIMIT 6", false);
        verify("SELECT * FROM {} WHERE d >= 20 ORDER BY d DESC, s DESC", false);
        verify("SELECT * FROM {} WHERE d < 30 ORDER BY d DESC, s DESC LIMIT 5", false);
    }

    void restart() {
        ASSERT_EQ(status::ok, db_->stop());
        ASSERT_EQ(status::ok, db_->start());
    }

    std::shared_ptr<configuration> cfg_{};  //NOLINT
};

TEST_F(sql_partitioned_table_test, basic_queries) {
    fill_basic();
    EXPECT_EQ(5, child_storages());
    verify_basic_queries();
}

TEST_F(sql_partitioned_table_test, recovery) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP() << "jogasaki-memory doesn't support recovery";
    }
    fill_basic();
    restart();
    {
        auto idx = api::impl::get_impl(*db_).tables()->find_index("p");
        ASSERT_TRUE(idx);
        ASSERT_EQ(1, idx->partition_key_columns().size());
        EXPECT_EQ("d", idx->partition_key_columns()[0].column_name());
    }
    EXPECT_EQ(5, child_storages());
    verify_basic_queries();

    // write to the existing partitions
    exec_both("INSERT INTO {} VALUES (20, 9, 2009)");
    exec_both("UPDATE {} SET v = v + 1 WHERE d = 30");
    exec_both("DELETE FROM {} WHERE d = 10 AND s = 0");
    EXPECT_EQ(5, child_storages());
    verify_basic_queries();
}

TEST_F(sql_partitioned_table_test, unsupported_management_table_value) {
    // the behavior for the management table value with the part following the partition id is undefined, and the
    // current implementation reports it as data corruption
    fill_basic();
    auto e = global::storage_manager()->find_by_name("p");
    ASSERT_TRUE(e);
    auto ctrl = global::storage_manager()->find_entry(*e);
    ASSERT_TRUE(ctrl);
    auto management = global::db()->get_storage(ctrl->derived_storage_key());
    ASSERT_TRUE(management);
    {
        auto tx = global::db()->create_transaction();
        std::unique_ptr<kvs::iterator> it{};
        ASSERT_EQ(status::ok, management->content_scan(*tx, {}, kvs::end_point_kind::unbound, {}, kvs::end_point_kind::unbound, it));
        std::vector<std::pair<std::string, std::string>> rows{};
        while(it->next() == status::ok) {
            std::string_view k{};
            std::string_view v{};
            ASSERT_EQ(status::ok, it->read_key(k));
            ASSERT_EQ(status::ok, it->read_value(v));
            rows.emplace_back(std::string{k}, std::string{v} + std::string(1, '\0'));
        }
        it.reset();
        ASSERT_EQ(5, rows.size());
        for(auto&& [k, v] : rows) {
            ASSERT_EQ(status::ok, management->content_put(*tx, k, v));
        }
        ASSERT_EQ(status::ok, tx->commit());
    }
    test_stmt_err("SELECT * FROM p WHERE d = 20 AND s = 0", error_code::data_corruption_exception);
}

TEST_F(sql_partitioned_table_test, new_partition_after_recovery) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP() << "jogasaki-memory doesn't support recovery";
    }
    fill_basic();
    restart();
    // the partition ids of the new partitions must not collide with the existing ones
    exec_both("INSERT INTO {} VALUES (50, 0, 500), (60, 0, 600)");
    EXPECT_EQ(7, child_storages());
    verify_basic_queries();
    verify("SELECT * FROM {} WHERE d >= 50");
    restart();
    exec_both("INSERT INTO {} VALUES (70, 0, 700)");
    EXPECT_EQ(8, child_storages());
    verify_basic_queries();
    verify("SELECT * FROM {} WHERE d >= 50");
}

TEST_F(sql_partitioned_table_test, backward_scan) {
    cfg_->enable_backward_scan(true);
    fill_basic();
    verify_basic_queries();
}

TEST_F(sql_partitioned_table_test, parallel_scan_simple) {
    cfg_->scan_default_parallel(4);
    cfg_->key_distribution(key_distribution_kind::simple);
    fill_basic();
    // RTX uses parallel scan
    for(auto sql : {"SELECT * FROM {}"s, "SELECT * FROM {} WHERE d >= 10"s, "SELECT COUNT(*) FROM {}"s}) {
        SCOPED_TRACE(sql);
        std::vector<basic_record> expected{};
        std::vector<basic_record> actual{};
        auto tx0 = utils::create_transaction(*db_, true, false);
        execute_query(std::string{sql}.replace(sql.find("{}"), 2, "n"), *tx0, expected);
        ASSERT_EQ(status::ok, tx0->commit());
        auto tx1 = utils::create_transaction(*db_, true, false);
        execute_query(std::string{sql}.replace(sql.find("{}"), 2, "p"), *tx1, actual);
        ASSERT_EQ(status::ok, tx1->commit());
        std::sort(expected.begin(), expected.end());
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(expected, actual) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(actual);
    }
}

TEST_F(sql_partitioned_table_test, parallel_scan_uniform) {
    cfg_->scan_default_parallel(4);
    cfg_->key_distribution(key_distribution_kind::uniform);
    fill_basic();
    for(auto sql : {"SELECT * FROM {}"s, "SELECT * FROM {} WHERE d >= 10"s, "SELECT COUNT(*) FROM {}"s}) {
        SCOPED_TRACE(sql);
        std::vector<basic_record> expected{};
        std::vector<basic_record> actual{};
        auto tx0 = utils::create_transaction(*db_, true, false);
        execute_query(std::string{sql}.replace(sql.find("{}"), 2, "n"), *tx0, expected);
        ASSERT_EQ(status::ok, tx0->commit());
        auto tx1 = utils::create_transaction(*db_, true, false);
        execute_query(std::string{sql}.replace(sql.find("{}"), 2, "p"), *tx1, actual);
        ASSERT_EQ(status::ok, tx1->commit());
        std::sort(expected.begin(), expected.end());
        std::sort(actual.begin(), actual.end());
        EXPECT_EQ(expected, actual) << "expected:\n" << to_string(expected) << "actual:\n" << to_string(actual);
    }
}

TEST_F(sql_partitioned_table_test, update_delete) {
    fill_basic();
    exec_both("UPDATE {} SET v = v + 1 WHERE d = 20");
    verify("SELECT * FROM {}");
    exec_both("UPDATE {} SET v = 0 WHERE d = 25");  // absent partition
    verify("SELECT * FROM {}");
    exec_both("DELETE FROM {} WHERE d = 30 AND s = 1");
    verify("SELECT * FROM {}");
    exec_both("DELETE FROM {} WHERE d = 35");  // absent partition
    exec_both("DELETE FROM {} WHERE d = 40");  // empty partition (not dropped)
    verify("SELECT * FROM {}");
    EXPECT_EQ(5, child_storages());
}

TEST_F(sql_partitioned_table_test, update_primary_key_moves_partition) {
    fill_basic();
    exec_both("UPDATE {} SET d = 55 WHERE d = 10 AND s = 1");  // creates a new partition
    exec_both("UPDATE {} SET d = 0, s = 12 WHERE d = 20 AND s = 2");   // moves to existing partition
    exec_both("UPDATE {} SET s = s + 10 WHERE d = 30");
    verify("SELECT * FROM {}");
    EXPECT_EQ(6, child_storages());
}

TEST_F(sql_partitioned_table_test, insert_variations) {
    fill_basic();
    exec_both("INSERT OR REPLACE INTO {} VALUES (20, 1, -1), (70, 1, -2)");
    exec_both("INSERT IF NOT EXISTS INTO {} VALUES (20, 2, -3), (80, 1, -4)");
    verify("SELECT * FROM {}");
    execute_statement("INSERT INTO p VALUES (20, 3, 0)", status::err_unique_constraint_violation);
    verify("SELECT * FROM {}");
    exec_both("INSERT INTO {} SELECT d + 1, s, v FROM {} WHERE d < 20");
    verify("SELECT * FROM {}");
}

TEST_F(sql_partitioned_table_test, join) {
    fill_basic();
    execute_statement("CREATE TABLE r (k INT PRIMARY KEY, d INT, s INT)");
    execute_statement("INSERT INTO r VALUES (1, 10, 1), (2, 20, 2), (3, 25, 0), (4, 40, 3)");
    verify("SELECT r.k, x.v FROM r JOIN {} x ON r.d = x.d AND r.s = x.s");   // join find
    verify("SELECT r.k, x.v FROM r JOIN {} x ON r.d = x.d");                 // join scan
    verify("SELECT r.k, x.v FROM r LEFT JOIN {} x ON r.d = x.d AND r.s = x.s");
}

TEST_F(sql_partitioned_table_test, multiple_partition_keys_and_varchar) {
    create_tables("a VARCHAR(10), b INT, c INT, v INT, PRIMARY KEY(a, b, c)", "a, b");
    exec_both("INSERT INTO {} VALUES ('x', 1, 1, 1), ('x', 1, 2, 2), ('x', 2, 1, 3), ('xy', 1, 1, 4), ('y', 0, 0, 5), ('', 0, 0, 6)");
    EXPECT_EQ(5, child_storages());
    verify("SELECT * FROM {}");
    verify("SELECT * FROM {} WHERE a = 'x'");
    verify("SELECT * FROM {} WHERE a = 'x' AND b = 1");
    verify("SELECT * FROM {} WHERE a = 'x' AND b >= 1 AND b < 2");
    verify("SELECT * FROM {} WHERE a = 'x' AND b = 1 AND c > 1");
    verify("SELECT * FROM {} WHERE a >= 'x'");
    verify("SELECT * FROM {} WHERE a > 'x'");
    verify("SELECT * FROM {} WHERE a < 'xy'");
    verify("SELECT * FROM {} ORDER BY a DESC, b DESC, c DESC LIMIT 2", false);
}

TEST_F(sql_partitioned_table_test, whole_primary_key_as_partition_key) {
    create_tables("d INT, s INT, v INT, PRIMARY KEY(d, s)", "d, s");
    exec_both("INSERT INTO {} VALUES (1, 1, 1), (1, 2, 2), (2, 1, 3)");
    EXPECT_EQ(3, child_storages());
    verify("SELECT * FROM {}");
    verify("SELECT * FROM {} WHERE d = 1");
    verify("SELECT * FROM {} WHERE d = 1 AND s = 2");
    verify("SELECT * FROM {} WHERE d = 1 AND s > 1");
    exec_both("UPDATE {} SET v = 10 WHERE d = 1 AND s = 1");
    exec_both("DELETE FROM {} WHERE d = 2 AND s = 1");
    verify("SELECT * FROM {}");
}

TEST_F(sql_partitioned_table_test, descending_key) {
    create_tables("d INT, s INT, v INT, PRIMARY KEY(d DESC, s)", "d");
    exec_both("INSERT INTO {} VALUES (1, 1, 1), (1, 2, 2), (2, 1, 3), (3, 0, 4)");
    verify("SELECT * FROM {}");
    verify("SELECT * FROM {} ORDER BY d DESC, s", false);
    verify("SELECT * FROM {} WHERE d >= 2");
    verify("SELECT * FROM {} WHERE d = 1 AND s >= 2");
}

TEST_F(sql_partitioned_table_test, rollback_new_partition) {
    fill_basic();
    auto tx = utils::create_transaction(*db_, false, false);
    execute_statement("INSERT INTO p VALUES (90, 1, 1)", *tx);
    std::vector<basic_record> result{};
    execute_query("SELECT * FROM p WHERE d = 90", *tx, result);
    EXPECT_EQ(1, result.size());
    ASSERT_EQ(status::ok, tx->abort());
    verify("SELECT * FROM {}");
    // the child storage is created in the transaction, but it remains until shirakami implements the transactional
    // create_storage (TS7-2). This should be 5 after that.
    EXPECT_EQ(6, child_storages());
    // the partition can be created again
    exec_both("INSERT INTO {} VALUES (90, 2, 2)");
    verify("SELECT * FROM {}");
}

TEST_F(sql_partitioned_table_test, multiple_statements_in_transaction) {
    fill_basic();
    auto tx = utils::create_transaction(*db_, false, false);
    execute_statement("INSERT INTO p VALUES (90, 1, 1)", *tx);
    execute_statement("UPDATE p SET v = 2 WHERE d = 90", *tx);
    execute_statement("DELETE FROM p WHERE d = 0", *tx);
    std::vector<basic_record> result{};
    execute_query("SELECT * FROM p WHERE d >= 90 OR d = 0", *tx, result);
    EXPECT_EQ(1, result.size());
    ASSERT_EQ(status::ok, tx->commit());
    execute_statement("INSERT INTO n VALUES (90, 1, 2)");
    execute_statement("DELETE FROM n WHERE d = 0");
    verify("SELECT * FROM {}");
}

TEST_F(sql_partitioned_table_test, concurrent_creation_of_same_partition) {
    concurrent_creation_of_same_partition();
}

TEST_F(sql_partitioned_table_test, concurrent_creation_of_same_partition_without_conversion) {
    // dev_point_read_concurrent_operation_as_not_found=false
    db_teardown();
    cfg_ = std::make_shared<configuration>();
    cfg_->enable_partitioned_table(true);
    cfg_->point_read_concurrent_operation_as_not_found(false);
    db_setup(cfg_);
    concurrent_creation_of_same_partition();
}

void sql_partitioned_table_test::concurrent_creation_of_same_partition() {
    fill_basic();
    std::cerr << "child storages before:" << child_storages() << std::endl;
    for(auto name : {"n"s, "p"s}) {
        SCOPED_TRACE(name);
        auto tx0 = utils::create_transaction(*db_, false, false);
        auto tx1 = utils::create_transaction(*db_, false, false);
        execute_statement("INSERT INTO " + name + " VALUES (90, 1, 1)", *tx0);
        // the second statement observes the uncommitted row (of the management table for p)
        {
            std::shared_ptr<error::error_info> err{};
            builder().text("INSERT INTO " + name + " VALUES (90, 2, 2)").tx(*tx1).error(err).expect_error(true).run();
            if(err) {
                std::cerr << name << ": second insert:" << *err << std::endl;
            } else {
                std::cerr << name << ": second insert:ok" << std::endl;
            }
        }
        auto st0 = tx0->commit();
        auto st1 = tx1->commit();
        std::cerr << name << ": st0:" << st0 << " st1:" << st1 << std::endl;
        std::vector<basic_record> result{};
        execute_query("SELECT * FROM " + name + " WHERE d = 90", result);
        std::cerr << name << ": rows:" << result.size() << " child storages:" << child_storages() << std::endl;
    }
}

TEST_F(sql_partitioned_table_test, read_while_other_creates_partition) {
    fill_basic();
    for(auto name : {"n"s, "p"s}) {
        SCOPED_TRACE(name);
        auto tx0 = utils::create_transaction(*db_, false, false);
        execute_statement("INSERT INTO " + name + " VALUES (90, 1, 1)", *tx0);
        for(auto sql : {"SELECT * FROM " + name, "SELECT * FROM " + name + " WHERE d = 90 AND s = 1",
                        "SELECT * FROM " + name + " WHERE d = 90"}) {
            auto tx1 = utils::create_transaction(*db_, false, false);
            api::statement_handle stmt{};
            ASSERT_EQ(status::ok, db_->prepare(sql, stmt));
            std::unique_ptr<api::result_set> rs{};
            auto st = tx1->execute(stmt, std::shared_ptr{api::create_parameter_set()}, rs);
            std::size_t rows{};
            if(rs) {
                auto it = rs->iterator();
                while(it->next()) { ++rows; }
                rs->close();
            }
            std::cerr << name << ": [" << sql << "] status:" << st << " rows:" << rows << std::endl;
            (void) tx1->abort();
            ASSERT_EQ(status::ok, db_->destroy_statement(stmt));
        }
        (void) tx0->abort();
    }
}

TEST_F(sql_partitioned_table_test, concurrent_insert_into_existing_partition) {
    fill_basic();
    auto tx0 = utils::create_transaction(*db_, false, false);
    auto tx1 = utils::create_transaction(*db_, false, false);
    execute_statement("INSERT INTO p VALUES (20, 10, 1)", *tx0);
    execute_statement("INSERT INTO p VALUES (20, 11, 2)", *tx1);
    EXPECT_EQ(status::ok, tx0->commit());
    EXPECT_EQ(status::ok, tx1->commit());
}

TEST_F(sql_partitioned_table_test, ltx_and_rtx) {
    fill_basic();
    {
        auto tx = utils::create_transaction(*db_, true, false);
        std::vector<basic_record> result{};
        execute_query("SELECT * FROM p WHERE d >= 20", *tx, result);
        EXPECT_EQ(12, result.size());
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        // LTX read only
        auto tx = utils::create_transaction(*db_, false, true);
        std::vector<basic_record> result{};
        execute_query("SELECT * FROM p WHERE d >= 20", *tx, result);
        EXPECT_EQ(12, result.size());
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        // LTX writing to an existing partition (write preserve covers the management table only)
        auto tx = utils::create_transaction(*db_, false, true, {"p"});
        execute_statement("UPDATE p SET v = 0 WHERE d = 20", *tx, status::err_write_without_write_preserve);
    }
    {
        // LTX creating a partition
        auto tx = utils::create_transaction(*db_, false, true, {"p"});
        execute_statement("INSERT INTO p VALUES (95, 1, 1)", *tx, status::err_write_without_write_preserve);
    }
}

TEST_F(sql_partitioned_table_test, drop_table) {
    fill_basic();
    execute_statement("DROP TABLE p");
    execute_statement("CREATE TABLE p (d INT, s INT, v INT, PRIMARY KEY(d, s)) PARTITION BY RANGE (d)");
    execute_statement("INSERT INTO p VALUES (1, 1, 1)");
    auto result = query("SELECT * FROM p");
    EXPECT_EQ(1, result.size());
}

TEST_F(sql_partitioned_table_test, truncate_and_drop_cleanup) {
    fill_basic();
    EXPECT_EQ(5, child_storages());
    execute_statement("TRUNCATE TABLE p");
    auto result = query("SELECT * FROM p");
    EXPECT_EQ(0, result.size());
    execute_statement("INSERT INTO p VALUES (1, 1, 1)");
    result = query("SELECT * FROM p");
    EXPECT_EQ(1, result.size());
    execute_statement("DROP TABLE p");
    // wait for the maintenance thread to delete the storages
    std::size_t cnt{};
    for(int i = 0; i < 100; ++i) {
        cnt = child_storages();
        if(cnt == 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{100});
    }
    EXPECT_EQ(0, cnt);
}

TEST_F(sql_partitioned_table_test, prepared_statement_with_parameters) {
    fill_basic();
    std::unordered_map<std::string, api::field_type_kind> variables{
        {"d", api::field_type_kind::int4},
        {"s", api::field_type_kind::int4},
    };
    auto ps = api::create_parameter_set();
    ps->set_int4("d", 20);
    ps->set_int4("s", 1);
    std::vector<basic_record> result{};
    execute_query("SELECT * FROM p WHERE d = :d AND s = :s", variables, *ps, result);
    ASSERT_EQ(1, result.size());
    execute_statement("INSERT INTO p VALUES (:d + 100, :s, 0)", variables, *ps);
    result.clear();
    execute_query("SELECT * FROM p WHERE d = 120", result);
    EXPECT_EQ(1, result.size());
}

TEST_F(sql_partitioned_table_test, abort_message_on_child_storage) {
    // the key is not shown for partitioned tables
    fill_basic();
    auto tx0 = utils::create_transaction(*db_, false, false);
    auto tx1 = utils::create_transaction(*db_, false, false);
    std::vector<basic_record> result{};
    execute_query("SELECT * FROM p WHERE d = 20 AND s = 1", *tx0, result);
    ASSERT_EQ(1, result.size());
    execute_statement("UPDATE p SET v = 0 WHERE d = 20 AND s = 1", *tx1);
    ASSERT_EQ(status::ok, tx1->commit());
    execute_statement("UPDATE p SET v = 0 WHERE d = 30 AND s = 1", *tx0);
    auto msg = commit_and_get_message(*tx0);
    EXPECT_NE(std::string::npos, msg.find("location={key:<not available> index:p}")) << msg;
}

TEST_F(sql_partitioned_table_test, abort_message_on_management_table) {
    fill_basic();
    auto tx0 = utils::create_transaction(*db_, false, false);
    auto tx1 = utils::create_transaction(*db_, false, false);
    execute_statement("INSERT INTO p VALUES (90, 1, 1)", *tx0);
    execute_statement("INSERT INTO p VALUES (90, 2, 2)", *tx1);
    ASSERT_EQ(status::ok, tx0->commit());
    auto msg = commit_and_get_message(*tx1);
    EXPECT_NE(std::string::npos, msg.find("location={key:<not available> index:p}")) << msg;
}

}  // namespace jogasaki::testing
