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
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/api/field_type_kind.h>
#include <jogasaki/api/impl/prepared_statement.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/configuration.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/prepared_statement.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/create_tx.h>

#include "../api/api_test_base.h"

namespace jogasaki::plan {

using namespace std::string_view_literals;

class plan_uses_partitioned_table_test :
    public ::testing::Test,
    public testing::api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        cfg->enable_partitioned_table(true);
        // LTX does not cover the child storages, so use OCC by default
        utils::set_global_tx_option(utils::create_tx_option{false, true});
        db_setup(cfg);
        execute_statement("CREATE TABLE p (c0 INT, c1 INT, c2 INT, PRIMARY KEY(c0, c1)) PARTITION BY RANGE (c0)");
        execute_statement("CREATE TABLE t (c0 INT PRIMARY KEY, c1 INT)");
    }

    void TearDown() override {
        db_teardown();
        utils::set_global_tx_option(utils::create_tx_option{});
    }

    bool uses_partitioned_table(std::string_view sql) {
        api::statement_handle prepared{};
        std::unordered_map<std::string, api::field_type_kind> variables{};
        EXPECT_EQ(status::ok, db_->prepare(sql, variables, prepared));
        auto ret = reinterpret_cast<api::impl::prepared_statement*>(prepared.get())  //NOLINT
            ->body()->mirrors()->uses_partitioned_table();
        EXPECT_EQ(status::ok, db_->destroy_statement(prepared));
        return ret;
    }
};

TEST_F(plan_uses_partitioned_table_test, ordinary_table) {
    EXPECT_FALSE(uses_partitioned_table("SELECT * FROM t"));
    EXPECT_FALSE(uses_partitioned_table("INSERT INTO t VALUES (1, 1)"));
    EXPECT_FALSE(uses_partitioned_table("UPDATE t SET c1 = 2 WHERE c0 = 1"));
    EXPECT_FALSE(uses_partitioned_table("DELETE FROM t WHERE c0 = 1"));
}

TEST_F(plan_uses_partitioned_table_test, partitioned_table) {
    EXPECT_TRUE(uses_partitioned_table("SELECT * FROM p"));
    EXPECT_TRUE(uses_partitioned_table("SELECT * FROM p WHERE c0 = 1 AND c1 = 1"));
    EXPECT_TRUE(uses_partitioned_table("INSERT INTO p VALUES (1, 1, 1)"));
    EXPECT_TRUE(uses_partitioned_table("UPDATE p SET c2 = 2 WHERE c0 = 1 AND c1 = 1"));
    EXPECT_TRUE(uses_partitioned_table("DELETE FROM p WHERE c0 = 1"));
}

TEST_F(plan_uses_partitioned_table_test, mixed) {
    EXPECT_TRUE(uses_partitioned_table("SELECT * FROM t JOIN p ON t.c0 = p.c0"));
    EXPECT_TRUE(uses_partitioned_table("INSERT INTO t SELECT c0, c2 FROM p"));
    EXPECT_TRUE(uses_partitioned_table("INSERT INTO p SELECT c0, c1, c1 FROM t"));
}

TEST_F(plan_uses_partitioned_table_test, after_truncate) {
    // TRUNCATE replaces the storage entry, which must be marked as partitioned too
    execute_statement("INSERT INTO p VALUES (1, 1, 1)");
    execute_statement("TRUNCATE TABLE p");
    EXPECT_TRUE(uses_partitioned_table("SELECT * FROM p"));
    execute_statement("INSERT INTO p VALUES (1, 1, 1)");
    std::vector<mock::basic_record> result{};
    execute_query("SELECT * FROM p", result);
    EXPECT_EQ(1, result.size());
}

}  // namespace jogasaki::plan
