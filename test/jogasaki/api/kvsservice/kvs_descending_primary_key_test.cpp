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
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include <gtest/gtest.h>

#include <sharksfin/api.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/kvsservice/status.h>
#include <jogasaki/api/kvsservice/transaction.h>
#include <jogasaki/configuration.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>

#include "../api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;
using namespace jogasaki::mock;
using kind = meta::field_type_kind;
namespace kvsservice = jogasaki::api::kvsservice;

/**
 * @brief verifies KVS API (kvsservice) and SQL see the same records on the table with DESC primary key
 */
class kvs_descending_primary_key_test :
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

    std::shared_ptr<kvsservice::transaction> begin() {
        auto handle = db_impl()->kvs_db()->handle();
        sharksfin::TransactionControlHandle tx{};
        sharksfin::TransactionOptions options{sharksfin::TransactionOptions::TransactionType::SHORT, {}};
        EXPECT_EQ(sharksfin::StatusCode::OK, sharksfin::transaction_begin(handle, options, &tx));
        return std::make_shared<kvsservice::transaction>(db_.get(), tx);
    }

    static void add_int4(tateyama::proto::kvs::data::Record& rec, std::string_view name, std::int32_t v) {
        rec.add_names(std::string{name});
        rec.add_values()->set_int4_value(v);
    }

    void run_put_then_select(std::string const& dir);
    void run_insert_then_get(std::string const& dir);
};

void kvs_descending_primary_key_test::run_put_then_select(std::string const& dir) {
    execute_statement("CREATE TABLE t (k INT, v INT, PRIMARY KEY (k " + dir + "))");
    {
        auto tx = begin();
        for(std::int32_t k = 1; k <= 3; ++k) {
            tateyama::proto::kvs::data::Record rec{};
            add_int4(rec, "k", k);
            add_int4(rec, "v", k * 10);
            ASSERT_EQ(kvsservice::status::ok, tx->put("t", rec));
        }
        ASSERT_EQ(kvsservice::status::ok, tx->commit());
        ASSERT_EQ(kvsservice::status::ok, tx->dispose());
    }
    {
        std::vector<basic_record> result{};
        execute_query("SELECT k, v FROM t ORDER BY k", result);
        ASSERT_EQ(3, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1, 10)), result[0]);
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(2, 20)), result[1]);
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(3, 30)), result[2]);
    }
    {
        std::vector<basic_record> result{};
        execute_query("SELECT k, v FROM t WHERE k = 2", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(2, 20)), result[0]);
    }
}

void kvs_descending_primary_key_test::run_insert_then_get(std::string const& dir) {
    execute_statement("CREATE TABLE t (k INT, v INT, PRIMARY KEY (k " + dir + "))");
    execute_statement("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
    auto tx = begin();
    tateyama::proto::kvs::data::Record key{};
    add_int4(key, "k", 2);
    tateyama::proto::kvs::data::Record rec{};
    ASSERT_EQ(kvsservice::status::ok, tx->get("t", key, rec));
    bool found = false;
    for(int i = 0; i < rec.names_size(); ++i) {
        if(rec.names(i) == "v") {
            EXPECT_EQ(20, rec.values(i).int4_value());
            found = true;
        }
    }
    EXPECT_TRUE(found);
    ASSERT_EQ(kvsservice::status::ok, tx->commit());
    ASSERT_EQ(kvsservice::status::ok, tx->dispose());
}

TEST_F(kvs_descending_primary_key_test, put_then_select_asc) {
    run_put_then_select("ASC");
}

// disabled until KVS API encodes the primary key with its direction (it always uses ascending for now)
TEST_F(kvs_descending_primary_key_test, DISABLED_put_then_select_desc) {
    run_put_then_select("DESC");
}

TEST_F(kvs_descending_primary_key_test, insert_then_get_asc) {
    run_insert_then_get("ASC");
}

// disabled until KVS API encodes the primary key with its direction (it always uses ascending for now)
TEST_F(kvs_descending_primary_key_test, DISABLED_insert_then_get_desc) {
    run_insert_then_get("DESC");
}

}  // namespace jogasaki::testing
