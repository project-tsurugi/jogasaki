/*
 * Copyright 2018-2025 Project Tsurugi.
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
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>
#include <boost/move/utility_core.hpp>
#include <gtest/gtest.h>

#include <takatori/decimal/triple.h>
#include <takatori/util/downcast.h>
#include <takatori/util/fail.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <yugawara/storage/basic_configurable_provider.h>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/configuration.h>
#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/data/any.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/executor/expr/error.h>
#include <jogasaki/executor/process/impl/ops/index_field_mapper.h>
#include <jogasaki/index/field_info.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/iterator.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/memory/page_pool.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/type_helper.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/model/port.h>
#include <jogasaki/request_context.h>
#include <jogasaki/scheduler/hybrid_execution_mode.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/status.h>
#include <jogasaki/test_utils/secondary_index.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/coder.h>
#include <jogasaki/utils/get_storage_by_index_name.h>
#include <jogasaki/utils/runner.h>

#include "../kvs_test_utils.h"
#include "api_test_base.h"

namespace jogasaki::api::impl {

using namespace std::literals::string_literals;
using namespace std::string_view_literals;
using namespace jogasaki;
using namespace jogasaki::model;
using namespace jogasaki::executor;
using namespace jogasaki::scheduler;
using namespace jogasaki::mock;
using namespace jogasaki::executor::process::impl::ops;

using takatori::decimal::triple;
using takatori::util::unsafe_downcast;

using meta::field_enum_tag_t;
using kvs::end_point_kind;
using kind = meta::field_type_kind;

class secondary_index_dml_test :
    public ::testing::Test,
    public kvs_test_utils,
    public testing::api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        cfg->trace_external_log(false);
        cfg->plan_recording(false);
        cfg->inplace_teardown(false);
        db_setup(cfg);
    }

    void TearDown() override {
        db_teardown();
    }

    std::unordered_set<std::int32_t> get_secondary_entries(std::string_view index_name, std::optional<std::int32_t> c1);
};


bool contains(std::string_view whole, std::string_view part) {
    return whole.find(part) != std::string_view::npos;
}

using k = meta::field_type_kind;

TEST_F(secondary_index_dml_test, insert_with_multi_column_desc_index) {
    // reproducer for issue: INSERT fails with unknown error when a multi-column
    // secondary index has a descending column
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C0, C1, C2 DESC)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C0=1", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4, kind::int4>(1,10,100)), result[0]);
    }
}

TEST_F(secondary_index_dml_test, insert_with_desc_for_pk_column) {
    // regression testcase for issue #1536
    // where specifying DESC for a primary key column caused INSERT to faile with unknown error
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT)");
    execute_statement("CREATE INDEX I ON T (C0 DESC)");
    execute_statement("INSERT INTO T VALUES(1, 10)");
    {
        std::vector<mock::basic_record> result{};
        execute_query("SELECT * FROM T WHERE C0=1", result);
        ASSERT_EQ(1, result.size());
        EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1, 10)), result[0]);
    }
}


TEST_F(secondary_index_dml_test, basic) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    {
        auto m = get_secondary_entries("I", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
}

TEST_F(secondary_index_dml_test, insert_multiple_recs) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,20,200)");
    execute_statement("INSERT INTO T VALUES(3,30,300)");
    auto m = get_secondary_entries("I", 20);
    ASSERT_EQ(1, m.size());
    EXPECT_EQ(1, m.count(2));
}

TEST_F(secondary_index_dml_test, insert_multiple_recs_for_same_index_key) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(0,0,0)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,10,200)");
    execute_statement("INSERT INTO T VALUES(3,10,300)");
    execute_statement("INSERT INTO T VALUES(4,20,400)");
    auto m = get_secondary_entries("I", 10);
    ASSERT_EQ(3, m.size());
    EXPECT_EQ(1, m.count(1));
    EXPECT_EQ(1, m.count(2));
    EXPECT_EQ(1, m.count(3));
}

TEST_F(secondary_index_dml_test, insert_null_in_secondary_index_key) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T (C0) VALUES(0)");
    execute_statement("INSERT INTO T (C0, C1) VALUES(1, 10)");
    execute_statement("INSERT INTO T (C0) VALUES(2)");
    auto m = get_secondary_entries("I", {});
    ASSERT_EQ(2, m.size());
    EXPECT_EQ(1, m.count(0));
    EXPECT_EQ(1, m.count(2));
}

TEST_F(secondary_index_dml_test, delete) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,20,200)");
    {
        auto m = get_secondary_entries("I", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I", 20);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
    execute_statement("DELETE FROM T WHERE C0=2");
    {
        auto m = get_secondary_entries("I", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I", 20);
        ASSERT_TRUE(m.empty());
    }
    std::vector<mock::basic_record> result{};
    execute_query("SELECT * FROM T WHERE C1=20", result);
    ASSERT_EQ(0, result.size());
}

TEST_F(secondary_index_dml_test, update_pk) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,20,200)");
    execute_statement("UPDATE T SET C0=3 WHERE C0=1");
    {
        auto m = get_secondary_entries("I", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(3));
    }
    {
        auto m = get_secondary_entries("I", 20);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
    std::vector<mock::basic_record> result{};
    execute_query("SELECT C0, C1 FROM T WHERE C1=10", result);
    ASSERT_EQ(1, result.size());
    EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(3,10)), result[0]);
}

TEST_F(secondary_index_dml_test, update_index_key) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,20,200)");
    execute_statement("UPDATE T SET C1=30 WHERE C0=1");
    {
        auto m = get_secondary_entries("I", 30);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I", 20);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
    std::vector<mock::basic_record> result{};
    execute_query("SELECT C0, C1 FROM T WHERE C1=30", result);
    EXPECT_EQ((create_nullable_record<kind::int4, kind::int4>(1, 30)), result[0]);
}

TEST_F(secondary_index_dml_test, update_nonpk_non_index_key_column) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("INSERT INTO T VALUES(2,20,200)");
    execute_statement("UPDATE T SET C2=300 WHERE C0=1");
    {
        auto m = get_secondary_entries("I", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I", 20);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
    std::vector<mock::basic_record> result{};
    execute_query("SELECT C0, C1, C2 FROM T WHERE C1=10", result);
    EXPECT_EQ((create_nullable_record<kind::int4, kind::int4, kind::int4>(1, 10, 300)), result[0]);
}

TEST_F(secondary_index_dml_test, insert_multi_secondaries) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I1 ON T (C1)");
    execute_statement("CREATE INDEX I2 ON T (C2)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    {
        auto m = get_secondary_entries("I1", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I2", 100);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
}

TEST_F(secondary_index_dml_test, delete_multi_secondaries) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I1 ON T (C1)");
    execute_statement("CREATE INDEX I2 ON T (C2)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("DELETE FROM T WHERE C0=1");
    {
        auto m = get_secondary_entries("I1", 10);
        ASSERT_TRUE(m.empty());
    }
    {
        auto m = get_secondary_entries("I2", 100);
        ASSERT_TRUE(m.empty());
    }
}

TEST_F(secondary_index_dml_test, update_pk_multi_secondaries) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I1 ON T (C1)");
    execute_statement("CREATE INDEX I2 ON T (C2)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("UPDATE T SET C0=2 WHERE C0=1");
    {
        auto m = get_secondary_entries("I1", 10);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
    {
        auto m = get_secondary_entries("I2", 100);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(2));
    }
}

TEST_F(secondary_index_dml_test, update_index_key_multi_secondaries) {
    // update only I1 key, not affecting I2
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I1 ON T (C1)");
    execute_statement("CREATE INDEX I2 ON T (C2)");
    execute_statement("INSERT INTO T VALUES(1,10,100)");
    execute_statement("UPDATE T SET C1=20 WHERE C0=1");
    {
        auto m = get_secondary_entries("I1", 20);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
    {
        auto m = get_secondary_entries("I2", 100);
        ASSERT_EQ(1, m.size());
        EXPECT_EQ(1, m.count(1));
    }
}

TEST_F(secondary_index_dml_test, update_each_secondary_key_including_null_keeps_other_index) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I1 ON T (C1)");
    execute_statement("CREATE INDEX I2 ON T (C2)");
    execute_statement("INSERT INTO T VALUES (1, 10, 100)");
    execute_statement("UPDATE T SET C1=NULL WHERE C0=1");
    EXPECT_TRUE(get_secondary_entries("I1", 10).empty());
    EXPECT_EQ((std::unordered_set<std::int32_t>{1}), get_secondary_entries("I1", std::nullopt));
    EXPECT_EQ((std::unordered_set<std::int32_t>{1}), get_secondary_entries("I2", 100));
    execute_statement("UPDATE T SET C2=200 WHERE C0=1");
    EXPECT_TRUE(get_secondary_entries("I2", 100).empty());
    EXPECT_EQ((std::unordered_set<std::int32_t>{1}), get_secondary_entries("I2", 200));
    EXPECT_EQ((std::unordered_set<std::int32_t>{1}), get_secondary_entries("I1", std::nullopt));
    execute_statement("DELETE FROM T WHERE C0=1");
    EXPECT_TRUE(get_secondary_entries("I1", std::nullopt).empty());
    EXPECT_TRUE(get_secondary_entries("I2", 200).empty());
}

TEST_F(secondary_index_dml_test, insert_or_skip_wont_update_secondary_index_on_duplicate_pk) {
    execute_statement("CREATE TABLE T (C0 INT NOT NULL PRIMARY KEY, C1 INT, C2 INT)");
    execute_statement("CREATE INDEX I ON T (C1)");
    execute_statement("INSERT INTO T VALUES(1,1,1)");

    execute_statement("INSERT IF NOT EXISTS INTO T VALUES(1,10,100)");
    {
        auto entries = utils::get_secondary_entries(
            *get_impl(*db_).kvs_db(),
            *get_impl(*db_).tables()->find_index("T"),
            *get_impl(*db_).tables()->find_index("I"),
            mock::create_nullable_record<kind::int4>(),
            mock::create_nullable_record<kind::int4>());
        ASSERT_EQ(1, entries.size());
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].first);
        EXPECT_EQ((mock::create_nullable_record<kind::int4>(1)), entries[0].second);
    }
}

std::unordered_set<std::int32_t> secondary_index_dml_test::get_secondary_entries(std::string_view index_name, std::optional<std::int32_t> secondary_key) {
    auto table = utils::get_storage_by_index_name("T");
    auto index = utils::get_storage_by_index_name(index_name);
    memory::page_pool pool{};
    memory::lifo_paged_memory_resource resource{&pool};
    {
        basic_record result{create_nullable_record<k::int4, k::int4, k::int4>(0, 0, 0)};
        index_field_mapper mapper{
            {
                {
                    meta::int4_type(),
                    true,
                    result.record_meta()->value_offset(0),
                    result.record_meta()->nullity_offset(0),
                    false,
                    kvs::spec_key_ascending
                },
            },
            {
                {
                    meta::int4_type(),
                    true,
                    result.record_meta()->value_offset(1),
                    result.record_meta()->nullity_offset(1),
                    true,
                    kvs::spec_value
                },
                {
                    meta::int4_type(),
                    true,
                    result.record_meta()->value_offset(2),
                    result.record_meta()->nullity_offset(2),
                    true,
                    kvs::spec_value
                },
            },
            {
                {
                    meta::int4_type(),
                    true,
                    kvs::spec_key_ascending
                },
            },
        };
        std::unordered_set<std::int32_t> ret{};
        {
            data::aligned_buffer buf{};
            auto v = secondary_key.has_value() ? data::any{std::in_place_type<std::int32_t>, *secondary_key} : data::any{};
            kvs::coding_context ctx{};
            if(auto res = utils::encode_any(
                    buf,
                    meta::int4_type(),
                    true,
                    kvs::spec_key_ascending,
                    ctx,
                    {v}
                ); res != status::ok) {
                fail();
            }

            auto tx = wrap(get_impl(*db_).kvs_db()->create_transaction());
            std::unique_ptr<sos::adapter::iterator> it{};
            request_context rctx{};
            if(status::ok != index->content_scan(rctx, *tx->object(), buf, end_point_kind::prefixed_inclusive, buf, end_point_kind::prefixed_inclusive, it)) {
                fail();
            };
            while(status::ok == it->next()) {
                std::string_view key{};
                std::string_view value{};
                if(status::ok != it->read_key(key)) {
                    fail();
                };
                if(status::ok != it->read_value(value)) {
                    fail();
                }
                request_context req_context{};  // to receive error info
                if(status::ok != mapper.process(key, value, result.ref(), *table, *tx->object(), &resource, req_context)) {
                    fail();
                }
                ret.emplace(
                    result.ref().get_value<std::int32_t>(result.record_meta()->value_offset(0))
                );
            }
            it.reset();
            if(status::ok != tx->commit()) {
                fail();
            }
        }
        return ret;
    }
}

}
