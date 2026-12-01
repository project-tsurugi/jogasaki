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
#include <array>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/id.h>
#include <jogasaki/proto/metadata/storage.pb.h>

#include "api_test_base.h"

namespace jogasaki::testing {

class process_local_definition_id_test : public ::testing::Test, public api_test_base {
protected:
    bool to_explain() override { return false; }
    void SetUp() override { db_setup(std::make_shared<configuration>()); }
    void TearDown() override { db_teardown(); }

    std::array<std::uint64_t, 2> ids(std::string_view name) {
        auto index = db_impl()->tables()->find_index(name);
        EXPECT_TRUE(index);
        if (!index || !index->definition_id() || !index->table().definition_id()) {
            ADD_FAILURE() << "missing definition ID";
            return {};
        }
        return {*index->table().definition_id(), *index->definition_id()};
    }

    void expect_no_persisted_definition_ids() {
        std::vector<std::string> names{};
        ASSERT_EQ(status::ok, global::db()->list_storages(names));
        for (auto const& name : names) {
            auto target = global::db()->get_storage(name);
            ASSERT_TRUE(target);
            sharksfin::StorageOptions options{};
            ASSERT_EQ(status::ok, target->get_options(options));
            if (options.payload().empty()) {
                continue;
            }
            proto::metadata::storage::Storage metadata{};
            ASSERT_TRUE(metadata.ParseFromString(std::string{options.payload()}));
            if (!metadata.has_index()) {
                continue;
            }
            EXPECT_EQ(
                proto::metadata::storage::IndexDefinition::DEFINITION_ID_OPTIONAL_NOT_SET,
                metadata.index().definition_id_optional_case());
            if (metadata.index().has_table_definition()) {
                EXPECT_EQ(
                    proto::metadata::storage::TableDefinition::DEFINITION_ID_OPTIONAL_NOT_SET,
                    metadata.index().table_definition().definition_id_optional_case());
            }
        }
    }
};

TEST_F(process_local_definition_id_test, assigns_unique_ids_to_tables_and_indexes) {
    execute_statement("CREATE TABLE A(K BIGINT PRIMARY KEY, V VARCHAR(100))");
    execute_statement("CREATE TABLE B(K INT PRIMARY KEY, V DATE)");
    auto a = ids("A");
    auto b = ids("B");
    execute_statement("CREATE INDEX A_V ON A(V)");

    EXPECT_EQ(a, ids("A"));
    auto secondary = db_impl()->tables()->find_index("A_V");
    ASSERT_TRUE(secondary);
    ASSERT_TRUE(secondary->definition_id());
    EXPECT_EQ(a[0], secondary->table().definition_id());
    EXPECT_EQ(db_impl()->tables()->find_table("A").get(), std::addressof(secondary->table()));
    EXPECT_EQ(5, (std::set<std::uint64_t>{a[0], a[1], b[0], b[1], *secondary->definition_id()}).size());

    std::string plan{};
    explain_statement("SELECT K FROM A WHERE V = 'x'", plan);
    EXPECT_NE(
        std::string::npos,
        plan.find(
            R"("kind":"index","definition_id":)" + std::to_string(*secondary->definition_id()) +
            R"(,"table":"A","simple_name":"A_V")"));
    expect_no_persisted_definition_ids();
}

TEST_F(process_local_definition_id_test, truncate_retains_definition_ids) {
    execute_statement("CREATE TABLE T(K BIGINT PRIMARY KEY, V BIGINT)");
    execute_statement("CREATE INDEX T_V ON T(V)");
    auto table_and_primary = ids("T");
    auto secondary = db_impl()->tables()->find_index("T_V")->definition_id();

    execute_statement("TRUNCATE TABLE T");

    EXPECT_EQ(table_and_primary, ids("T"));
    EXPECT_EQ(secondary, db_impl()->tables()->find_index("T_V")->definition_id());
    EXPECT_EQ(
        db_impl()->tables()->find_table("T").get(),
        std::addressof(db_impl()->tables()->find_index("T_V")->table()));
    expect_no_persisted_definition_ids();
}

TEST_F(process_local_definition_id_test, drop_and_recreate_does_not_reuse_ids) {
    api::statement_handle prepared{};
    ASSERT_EQ(status::ok, db_->prepare("CREATE TABLE T(K BIGINT PRIMARY KEY)", prepared));
    execute_statement(prepared);
    auto before = ids("T");
    execute_statement("DROP TABLE T");
    execute_statement(prepared);
    auto after = ids("T");

    EXPECT_NE(before[0], after[0]);
    EXPECT_NE(before[1], after[1]);
    ASSERT_EQ(status::ok, db_->destroy_statement(prepared));
    expect_no_persisted_definition_ids();
}

TEST_F(process_local_definition_id_test, startup_assigns_ids_without_persisting_them) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP();
    }
    execute_statement("CREATE TABLE T(K BIGINT PRIMARY KEY, V BIGINT)");
    execute_statement("CREATE INDEX T_V ON T(V)");
    expect_no_persisted_definition_ids();

    ASSERT_EQ(status::ok, db_->stop());
    ASSERT_EQ(status::ok, db_->start());

    auto primary = ids("T");
    EXPECT_NE(primary[0], primary[1]);
    auto secondary = db_impl()->tables()->find_index("T_V");
    ASSERT_TRUE(secondary);
    ASSERT_TRUE(secondary->definition_id());
    EXPECT_EQ(primary[0], secondary->table().definition_id());
    EXPECT_NE(primary[1], *secondary->definition_id());
    expect_no_persisted_definition_ids();
}

}  // namespace jogasaki::testing
