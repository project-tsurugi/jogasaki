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
// dropping partitions of partitioned tables through the SoS driver

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <gtest/gtest.h>

#include <takatori/decimal/triple.h>
#include <takatori/scalar/comparison_operator.h>
#include <takatori/statement/details/partition_criteria.h>
#include <takatori/statement/details/partition_key_element.h>
#include <takatori/value/decimal.h>
#include <takatori/value/int.h>
#include <yugawara/binding/factory.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/api/transaction_handle_internal.h>
#include <jogasaki/configuration.h>
#include <jogasaki/data/any.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/kvs/coding_context.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/id.h>
#include <jogasaki/kvs/writable_stream.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/adapter.h>
#include <jogasaki/sos/adapter/partitioned.h>
#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/surrogate_id_utils.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;
using namespace jogasaki::mock;

class sql_partitioned_drop_test :
    public ::testing::Test,
    public api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        cfg_ = std::make_shared<configuration>();
        cfg_->enable_partitioned_table(true);
        // the tests reclaim the dropped partitions explicitly unless the maintenance thread is used
        cfg_->enable_maintenance_thread(use_maintenance_thread());
        cfg_->maintenance_interval_ms(10);
        // LTX does not cover the child storages, so use OCC by default
        utils::set_global_tx_option(utils::create_tx_option{false, true});
        db_setup(cfg_);
        execute_statement("CREATE TABLE p (d INT, s INT, v INT, PRIMARY KEY(d, s)) PARTITION BY RANGE (d)");
        execute_statement("INSERT INTO p VALUES (10, 1, 101), (10, 2, 102), (20, 1, 201), (30, 1, 301), (40, 1, 401)");
    }

    void TearDown() override {
        db_teardown();
        utils::set_global_tx_option(utils::create_tx_option{});
    }

    virtual bool use_maintenance_thread() {
        return false;
    }

    static std::shared_ptr<sos::driver::instance> instance() {
        auto e = global::storage_manager()->find_by_name("p");
        auto ctrl = global::storage_manager()->find_entry(*e);
        return sos::adapter::global_registry().find(ctrl->derived_storage_key())->instance_;
    }

    // the blockid of the partition key value d
    static std::string blockid(std::int32_t d) {
        std::string buf(16, '\0');
        kvs::writable_stream s{buf.data(), buf.size()};
        kvs::coding_context ctx{};
        auto res = kvs::encode(
            data::any{std::in_place_type<std::int32_t>, d},
            meta::field_type{meta::field_enum_tag<meta::field_type_kind::int4>},
            kvs::spec_key_ascending,
            ctx,
            s
        );
        EXPECT_EQ(status::ok, res);
        buf.resize(s.size());
        return buf;
    }

    static sos::driver::block_range point(std::int32_t d) {
        return {blockid(d), kvs::end_point_kind::inclusive, blockid(d), kvs::end_point_kind::inclusive};
    }

    static status drop(api::transaction_handle tx, std::vector<sos::driver::block_range> const& ranges) {
        auto tctx = api::get_transaction_context(tx);
        return instance()->drop_blocks(tctx->sos_tx_scope(), *tctx->object(), ranges);
    }

    using criteria_type = takatori::statement::details::partition_criteria;
    using predicate_type = takatori::statement::details::partition_key_element::predicate_type;
    using op = takatori::scalar::comparison_operator;

    // the criteria for the partition key column d
    static criteria_type criteria(std::vector<predicate_type> predicates) {
        std::vector<takatori::statement::details::partition_key_element> elements{};
        elements.emplace_back(yugawara::binding::factory{}.stream_variable("d"), "d", std::move(predicates));
        return criteria_type{std::move(elements)};
    }

    static status drop_partitions(
        api::transaction_handle tx,
        std::vector<criteria_type> const& criteria,
        std::string_view table = "p"
    ) {
        request_context rctx{};
        rctx.transaction(api::get_transaction_context(tx));
        auto e = global::storage_manager()->find_by_name(table);
        auto ctrl = global::storage_manager()->find_entry(*e);
        return sos::adapter::drop_partitions(rctx, ctrl->derived_storage_key(), criteria);
    }

    // commit the transaction, notifying the end of the transaction to the SoS transaction scope
    static status commit(api::transaction_handle tx) {
        return tx.commit();
    }

    std::size_t count(std::string_view where = {}) {
        std::vector<basic_record> result{};
        execute_query("SELECT * FROM p" + std::string{where}, result);
        return result.size();
    }

    // number of the child storages of the table
    static std::size_t child_storages() {
        return child_storages(instance()->storage_key());
    }

    // number of the child storages of the management table
    static std::size_t child_storages(std::string_view management_key) {
        std::vector<std::string> names{};
        EXPECT_EQ(status::ok, global::db()->list_storages(names));
        std::string prefix{management_key};
        return std::count_if(names.begin(), names.end(), [&](auto const& n) {
            return n.size() == prefix.size() + sizeof(std::uint64_t) && n.compare(0, prefix.size(), prefix) == 0;
        });
    }

    void restart() {
        ASSERT_EQ(status::ok, db_->stop());
        ASSERT_EQ(status::ok, db_->start());
    }

    std::shared_ptr<configuration> cfg_{};  //NOLINT
};

TEST_F(sql_partitioned_drop_test, drop_and_commit) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(3, count());
    EXPECT_EQ(0, count(" WHERE d = 10"));
    ASSERT_EQ(1, instance()->reclaim_targets().size());
    ASSERT_EQ(status::ok, instance()->reclaim());
    EXPECT_TRUE(instance()->reclaim_targets().empty());
    EXPECT_EQ(3, child_storages());
}

TEST_F(sql_partitioned_drop_test, drop_range) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {{blockid(15), kvs::end_point_kind::inclusive, blockid(30), kvs::end_point_kind::inclusive}}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(3, count());
    EXPECT_EQ(2, count(" WHERE d = 10"));
    EXPECT_EQ(1, count(" WHERE d = 40"));
    EXPECT_EQ(2, instance()->reclaim_targets().size());
}

TEST_F(sql_partitioned_drop_test, drop_nothing) {
    // no partition in the range is not an error
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(15)}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(5, count());
    EXPECT_TRUE(instance()->reclaim_targets().empty());
}

TEST_F(sql_partitioned_drop_test, drop_and_abort) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    ASSERT_EQ(status::ok, tx->abort());
    EXPECT_EQ(5, count());
    EXPECT_TRUE(instance()->reclaim_targets().empty());
    // the exclusive lock is released
    execute_statement("INSERT INTO p VALUES (10, 3, 103)");
    EXPECT_EQ(3, count(" WHERE d = 10"));
}

TEST_F(sql_partitioned_drop_test, dml_while_dropping) {
    // DML on the partition locked by uncommitted DROP PARTITION fails
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    auto tx2 = utils::create_transaction(*db_);
    test_stmt_err(
        "SELECT * FROM p WHERE d = 10 AND s = 1",
        *tx2,
        error_code::sql_execution_exception,
        "DML operation was blocked by DROP PARTITION operation on the partition"
    );
    ASSERT_EQ(status::ok, commit(*tx));
}

TEST_F(sql_partitioned_drop_test, drop_while_statement_running) {
    // DROP PARTITION on the partition used by a running statement fails
    auto tx = utils::create_transaction(*db_);
    auto tctx = api::get_transaction_context(*tx);
    auto rs = tctx->sos_tx_scope().create_request_scope();
    auto inst = instance();
    std::unique_ptr<sos::driver::iterator> it{};
    sos::driver::scan_range range{point(10)};
    ASSERT_EQ(status::ok, inst->content_scan(*rs, *tctx->object(), range, it, 0, {}));
    auto tx2 = utils::create_transaction(*db_);
    EXPECT_EQ(status::err_illegal_operation, drop(*tx2, {point(10)}));
    ASSERT_EQ(status::ok, tx2->abort());
    it.reset();
    rs.reset();
    ASSERT_EQ(status::ok, commit(*tx));
}

TEST_F(sql_partitioned_drop_test, reached_tombstone) {
    // the transaction reading the snapshot before DROP PARTITION committed reaches the tombstone
    // (OCC reads the latest rows, so it finds no row and fails on the commit instead)
    auto tx = utils::create_transaction(*db_, true, false);
    {
        // read the partition in a statement, which keeps the reference until the end of tx
        std::vector<basic_record> result{};
        execute_query("SELECT * FROM p WHERE d = 20", *tx, result);
        ASSERT_EQ(1, result.size());
    }
    auto tx2 = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx2, {point(20)}));
    ASSERT_EQ(status::ok, commit(*tx2));

    // referenced by tx, so the child storage is not reclaimed
    ASSERT_EQ(status::ok, instance()->reclaim());
    EXPECT_EQ(1, instance()->reclaim_targets().size());
    EXPECT_EQ(4, child_storages());

    // the next statement of tx reaches the tombstone
    test_stmt_err(
        "SELECT * FROM p WHERE d = 20 AND s = 1",
        *tx,
        error_code::sql_execution_exception,
        "DML operation accessed the partition dropped by DROP PARTITION operation"
    );

    // the reference is released by the abort, then the child storage is reclaimed
    ASSERT_EQ(status::ok, instance()->reclaim());
    EXPECT_TRUE(instance()->reclaim_targets().empty());
    EXPECT_EQ(3, child_storages());
}

TEST_F(sql_partitioned_drop_test, drop_same_partition_twice) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10), point(10)}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(1, instance()->reclaim_targets().size());
}

TEST_F(sql_partitioned_drop_test, concurrent_drop) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    auto tx2 = utils::create_transaction(*db_);
    EXPECT_EQ(status::err_illegal_operation, drop(*tx2, {point(10)}));
    ASSERT_EQ(status::ok, tx2->abort());
    ASSERT_EQ(status::ok, commit(*tx));
}

TEST_F(sql_partitioned_drop_test, drop_partitions) {
    // (d = 10) OR (d > 20.5 AND d < 40)
    std::vector<criteria_type> c{};
    c.emplace_back(criteria({{op::equal, std::make_shared<takatori::value::int4>(10)}}));
    c.emplace_back(criteria({
        {op::greater, std::make_shared<takatori::value::decimal>(takatori::decimal::triple{"20.5"})},
        {op::less, std::make_shared<takatori::value::int4>(40)},
    }));
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop_partitions(*tx, c));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(2, count());
    EXPECT_EQ(1, count(" WHERE d = 20"));
    EXPECT_EQ(1, count(" WHERE d = 40"));
    sos::adapter::reclaim_partitions();
    EXPECT_EQ(2, child_storages());
}

TEST_F(sql_partitioned_drop_test, drop_partitions_out_of_range) {
    // d < 3000000000 holds for all rows, and d > 3000000000 for none
    auto large = std::make_shared<takatori::value::int8>(3000000000);
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop_partitions(*tx, {criteria({{op::greater, large}})}));
    ASSERT_EQ(status::ok, drop_partitions(*tx, {criteria({{op::less, large}})}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(0, count());
    sos::adapter::reclaim_partitions();
    EXPECT_EQ(0, child_storages());
}

TEST_F(sql_partitioned_drop_test, drop_partitions_no_match) {
    // d = 20.5 has no partitions
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop_partitions(*tx, {criteria({
        {op::equal, std::make_shared<takatori::value::decimal>(takatori::decimal::triple{"20.5"})}
    })}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(5, count());
}

TEST_F(sql_partitioned_drop_test, drop_partitions_not_partitioned) {
    execute_statement("CREATE TABLE t (c0 INT PRIMARY KEY)");
    auto tx = utils::create_transaction(*db_);
    auto c = criteria({{op::equal, std::make_shared<takatori::value::int4>(1)}});
    EXPECT_EQ(status::not_found, drop_partitions(*tx, {c}, "t"));
    ASSERT_EQ(status::ok, tx->abort());
}

TEST_F(sql_partitioned_drop_test, orphan_after_drop_partition) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP() << "jogasaki-memory doesn't support recovery";
    }
    // stop before reclaiming the dropped partition
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    ASSERT_EQ(status::ok, commit(*tx));
    EXPECT_EQ(4, child_storages());
    restart();
    EXPECT_EQ(3, child_storages());
    EXPECT_EQ(3, count());

    // the partition is created again without colliding with the existing ones
    execute_statement("INSERT INTO p VALUES (10, 1, 1)");
    EXPECT_EQ(1, count(" WHERE d = 10"));
    EXPECT_EQ(4, child_storages());
    restart();
    EXPECT_EQ(4, count());
    EXPECT_EQ(4, child_storages());
}

TEST_F(sql_partitioned_drop_test, orphan_of_dropped_table) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP() << "jogasaki-memory doesn't support recovery";
    }
    // stop before the maintenance thread deletes the table
    std::string key{instance()->storage_key()};
    execute_statement("DROP TABLE p");
    EXPECT_EQ(4, child_storages(key));
    restart();
    EXPECT_EQ(0, child_storages(key));
}

TEST_F(sql_partitioned_drop_test, orphan_without_management_table) {
    if (kvs::implementation_id() == "memory") {
        GTEST_SKIP() << "jogasaki-memory doesn't support recovery";
    }
    auto missing = utils::to_big_endian(1ULL << 40U);
    ASSERT_TRUE(global::db()->create_storage(missing + utils::to_big_endian(1), {}));
    // other storages are not child storages even if they have the same length
    std::string other{"0123456789abcdef"};
    ASSERT_TRUE(global::db()->create_storage(other, {}));
    restart();
    EXPECT_EQ(0, child_storages(missing));
    EXPECT_EQ(4, child_storages());
    auto stg = global::db()->get_storage(other);
    ASSERT_TRUE(stg);
    EXPECT_EQ(status::ok, stg->delete_storage());
}

class sql_partitioned_drop_maintenance_test : public sql_partitioned_drop_test {
public:
    bool use_maintenance_thread() override {
        return true;
    }
};

TEST_F(sql_partitioned_drop_maintenance_test, reclaimed_by_maintenance_thread) {
    auto tx = utils::create_transaction(*db_);
    ASSERT_EQ(status::ok, drop(*tx, {point(10)}));
    ASSERT_EQ(status::ok, commit(*tx));
    for(std::size_t i = 0; i < 500 && child_storages() != 3; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds{10});
    }
    EXPECT_EQ(3, child_storages());
    EXPECT_TRUE(instance()->reclaim_targets().empty());
}

}  // namespace jogasaki::testing
