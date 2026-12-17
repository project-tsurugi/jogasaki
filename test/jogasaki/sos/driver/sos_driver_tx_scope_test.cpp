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
#include <stdexcept>
#include <gtest/gtest.h>

#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>

namespace jogasaki::sos::driver {

// tests for the block entries held by tx_scope and request_scope (no storage access)
class sos_driver_tx_scope_test : public ::testing::Test {
public:
    std::shared_ptr<instance> inst_{std::make_shared<instance>(1, nullptr)};  //NOLINT
};

TEST_F(sos_driver_tx_scope_test, committed_keeps_created_entry) {
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
        EXPECT_EQ(1, e->lock_.load());
        EXPECT_EQ(1, e->refs_.load());
    }
    EXPECT_EQ(0, e->lock_.load());
    EXPECT_EQ(1, e->refs_.load());
    txs->notify_end_transaction(true);
    ASSERT_TRUE(inst_->has_entry(1));
    EXPECT_EQ(0, e->refs_.load());
}

TEST_F(sos_driver_tx_scope_test, not_committed_removes_created_entry) {
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    }
    EXPECT_EQ(1, e->refs_.load());
    txs->notify_end_transaction(false);
    EXPECT_FALSE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, not_committed_keeps_existing_entry) {
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
    }
    txs->notify_end_transaction(false);
    ASSERT_TRUE(inst_->has_entry(1));
    EXPECT_EQ(0, e->refs_.load());
}

TEST_F(sos_driver_tx_scope_test, references_released_before_destruction) {
    // the references are released on the notification, without waiting for the destruction of tx_scope
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    auto* e2 = inst_->find_or_create_entry(2);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));  // locking again does nothing
    }
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));  // same block from another statement
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 2, false));
    }
    EXPECT_EQ(1, e->refs_.load());
    EXPECT_EQ(1, e2->refs_.load());
    txs->notify_end_transaction(false);
    EXPECT_EQ(0, e->refs_.load());
    EXPECT_EQ(0, e2->refs_.load());
}

TEST_F(sos_driver_tx_scope_test, second_notification_does_nothing) {
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    }
    txs->notify_end_transaction(true);
    txs->notify_end_transaction(false);
    ASSERT_TRUE(inst_->has_entry(1));
    EXPECT_EQ(0, e->refs_.load());
    txs.reset();
    EXPECT_TRUE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, destruction_without_notification) {
    // treated as not committed
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    }
    EXPECT_EQ(1, e->refs_.load());
    txs.reset();
    EXPECT_FALSE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, request_scope_outlives_notification) {
    // the request scope of the finished statement may remain after the notification
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    auto rs = txs->create_request_scope();
    ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
    txs->notify_end_transaction(true);
    EXPECT_EQ(0, e->refs_.load());
    EXPECT_EQ(1, e->lock_.load());
    rs.reset();
    EXPECT_EQ(0, e->lock_.load());
}

TEST_F(sos_driver_tx_scope_test, not_committed_removes_created_entry_locked_by_statement) {
    // the transaction may end while the statement holds the lock, e.g. aborted on an error of the statement
    auto txs = create_tx_scope();
    inst_->find_or_create_entry(1);
    auto rs = txs->create_request_scope();
    ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    txs->notify_end_transaction(false);
    EXPECT_TRUE(inst_->has_entry(1));
    rs.reset();
    EXPECT_FALSE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, not_committed_removes_created_entry_locked_by_later_statement) {
    // the later statement locks the block created by the former statement with created = false
    auto txs = create_tx_scope();
    inst_->find_or_create_entry(1);
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    }
    auto rs = txs->create_request_scope();
    ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
    txs->notify_end_transaction(false);
    EXPECT_TRUE(inst_->has_entry(1));
    rs.reset();
    EXPECT_FALSE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, committed_keeps_created_entry_locked_by_statement) {
    auto txs = create_tx_scope();
    inst_->find_or_create_entry(1);
    auto rs = txs->create_request_scope();
    ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, true));
    txs->notify_end_transaction(true);
    rs.reset();
    EXPECT_TRUE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, not_committed_keeps_existing_entry_locked_by_statement) {
    auto txs = create_tx_scope();
    inst_->find_or_create_entry(1);
    auto rs = txs->create_request_scope();
    ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
    txs->notify_end_transaction(false);
    rs.reset();
    EXPECT_TRUE(inst_->has_entry(1));
}

TEST_F(sos_driver_tx_scope_test, reference_after_notification) {
    // should not happen since the statements of the transaction finish before its end
    auto txs = create_tx_scope();
    auto* e = inst_->find_or_create_entry(1);
    txs->notify_end_transaction(true);
    EXPECT_THROW(txs->add_reference(inst_, 1, e, false), std::logic_error);
    EXPECT_EQ(0, e->refs_.load());
}

TEST_F(sos_driver_tx_scope_test, exclusive_committed_becomes_tombstone) {
    auto txs = create_tx_scope();
    ASSERT_EQ(status::ok, txs->lock_exclusive(inst_, 1));
    ASSERT_EQ(status::ok, txs->lock_exclusive(inst_, 1));  // locking again does nothing
    auto* e = inst_->find_or_create_entry(1);
    EXPECT_EQ(block_entry::exclusive_bit, e->lock_.load());
    EXPECT_TRUE(inst_->reclaim_targets().empty());
    txs->notify_end_transaction(true);
    EXPECT_EQ(block_entry::tombstone_bit, e->lock_.load());
    ASSERT_EQ(1, inst_->reclaim_targets().size());
    EXPECT_EQ(1, inst_->reclaim_targets()[0]);

    // tombstone accepts neither shared nor exclusive lock
    auto txs2 = create_tx_scope();
    {
        auto rs = txs2->create_request_scope();
        EXPECT_EQ(status::err_missing_operation_target, rs->lock_shared(inst_, 1, false));
    }
    EXPECT_EQ(status::err_missing_operation_target, txs2->lock_exclusive(inst_, 1));
    EXPECT_EQ(0, e->refs_.load());
}

TEST_F(sos_driver_tx_scope_test, exclusive_not_committed_is_released) {
    auto txs = create_tx_scope();
    ASSERT_EQ(status::ok, txs->lock_exclusive(inst_, 1));
    auto* e = inst_->find_or_create_entry(1);
    txs.reset();
    EXPECT_EQ(0, e->lock_.load());
    EXPECT_TRUE(inst_->has_entry(1));
    EXPECT_TRUE(inst_->reclaim_targets().empty());
}

TEST_F(sos_driver_tx_scope_test, exclusive_conflicts_with_shared) {
    auto txs = create_tx_scope();
    auto txs2 = create_tx_scope();
    {
        auto rs = txs->create_request_scope();
        ASSERT_EQ(status::ok, rs->lock_shared(inst_, 1, false));
        // a running statement blocks DROP PARTITION
        EXPECT_EQ(status::err_illegal_operation, txs2->lock_exclusive(inst_, 1));
    }
    // the reference after the statement does not block DROP PARTITION
    ASSERT_EQ(status::ok, txs2->lock_exclusive(inst_, 1));
    {
        // DROP PARTITION blocks the statements
        auto rs = txs->create_request_scope();
        EXPECT_EQ(status::err_illegal_operation, rs->lock_shared(inst_, 1, false));
    }
    // other transaction can't lock it either
    auto txs3 = create_tx_scope();
    EXPECT_EQ(status::err_illegal_operation, txs3->lock_exclusive(inst_, 1));
}

TEST_F(sos_driver_tx_scope_test, exclusive_after_notification) {
    auto txs = create_tx_scope();
    txs->notify_end_transaction(true);
    EXPECT_EQ(status::err_inactive_transaction, txs->lock_exclusive(inst_, 1));
}

}  // namespace jogasaki::sos::driver
