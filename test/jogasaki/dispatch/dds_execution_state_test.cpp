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
#include <gtest/gtest.h>

#include <jogasaki/dispatch/dds_execution_state.h>

namespace jogasaki::dispatch {

class dds_execution_state_test : public ::testing::Test {};

TEST_F(dds_execution_state_test, succeeds_after_execution_final_response_and_commit) {
    dds_execution_state state{};

    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));
    EXPECT_EQ(dds_execution_status::waiting_for_final_response, state.status());
    EXPECT_EQ(dds_execution_action::request_commit, state.apply(dds_execution_event::final_response_succeeded));
    EXPECT_EQ(dds_execution_status::committing, state.status());
    EXPECT_EQ(dds_execution_action::report_succeeded, state.apply(dds_execution_event::commit_succeeded));
    EXPECT_EQ(dds_execution_status::succeeded, state.status());
}

TEST_F(dds_execution_state_test, rejects_out_of_order_success_events) {
    dds_execution_state state{};

    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::final_response_succeeded));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
    EXPECT_EQ(dds_execution_status::executing, state.status());
}

TEST_F(dds_execution_state_test, failure_before_commit_requests_abort_once) {
    dds_execution_state state{};
    ASSERT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));

    EXPECT_EQ(dds_execution_action::request_abort_and_report_failed, state.apply(dds_execution_event::failed));
    EXPECT_EQ(dds_execution_status::failed, state.status());
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::failed));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
}

TEST_F(dds_execution_state_test, cancellation_before_commit_requests_abort_once) {
    dds_execution_state state{};

    EXPECT_EQ(dds_execution_action::request_abort_and_report_cancelled, state.apply(dds_execution_event::cancelled));
    EXPECT_EQ(dds_execution_status::cancelled, state.status());
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::cancelled));
}

TEST_F(dds_execution_state_test, failure_after_commit_request_does_not_request_abort) {
    dds_execution_state state{};
    ASSERT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));
    ASSERT_EQ(dds_execution_action::request_commit, state.apply(dds_execution_event::final_response_succeeded));

    EXPECT_EQ(dds_execution_action::report_failed, state.apply(dds_execution_event::failed));
    EXPECT_EQ(dds_execution_status::failed, state.status());
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
}

TEST_F(dds_execution_state_test, duplicate_final_response_does_not_request_commit_twice) {
    dds_execution_state state{};
    ASSERT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));

    EXPECT_EQ(dds_execution_action::request_commit, state.apply(dds_execution_event::final_response_succeeded));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::final_response_succeeded));
    EXPECT_EQ(dds_execution_status::committing, state.status());
}

TEST_F(dds_execution_state_test, cancellation_after_commit_request_does_not_request_abort) {
    dds_execution_state state{};
    ASSERT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));
    ASSERT_EQ(dds_execution_action::request_commit, state.apply(dds_execution_event::final_response_succeeded));

    EXPECT_EQ(dds_execution_action::report_cancelled, state.apply(dds_execution_event::cancelled));
    EXPECT_EQ(dds_execution_status::cancelled, state.status());
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
}

TEST_F(dds_execution_state_test, terminal_success_ignores_late_failure_and_cancellation) {
    dds_execution_state state{};
    ASSERT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_succeeded));
    ASSERT_EQ(dds_execution_action::request_commit, state.apply(dds_execution_event::final_response_succeeded));
    ASSERT_EQ(dds_execution_action::report_succeeded, state.apply(dds_execution_event::commit_succeeded));

    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::failed));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::cancelled));
    EXPECT_EQ(dds_execution_status::succeeded, state.status());
}

}  // namespace jogasaki::dispatch
