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

#include <vector>

#include <jogasaki/dispatch/dds_execution_state.h>

namespace jogasaki::dispatch {

class dds_execution_state_test : public ::testing::Test {};

TEST_F(dds_execution_state_test, completes_analysis_execution_transfer_and_commit_in_order) {
    dds_execution_state state{};

    EXPECT_EQ(dds_execution_action::request_analysis, state.apply(dds_execution_event::analysis_requested));
    EXPECT_EQ(dds_execution_action::report_analysis, state.apply(dds_execution_event::analysis_succeeded));
    EXPECT_EQ(dds_execution_action::begin_transaction, state.apply(dds_execution_event::execution_requested));
    EXPECT_EQ(dds_execution_action::prepare_transfer, state.apply(dds_execution_event::transaction_started));
    EXPECT_EQ(dds_execution_action::start_execution, state.apply(dds_execution_event::transfer_prepared));
    EXPECT_EQ(dds_execution_action::finish_transfer, state.apply(dds_execution_event::execution_succeeded));
    EXPECT_EQ(
        dds_execution_action::request_commit,
        state.apply(dds_execution_event::final_response_succeeded));
    EXPECT_EQ(dds_execution_action::report_succeeded, state.apply(dds_execution_event::commit_succeeded));
    EXPECT_EQ(dds_execution_status::succeeded, state.status());
}

TEST_F(dds_execution_state_test, rejects_out_of_order_success_events) {
    dds_execution_state state{};

    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::analysis_succeeded));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::execution_requested));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::commit_succeeded));
    EXPECT_EQ(dds_execution_status::created, state.status());
}

TEST_F(dds_execution_state_test, fails_from_each_nonterminal_phase) {
    for (auto const& prefix : {
             std::vector<dds_execution_event>{},
             std::vector{dds_execution_event::analysis_requested},
             std::vector{dds_execution_event::analysis_requested, dds_execution_event::analysis_succeeded},
             std::vector{
                 dds_execution_event::analysis_requested,
                 dds_execution_event::analysis_succeeded,
                 dds_execution_event::execution_requested},
         }) {
        dds_execution_state state{};
        for (auto event : prefix) {
            static_cast<void>(state.apply(event));
        }
        EXPECT_EQ(dds_execution_action::terminate_failed, state.apply(dds_execution_event::failed));
        EXPECT_EQ(dds_execution_status::failed, state.status());
    }
}

TEST_F(dds_execution_state_test, cancels_from_active_phase) {
    dds_execution_state state{};
    static_cast<void>(state.apply(dds_execution_event::analysis_requested));

    EXPECT_EQ(dds_execution_action::terminate_cancelled, state.apply(dds_execution_event::cancelled));
    EXPECT_EQ(dds_execution_status::cancelled, state.status());
}

TEST_F(dds_execution_state_test, ignores_events_after_terminal_result) {
    dds_execution_state state{};
    static_cast<void>(state.apply(dds_execution_event::failed));

    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::analysis_requested));
    EXPECT_EQ(dds_execution_action::none, state.apply(dds_execution_event::cancelled));
    EXPECT_EQ(dds_execution_status::failed, state.status());
}

}  // namespace jogasaki::dispatch
