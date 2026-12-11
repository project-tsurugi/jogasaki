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
#pragma once

namespace jogasaki::dispatch {

/**
 * @brief event received while processing a data dispatch request
 */
enum class dds_execution_event {
    analysis_requested,
    analysis_succeeded,
    execution_requested,
    transaction_started,
    transfer_prepared,
    execution_succeeded,
    final_response_succeeded,
    commit_succeeded,
    failed,
    cancelled,
};

/**
 * @brief current state of a data dispatch request
 */
enum class dds_execution_status {
    created,
    analyzing,
    ready,
    starting_transaction,
    preparing_transfer,
    executing,
    waiting_for_final_response,
    committing,
    succeeded,
    failed,
    cancelled,
};

/**
 * @brief action produced by a data dispatch state transition
 */
enum class dds_execution_action {
    none,
    request_analysis,
    report_analysis,
    begin_transaction,
    prepare_transfer,
    start_execution,
    finish_transfer,
    request_commit,
    terminate_failed,
    terminate_cancelled,
    report_succeeded,
};

/**
 * @brief reduces data dispatch events into ordered DDS actions
 * @details The caller must serialize calls and execute each returned action at most once. The reducer deliberately
 * does not own communication, transactions, timers, or locks. Cleanup acknowledgements do not contribute to the
 * terminal result.
 */
class dds_execution_state {
public:
    /**
     * @brief returns the current execution status
     * @return the current execution status
     */
    [[nodiscard]] dds_execution_status status() const noexcept;

    /**
     * @brief applies an execution event
     * @param event the event to apply
     * @return the next action, or `none` for an out-of-order or late event
     */
    dds_execution_action apply(dds_execution_event event) noexcept;

private:
    [[nodiscard]] bool terminal() const noexcept;
    dds_execution_action fail() noexcept;
    dds_execution_action cancel() noexcept;

    dds_execution_status status_{dds_execution_status::created};
};

}  // namespace jogasaki::dispatch
