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
 * @brief event received while executing a data dispatch request
 */
enum class dds_execution_event {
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
    request_commit,
    request_abort_and_report_failed,
    request_abort_and_report_cancelled,
    report_succeeded,
    report_failed,
    report_cancelled,
};

/**
 * @brief reduces data dispatch completion events into actions and a terminal result
 * @details The caller must serialize calls to this object and execute each returned action at most once.
 * Remote cleanup acknowledgements do not contribute to this state. In particular, successful dispatch requires
 * SQL execution and data transfer, the scratchpad final response, and transaction commit, in this order.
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
     * @return the action to execute, or `none` for an out-of-order or late event
     * @details Failure or cancellation requests abort only before commit has been requested. Once the result is
     * terminal, later events are ignored.
     */
    dds_execution_action apply(dds_execution_event event) noexcept;

private:
    [[nodiscard]] bool terminal() const noexcept;
    dds_execution_action fail() noexcept;
    dds_execution_action cancel() noexcept;

    dds_execution_status status_{dds_execution_status::executing};
};

}  // namespace jogasaki::dispatch
