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
#include "dds_execution_state.h"

namespace jogasaki::dispatch {

dds_execution_status dds_execution_state::status() const noexcept {
    return status_;
}

dds_execution_action dds_execution_state::apply(dds_execution_event event) noexcept {
    if (terminal()) {
        return dds_execution_action::none;
    }
    switch (event) {
        case dds_execution_event::execution_succeeded:
            if (status_ == dds_execution_status::executing) {
                status_ = dds_execution_status::waiting_for_final_response;
            }
            return dds_execution_action::none;
        case dds_execution_event::final_response_succeeded:
            if (status_ == dds_execution_status::waiting_for_final_response) {
                status_ = dds_execution_status::committing;
                return dds_execution_action::request_commit;
            }
            return dds_execution_action::none;
        case dds_execution_event::commit_succeeded:
            if (status_ == dds_execution_status::committing) {
                status_ = dds_execution_status::succeeded;
                return dds_execution_action::report_succeeded;
            }
            return dds_execution_action::none;
        case dds_execution_event::failed:
            return fail();
        case dds_execution_event::cancelled:
            return cancel();
    }
    return dds_execution_action::none;
}

bool dds_execution_state::terminal() const noexcept {
    return status_ == dds_execution_status::succeeded ||
           status_ == dds_execution_status::failed ||
           status_ == dds_execution_status::cancelled;
}

dds_execution_action dds_execution_state::fail() noexcept {
    auto const abort_required = status_ != dds_execution_status::committing;
    status_ = dds_execution_status::failed;
    return abort_required
        ? dds_execution_action::request_abort_and_report_failed
        : dds_execution_action::report_failed;
}

dds_execution_action dds_execution_state::cancel() noexcept {
    auto const abort_required = status_ != dds_execution_status::committing;
    status_ = dds_execution_status::cancelled;
    return abort_required
        ? dds_execution_action::request_abort_and_report_cancelled
        : dds_execution_action::report_cancelled;
}

}  // namespace jogasaki::dispatch
