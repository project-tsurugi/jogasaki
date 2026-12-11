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
#include "dds_execution_driver.h"

#include <utility>

namespace jogasaki::dispatch {

dds_execution_driver::dds_execution_driver(dds_execution_runtime& runtime) noexcept :
    runtime_(runtime)
{
    runtime_.event_listener(this);
}

dds_execution_driver::~dds_execution_driver() {
    runtime_.event_listener(nullptr);
}

bool dds_execution_driver::analyze(dds_analysis_request request) noexcept {
    if (state_.status() != dds_execution_status::created) {
        return false;
    }
    analysis_request_.emplace(std::move(request));
    apply(dds_execution_event::analysis_requested);
    return true;
}

void dds_execution_driver::analysis_succeeded(dds_distribution_metadata metadata) noexcept {
    if (state_.status() != dds_execution_status::analyzing) {
        return;
    }
    metadata_.emplace(std::move(metadata));
    apply(dds_execution_event::analysis_succeeded);
}

bool dds_execution_driver::execute(dds_execution_request request) noexcept {
    if (state_.status() != dds_execution_status::ready) {
        return false;
    }
    execution_request_.emplace(std::move(request));
    apply(dds_execution_event::execution_requested);
    return true;
}

void dds_execution_driver::notify(dds_execution_event event) noexcept {
    switch (event) {
        case dds_execution_event::transaction_started:
            if (state_.status() == dds_execution_status::failed || state_.status() == dds_execution_status::cancelled) {
                // The job terminated while the transaction was being started. The transaction is not shared with
                // any session, so nobody else releases it.
                runtime_.request_abort();
                return;
            }
            apply(event);
            return;
        case dds_execution_event::transfer_prepared:
        case dds_execution_event::execution_succeeded:
        case dds_execution_event::final_response_succeeded:
        case dds_execution_event::commit_succeeded:
            apply(event);
            return;
        case dds_execution_event::analysis_requested:
        case dds_execution_event::analysis_succeeded:
        case dds_execution_event::execution_requested:
        case dds_execution_event::failed:
        case dds_execution_event::cancelled:
            return;
    }
}

void dds_execution_driver::fail(std::string diagnostic) noexcept {
    if (!diagnostic.empty() && diagnostic_.empty()) {
        diagnostic_ = std::move(diagnostic);
    }
    apply(dds_execution_event::failed);
}

void dds_execution_driver::cancel() noexcept {
    apply(dds_execution_event::cancelled);
}

dds_execution_status dds_execution_driver::status() const noexcept {
    return state_.status();
}

void dds_execution_driver::apply(dds_execution_event event) noexcept {
    perform(state_.apply(event));
}

void dds_execution_driver::perform(dds_execution_action action) noexcept {
    switch (action) {
        case dds_execution_action::none:
            return;
        case dds_execution_action::request_analysis:
            runtime_.analyze(*analysis_request_);
            return;
        case dds_execution_action::report_analysis:
            runtime_.report_analysis(*metadata_);
            return;
        case dds_execution_action::begin_transaction:
            runtime_.begin_transaction(execution_request_->transaction_options);
            return;
        case dds_execution_action::prepare_transfer:
            transaction_started_ = true;
            runtime_.prepare_transfer(execution_request_->transfer_ticket, *metadata_);
            return;
        case dds_execution_action::start_execution:
            transfer_opened_ = true;
            execution_started_ = true;
            runtime_.start_execution(execution_request_->user);
            return;
        case dds_execution_action::finish_transfer:
            execution_started_ = false;
            runtime_.finish_transfer();
            return;
        case dds_execution_action::request_commit:
            runtime_.close_transfer();
            transfer_opened_ = false;
            commit_requested_ = true;
            runtime_.request_commit();
            return;
        case dds_execution_action::terminate_failed:
            terminate(dds_execution_result::failed);
            return;
        case dds_execution_action::terminate_cancelled:
            terminate(dds_execution_result::cancelled);
            return;
        case dds_execution_action::report_succeeded:
            transaction_started_ = false;
            runtime_.report(dds_execution_result::succeeded, {});
            return;
    }
}

void dds_execution_driver::terminate(dds_execution_result result) noexcept {
    if (!commit_requested_) {
        runtime_.stop();
        execution_started_ = false;
        if (transfer_opened_) {
            runtime_.close_transfer();
            transfer_opened_ = false;
        }
        if (transaction_started_) {
            runtime_.request_abort();
            transaction_started_ = false;
        }
    }
    runtime_.report(result, diagnostic_);
}

}  // namespace jogasaki::dispatch
