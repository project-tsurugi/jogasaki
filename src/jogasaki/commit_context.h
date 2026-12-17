/*
 * Copyright 2018-2024 Project Tsurugi.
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

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include <jogasaki/error/error_info.h>
#include <jogasaki/commit_response.h>

namespace jogasaki {

/**
 * @brief the callback type used for async commit successful response
 */
using commit_response_callback = std::function<void(commit_response_kind)>;

/**
 * @brief the callback type used for async commit error response
 */
using commit_error_callback = std::function<void(commit_response_kind, status, std::shared_ptr<error::error_info>)>;

/**
 * @brief context object for tx commit processing
 */
class commit_context {
public:
    /**
     * @brief create default context object
     */
    commit_context() = default;

    /**
     * @brief create new context object
     * @param on_response the callback function to be called when the response is ready
     * @param response_kinds the kinds of response to be notified
     */
    commit_context(
        commit_response_callback on_response,
        commit_response_kind_set response_kinds,
        commit_error_callback on_error
    ) : on_response_(std::move(on_response)),
        response_kinds_(response_kinds),
        on_error_(std::move(on_error))
    {}

    commit_response_callback& on_response() noexcept {
        return on_response_;
    }

    commit_response_kind_set& response_kinds() noexcept {
        return response_kinds_;
    }

    commit_error_callback& on_error() noexcept {
        return on_error_;
    }

    /**
     * @brief notify that one of the parties that must finish before the commit job teardown has finished
     * @details the commit job can be torn down only after both of the following have finished:
     * (1) the commit task returned from the cc engine commit call (usually this means the cc engine finished its
     * commit processing including log flush, but for LTX waiting for preceding transactions the call returns earlier
     * and the commit callback is invoked later), and (2) the commit response (or error) has been processed.
     * Either party can arrive first.
     * Each party calls this function once, and the caller that receives true is responsible to submit teardown.
     * This avoids submitting teardown before the commit task completes, which makes the teardown task
     * resubmit repeatedly until the commit task finishes.
     * @return true if the caller is the last party and should submit teardown
     * @return false otherwise
     */
    bool arrive_for_teardown() noexcept {
        return teardown_parties_.fetch_sub(1) == 1;
    }
private:
    commit_response_callback on_response_{};
    commit_response_kind_set response_kinds_{};
    commit_error_callback on_error_{};
    std::atomic<std::int32_t> teardown_parties_{2};

};

}  // namespace jogasaki
