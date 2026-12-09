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

#include <condition_variable>
#include <mutex>
#include <optional>
#include <string>
#include <utility>

namespace jogasaki::distributed_query {

/**
 * @brief passes at most one remote result from a transport thread to a query task
 * @details A producer waits until the pending result is consumed. Cancellation discards a pending result and
 * unblocks a waiting producer. The owner must stop the producer before destroying this object.
 */
class remote_result_handoff {
public:
    remote_result_handoff() = default;
    remote_result_handoff(remote_result_handoff const&) = delete;
    remote_result_handoff& operator=(remote_result_handoff const&) = delete;
    remote_result_handoff(remote_result_handoff&&) = delete;
    remote_result_handoff& operator=(remote_result_handoff&&) = delete;
    ~remote_result_handoff() = default;

    /**
     * @brief publishes one result, waiting until the preceding result is consumed
     * @param payload serialized remote result
     * @return true if the result was published, or false if the handoff was cancelled
     */
    bool put(std::string payload) {
        std::unique_lock lock{mutex_};
        space_available_.wait(lock, [this] {
            return cancelled_ || !result_;
        });
        if (cancelled_) {
            return false;
        }
        result_.emplace(std::move(payload));
        return true;
    }

    /**
     * @brief consumes the pending result without waiting
     * @return the pending result, or an empty value if no result is ready
     */
    [[nodiscard]] std::optional<std::string> take() {
        std::optional<std::string> result{};
        {
            std::scoped_lock lock{mutex_};
            result = std::move(result_);
            result_.reset();
        }
        if (result) {
            space_available_.notify_one();
        }
        return result;
    }

    /** @return true if a result is ready to consume */
    [[nodiscard]] bool ready() const {
        std::scoped_lock lock{mutex_};
        return result_.has_value();
    }

    /** @brief cancels the handoff, discards a pending result, and unblocks a waiting producer */
    void cancel() {
        {
            std::scoped_lock lock{mutex_};
            cancelled_ = true;
            result_.reset();
        }
        space_available_.notify_all();
    }

private:
    mutable std::mutex mutex_{};
    std::condition_variable space_available_{};
    std::optional<std::string> result_{};
    bool cancelled_{};
};

}  // namespace jogasaki::distributed_query
