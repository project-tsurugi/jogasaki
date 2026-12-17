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
/** @brief one pending result passed from the RPC reader to a scheduler worker */
class remote_result_slot {
public:
    bool put(std::string payload) {
        std::unique_lock lock{mutex_};
        space_.wait(lock, [&] {
            return cancelled_ || !result_;
        });
        auto const accepted = !cancelled_;
        if (accepted) {
            result_.emplace(std::move(payload));
        }
        return accepted;
    }
    std::optional<std::string> take() {
        std::scoped_lock lock{mutex_};
        auto result = std::move(result_);
        result_.reset();
        space_.notify_all();
        return result;
    }
    [[nodiscard]] bool ready() const {
        std::scoped_lock lock{mutex_};
        return result_.has_value();
    }
    void cancel() {
        // Predicate changes share the wait mutex, so cancellation cannot lose its wakeup.
        std::scoped_lock lock{mutex_};
        cancelled_ = true;
        space_.notify_all();
    }

private:
    mutable std::mutex mutex_{};
    std::condition_variable space_{};
    std::optional<std::string> result_{};
    bool cancelled_{};
};
} // namespace jogasaki::distributed_query
