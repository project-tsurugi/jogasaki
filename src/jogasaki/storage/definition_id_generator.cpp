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
#include "definition_id_generator.h"

#include <limits>

namespace jogasaki::storage {

definition_id_generator::definition_id_generator(value_type first) noexcept :
    next_(first)
{}

std::optional<definition_id_generator::value_type> definition_id_generator::next() noexcept {
    auto candidate = next_.load(std::memory_order_relaxed);
    for (;;) {
        if (candidate == 0) {
            return {};
        }
        auto successor = candidate == std::numeric_limits<value_type>::max() ? 0 : candidate + 1;
        if (next_.compare_exchange_weak(
                candidate,
                successor,
                std::memory_order_relaxed,
                std::memory_order_relaxed)) {
            return candidate;
        }
    }
}

definition_id_generator& process_definition_id_generator() noexcept {
    static definition_id_generator instance{};
    return instance;
}

}  // namespace jogasaki::storage
