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

#include <atomic>
#include <cstdint>
#include <optional>

namespace jogasaki::storage {

/**
 * @brief generates table and index definition IDs for the current process
 * @details generated IDs are assigned when persistent table/index metadata is materialized as
 * runtime declarations. They are not persisted and are not stable across process restarts.
 * Declarations inserted directly into a provider are outside this generator's responsibility.
 */
class definition_id_generator {
public:
    using value_type = std::uint64_t;

    /**
     * @brief creates a new instance
     * @param first the first ID to generate
     */
    explicit definition_id_generator(value_type first = 1) noexcept;

    /**
     * @brief generates the next ID
     * @return the generated non-zero ID, or empty if the ID space is exhausted
     */
    [[nodiscard]] std::optional<value_type> next() noexcept;

private:
    std::atomic<value_type> next_;
};

/**
 * @brief returns the process-wide table/index definition ID generator
 */
[[nodiscard]] definition_id_generator& process_definition_id_generator() noexcept;

}  // namespace jogasaki::storage
