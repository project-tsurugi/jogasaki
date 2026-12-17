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
#include <cstddef>
#include <cstdint>

namespace jogasaki::distributed_query {

/**
 * @brief generates coordinator-side definition IDs for function declarations restored from remote catalogs.
 * @details IDs are handed out in ascending order and never reused, as storage IDs are. Regular and aggregate
 * functions share the ID space. Local (built-in and user-defined) function declarations must use IDs below
 * minimum_id so that the IDs never collide.
 * @note this object is thread-safe
 */
class remote_function_id_generator {
public:
    using definition_id_type = std::uint64_t;

    /// @brief first ID for remote catalog declarations (Jogasaki implementation choice)
    static constexpr definition_id_type minimum_id = definition_id_type{1} << 48U;

    /**
     * @brief takes the given number of consecutive IDs.
     * @param count the number of IDs to take
     * @return the first ID of the taken range
     * @note the ID space after minimum_id is large enough not to be exhausted in practice, so this does not check it
     */
    [[nodiscard]] definition_id_type next(std::size_t count) noexcept;

private:
    std::atomic<definition_id_type> next_{minimum_id};
};

}  // namespace jogasaki::distributed_query
