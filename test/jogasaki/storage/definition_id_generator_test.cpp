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
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <set>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include <jogasaki/storage/definition_id_generator.h>

namespace jogasaki::storage {

class definition_id_generator_test : public ::testing::Test {};

TEST_F(definition_id_generator_test, generates_nonzero_ids_in_order) {
    definition_id_generator generator{};
    EXPECT_EQ(1, generator.next());
    EXPECT_EQ(2, generator.next());
    EXPECT_EQ(3, generator.next());
}

TEST_F(definition_id_generator_test, parallel_generation_is_unique) {
    constexpr std::size_t thread_count = 4;
    constexpr std::size_t ids_per_thread = 1000;
    definition_id_generator generator{};
    std::array<std::array<std::uint64_t, ids_per_thread>, thread_count> values{};
    std::vector<std::thread> workers{};
    for (std::size_t thread = 0; thread < thread_count; ++thread) {
        workers.emplace_back([&, thread] {
            for (std::size_t index = 0; index < ids_per_thread; ++index) {
                values[thread][index] = *generator.next();
            }
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }

    std::set<std::uint64_t> unique{};
    for (auto const& row : values) {
        unique.insert(row.begin(), row.end());
    }
    EXPECT_EQ(thread_count * ids_per_thread, unique.size());
    EXPECT_EQ(unique.end(), unique.find(0));
}

TEST_F(definition_id_generator_test, reports_exhaustion_without_wrapping) {
    definition_id_generator generator{std::numeric_limits<std::uint64_t>::max() - 1};
    EXPECT_EQ(std::numeric_limits<std::uint64_t>::max() - 1, generator.next());
    EXPECT_EQ(std::numeric_limits<std::uint64_t>::max(), generator.next());
    EXPECT_FALSE(generator.next());
    EXPECT_FALSE(generator.next());
}

}  // namespace jogasaki::storage
