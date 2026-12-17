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
#include <cstddef>
#include <set>
#include <thread>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/distributed_query/remote_function_id_generator.h>

namespace jogasaki::testing {

using namespace distributed_query;
using definition_id_type = remote_function_id_generator::definition_id_type;

TEST(remote_function_id_generator_test, starts_at_minimum_id_and_never_reuses_ids) {
    remote_function_id_generator ids{};
    EXPECT_EQ(remote_function_id_generator::minimum_id, ids.next(2));
    EXPECT_EQ(remote_function_id_generator::minimum_id + 2, ids.next(1));
    EXPECT_EQ(remote_function_id_generator::minimum_id + 3, ids.next(0));
    EXPECT_EQ(remote_function_id_generator::minimum_id + 3, ids.next(1));
}

TEST(remote_function_id_generator_test, concurrent_ranges_do_not_overlap) {
    remote_function_id_generator ids{};
    constexpr std::size_t workers = 8;
    constexpr std::size_t count = 3;
    std::vector<definition_id_type> firsts(workers);
    std::vector<std::thread> threads{};
    for (std::size_t i = 0; i < workers; ++i) {
        threads.emplace_back([&, i] { firsts[i] = ids.next(count); });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    std::set<definition_id_type> taken{};
    for (auto first : firsts) {
        for (std::size_t j = 0; j < count; ++j) {
            EXPECT_TRUE(taken.insert(first + j).second);
        }
    }
    EXPECT_EQ(remote_function_id_generator::minimum_id, *taken.begin());
    EXPECT_EQ(remote_function_id_generator::minimum_id + workers * count - 1, *taken.rbegin());
}

}  // namespace jogasaki::testing
