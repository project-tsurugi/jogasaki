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
#include <future>
#include <string>

#include <gtest/gtest.h>

#include <jogasaki/distributed_query/remote_result_slot.h>

namespace jogasaki::testing {

TEST(remote_result_slot_test, passes_one_result_at_a_time) {
    distributed_query::remote_result_slot slot{};
    ASSERT_TRUE(slot.put("first"));

    std::promise<void> started{};
    auto entered = started.get_future();
    auto second = std::async(std::launch::async, [&] {
        started.set_value();
        return slot.put("second");
    });
    entered.wait();
    EXPECT_TRUE(slot.ready());

    auto first = slot.take();
    ASSERT_TRUE(first);
    EXPECT_EQ("first", *first);
    EXPECT_TRUE(second.get());

    auto result = slot.take();
    ASSERT_TRUE(result);
    EXPECT_EQ("second", *result);
}

TEST(remote_result_slot_test, cancel_unblocks_producer) {
    distributed_query::remote_result_slot slot{};
    ASSERT_TRUE(slot.put("first"));

    auto second = std::async(std::launch::async, [&] { return slot.put("second"); });
    slot.cancel();

    EXPECT_FALSE(second.get());
    auto first = slot.take();
    ASSERT_TRUE(first);
    EXPECT_EQ("first", *first);
    EXPECT_FALSE(slot.put("third"));
}

} // namespace jogasaki::testing
