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
#include <chrono>
#include <future>
#include <string>
#include <type_traits>

#include <gtest/gtest.h>

#include <jogasaki/distributed_query/remote_result_handoff.h>

namespace jogasaki::testing {

namespace {

using namespace std::chrono_literals;

static_assert(!std::is_copy_constructible_v<distributed_query::remote_result_handoff>);
static_assert(!std::is_move_constructible_v<distributed_query::remote_result_handoff>);

TEST(remote_result_handoff_test, passes_one_result_at_a_time) {
    distributed_query::remote_result_handoff handoff{};
    ASSERT_TRUE(handoff.put("first"));

    std::promise<void> started{};
    auto entered = started.get_future();
    auto second = std::async(std::launch::async, [&] {
        started.set_value();
        return handoff.put("second");
    });
    entered.wait();
    EXPECT_EQ(std::future_status::timeout, second.wait_for(0ms));
    EXPECT_TRUE(handoff.ready());

    auto first = handoff.take();
    ASSERT_TRUE(first);
    EXPECT_EQ("first", *first);
    ASSERT_EQ(std::future_status::ready, second.wait_for(1s));
    EXPECT_TRUE(second.get());

    auto result = handoff.take();
    ASSERT_TRUE(result);
    EXPECT_EQ("second", *result);
    EXPECT_FALSE(handoff.ready());
    EXPECT_FALSE(handoff.take());
}

TEST(remote_result_handoff_test, cancellation_discards_pending_result_and_unblocks_producer) {
    distributed_query::remote_result_handoff handoff{};
    ASSERT_TRUE(handoff.put("first"));

    std::promise<void> started{};
    auto entered = started.get_future();
    auto second = std::async(std::launch::async, [&] {
        started.set_value();
        return handoff.put("second");
    });
    entered.wait();

    handoff.cancel();

    ASSERT_EQ(std::future_status::ready, second.wait_for(1s));
    EXPECT_FALSE(second.get());
    EXPECT_FALSE(handoff.ready());
    EXPECT_FALSE(handoff.take());
    EXPECT_FALSE(handoff.put("third"));
}

}  // namespace

}  // namespace jogasaki::testing
