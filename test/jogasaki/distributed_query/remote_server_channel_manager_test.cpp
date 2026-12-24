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

#include <gtest/gtest.h>

#include <grpcpp/channel.h>

#include <jogasaki/distributed_query/remote_server_channel_manager.h>

namespace jogasaki::testing {

class remote_server_channel_manager_test : public ::testing::Test {
protected:
    std::vector<distributed_query::remote_server_configuration> servers{
        {"worker", "dns:///localhost:12345", false, distributed_query::root_certificate_source::none, {}},
    };
};

TEST_F(remote_server_channel_manager_test, reuses_channels_and_preserves_borrowed_channels_after_stop) {
    distributed_query::remote_server_channel_manager manager{};
    auto statistics = manager.statistics();
    EXPECT_FALSE(manager.find_channel("worker"));
    EXPECT_EQ(1, statistics->acquisitions.load());
    EXPECT_EQ(1, statistics->failures.load());
    ASSERT_EQ(error_code::none, manager.start(servers));
    EXPECT_EQ(1, statistics->channels.load());
    auto channel = manager.find_channel("worker");
    ASSERT_TRUE(channel);
    EXPECT_EQ(channel, manager.find_channel("worker"));
    EXPECT_FALSE(manager.find_channel("unknown"));
    manager.stop();
    manager.stop();
    EXPECT_EQ(0, statistics->channels.load());
    EXPECT_FALSE(manager.find_channel("worker"));
    EXPECT_EQ(5, statistics->acquisitions.load());
    EXPECT_EQ(3, statistics->failures.load());
    EXPECT_EQ(GRPC_CHANNEL_IDLE, channel->GetState(false));
}

TEST_F(remote_server_channel_manager_test, accepts_corrected_configuration_after_validation_failure) {
    distributed_query::remote_server_channel_manager manager{};
    auto duplicate = servers;
    duplicate.push_back(servers.front());
    EXPECT_EQ(error_code::sql_execution_exception, manager.start(duplicate));
    EXPECT_FALSE(manager.find_channel("worker"));
    EXPECT_EQ(error_code::none, manager.start(servers));
}

TEST_F(remote_server_channel_manager_test, rejects_invalid_names_and_targets) {
    distributed_query::remote_server_channel_manager manager{};
    EXPECT_EQ(error_code::sql_execution_exception, manager.start({
        {"local", "dns:///localhost:12345", false, distributed_query::root_certificate_source::none, {}},
    }));
    EXPECT_EQ(error_code::sql_execution_exception, manager.start({
        {"worker", "localhost:12345", false, distributed_query::root_certificate_source::none, {}},
    }));
    EXPECT_EQ(error_code::none, manager.start(servers));
}

TEST_F(remote_server_channel_manager_test, creates_tls_channel_without_connecting) {
    distributed_query::remote_server_channel_manager manager{};
    ASSERT_EQ(error_code::none, manager.start({
        {"worker", "dns:///localhost:12345", true, distributed_query::root_certificate_source::grpc_default_roots, {}},
    }));
    auto channel = manager.find_channel("worker");
    ASSERT_TRUE(channel);
    EXPECT_EQ(GRPC_CHANNEL_IDLE, channel->GetState(false));
}

} // namespace jogasaki::testing
