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
#include <sstream>
#include <tateyama/grpc/server_resource.h>
#include <jogasaki/api/resource/bridge.h>

namespace jogasaki::dispatch {
namespace {
std::shared_ptr<tateyama::api::configuration::whole> config(std::string const& grpc) {
    std::istringstream text("[data_dispatch]\nenabled=true\ndds_id=dds\n" + grpc);
    std::string defaults = "[data_dispatch]\nenabled=false\ndds_id=\n";
    if (!grpc.empty()) defaults += "[grpc_server]\nenabled=false\nlisten_address=127.0.0.1:0\n";
    return std::make_shared<tateyama::api::configuration::whole>(text, defaults);
}
}
TEST(dds_bridge_test, requires_enabled_grpc_listener) {
    for (auto const& grpc : {std::string{}, std::string{"[grpc_server]\nenabled=false\n"}}) {
        tateyama::framework::environment env(tateyama::framework::boot_mode::database_server, config(grpc));
        env.resource_repository().add(std::make_shared<tateyama::grpc::grpc_server_resource>());
        api::resource::bridge bridge;
        EXPECT_FALSE(bridge.setup(env));
    }
}
TEST(dds_bridge_test, requires_listener_resource) {
    tateyama::framework::environment env(tateyama::framework::boot_mode::database_server,
        config("[grpc_server]\nenabled=true\n"));
    api::resource::bridge bridge;
    EXPECT_FALSE(bridge.setup(env));
}
TEST(dds_bridge_test, setup_retry_registers_once_and_uses_existing_listener_lifecycle) {
    tateyama::framework::environment env(tateyama::framework::boot_mode::database_server,
        config("[grpc_server]\nenabled=true\nlisten_address=127.0.0.1:0\n"));
    auto listener = std::make_shared<tateyama::grpc::grpc_server_resource>();
    auto bridge = std::make_shared<api::resource::bridge>();
    env.resource_repository().add(listener);
    env.resource_repository().add(bridge);
    ASSERT_TRUE(listener->setup(env));
    ASSERT_TRUE(bridge->setup(env));
    ASSERT_TRUE(bridge->setup(env));
    // The repository retains the owning bridge until all resources are shut down.
    bridge.reset();
    auto started = listener->start(env);
    EXPECT_TRUE(started);
    EXPECT_TRUE(listener->shutdown(env));
}
}
