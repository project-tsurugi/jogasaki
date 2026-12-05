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
#include "blob_relay_support.h"

#include <memory>
#include <utility>

#include <glog/logging.h>

#include <data_relay_grpc/blob_relay/service.h>
#include <tateyama/framework/environment.h>
#include <tateyama/framework/repository.h>
#include <tateyama/grpc/blob_relay/service_adapter.h>

#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/relay/blob_relay_support_grpc.h>

namespace jogasaki::relay {

namespace {

std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service>& service_holder() {
    static std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service> service{};
    return service;
}

}  // namespace

void setup_blob_relay(tateyama::framework::environment& env) {
    // Borrow the relay service instance from Tateyama and make it available to Jogasaki.
    // Whether the service is available depends on the server configuration, so store whatever is
    // provided here (possibly nullptr) and check its availability only when the service is needed.
    auto proxy = env.resource_repository().find<tateyama::grpc::blob_relay::service_adapter>();
    if (! proxy) {
        LOG_LP(INFO) << "data relay service is not available";
        set_blob_relay_service(nullptr);
        return;
    }
    auto service = proxy->blob_relay_service();
    if (! service) {
        LOG_LP(INFO) << "data relay service is not available";
    }
    set_blob_relay_service(std::move(service));
}

void shutdown_blob_relay() noexcept {
    set_blob_relay_service(nullptr);
}

bool blob_relay_available() noexcept {
    return get_blob_relay_service() != nullptr;
}

void set_blob_relay_service(std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service> arg) {
    service_holder() = std::move(arg);
}

std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service> const& get_blob_relay_service() {
    return service_holder();
}

}  // namespace jogasaki::relay
