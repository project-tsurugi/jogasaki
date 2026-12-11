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
#include "data_dispatch_support.h"

#include <exception>
#include <utility>

#include <glog/logging.h>

#include <tateyama/framework/environment.h>

#include <jogasaki/api/database.h>
#include <jogasaki/dispatch/grpc/dds_registration.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>

namespace jogasaki::dispatch {

namespace {

std::shared_ptr<grpc_adapter::dds_registration>& registration_holder() {
    static std::shared_ptr<grpc_adapter::dds_registration> registration{};
    return registration;
}

}  // namespace

bool setup_data_dispatch(tateyama::framework::environment& env) {
    try {
        auto& holder = registration_holder();
        holder = grpc_adapter::dds_registration::setup(env, holder);
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "failed to set up the data dispatch service: " << e.what();
        return false;
    }
    return true;
}

void start_data_dispatch(std::shared_ptr<api::database> database) noexcept {
    if (auto& holder = registration_holder(); holder) {
        holder->database(std::move(database));
    }
}

void shutdown_data_dispatch() noexcept {
    if (auto& holder = registration_holder(); holder) {
        holder->database(nullptr);
    }
}

}  // namespace jogasaki::dispatch
