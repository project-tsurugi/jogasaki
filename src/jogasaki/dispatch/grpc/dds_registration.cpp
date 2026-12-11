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
#include "dds_registration.h"

#include <atomic>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <glog/logging.h>

#include <tateyama/api/configuration.h>
#include <tateyama/framework/repository.h>
#include <tateyama/grpc/server_resource.h>

#include <jogasaki/dispatch/dds_dummy_analyzer.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>

#include "dds_grpc_service.h"

namespace jogasaki::dispatch::grpc_adapter {

dds_registration::~dds_registration() = default;

std::shared_ptr<dds_registration> dds_registration::setup(
    tateyama::framework::environment& env,
    std::shared_ptr<dds_registration> registration) {
    auto* section = env.configuration()->get_section("sql");
    if (section == nullptr || !section->get<bool>("dev_data_dispatch_enabled").value_or(false)) {
        return {};
    }
    if (registration) {
        // the service was already registered by the previous setup
        return registration;
    }
    auto id = section->get<std::string>("dev_data_dispatch_dds_id").value_or("");
    if (id.empty()) {
        throw std::invalid_argument("sql.dev_data_dispatch_dds_id is required for the data dispatch service");
    }
    auto server = env.resource_repository().find<tateyama::grpc::grpc_server_resource>();
    if (!server || !server->enabled()) {
        throw std::invalid_argument("the data dispatch service requires grpc_server.enabled=true");
    }
    auto dummy = section->get<bool>("dev_data_dispatch_dummy_compiler").value_or(false);

    auto result = std::make_shared<dds_registration>();
    auto slot = result->database_;
    dds_database_provider provider = [slot] { return std::atomic_load(slot.get()); };
    dds_distribution_analyzer analyzer{};
    if (dummy) {
        LOG_LP(WARNING) << "data dispatch service uses the DUMMY DISPATCH compiler for internal verification";
        analyzer = create_dds_dummy_analyzer(provider);
    } else {
        analyzer = [](dds_analysis_request const&) -> dds_compiled_query {
            throw std::runtime_error("DISPATCH compiler is not integrated");
        };
    }
    result->service_ = std::make_unique<dds_grpc_service>(std::move(id), std::move(provider), std::move(analyzer));
    server->add_service(result->service_.get());
    LOG_LP(INFO) << "data dispatch service is registered to the gRPC server";
    return result;
}

void dds_registration::database(std::shared_ptr<api::database> database) noexcept {
    std::atomic_store(database_.get(), std::move(database));
}

}  // namespace jogasaki::dispatch::grpc_adapter
