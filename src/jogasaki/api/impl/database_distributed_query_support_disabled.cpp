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
#include "database_distributed_query_support.h"

#include <exception>
#include <memory>
#include <ostream>

#include <glog/logging.h>

#include <takatori/serializer/json_printer.h>
#include <takatori/util/downcast.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/configuration.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/plan/compiler_context.h>

namespace jogasaki::api::impl {

namespace {

class disabled_database_distributed_query_support final : public database_distributed_query_support {
public:
    status start(database& db) override {
        if (db.configuration()->distributed_query_coordinator_enabled()) {
            LOG_LP(ERROR) << "distributed query requires ENABLE_GRPC=ON";
            return status::err_unsupported;
        }
        return status::ok;
    }

    void shutdown() override {}

    status configure_prepare(database&, plan::compiler_context&, std::shared_ptr<error::error_info>&) override {
        return status::ok;
    }

    status configure_resolve(
        database&,
        plan::compiler_context&,
        prepared_statement const&,
        std::shared_ptr<error::error_info>&) override
    {
        return status::ok;
    }

    void configure_request_context(request_context&) override {}

    void explain(api::executable_statement const& executable, std::ostream& out) override {
        auto body = takatori::util::unsafe_downcast<impl::executable_statement>(executable).body();
        auto scanner = body->compiled_info().object_scanner();
        takatori::serializer::json_printer printer{out};
        scanner(*body->statement(), printer);
    }

    distributed_query::remote_server_channel_manager& remote_server_channels() noexcept override {
        std::terminate();
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_snapshot const> remote_catalogs() const noexcept override {
        return {};
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_manager> remote_catalogs_manager() const noexcept override {
        return {};
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_function_id_generator> const& remote_function_ids() const noexcept override {
        return remote_function_ids_;
    }

private:
    std::shared_ptr<distributed_query::remote_function_id_generator> remote_function_ids_{};
};

}  // namespace

std::unique_ptr<database_distributed_query_support> create_database_distributed_query_support() {
    return std::make_unique<disabled_database_distributed_query_support>();
}

}  // namespace jogasaki::api::impl
