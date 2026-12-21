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

#include <algorithm>
#include <cstdint>
#include <exception>
#include <memory>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include <takatori/plan/process.h>
#include <takatori/serializer/json_printer.h>
#include <takatori/serializer/object_acceptor.h>
#include <takatori/util/downcast.h>
#include <yugawara/serializer/object_scanner.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/api/impl/prepared_statement.h>
#include <jogasaki/configuration.h>
#include <jogasaki/distributed_query/operation_location.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_function_id_generator.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/rpc_remote_catalog_fetcher.h>
#include <jogasaki/distributed_query/symbol_locations.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/plan/compiler_context.h>
#include <jogasaki/request_context.h>

namespace jogasaki::api::impl {

namespace {

using takatori::util::unsafe_downcast;

class explain_location_scanner final : public yugawara::serializer::object_scanner {
public:
    explain_location_scanner(
        yugawara::serializer::object_scanner scanner,
        distributed_query::process_locations const* locations)
        : yugawara::serializer::object_scanner(std::move(scanner)),
          locations_(locations)
    {}

protected:
    using yugawara::serializer::object_scanner::properties;

    void properties(takatori::plan::step const& step, takatori::serializer::object_acceptor& out) const override {
        yugawara::serializer::object_scanner::properties(step, out);
        if (locations_ == nullptr || step.kind() != takatori::plan::step_kind::process) {
            return;
        }
        auto const& process = unsafe_downcast<takatori::plan::process>(step);
        if (auto const* location = locations_->find(process)) {
            out.property_begin("location_id");
            out.unsigned_integer(location->id);
            out.property_end();
            out.property_begin("location_name");
            if (location->server.empty()) {
                out.string(distributed_query::local_location_name);
            } else {
                out.string(location->server);
            }
            out.property_end();
        }
    }

private:
    distributed_query::process_locations const* locations_;
};

class enabled_database_distributed_query_support final : public database_distributed_query_support {
public:
    status start(database& db) override {
        remote_server_channels_ = std::make_unique<distributed_query::remote_server_channel_manager>();
        remote_location_registry_ = std::make_shared<distributed_query::location_registry const>();
        if (! db.configuration()->distributed_query_coordinator_enabled()) {
            return status::ok;
        }
        if (db.configuration()->distributed_query_remote_servers().empty()) {
            LOG_LP(ERROR) << "distributed query coordinator requires at least one remote server";
            return status::err_invalid_argument;
        }
        if (remote_server_channels_->start(db.configuration()->distributed_query_remote_servers()) != error_code::none) {
            LOG_LP(ERROR) << "distributed query coordinator rejected the remote server configuration "
                             "(empty, reserved or duplicate name, or invalid uri or credentials)";
            return status::err_invalid_argument;
        }
        // fix the location IDs of all configured servers here, so that compilation reads them without locks
        std::vector<std::string> server_names{};
        for (auto const& server : db.configuration()->distributed_query_remote_servers()) {
            server_names.emplace_back(server.name);
        }
        try {
            remote_location_registry_ = std::make_shared<distributed_query::location_registry const>(server_names);
        } catch (std::invalid_argument const& e) {
            LOG_LP(ERROR) << "invalid distributed query remote server: " << e.what();
            return status::err_invalid_argument;
        }

        auto fetcher = std::make_shared<distributed_query::rpc_remote_catalog_fetcher>();
        if (auto id = max_local_function_id(db); id >= distributed_query::remote_function_id_generator::minimum_id) {
            LOG_LP(ERROR) << "local function definition ID " << id
                          << " overlaps the ID space of remote function declarations";
            return status::err_invalid_state;
        }
        remote_catalogs_manager_ = std::make_shared<distributed_query::remote_catalog_manager>(
            std::move(fetcher),
            distributed_query::remote_catalog_manager::default_fetch_timeout,
            remote_function_ids_);
        if (remote_catalogs_manager_->start() != error_code::none) {
            return status::err_unknown;
        }
        return status::ok;
    }

    void shutdown() override {
        if (remote_catalogs_manager_) (void) remote_catalogs_manager_->stop();
        remote_catalogs_manager_.reset();
        if (remote_server_channels_) remote_server_channels_->stop();
        remote_location_registry_.reset();
    }

    status configure_prepare(
        database& db,
        plan::compiler_context& context,
        std::shared_ptr<error::error_info>& out) override
    {
        context.remote_catalogs(remote_catalogs());
        return configure_compiler_context(db, context, out);
    }

    status configure_resolve(
        database& db,
        plan::compiler_context& context,
        prepared_statement const& statement,
        std::shared_ptr<error::error_info>& out) override
    {
        context.remote_catalogs(statement.body()->mirrors()->remote_catalogs());
        return configure_compiler_context(db, context, out);
    }

    void configure_request_context(request_context& context) override {
        context.remote_catalogs(remote_catalogs());
        context.remote_catalogs_manager(remote_catalogs_manager_);
        context.remote_server_channels(remote_server_channels_.get());
    }

    void explain(api::executable_statement const& executable, std::ostream& out) override {
        auto body = unsafe_downcast<impl::executable_statement>(executable).body();
        auto const* locations = body->mirrors() ? body->mirrors()->process_locations().get() : nullptr;
        explain_location_scanner scanner{body->compiled_info().object_scanner(), locations};
        takatori::serializer::json_printer printer{out};
        scanner(*body->statement(), printer);
    }

    distributed_query::remote_server_channel_manager& remote_server_channels() noexcept override {
        return *remote_server_channels_;
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_snapshot const> remote_catalogs() const noexcept override {
        return remote_catalogs_manager_ ? remote_catalogs_manager_->snapshot() : nullptr;
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_manager> remote_catalogs_manager() const noexcept override {
        return remote_catalogs_manager_;
    }

    [[nodiscard]] std::shared_ptr<distributed_query::remote_function_id_generator> const& remote_function_ids() const noexcept override {
        return remote_function_ids_;
    }

private:
    [[nodiscard]] static std::uint64_t max_local_function_id(database& db) {
        std::uint64_t ret{};
        db.regular_functions()->each([&](std::shared_ptr<yugawara::function::declaration const> const& function) {
            if (function) ret = std::max<std::uint64_t>(ret, function->definition_id());
        });
        db.aggregate_functions()->each([&](std::shared_ptr<yugawara::aggregate::declaration const> const& function) {
            if (function) ret = std::max<std::uint64_t>(ret, function->definition_id());
        });
        return ret;
    }

    status configure_compiler_context(
        database& db,
        plan::compiler_context& context,
        std::shared_ptr<error::error_info>& out)
    {
        if (! db.configuration()->distributed_query_coordinator_enabled() || ! context.remote_catalogs()) {
            return status::ok;
        }
        try {
            context.symbol_locations(std::make_shared<distributed_query::symbol_locations>(
                context.remote_catalogs(),
                remote_location_registry_,
                db.tables(),
                db.regular_functions(),
                db.aggregate_functions(),
                context.variable_provider()));
            return status::ok;
        } catch (std::exception const& e) {
            out = create_error_info(
                error_code::unsupported_compiler_feature_exception,
                e.what(),
                status::err_unsupported);
            return status::err_unsupported;
        }
    }

    std::unique_ptr<distributed_query::remote_server_channel_manager> remote_server_channels_{
        std::make_unique<distributed_query::remote_server_channel_manager>()};
    std::shared_ptr<distributed_query::remote_catalog_manager> remote_catalogs_manager_{};
    // kept across restarts so that IDs held by earlier declarations are never taken again
    std::shared_ptr<distributed_query::remote_function_id_generator> remote_function_ids_{
        std::make_shared<distributed_query::remote_function_id_generator>()};
    std::shared_ptr<distributed_query::location_registry const> remote_location_registry_{};
};

}  // namespace

std::unique_ptr<database_distributed_query_support> create_database_distributed_query_support() {
    return std::make_unique<enabled_database_distributed_query_support>();
}

}  // namespace jogasaki::api::impl
