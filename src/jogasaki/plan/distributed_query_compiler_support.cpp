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
#include "distributed_query_compiler_support.h"

#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <glog/logging.h>

#include <takatori/descriptor/relation.h>
#include <takatori/plan/process.h>
#include <takatori/statement/create_foreign_catalog.h>
#include <takatori/statement/drop_foreign_catalog.h>
#include <takatori/statement/execute.h>
#include <takatori/util/downcast.h>
#include <takatori/util/exception.h>
#include <takatori/util/string_builder.h>
#include <yugawara/binding/extract.h>
#include <yugawara/compiler_options.h>
#include <yugawara/compiler_result.h>
#include <yugawara/storage/index.h>
#include <mizugaki/analyzer/sql_analyzer_options.h>

#include <jogasaki/auth/action_set.h>
#include <jogasaki/distributed_query/compiler_locations.h>
#include <jogasaki/distributed_query/operation_location.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/distributed_query/remote_write_target.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/common/foreign_catalog_statement.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/process/processor_info.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/plan/compiler_context.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/plan_exception.h>

namespace jogasaki::plan {

using takatori::util::string_builder;
using takatori::util::throw_exception;
using takatori::util::unsafe_downcast;
namespace statement = takatori::statement;

namespace {

class enabled_remote_compilation_state final : public remote_compilation_state {
public:
    explicit enabled_remote_compilation_state(
        std::shared_ptr<distributed_query::process_locations const> locations
    ) : locations_(std::move(locations)) {}

    void apply(mirror_container& container) override {
        container.process_locations(std::move(locations_));
    }

private:
    std::shared_ptr<distributed_query::process_locations const> locations_{};
};

status set_remote_generation_error(compiler_context& ctx, std::string const& message, error_code code) {
    // the compiler reports a status as well as the error code
    auto st = code == error_code::unsupported_compiler_feature_exception ? status::err_unsupported
                                                                         : status::err_compiler_error;
    ctx.error_info(create_error_info(code, message, st));
    return st;
}

status set_operation_location_error(compiler_context& ctx, std::string_view prefix, std::exception const& e) {
    auto message = string_builder{} << prefix << e.what() << string_builder::to_string;
    VLOG_LP(log_error) << message;
    ctx.error_info(create_error_info(
        error_code::compile_exception,
        message,
        status::err_compiler_error
    ));
    return status::err_compiler_error;
}

} // namespace

bool process_remote_table(
    takatori::descriptor::relation const& relation,
    std::shared_ptr<mirror_container> const& container,
    auth::action_set const& actions
) {
    auto& index = yugawara::binding::extract<yugawara::storage::index>(relation);
    auto& table = index.table();
    auto const& catalogs = container->remote_catalogs();
    if (!catalogs || !catalogs->remote_server(table)) {
        return false;
    }
    if (actions != auth::action_set{auth::action_kind::select}) {
        throw_exception(plan_exception(create_error_info(
            error_code::unsupported_compiler_feature_exception,
            "Writing remote tables is not supported.", status::err_unsupported)));
    }
    auto catalog = catalogs->catalog_for(table);
    if (!catalog) {
        throw_exception(plan_exception(create_error_info(
            error_code::sql_execution_exception,
            "Remote table has no owning catalog.", status::err_invalid_state)));
    }
    container->add_remote_catalog_dependency(catalog);
    // A remote process waits for its RPC, so the statement must never run as a lightweight (serial) job,
    // which cannot resume a task that waited. The same level as a local scan.
    container->work_level().set_minimum(statement_work_level_kind::infinity);
    return true;
}

status initialize_remote_mirror(
    statement::statement const& statement,
    compiler_context& ctx,
    mirror_container& container
) {
    if (auto error = distributed_query::validate_remote_write_target(statement, ctx.remote_catalogs().get())) {
        ctx.error_info(error);
        return error->status();
    }
    container.remote_catalogs(ctx.remote_catalogs());
    return status::ok;
}

status capture_remote_compilation_state(
    yugawara::compiler_result const& result,
    compiler_context& ctx,
    std::unique_ptr<remote_compilation_state>& state
) {
    bool coordinated = result.statement().kind() == statement::statement_kind::execute
        && global::config_pool()->distributed_query_coordinator_enabled();
    std::shared_ptr<distributed_query::process_locations const> locations{};
    if (coordinated && ctx.symbol_locations() && result.operation_location_query()) {
        auto const& graph = unsafe_downcast<statement::execute>(result.statement()).execution_plan();
        distributed_query::compiler_operation_locations query{*result.operation_location_query(), *ctx.symbol_locations()};
        distributed_query::process_locations_result captured{};
        try {
            auto const& info = result.info();
            captured = distributed_query::capture_process_locations(graph, query, ctx.remote_catalogs().get(), &info);
        } catch (std::exception const& e) {
            return set_operation_location_error(ctx, "operation location lookup failed: ", e);
        }
        if (!captured.error.empty()) {
            return set_remote_generation_error(ctx, captured.error, captured.code);
        }
        locations = std::move(captured.locations);
    }
    if (coordinated && ctx.symbol_locations() && !locations) {
        ctx.error_info(create_error_info(
            error_code::compile_exception,
            "Compiler did not provide execution locations.",
            status::err_compiler_error
        ));
        return status::err_compiler_error;
    }
    state = std::make_unique<enabled_remote_compilation_state>(std::move(locations));
    return status::ok;
}

void apply_remote_compilation_state(
    std::unique_ptr<remote_compilation_state> state,
    mirror_container& container
) {
    if (state) {
        state->apply(container);
    }
}

bool configure_distributed_query_compilation(
    yugawara::compiler_options& options,
    compiler_context const& ctx
) {
    auto cfg = global::config_pool();
    if (cfg && cfg->distributed_query_coordinator_enabled() && ctx.symbol_locations()) {
        distributed_query::configure_remote_compilation(options, ctx.symbol_locations());
    }
    return cfg && cfg->distributed_query_coordinator_enabled();
}

void add_remote_external_catalogs(
    mizugaki::analyzer::sql_analyzer_options& options,
    compiler_context const& ctx
) {
    if (ctx.symbol_locations()) {
        for (auto const& external : ctx.symbol_locations()->external_catalogs()) {
            options.external_catalogs().emplace_back(external);
        }
    }
}

void apply_remote_process_location(
    takatori::plan::process const& process,
    mirror_container const& mirrors,
    executor::process::processor_info& info
) {
    auto const& locations = mirrors.process_locations();
    if (!locations) {
        return;
    }
    auto const* location = locations->find(process);
    if (!location) {
        throw_exception(plan_exception(create_error_info(
            error_code::sql_execution_exception,
            "process has no captured operation location",
            status::err_invalid_state
        )));
    }
    info.captured_location(location->server);
}

std::shared_ptr<model::statement> create_foreign_catalog_runtime_statement(
    statement::statement const& source
) {
    switch (source.kind()) {
        case statement::statement_kind::create_foreign_catalog: {
            auto const& node = unsafe_downcast<statement::create_foreign_catalog>(source);
            return std::make_shared<executor::common::create_foreign_catalog>(
                node.catalog_name(),
                node.server_name(),
                node.options().contains(statement::create_foreign_catalog_option_kind::if_catalog_not_exists),
                node.options().contains(statement::create_foreign_catalog_option_kind::if_server_exists)
            );
        }
        case statement::statement_kind::drop_foreign_catalog: {
            auto const& node = unsafe_downcast<statement::drop_foreign_catalog>(source);
            return std::make_shared<executor::common::drop_foreign_catalog>(
                node.catalog_name(),
                node.options().contains(statement::drop_foreign_catalog_option_kind::if_catalog_exists)
            );
        }
        default:
            throw std::logic_error{"not a foreign catalog statement"};
    }
}

} // namespace jogasaki::plan
