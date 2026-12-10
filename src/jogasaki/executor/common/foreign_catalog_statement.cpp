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
#include "foreign_catalog_statement.h"

#include <string>
#include <utility>

#include <tateyama/api/server/request.h>
#include <tateyama/api/server/session_info.h>

#include <jogasaki/distributed_query/remote_catalog_command.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/request_context.h>
#include <jogasaki/status.h>

namespace jogasaki::executor::common {

// Foreign catalog registration changes database-wide metadata, as CREATE TABLE does.
static bool validate_catalog_auth(request_context& context) {
    if (auto const& source = context.req_info().request_source();
        source && source->session_info().user_type() != tateyama::api::server::user_type::administrator) {
        set_error_context(context, error_code::permission_error,
            "insufficient authorization for the requested operation", status::err_illegal_operation);
        return false;
    }
    return true;
}

static bool report_catalog_result(request_context& context, error_code code, std::string const& diagnostic) {
    if (code == error_code::none) {
        return true;
    }
    // request_context reports a status as well as the error code
    auto st = status::err_unknown;
    if (code == error_code::target_already_exists_exception) {
        st = status::err_already_exists;
    } else if (code == error_code::target_not_found_exception) {
        st = status::err_not_found;
    } else if (code == error_code::cc_exception) {
        st = status::err_serialization_failure;
    }
    set_error_context(context, code,
        diagnostic.empty() ? "foreign catalog operation failed" : diagnostic, st);
    return false;
}

create_foreign_catalog::create_foreign_catalog(
    std::string catalog_name,
    std::string server_name,
    bool if_catalog_not_exists,
    bool if_server_exists
) :
    catalog_name_(std::move(catalog_name)),
    server_name_(std::move(server_name)),
    if_catalog_not_exists_(if_catalog_not_exists),
    if_server_exists_(if_server_exists)
{}

create_foreign_catalog::create_foreign_catalog(create_foreign_catalog_parameters parameters) :
    create_foreign_catalog(
        std::move(parameters.reference.catalog_name),
        std::move(parameters.reference.remote_server_name),
        parameters.if_catalog_not_exists,
        parameters.if_server_exists
    )
{}

model::statement_kind create_foreign_catalog::kind() const noexcept {
    return model::statement_kind::create_foreign_catalog;
}

bool create_foreign_catalog::operator()(request_context& context) const {
    if (!validate_catalog_auth(context)) return false;
    auto const& catalogs = context.remote_catalogs_manager();
    auto const* channels = context.remote_server_channels();
    if (!catalogs || !channels) {
        set_error_context(context, error_code::sql_execution_exception,
            "remote catalog manager or channels are not available", status::err_invalid_state);
        return false;
    }
    std::string diagnostic{};
    std::shared_ptr<error::error_info> failure{};
    distributed_query::create_foreign_catalog_command command{
        {catalog_name_, server_name_},
        if_catalog_not_exists_,
        if_server_exists_,
    };
    auto result = distributed_query::execute_create_foreign_catalog(command, *catalogs, *channels, diagnostic, &failure);
    if (failure && result != error_code::none) {
        error::set_error_info(context, failure);
        return false;
    }
    return report_catalog_result(context, result, diagnostic);
}

drop_foreign_catalog::drop_foreign_catalog(std::string catalog_name, bool if_catalog_exists) :
    catalog_name_(std::move(catalog_name)),
    if_catalog_exists_(if_catalog_exists)
{}

drop_foreign_catalog::drop_foreign_catalog(drop_foreign_catalog_parameters parameters) :
    drop_foreign_catalog(std::move(parameters.catalog_name), parameters.if_catalog_exists)
{}

model::statement_kind drop_foreign_catalog::kind() const noexcept {
    return model::statement_kind::drop_foreign_catalog;
}

bool drop_foreign_catalog::operator()(request_context& context) const {
    if (!validate_catalog_auth(context)) return false;
    auto const& catalogs = context.remote_catalogs_manager();
    if (!catalogs) {
        set_error_context(context, error_code::sql_execution_exception,
            "remote catalog manager is not available", status::err_invalid_state);
        return false;
    }
    std::string diagnostic{};
    distributed_query::drop_foreign_catalog_command command{catalog_name_, if_catalog_exists_};
    auto result = distributed_query::execute_drop_foreign_catalog(command, *catalogs, diagnostic);
    return report_catalog_result(context, result, diagnostic);
}

} // namespace jogasaki::executor::common
