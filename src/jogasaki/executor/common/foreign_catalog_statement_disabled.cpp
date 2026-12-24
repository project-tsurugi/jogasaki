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

#include <utility>

#include <tateyama/api/server/request.h>
#include <tateyama/api/server/session_info.h>

#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/request_context.h>
#include <jogasaki/status.h>

namespace jogasaki::executor::common {

namespace {

bool validate_catalog_auth(request_context& context) {
    if (auto const& source = context.req_info().request_source();
        source && source->session_info().user_type() != tateyama::api::server::user_type::administrator) {
        set_error_context(context, error_code::permission_error,
            "insufficient authorization for the requested operation", status::err_illegal_operation);
        return false;
    }
    return true;
}

bool report_unsupported(request_context& context) {
    set_error_context(context, error_code::sql_execution_exception,
        "foreign catalog operations require ENABLE_GRPC=ON", status::err_unsupported);
    return false;
}

} // namespace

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
    return report_unsupported(context);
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
    return report_unsupported(context);
}

} // namespace jogasaki::executor::common
