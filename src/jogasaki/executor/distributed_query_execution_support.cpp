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
#include "distributed_query_execution_support.h"

#include <algorithm>

#include <glog/logging.h>

#include <takatori/util/string_builder.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/logging.h>
#include <jogasaki/plan/executable_statement.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/request_context.h>
#include <jogasaki/scheduler/job_context.h>
#include <jogasaki/status.h>

namespace jogasaki::executor {

using takatori::util::string_builder;

void retain_remote_catalog_metadata(
    request_context& context,
    plan::executable_statement const& statement
) {
    context.remote_catalogs(statement.mirrors()->remote_catalogs());
}

bool validate_remote_catalog_dependencies(
    api::impl::database& database,
    request_context& context,
    plan::executable_statement const& statement
) {
    auto const& dependencies = statement.mirrors()->remote_catalog_dependencies();
    if (dependencies.empty()) {
        return true;
    }
    // This single snapshot read orders execution admission against DROP under the manager's existing mutex.
    auto current = database.remote_catalogs();
    for (auto const& catalog : dependencies) {
        if (current && std::find(current->catalogs().begin(), current->catalogs().end(), catalog)
            != current->catalogs().end()) {
            continue;
        }
        LOG_LP(INFO) << "distributed query internal_code:FOREIGN_CATALOG_DROPPED"
                     << " job_id:" << context.job()->id() << " catalog:" << catalog->name();
        set_error_context(context, error_code::target_not_found_exception,
            string_builder{} << "Foreign catalog \"" << catalog->name()
                             << "\" has been dropped." << string_builder::to_string,
            status::err_not_found);
        return false;
    }
    return true;
}

} // namespace jogasaki::executor
