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
#include "distributed_query_flow_support.h"

#include <exception>

#include <jogasaki/distributed_query/remote_process_task.h>
#include <jogasaki/distributed_query/remote_routing.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/request_context.h>
#include <jogasaki/status.h>

namespace jogasaki::executor::process {

takatori::util::sequence_view<std::shared_ptr<model::task>> create_distributed_query_tasks(
    request_context& context,
    step& target,
    processor_info const& info,
    std::vector<std::shared_ptr<model::task>>& tasks,
    bool& handled
) {
    auto selected = distributed_query::select_remote_execution_server(context, info);
    if (!selected.error.empty()) {
        handled = true;
        error::set_error_info(context, create_error_info(
            error_code::restricted_operation_exception,
            selected.error,
            status::err_illegal_operation
        ));
        return {};
    }
    if (!selected.server) {
        handled = false;
        return {};
    }
    handled = true;
    try {
        tasks.emplace_back(distributed_query::make_remote_process_task(context, target, info, *selected.server));
        return tasks;
    } catch (std::exception const& e) {
        error::set_error_info(context, create_error_info(
            error_code::sql_execution_exception,
            e.what(),
            status::err_unsupported
        ));
        return {};
    }
}

} // namespace jogasaki::executor::process
