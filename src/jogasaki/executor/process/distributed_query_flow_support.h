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
#pragma once

#include <memory>
#include <vector>

#include <takatori/util/sequence_view.h>

namespace jogasaki {
class request_context;
}

namespace jogasaki::model {
class task;
}

namespace jogasaki::executor::process {

class processor_info;
class step;

/**
 * @brief creates a remote process task when the process is assigned to a remote server
 * @param context the request context
 * @param target the process step
 * @param info the processor information
 * @param tasks storage for the created task
 * @param handled receives true if remote execution was selected or rejected
 * @return the remote task sequence, or an empty sequence on rejection or local execution
 */
takatori::util::sequence_view<std::shared_ptr<model::task>> create_distributed_query_tasks(
    request_context& context,
    step& target,
    processor_info const& info,
    std::vector<std::shared_ptr<model::task>>& tasks,
    bool& handled
);

} // namespace jogasaki::executor::process
