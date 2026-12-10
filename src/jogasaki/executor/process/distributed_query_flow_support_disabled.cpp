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

namespace jogasaki::executor::process {

takatori::util::sequence_view<std::shared_ptr<model::task>> create_distributed_query_tasks(
    request_context&,
    step&,
    processor_info const&,
    std::vector<std::shared_ptr<model::task>>&,
    bool& handled
) {
    handled = false;
    return {};
}

} // namespace jogasaki::executor::process
