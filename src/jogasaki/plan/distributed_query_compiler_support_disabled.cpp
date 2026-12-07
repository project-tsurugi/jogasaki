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

namespace jogasaki::plan {

bool process_remote_table(
    takatori::descriptor::relation const&,
    std::shared_ptr<mirror_container> const&,
    auth::action_set const&
) {
    return false;
}

status initialize_remote_mirror(
    takatori::statement::statement const&,
    compiler_context&,
    mirror_container&
) {
    return status::ok;
}

status capture_remote_compilation_state(
    yugawara::compiler_result const&,
    compiler_context&,
    std::unique_ptr<remote_compilation_state>& state
) {
    state.reset();
    return status::ok;
}

void apply_remote_compilation_state(
    std::unique_ptr<remote_compilation_state>,
    mirror_container&
) {}

bool configure_distributed_query_compilation(
    yugawara::compiler_options&,
    compiler_context const&
) {
    return false;
}

void add_remote_external_catalogs(
    mizugaki::analyzer::sql_analyzer_options&,
    compiler_context const&
) {}

void apply_remote_process_location(
    takatori::plan::process const&,
    mirror_container const&,
    executor::process::processor_info&
) {}

std::shared_ptr<model::statement> create_foreign_catalog_runtime_statement(
    takatori::statement::statement const&
) {
    throw std::logic_error{"foreign catalog statements require ENABLE_GRPC=ON"};
}

} // namespace jogasaki::plan
