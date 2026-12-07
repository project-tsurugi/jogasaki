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

#include <takatori/descriptor/relation.h>

#include <jogasaki/status.h>

namespace takatori::plan {
class process;
}

namespace takatori::statement {
class statement;
}

namespace yugawara {
class compiler_options;
class compiler_result;
}

namespace mizugaki::analyzer {
class sql_analyzer_options;
}

namespace jogasaki::auth {
class action_set;
}

namespace jogasaki::executor::process {
class processor_info;
}

namespace jogasaki::model {
class statement;
}

namespace jogasaki::plan {

class compiler_context;
class mirror_container;

/**
 * @brief type-erased state captured while compiling a distributed query
 */
class remote_compilation_state {
public:
    remote_compilation_state() = default;
    virtual ~remote_compilation_state() = default;
    remote_compilation_state(remote_compilation_state const&) = delete;
    remote_compilation_state& operator=(remote_compilation_state const&) = delete;
    remote_compilation_state(remote_compilation_state&&) = delete;
    remote_compilation_state& operator=(remote_compilation_state&&) = delete;

    /**
     * @brief attaches this state to mirror metadata
     * @param container the mirror metadata being populated
     */
    virtual void apply(mirror_container& container) = 0;
};

/**
 * @brief handles a remote table while collecting storage operations
 * @param relation the relation whose table is being collected
 * @param container the mirror metadata being populated
 * @param actions the requested table actions
 * @return true if the relation belongs to a remote catalog
 */
bool process_remote_table(
    takatori::descriptor::relation const& relation,
    std::shared_ptr<mirror_container> const& container,
    auth::action_set const& actions
);

/**
 * @brief validates remote targets and attaches the catalog snapshot to mirror metadata
 * @param statement the compiled statement
 * @param ctx the compiler context
 * @param container the mirror metadata being populated
 * @return the validation status
 */
status initialize_remote_mirror(
    takatori::statement::statement const& statement,
    compiler_context& ctx,
    mirror_container& container
);

/**
 * @brief captures process placement supplied by the compiler
 * @param result the compiler result
 * @param ctx the compiler context
 * @param state receives type-erased placement state
 * @return the capture status
 */
status capture_remote_compilation_state(
    yugawara::compiler_result const& result,
    compiler_context& ctx,
    std::unique_ptr<remote_compilation_state>& state
);

/**
 * @brief attaches captured remote compilation state to mirror metadata
 * @param state the captured state, or nullptr when remote compilation is disabled
 * @param container the mirror metadata being populated
 */
void apply_remote_compilation_state(
    std::unique_ptr<remote_compilation_state> state,
    mirror_container& container
);

/**
 * @brief configures compiler options for distributed query compilation
 * @param options the compiler options
 * @param ctx the compiler context
 * @return true if foreign catalog DDL is supported
 */
bool configure_distributed_query_compilation(
    yugawara::compiler_options& options,
    compiler_context const& ctx
);

/**
 * @brief adds remote catalogs to SQL analyzer options
 * @param options the analyzer options
 * @param ctx the compiler context
 */
void add_remote_external_catalogs(
    mizugaki::analyzer::sql_analyzer_options& options,
    compiler_context const& ctx
);

/**
 * @brief applies captured placement to a prepared process
 * @param process the source process
 * @param mirrors the statement mirror metadata
 * @param info the prepared processor information
 */
void apply_remote_process_location(
    takatori::plan::process const& process,
    mirror_container const& mirrors,
    executor::process::processor_info& info
);

/**
 * @brief creates a runtime statement for foreign catalog DDL
 * @param source the source foreign catalog statement
 * @return the runtime statement
 */
std::shared_ptr<model::statement> create_foreign_catalog_runtime_statement(
    takatori::statement::statement const& source
);

} // namespace jogasaki::plan
