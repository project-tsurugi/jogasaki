/*
 * Copyright 2018-2025 Project Tsurugi.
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

#include <cstddef>
#include <exception>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include <takatori/plan/aggregate.h>
#include <takatori/plan/forward.h>
#include <takatori/plan/group.h>
#include <takatori/plan/process.h>
#include <takatori/relation/details/row_slice.h>
#include <takatori/relation/scan.h>
#include <takatori/statement/statement.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <yugawara/compiled_info.h>
#include <yugawara/variable/configurable_provider.h>

#include <jogasaki/error/error_info.h>
#include <jogasaki/executor/exchange/aggregate/step.h>
#include <jogasaki/executor/exchange/forward/step.h>
#include <jogasaki/executor/exchange/group/step.h>
#include <jogasaki/executor/process/impl/variable_table.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/executor/process/step.h>
#include <jogasaki/plan/compiler_context.h>
#include <jogasaki/plan/executable_statement.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/parameter_set.h>
#include <takatori/plan/step.h>
#include <jogasaki/status.h>

namespace jogasaki::plan {

using yugawara::compiled_info;

// for testing
namespace impl {

/**
 * @brief converts the row slice to the record limit supported by the runtime
 * @param slice the row slice to convert
 * @return the max number of records
 * @return empty if the number of records is not limited
 * @throws plan_exception if the row slice has the start position other than 0, or has a variable row count
 */
[[nodiscard]] std::optional<std::size_t> row_slice_to_limit(takatori::relation::details::row_slice const& slice);

/**
 * @brief validates the scan operator is supported by the runtime
 * @param scan the scan operator to validate
 * @throws plan_exception if the scan has the row slice or the backward scan direction
 */
void validate_scan(takatori::relation::scan const& scan);

void preprocess(
    takatori::plan::process const& process,
    compiled_info const& info,
    std::shared_ptr<mirror_container> const& container
);

[[nodiscard]] std::pair<status, std::shared_ptr<mirror_container>> preprocess_mirror(
    maybe_shared_ptr<takatori::statement::statement> const& statement,
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    compiled_info info,
    compiler_context &ctx
);

[[nodiscard]] executor::process::step create(
    takatori::plan::process const& process,
    compiled_info const& info,
    std::shared_ptr<mirror_container> const& mirrors,
    std::shared_ptr<variable_table const> host_variables
);

[[nodiscard]] executor::exchange::forward::step create(takatori::plan::forward const& forward, compiled_info const& info);
[[nodiscard]] executor::exchange::group::step create(takatori::plan::group const& group, compiled_info const& info);
[[nodiscard]] executor::exchange::aggregate::step create(takatori::plan::aggregate const& agg, compiled_info const& info);

std::shared_ptr<executor::process::impl::variable_table_info> create_host_variable_info(
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    compiled_info const& info
);

// public for testing
std::shared_ptr<executor::process::impl::variable_table> create_host_variables(
    parameter_set const* parameters,
    std::shared_ptr<executor::process::impl::variable_table_info> const& info
);

}  // namespace impl

/**
 * @brief compile sql and store executable statement in the context
 * @param sql the sql statement to compile
 * @param ctx the compiler context filled with storage provider required to compile the sql
 * @param parameters parameters to resolve the place holder in the sql,
 * pass nullptr if place-holder resolution is not necessary.
 * @return status::ok when successful
 * @return any error and non-empty diagnostics is filled in ctx.error_info() object
 */
[[nodiscard]] status compile(std::string_view sql, compiler_context& ctx, parameter_set const* parameters = nullptr);

/**
 * @brief compile sql and store executable statement in the context
 * @param ctx the compiler context filled with prepared statement
 * @param parameters parameters to resolve the place holder in the sql,
 * pass nullptr if place-holder resolution is not necessary.
 * @return status::ok when successful
 * @return any error and non-empty diagnostics is filled in ctx.error_info() object
 */
[[nodiscard]] status compile(compiler_context &ctx, parameter_set const* parameters = nullptr);

/**
 * @brief pre-compile sql and store prepared statement in the context
 * @param sql the sql statement to compile
 * @param ctx the compiler context filled with storage provider required to pre-compile the sql
 * @return status::ok when successful
 * @return any error and non-empty diagnostics is filled in ctx.error_info() object
 */
[[nodiscard]] status prepare(std::string_view sql, compiler_context& ctx);

}  // namespace jogasaki::plan
