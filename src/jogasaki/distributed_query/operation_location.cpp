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
#include "operation_location.h"

#include <stdexcept>
#include <utility>

#include <takatori/plan/exchange.h>
#include <takatori/plan/step_kind.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/relation/step/offer.h>
#include <takatori/util/downcast.h>
#include <yugawara/binding/extract.h>

#include <jogasaki/distributed_query/remote_execution_block.h>
#include <jogasaki/distributed_query/remote_process_execution_block_shape.h>

namespace jogasaki::distributed_query {

// The remote task writes into exactly one downstream, and the worker rebuilds its output as a
// forward, which is also what the compiler makes of a fence.
[[nodiscard]] static bool has_single_forward_output(takatori::plan::process const& process) {
    auto downstreams = process.downstreams();
    if (downstreams.size() != 1) {
        return false;
    }
    for (auto const& relation : process.operators()) {
        if (relation.kind() != takatori::relation::expression_kind::offer) {
            continue;
        }
        auto const& offer = takatori::util::unsafe_downcast<takatori::relation::step::offer>(relation);
        auto const& exchange = yugawara::binding::extract<takatori::plan::exchange>(offer.destination());
        if (exchange.kind() != takatori::plan::step_kind::forward || &exchange != &downstreams[0]) {
            return false;
        }
    }
    return true;
}

process_locations::process_locations(entity_type entity) noexcept : entity_(std::move(entity)) {}

process_location const* process_locations::find(takatori::plan::process const& process) const noexcept {
    auto it = entity_.find(&process);
    return it == entity_.end() ? nullptr : &it->second;
}
std::size_t process_locations::size() const noexcept {
    return entity_.size();
}
process_locations_result capture_process_locations(
    takatori::plan::graph_type const& graph,
    operation_locations const& query,
    remote_catalog_snapshot const* catalogs,
    yugawara::compiled_info const* compiled_info
) {
    process_locations::entity_type entity{};
    std::size_t remotes{};
    // Current exchanges run on the coordinator, so only process steps are placed.
    for (auto const& step : graph) {
        if (step.kind() != takatori::plan::step_kind::process) {
            continue;
        }
        auto const& process = takatori::util::unsafe_downcast<takatori::plan::process>(step);
        auto ids = query.find(process);
        if (ids.empty()) {
            return {{}, "no executable location for a compiled process", error_code::compile_exception};
        }
        // A location-independent process can also run locally. Prefer the coordinator
        // before requiring a unique remote location (including Phase-C0 relay processes).
        if (ids.find(operation_locations::local_location_id) != ids.end()) {
            entity.emplace(&process, process_location{});
            continue;
        }
        if (ids.size() != 1) {
            return {{}, "remote execution requires exactly one executable location per process", error_code::compile_exception};
        }
        auto id = *ids.begin();
        std::string server{};
        try {
            server = query.location_name(id);
        } catch (std::out_of_range const&) {
            return {{}, "unknown location ID " + std::to_string(id), error_code::compile_exception};
        }
        if (server.empty()) {
            return {{}, "remote location ID " + std::to_string(id) + " has no server name", error_code::compile_exception};
        }
        if (++remotes > 1) {
            return {{}, "remote execution permits at most one remote execution block per SQL execution"};
        }
        if (!is_remote_process_execution_block_shape(process.operators())) {
            return {{},
                    "the compiler did not separate the remote process from local operators; "
                    "remote execution does not rewrite a plan with operation locations"};
        }
        if (!has_single_forward_output(process)) {
            return {{}, "remote process output must be a single forward exchange in remote execution"};
        }
        remote_execution_block_generation_error error{};
        if (!create_remote_execution_block(process.operators(), compiled_info, nullptr, nullptr, catalogs, server, &error)) {
            return {{}, std::move(error.message), error.code};
        }
        entity.emplace(&process, process_location{std::move(server), id});
    }
    return {std::make_shared<process_locations const>(std::move(entity)), {}, error_code::none};
}

}  // namespace jogasaki::distributed_query
