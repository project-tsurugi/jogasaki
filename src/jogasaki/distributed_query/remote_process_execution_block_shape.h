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

#include <cstddef>

#include <takatori/relation/graph.h>

namespace jogasaki::distributed_query {

enum class remote_process_source_kind {
    scan,
    find,
};

struct remote_process_execution_block_shape {
    bool eligible{};
    remote_process_source_kind source{};
    std::size_t intermediate_count{};
};

/** @brief inspects the eligible source kind and intermediate operator count */
[[nodiscard]] remote_process_execution_block_shape inspect_remote_process_execution_block_shape(
    takatori::relation::graph_type const& graph);

/**
 * @brief returns whether the process graph matches the phase-1 remote execution shape
 * @details The accepted shape is scan/find followed by zero or more filter/project operators
 * and a terminal offer. Empty or disconnected graphs, branches, cycles, missing connections,
 * and any other operators are rejected. This function checks graph structure only.
 * @param graph the relation graph to inspect
 * @return true if the graph is eligible
 */
[[nodiscard]] bool is_remote_process_execution_block_shape(
    takatori::relation::graph_type const& graph);

} // namespace jogasaki::distributed_query
