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
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>

#include <takatori/plan/graph.h>
#include <takatori/plan/process.h>
#include <takatori/plan/step.h>

#include <jogasaki/error_code.h>

namespace yugawara {
class compiled_info;
} // namespace yugawara

namespace jogasaki::distributed_query {

class remote_catalog_snapshot;

/**
 * @brief engine-side view of the operation locations calculated by the compiler
 * @details The result is defined only for steps of the graph it was computed for.
 */
class operation_locations {
public:
    using location_id_type = std::uint64_t;
    using location_id_set_type = std::set<location_id_type>;
    static constexpr location_id_type local_location_id = 0;

    operation_locations() = default;
    operation_locations(operation_locations const&) = default;
    operation_locations& operator=(operation_locations const&) = default;
    operation_locations(operation_locations&&) = default;
    operation_locations& operator=(operation_locations&&) = default;
    virtual ~operation_locations() = default;

    [[nodiscard]] virtual location_id_set_type find(takatori::plan::step const& step) const = 0;
    [[nodiscard]] virtual std::string location_name(location_id_type id) const = 0;
};

/** @brief placement of one compiled process; an empty server denotes the coordinator */
struct process_location {
    std::string server{};
    operation_locations::location_id_type id{operation_locations::local_location_id};
};

/**
 * @brief process placements copied from an operation location result
 * @details The entries are keyed by compiled process identity and do not retain the source query.
 */
class process_locations {
public:
    using entity_type = std::unordered_map<takatori::plan::process const*, process_location>;

    process_locations() = default;

    /**
     * @brief constructs a captured process placement set
     * @param entity process placements keyed by compiled process identity
     */
    explicit process_locations(entity_type entity) noexcept;

    /**
     * @brief returns the captured placement of a process
     * @param process the compiled process to inspect
     * @return the captured placement, or nullptr if the process was not captured
     */
    [[nodiscard]] process_location const* find(takatori::plan::process const& process) const noexcept;

    /** @return the number of captured process placements */
    [[nodiscard]] std::size_t size() const noexcept;

private:
    entity_type entity_{};
};

struct process_locations_result {
    std::shared_ptr<process_locations const> locations{};
    /// @brief diagnostic for an invalid compiler result
    std::string error{};
    error_code code{error_code::unsupported_compiler_feature_exception};
};

/**
 * @brief captures the compiler-provided placement of each process without changing the graph
 * @details Local placement takes precedence when the compiler reports both local and remote locations.
 * A process with no executable location, multiple remote-only locations, or an unknown location is rejected.
 * Remote processes must have a single forward output and a supported remote execution block.
 * @param catalogs the catalog snapshot used to validate remote execution blocks
 * @param compiled_info the analysis result of the same compilation, used to reject types and operations outside
 * remote execution before execution (L3-04 R08); types are not checked if absent
 * @param graph the compiled plan graph
 * @param query the operation location result obtained from the compiler
 * @return the captured process placements, or a compiler error for an invalid result
 */
[[nodiscard]] process_locations_result capture_process_locations(
    takatori::plan::graph_type const& graph,
    operation_locations const& query,
    remote_catalog_snapshot const* catalogs = nullptr,
    yugawara::compiled_info const* compiled_info = nullptr);

}  // namespace jogasaki::distributed_query
