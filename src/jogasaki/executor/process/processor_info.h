/*
 * Copyright 2018-2024 Project Tsurugi.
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


#include <optional>
#include <string>
#include <utility>

#include <takatori/graph/graph.h>
#include <takatori/plan/graph.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/relation/graph.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <yugawara/compiled_info.h>
#include <yugawara/compiler_result.h>

#include <jogasaki/executor/process/impl/ops/write_kind.h>
#include <jogasaki/executor/process/impl/variable_table.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/plan/parameter_set.h>

namespace jogasaki::executor::process {

namespace relation = takatori::relation;
using executor::process::impl::variable_table;
using executor::process::impl::ops::write_kind;

using takatori::util::maybe_shared_ptr;

class processor_details {
public:
    processor_details() = default;

    processor_details(
        bool has_scan_operator,
        bool has_emit_operator,
        bool has_find_operator,
        bool has_join_find_or_scan_operator,
        bool has_write_operations,
        write_kind write_kind,
        bool has_values_operator
    );

    [[nodiscard]] bool has_scan_operator() const noexcept;
    [[nodiscard]] bool has_emit_operator() const noexcept;
    [[nodiscard]] bool has_find_operator() const noexcept;
    [[nodiscard]] bool has_join_find_or_scan_operator() const noexcept;
    [[nodiscard]] bool has_write_operations() const noexcept;
    [[nodiscard]] write_kind get_write_kind() const noexcept;
    [[nodiscard]] bool has_values_operator() const noexcept;

private:
    bool has_scan_operator_ = false;
    bool has_emit_operator_ = false;
    bool has_find_operator_ = false;
    bool has_join_find_or_scan_operator_ = false;
    bool has_write_operations_ = false;
    write_kind write_kind_ = write_kind::delete_;
    bool has_values_operator_ = false;
};

/**
 * @brief processor specification packing up all compile-time (takatori/yugawara) information
 * necessary for the processor to run.
 *
 * This object contains only compile time information and derived objects such as jogasaki operators
 * are not part of this info.
 * @note Instances must be fully initialized at construction because there is no valid empty state.
 * @note Copy and move operations are disabled because generated runtime operators retain pointers
 * to this instance as their compile-time context. Its identity and address must remain stable
 * throughout the operator lifetime.
 */
class processor_info {
public:
    processor_info() = delete;

    processor_info(processor_info const&) = delete;
    processor_info& operator=(processor_info const&) = delete;
    processor_info(processor_info&&) = delete;
    processor_info& operator=(processor_info&&) = delete;

    ~processor_info() = default;

    processor_info(
        relation::graph_type const& relations,
        yugawara::compiled_info info,
        std::shared_ptr<impl::block_variables_definition const> definition,
        variable_table const* host_variables = nullptr
    );

    processor_info(
        relation::graph_type const& relations,
        yugawara::compiled_info info,
        variable_table const* host_variables = nullptr
    );

    [[nodiscard]] relation::graph_type const& relations() const noexcept;

    [[nodiscard]] yugawara::compiled_info const& compiled_info() const noexcept;

    [[nodiscard]] impl::variables_info_list const& vars_info_list() const noexcept;

    [[nodiscard]] impl::block_indices const& block_indices() const noexcept;

    [[nodiscard]] processor_details const& details() const noexcept;

    [[nodiscard]] variable_table const* host_variables() const noexcept {
        return host_variables_;
    }

    /**
     * @brief returns whether the statement (not only this process) reads the tables written by the statement itself
     */
    [[nodiscard]] bool statement_reads_written_tables() const noexcept {
        return statement_reads_written_tables_;
    }

    /**
     * @brief sets whether the statement (not only this process) reads the tables written by the statement itself
     * @param arg the flag value
     */
    void statement_reads_written_tables(bool arg) noexcept {
        statement_reads_written_tables_ = arg;
    }

    /**
     * @brief records the placement captured from the compiler's operation location result
     * @param server the remote server name, or empty for the coordinator
     */
    void captured_location(std::string server) {
        captured_location_ = std::move(server);
    }

    /**
     * @brief accessor to the captured placement
     * @return the placement, or empty if no operation location result was captured
     */
    [[nodiscard]] std::optional<std::string> const& captured_location() const noexcept {
        return captured_location_;
    }

private:
    relation::graph_type const* relations_{};
    yugawara::compiled_info info_{};
    std::shared_ptr<impl::block_variables_definition const> block_variables_definition_{};
    processor_details details_{};
    variable_table const* host_variables_{};
    bool statement_reads_written_tables_{};
    std::optional<std::string> captured_location_{};

    processor_details create_details();
};

}


