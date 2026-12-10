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

#include <algorithm>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

#include <takatori/plan/process.h>

#include <jogasaki/distributed_query/operation_location.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/plan/statement_work_level.h>
#include <jogasaki/storage/storage_list.h>
#include <jogasaki/storage/storage_operation.h>

namespace jogasaki::plan {

/**
 * @brief mirror objects container
 */
class mirror_container {
public:
    using step_index = takatori::plan::process const*;

    using variable_definition = std::shared_ptr<executor::process::impl::block_variables_definition const>;

    /**
     * @brief create new object
     */
    mirror_container() = default;

    /**
     * @brief destruct the object
     */
    ~mirror_container() = default;

    mirror_container(mirror_container const& other) = delete;
    mirror_container& operator=(mirror_container const& other) = delete;
    mirror_container(mirror_container&& other) noexcept = default;
    mirror_container& operator=(mirror_container&& other) noexcept = default;

    /**
     * @brief accessor to variable definition
     * @param index the identifier for the step
     * @return reference to the variable definition
     */
    [[nodiscard]] variable_definition const& at(step_index index) const noexcept;

    /**
     * @brief set the variable definition for the specific step
     * @param index the identifier for the step
     * @param def the variable definition
     */
    void set(step_index index, variable_definition def) noexcept;

    /**
     * @brief host variable info setter
     * @param host_variable_info the host variable information to be stored in this container
     */
    void host_variable_info(std::shared_ptr<executor::process::impl::variable_table_info> host_variable_info) noexcept;

    /**
     * @brief accessor to the host variable information
     */
    std::shared_ptr<executor::process::impl::variable_table_info> const& host_variable_info() const noexcept;

    /**
     * @brief set the meta data information for the external writer used by the Emit operator (if any)
     * @param meta the record metadata for the external write
     */
    void external_writer_meta(std::shared_ptr<meta::external_record_meta> meta) noexcept;

    /**
     * @brief accessor to the external writer meta data
     * @returns external writer metadata
     */
    std::shared_ptr<meta::external_record_meta> const& external_writer_meta() const noexcept;

    /**
     * @brief accessor to the statement work level
     * @returns statement work level
     */
    [[nodiscard]] statement_work_level& work_level() noexcept;

    /**
     * @brief non-const accessor for the storage operation object
     * @note use this only when constructing the prepared statement
     */
    storage::storage_operation& mutable_storage_operation() noexcept;

    /**
     * @brief const accessor for the storage operation object
     */
    [[nodiscard]] storage::storage_operation const& storage_operation() const noexcept;

    /**
     * @brief returns whether the statement reads the tables written by the statement itself
     * @details such statement can read the rows written by itself (Halloween problem), so the executor does not use
     * iscan, which is more sensitive to the problem. This is for the whole statement, not for each process.
     */
    [[nodiscard]] bool reads_written_tables() const noexcept {
        return reads_written_tables_;
    }

    /**
     * @brief sets whether the statement reads the tables written by the statement itself
     * @param arg the flag value
     */
    void reads_written_tables(bool arg) noexcept {
        reads_written_tables_ = arg;
    }

    /**
     * @brief returns whether the statement emits the ordered relation (emit with preserve_output)
     * @details the records of the ordered relation must be written to a single writer, because the order among the
     * records written to different writers is not kept
     */
    [[nodiscard]] bool emits_ordered_relation() const noexcept {
        return emits_ordered_relation_;
    }

    /**
     * @brief sets whether the statement emits the ordered relation
     * @param arg the flag value
     */
    void emits_ordered_relation(bool arg) noexcept {
        emits_ordered_relation_ = arg;
    }

    /**
     * @brief set the process placement captured from the compiler's operation location result
     * @param locations the captured placement, or nullptr if the compiler provided no such result
     */
    void process_locations(std::shared_ptr<distributed_query::process_locations const> locations) noexcept;

    /**
     * @brief accessor to the captured process placement
     * @returns the placement, or nullptr if not captured
     */
    [[nodiscard]] std::shared_ptr<distributed_query::process_locations const> const& process_locations() const noexcept;

    // Prepared and executable statements share this snapshot after catalog DROP.
    void remote_catalogs(std::shared_ptr<distributed_query::remote_catalog_snapshot const> snapshot) noexcept {
        remote_catalogs_ = std::move(snapshot);
    }
    [[nodiscard]] std::shared_ptr<distributed_query::remote_catalog_snapshot const> const& remote_catalogs() const noexcept {
        return remote_catalogs_;
    }

    // Keep only registrations actually used by this plan, independently of the full snapshot.
    void add_remote_catalog_dependency(std::shared_ptr<yugawara::schema::catalog const> const& catalog) {
        if (std::find(remote_catalog_dependencies_.begin(), remote_catalog_dependencies_.end(), catalog)
            == remote_catalog_dependencies_.end()) {
            remote_catalog_dependencies_.push_back(catalog);
        }
    }
    [[nodiscard]] std::vector<std::shared_ptr<yugawara::schema::catalog const>> const&
    remote_catalog_dependencies() const noexcept {
        return remote_catalog_dependencies_;
    }

private:
    std::unordered_map<step_index, variable_definition> variable_definitions_{};
    std::shared_ptr<executor::process::impl::variable_table_info> host_variable_info_{};
    std::shared_ptr<meta::external_record_meta> external_writer_meta_{};
    statement_work_level work_level_{};
    storage::storage_operation storage_operation_{};
    bool reads_written_tables_{};
    bool emits_ordered_relation_{};
    std::shared_ptr<distributed_query::process_locations const> process_locations_{};
    std::shared_ptr<distributed_query::remote_catalog_snapshot const> remote_catalogs_{};
    std::vector<std::shared_ptr<yugawara::schema::catalog const>> remote_catalog_dependencies_{};
};

} // namespace jogasaki::plan
