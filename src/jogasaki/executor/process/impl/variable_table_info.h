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

#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <takatori/descriptor/element.h>
#include <takatori/descriptor/variable.h>
#include <takatori/relation/expression.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/relation/graph.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <yugawara/compiled_info.h>

#include <jogasaki/executor/process/impl/region_id.h>
#include <jogasaki/meta/record_meta.h>

namespace yugawara::analyzer {
class block;
class variable_liveness_analyzer;
}

namespace jogasaki::executor::process::impl {

using takatori::util::maybe_shared_ptr;
namespace relation = takatori::relation;

/**
 * @brief value location information
 */
class value_info {
public:
    /**
     * @brief create empty info
     */
    constexpr value_info() = default;

    /**
     * @brief create new object
     * @param value_offset offset of the value
     * @param nullity_offset nullity offset of the value
     * @param index field index in the record
     * @param region identifies the region whose variable_table holds this value.
     */
    constexpr value_info(
        std::size_t value_offset,
        std::size_t nullity_offset,
        std::size_t index,
        region_id region
    ) noexcept :
        value_offset_(value_offset),
        nullity_offset_(nullity_offset),
        index_(index),
        region_id_(region)
    {}

    /**
     * @brief value offset getter for the value
     * @return value offset
     */
    [[nodiscard]] std::size_t value_offset() const noexcept;

    /**
     * @brief nullity offset getter for the value
     * @return nullity offset
     */
    [[nodiscard]] std::size_t nullity_offset() const noexcept;

    /**
     * @brief index of the field in the target record or record_meta
     * @return field index
     */
    [[nodiscard]] std::size_t index() const noexcept;

    /**
     * @brief identifier of the region whose variable_table holds this value
     * @return region_id identifying the region, or an undefined region_id if not set
     */
    [[nodiscard]] region_id region() const noexcept;

private:
    std::size_t value_offset_{};
    std::size_t nullity_offset_{};
    std::size_t index_{};
    region_id region_id_{};
};

/**
 * @brief information on variable table
 */
class variable_table_info {
public:
    using variable = takatori::descriptor::variable;
    using entity_type = std::unordered_map<variable, value_info>;
    using variable_indices = std::unordered_map<variable, std::size_t>;
    using named_map_type = std::unordered_map<std::string, value_info>;

    /**
     * @brief construct empty instance
     */
    variable_table_info() = default;

    /**
     * @brief construct new instance
     * @param value_map variable mapping to value offset info. in the store
     * @param meta metadata of the block variable store
     * @param parent parent block's variable_table_info for delegation (nullptr for head block)
     * @attention offset retrieved from value_map and meta should be identical if they correspond to the same variable.
     * Constructor below is more convenient if meta and variable indices are available.
     * @note parent must outlive this object. Safe when stored in a pre-reserved variables_info_list.
     */
    variable_table_info(
        entity_type map,
        maybe_shared_ptr<meta::record_meta> meta,
        variable_table_info const* parent = nullptr
    );

    /**
     * @brief construct new instance with variable name support
     * @param indices variable mapping to field index that can be used to retrieve offset from meta
     * @param names the name to variable mapping which provide name mapping support with at(name) function.
     * @param meta metadata of the block variable store
     */
    variable_table_info(
        variable_indices const& indices,
        std::unordered_map<std::string, takatori::descriptor::variable> const& names,
        maybe_shared_ptr<meta::record_meta> meta
    );

    /**
     * @brief construct new instance
     * @param indices variable mapping to field index that can be used to retrieve offset from meta
     * @param meta metadata of the block variable store
     * @param r region that this object manages
     */
    variable_table_info(
        variable_indices const& indices,
        maybe_shared_ptr<meta::record_meta> meta,
        region_id r
    );

    /**
     * @brief getter for value location info. for the given variable
     * @details If the variable is not in this block's own map, delegates to parent recursively.
     * @param var the variable descriptor
     * @return value_info for the variable (block_index indicates which variable_table holds it)
     * @throws std::out_of_range if not found in this block or any ancestor
     */
    [[nodiscard]] value_info const& at(variable const& var) const;

    /**
     * @brief getter for value location info. for the given variable
     * @param var the variable descriptor
     * @return value_info for the variable
     */
    [[nodiscard]] value_info const& at(std::string_view name) const;

    /**
     * @brief setter of the name to variable mapping
     * @param name the name of the variable
     * @param var the variable descriptor
     */
    void add(std::string_view name, variable const& var);

    /**
     * @brief returns if the value exists in this block's own map or any ancestor
     * @param var the variable descriptor
     * @return true if this object or an ancestor contains the variable
     * @return false otherwise
     */
    [[nodiscard]] bool exists(variable const& var) const;

    /**
     * @brief returns if the value exists in this block's own map only (no parent delegation)
     * @param var the variable descriptor
     * @return true if this object's own map contains the variable
     * @return false otherwise
     */
    [[nodiscard]] bool exists_local(variable const& var) const;

    /**
     * @brief returns if the value exists for the given variable
     * @param var the variable descriptor
     * @return true if this object contains the variable
     * @return false otherwise
     */
    [[nodiscard]] bool exists(std::string_view name) const;

    /**
     * @brief returns begin iterator for the non-named variables
     */
    [[nodiscard]] auto variable_list_begin() const noexcept {
        return map_.begin();
    }

    /**
     * @brief returns end iterator for the non-named variables
     */
    [[nodiscard]] auto variable_list_end() const noexcept {
        return map_.end();
    }

    /**
     * @brief returns begin iterator for the named variables
     */
    [[nodiscard]] auto name_list_begin() const noexcept {
        return named_map_.begin();
    }

    /**
     * @brief returns end iterator for the named variables
     */
    [[nodiscard]] auto name_list_end() const noexcept {
        return named_map_.end();
    }

    /**
     * @brief returns size for the named variables
     */
    [[nodiscard]] std::size_t name_list_size() const noexcept {
        return named_map_.size();
    }

    /**
     * @brief returns whether the named variables is empty or not
     */
    [[nodiscard]] bool name_list_empty() const noexcept {
        return named_map_.empty();
    }

    /**
     * @brief returns size for the non-named variables
     */
    [[nodiscard]] std::size_t variable_list_size() const noexcept {
        return map_.size();
    }

    /**
     * @brief returns whether the non-named variables is empty or not
     */
    [[nodiscard]] bool variable_list_empty() const noexcept {
        return map_.empty();
    }

    /**
     * @brief accessor to metadata of variable store
     */
    [[nodiscard]] maybe_shared_ptr<meta::record_meta> const& meta() const noexcept;

private:
    entity_type map_{};
    named_map_type named_map_{};
    maybe_shared_ptr<meta::record_meta> meta_{std::make_shared<meta::record_meta>()};
    variable_table_info const* parent_{nullptr};
};

using variables_info_list = std::vector<variable_table_info>;
using block_indices = std::unordered_map<relation::expression const*, std::size_t>;

/**
 * @brief block variable information produced by a single process analysis
 * @details indices maps operators in the analyzed graph to entries in variables. The two members
 * must therefore be created from the same graph and compiled information.
 */
class block_variables_definition {
public:
    /**
     * @brief creates block variable information for a process
     * @param relations relational operator graph in the process
     * @param info compiled information for the process
     */
    block_variables_definition(
        relation::graph_type const& relations,
        yugawara::compiled_info const& info
    );

    block_variables_definition(block_variables_definition const&) = delete;
    block_variables_definition& operator=(block_variables_definition const&) = delete;
    block_variables_definition(block_variables_definition&&) = delete;
    block_variables_definition& operator=(block_variables_definition&&) = delete;
    ~block_variables_definition() = default;

    /**
     * @return variable information ordered by block index
     */
    [[nodiscard]] variables_info_list const& variables() const noexcept;

    /**
     * @return mapping from relational operators to block indices
     */
    [[nodiscard]] block_indices const& indices() const noexcept;

private:
    variables_info_list variables_{};
    block_indices indices_{};

    void build_block(
        yugawara::analyzer::block const& block,
        yugawara::analyzer::variable_liveness_analyzer& analyzer,
        yugawara::compiled_info const& info,
        variable_table_info const* parent
    );
};

/**
 * @brief create block related information about the operators in a process
 * @param relations relational operator graph in one process
 * @param info compiled info for the process
 * @return the list of variable table information ordered by block index and the corresponding
 * operator-to-block mapping
 */
[[nodiscard]] std::shared_ptr<block_variables_definition const> create_block_variables_definition(
    relation::graph_type const& relations,
    yugawara::compiled_info const& info
);

}


