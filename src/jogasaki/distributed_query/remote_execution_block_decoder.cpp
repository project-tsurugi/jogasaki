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
#include "remote_execution_block_decoder.h"

#include <charconv>

#include <iterator>
#include <limits>
#include <memory>
#include <queue>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

#include <takatori/type/data.h>
#include <takatori/type/type_kind.h>
#include <tateyama/proto/distributed_query/remote_execution_block.pb.h>


#include "remote_type_codec.h"
#include "remote_scalar_expression_operators.h"

namespace jogasaki::distributed_query {

namespace dqproto = tateyama::grpc::proto;

template <class T> [[nodiscard]] static bool add_unique(std::unordered_set<T>& values, T value) {
    return values.emplace(value).second;
}

[[nodiscard]] static remote_execution_block_decode_result failure(std::string message, bool unsupported = false) {
    return {{}, std::move(message), unsupported};
}

[[nodiscard]] static std::optional<remote_operator_kind> decode(dqproto::OperatorKind kind) {
    switch (kind) {
        case dqproto::OPERATOR_KIND_SCAN:
            return remote_operator_kind::scan;
        case dqproto::OPERATOR_KIND_FIND:
            return remote_operator_kind::find;
        case dqproto::OPERATOR_KIND_FILTER:
            return remote_operator_kind::filter;
        case dqproto::OPERATOR_KIND_PROJECT:
            return remote_operator_kind::project;
        case dqproto::OPERATOR_KIND_OFFER:
            return remote_operator_kind::offer;
        case dqproto::OPERATOR_KIND_UNSPECIFIED:
            break;
        default:
            break;
    }
    return {};
}

[[nodiscard]] static std::optional<remote_endpoint_kind> decode(dqproto::EndpointKind kind) {
    switch (kind) {
        case dqproto::ENDPOINT_KIND_UNBOUND:
            return remote_endpoint_kind::unbound;
        case dqproto::ENDPOINT_KIND_INCLUSIVE:
            return remote_endpoint_kind::inclusive;
        case dqproto::ENDPOINT_KIND_EXCLUSIVE:
            return remote_endpoint_kind::exclusive;
        case dqproto::ENDPOINT_KIND_PREFIXED_INCLUSIVE:
            return remote_endpoint_kind::prefixed_inclusive;
        case dqproto::ENDPOINT_KIND_PREFIXED_EXCLUSIVE:
            return remote_endpoint_kind::prefixed_exclusive;
        default:
            break;
    }
    return {};
}

[[nodiscard]] static std::optional<remote_scalar_expression_kind> decode(dqproto::ScalarExpressionKind kind) {
    switch (kind) {
        case dqproto::SCALAR_EXPRESSION_KIND_IMMEDIATE:
            return remote_scalar_expression_kind::immediate;
        case dqproto::SCALAR_EXPRESSION_KIND_VARIABLE_REFERENCE:
            return remote_scalar_expression_kind::variable_reference;
        case dqproto::SCALAR_EXPRESSION_KIND_UNARY:
            return remote_scalar_expression_kind::unary;
        case dqproto::SCALAR_EXPRESSION_KIND_CAST:
            return remote_scalar_expression_kind::cast;
        case dqproto::SCALAR_EXPRESSION_KIND_BINARY:
            return remote_scalar_expression_kind::binary;
        case dqproto::SCALAR_EXPRESSION_KIND_COMPARE:
            return remote_scalar_expression_kind::compare;
        case dqproto::SCALAR_EXPRESSION_KIND_UNSPECIFIED:
            break;
        default:
            break;
    }
    return {};
}

[[nodiscard]] static std::size_t expected_operand_count(remote_scalar_expression_kind kind) {
    switch (kind) {
        case remote_scalar_expression_kind::immediate:
        case remote_scalar_expression_kind::variable_reference:
            return 0;
        case remote_scalar_expression_kind::unary:
        case remote_scalar_expression_kind::cast:
            return 1;
        case remote_scalar_expression_kind::binary:
        case remote_scalar_expression_kind::compare:
            return 2;
    }
    return 0;
}

[[nodiscard]] static std::string id_error(char const* category, std::uint64_t id, char const* detail) {
    std::ostringstream out{};
    out << category << ' ' << id << ' ' << detail;
    return out.str();
}

[[nodiscard]] static std::optional<std::string> validate_scalar_references(remote_execution_block const& block, bool* unsupported) {
    std::unordered_set<std::uint64_t> variables{block.stream_variables.begin(), block.stream_variables.end()};
    // Validate every reference before computing expansion costs or inspecting semantic payloads.
    for (std::size_t index = 0; index < block.scalar_expressions.size(); ++index) {
        auto const& expression = block.scalar_expressions[index];
        switch (expression.kind) {
            case remote_scalar_expression_kind::immediate:
            case remote_scalar_expression_kind::variable_reference:
            case remote_scalar_expression_kind::unary:
            case remote_scalar_expression_kind::cast:
            case remote_scalar_expression_kind::binary:
            case remote_scalar_expression_kind::compare:
                break;
            default:
                if (unsupported) *unsupported = true;
                return "unknown scalar expression kind";
        }
        if (expression.operand_expression_indexes.size() != expected_operand_count(expression.kind)) {
            return id_error("scalar expression", index, "has invalid operand count");
        }
        for (auto operand : expression.operand_expression_indexes) {
            if (operand >= index) {
                return id_error("scalar expression operand", operand, "must precede its expression");
            }
        }
        if (expression.kind == remote_scalar_expression_kind::variable_reference) {
            if (!expression.variable_id) return id_error("scalar expression", index, "has no variable");
            if (variables.count(*expression.variable_id) == 0) {
                return id_error("stream variable", *expression.variable_id, "is undefined");
            }
        } else if (expression.variable_id) {
            return id_error("scalar expression", index, "has an unexpected variable");
        }
    }
    return {};
}
/**
 * @brief returns whether the type is boolean or unknown.
 * @details Portable IR carries these types, but not as a source column or a cast target;
 * unknown is not a result column type either.
 */
[[nodiscard]] static bool is_boolean_or_unknown(takatori::type::data const& type) noexcept {
    return type.kind() == takatori::type::type_kind::boolean || type.kind() == takatori::type::type_kind::unknown;
}

/**
 * @brief checks the type and the literal of a scalar expression.
 */
[[nodiscard]] static std::optional<std::string> validate_scalar_payload(remote_scalar_expression const& expression,
                                                                        bool* unsupported) {
    auto const typed = expression.kind == remote_scalar_expression_kind::immediate ||
                       expression.kind == remote_scalar_expression_kind::cast;
    if (typed && expression.type_payload.empty()) return "missing remote scalar type payload";
    if (expression.type_payload.empty()) return {};
    auto type = decode_remote_type(expression.type_payload, unsupported);
    if (!type) return "invalid remote scalar type";
    if (expression.kind == remote_scalar_expression_kind::cast && is_boolean_or_unknown(*type)) {
        if (unsupported) *unsupported = true;
        return "unsupported remote cast target type";
    }
    if (expression.kind != remote_scalar_expression_kind::immediate) return {};
    auto value = decode_remote_literal(expression.literal_payload, *type);
    if (!value || !remote_literal_fits_declared_type(*value, *type)) {
        return "invalid remote literal";
    }
    return {};
}

/**
 * @brief checks that the operator of a scalar expression is resolvable.
 */
[[nodiscard]] static std::optional<std::string> validate_scalar_operator(remote_scalar_expression const& expression,
                                                                         bool* unsupported) {
    bool supported{};
    char const* category = "binary operator";
    switch (expression.kind) {
        case remote_scalar_expression_kind::immediate:
        case remote_scalar_expression_kind::variable_reference:
            return {};
        case remote_scalar_expression_kind::unary:
            supported = remote_unary_operator(expression.operator_kind).has_value();
            category = "unary operator";
            break;
        case remote_scalar_expression_kind::binary:
            supported = remote_binary_operator(expression.operator_kind).has_value();
            break;
        case remote_scalar_expression_kind::compare:
            supported = remote_comparison_operator(expression.operator_kind).has_value();
            category = "comparison operator";
            break;
        case remote_scalar_expression_kind::cast:
            supported = remote_cast_loss_policy(expression.operator_kind).has_value();
            category = "cast loss policy";
            break;
        default:
            if (unsupported) *unsupported = true;
            return "unknown scalar expression kind";
    }
    if (supported) return {};
    if (unsupported) *unsupported = !expression.operator_kind.empty();
    return "cannot resolve " + std::string{category} + " " + expression.operator_kind;
}

/**
 * @brief checks that the scalar expressions referenced by the operators stay within the expansion limit.
 * @details Post-order operands allow one bounded, non-recursive pass. Count tree copies, not distinct nodes.
 */
[[nodiscard]] static std::optional<std::string> validate_scalar_expansion(remote_execution_block const& block) {
    constexpr auto overflow = remote_scalar_expression_expansion_limit + 1;
    auto add = [](std::size_t left, std::size_t right) {
        return left >= overflow - right ? overflow : left + right;
    };
    std::vector<std::size_t> costs{};
    costs.reserve(block.scalar_expressions.size());
    for (auto const& expression : block.scalar_expressions) {
        std::size_t cost = 1;
        for (auto operand : expression.operand_expression_indexes) cost = add(cost, costs[operand]);
        costs.emplace_back(cost);
    }
    std::size_t expanded{};
    auto count = [&](std::uint64_t index) -> std::optional<std::string> {
        if (index >= costs.size()) return "scalar expression index is out of range";
        expanded = add(expanded, costs[index]);
        if (expanded > remote_scalar_expression_expansion_limit) return "scalar expression expansion limit exceeded";
        return {};
    };
    std::vector<std::uint64_t> indexes{};
    for (auto const& op : block.operators) {
        indexes.clear();
        if (op.filter_expression_index) indexes.emplace_back(*op.filter_expression_index);
        for (auto const& column : op.project_columns) indexes.emplace_back(column.expression_index);
        if (op.source) {
            for (auto const* keys : {&op.source->find_key_expression_indexes,
                                    &op.source->lower_key_expression_indexes,
                                    &op.source->upper_key_expression_indexes}) {
                indexes.insert(indexes.end(), keys->begin(), keys->end());
            }
        }
        for (auto index : indexes) {
            if (auto error = count(index)) return error;
        }
    }
    return {};
}

// Checks run in index order and determine both the first error and whether it is unsupported; keep them together.
std::optional<std::string> validate_remote_scalar_expressions(remote_execution_block const& block, bool* unsupported) {
    if (unsupported) *unsupported = false;
    if (block.scalar_expressions.size() > remote_scalar_expression_limit) {
        return "too many scalar expressions";
    }
    if (auto error = validate_scalar_references(block, unsupported)) return error;
    for (auto const& expression : block.scalar_expressions) {
        if (auto error = validate_scalar_payload(expression, unsupported)) return error;
        if (auto error = validate_scalar_operator(expression, unsupported)) return error;
    }
    return validate_scalar_expansion(block);
}

namespace {
/** @brief Validate Portable IR in stages before reconstructing the execution graph. */
class block_validator {
public:
    explicit block_validator(remote_execution_block const& value, bool* unsupported)
        : block(std::addressof(value)), unsupported_(unsupported) {}
    std::optional<std::string> validate() {
        if (block->version == 0) return "missing RemoteExecutionBlock version";
        if (block->version != remote_execution_block::current_version) {
            if (unsupported_) *unsupported_ = true;
            return "unsupported RemoteExecutionBlock version";
        }
        if (block->scalar_expressions.size() > remote_scalar_expression_limit) {
            return "too many scalar expressions";
        }
        if (auto error = validate_types()) {
            return error;
        }
        if (block->operators.size() < 2) {
            return "operator sequence must contain a source and an offer";
        }
        if (block->operators.size() > remote_operator_limit) {
            return "too many operators";
        }
        if (auto error = collect_ids()) {
            return error;
        }
        if (auto error = validate_expressions()) {
            return error;
        }
        if (auto error = validate_operators()) {
            return error;
        }
        if (value_ids.count(block->result_value_id) == 0) {
            return "result value is undefined";
        }
        if (block->operators[order.back()].input_value_id != block->result_value_id) {
            return "result value does not match offer input";
        }
        return validate_remote_scalar_expressions(*block, unsupported_);
    }

    [[nodiscard]] std::vector<std::size_t> take_operator_order() { return std::move(order); }

private:
    std::optional<std::string> validate_types() {
        for (auto const& op : block->operators) {
            if (!op.source) continue;
            if (auto error = validate_source_types(*op.source)) {
                return error;
            }
        }
        return validate_output_types();
    }

    std::optional<std::string> validate_source_types(remote_source const& source) {
        for (auto const& column : source.columns) {
            if (column.type_payload.empty()) continue;
            auto type = decode_remote_type(column.type_payload, unsupported_);
            if (!type) {
                return "invalid remote source type";
            }
            if (is_boolean_or_unknown(*type)) {
                if (unsupported_) *unsupported_ = true;
                return "unsupported remote source type";
            }
        }
        return {};
    }

    std::optional<std::string> validate_output_types() {
        for (auto const& column : block->result_schema) {
            if (column.type_payload.empty()) {
                return "missing remote output type payload";
            }
            auto type = decode_remote_type(column.type_payload, unsupported_);
            if (!type) {
                return "invalid remote output type";
            }
            if (type->kind() == takatori::type::type_kind::unknown) {
                if (unsupported_) *unsupported_ = true;
                return "unsupported remote output type";
            }
        }
        return {};
    }

    std::optional<std::string> collect_ids() {
        for (auto id : block->values) {
            if (!add_unique(value_ids, id)) {
                return id_error("value", id, "is duplicated");
            }
        }
        for (auto id : block->stream_variables) {
            if (!add_unique(variable_ids, id)) {
                return id_error("stream variable", id, "is duplicated");
            }
        }
        for (auto id : block->external_relations) {
            if (!add_unique(external_relation_ids, id)) {
                return id_error("external relation", id, "is duplicated");
            }
        }
        for (auto const& column : block->result_schema) {
            if (!add_unique(result_column_ids, column.column_id)) {
                return id_error("result column", column.column_id, "is duplicated");
            }
        }

        for (std::size_t index = 0; index < block->scalar_expressions.size(); ++index) {
            expression_indexes.emplace(index);
        }
        return {};
    }

    std::optional<std::string> validate_expressions() {
        return validate_scalar_references(*block, unsupported_);
    }

    std::optional<std::string> validate_operator_shape(remote_operator const& op, std::size_t i) {
        if (!add_unique(operator_ids, op.operator_id)) {
            return id_error("operator", op.operator_id, "is duplicated");
        }
        bool const first = i == 0;
        bool const last = i + 1 == block->operators.size();
        if (first && op.kind != remote_operator_kind::scan && op.kind != remote_operator_kind::find) {
            return "operator graph must contain exactly one source";
        }
        if (!first && !last && op.kind != remote_operator_kind::filter && op.kind != remote_operator_kind::project) {
            return "an intermediate operator must be filter or project";
        }
        if (last && op.kind != remote_operator_kind::offer) {
            return "the last operator must be offer";
        }

        return {};
    }

    std::optional<std::string> validate_connections(remote_operator const& op, std::size_t i) {
        bool const first = i == 0;
        bool const last = i + 1 == block->operators.size();
        if (first) {
            if (op.input_value_id) {
                return "source operator must not have an input value";
            }
        } else {
            if (!op.input_value_id || value_ids.count(*op.input_value_id) == 0) {
                return id_error("operator", op.operator_id, "has an undefined input value");
            }
        }
        if (last) {
            if (op.output_value_id) {
                return "offer operator must not have an output value";
            }
        } else if (!op.output_value_id || value_ids.count(*op.output_value_id) == 0) {
            return id_error("operator", op.operator_id, "has an undefined output value");
        }
        if (i > 0 && block->operators[order[i - 1]].output_value_id != op.input_value_id) {
            return id_error("operator", op.operator_id, "is not connected to its predecessor");
        }

        return {};
    }

    std::optional<std::string> validate_source(remote_operator const& op) {
        bool const source_kind = op.kind == remote_operator_kind::scan || op.kind == remote_operator_kind::find;
        if (source_kind != op.source.has_value()) {
            return id_error("operator", op.operator_id, "has invalid source fields");
        }
        if (op.source) {
            if (auto error = validate_source_columns(op)) {
                return error;
            }
            if (auto error = validate_source_keys(op)) {
                return error;
            }
        }
        return {};
    }

    std::optional<std::string> validate_source_columns(remote_operator const& op) {
        if (!op.source->definition_id) {
            return id_error("operator", op.operator_id, "has no storage definition ID");
        }
        if (op.source->table_name.empty() || op.source->index_name.empty()) {
            return id_error("operator", op.operator_id, "has an empty storage name");
        }
        for (auto const& column : op.source->columns) {
            if (!column.column_index || column.type_payload.empty()) {
                return id_error("operator", op.operator_id, "has no source column position or type");
            }
            if (column.column_name.empty()) {
                return id_error("operator", op.operator_id, "has an empty source column");
            }
            if (variable_ids.count(column.destination_variable_id) == 0) {
                return id_error("stream variable", column.destination_variable_id, "is undefined");
            }
            if (!add_unique(defined_variable_ids, column.destination_variable_id)) {
                return id_error("stream variable", column.destination_variable_id, "is defined more than once");
            }
        }
        return {};
    }

    // operands precede their expressions (checked by validate_expressions()), so this walk terminates
    [[nodiscard]] bool refers_to_variable(std::uint64_t index) const {
        std::vector<std::uint64_t> pending{index};
        std::unordered_set<std::uint64_t> visited{};
        while (!pending.empty()) {
            auto current = pending.back();
            pending.pop_back();
            if (!visited.emplace(current).second) {
                continue;
            }
            auto const& expression = block->scalar_expressions[current];
            if (expression.kind == remote_scalar_expression_kind::variable_reference) {
                return true;
            }
            pending.insert(pending.end(), expression.operand_expression_indexes.begin(),
                           expression.operand_expression_indexes.end());
        }
        return false;
    }

    std::optional<std::string> validate_source_keys(remote_operator const& op) {
        for (auto id : op.source->lower_key_expression_indexes) {
            if (expression_indexes.count(id) == 0) {
                return id_error("lower key expression", id, "is undefined");
            }
        }
        for (auto id : op.source->upper_key_expression_indexes) {
            if (expression_indexes.count(id) == 0) {
                return id_error("upper key expression", id, "is undefined");
            }
        }
        for (auto id : op.source->find_key_expression_indexes) {
            if (expression_indexes.count(id) == 0) {
                return id_error("find key expression", id, "is undefined");
            }
        }
        if (op.kind == remote_operator_kind::scan && !op.source->find_key_expression_indexes.empty()) {
            return "scan operator must not have find keys";
        }
        // the source has no upstream, so its keys cannot refer to stream variables (including its own columns)
        for (auto const* keys : {&op.source->lower_key_expression_indexes, &op.source->upper_key_expression_indexes,
                                 &op.source->find_key_expression_indexes}) {
            for (auto id : *keys) {
                if (refers_to_variable(id)) {
                    return id_error("source key expression", id, "must not refer to a stream variable");
                }
            }
        }
        if (op.kind == remote_operator_kind::find &&
            (!op.source->lower_key_expression_indexes.empty() || !op.source->upper_key_expression_indexes.empty() ||
             op.source->lower_endpoint_kind != remote_endpoint_kind::unbound ||
             op.source->upper_endpoint_kind != remote_endpoint_kind::unbound || op.source->limit)) {
            return "find operator must not have scan endpoints or limit";
        }
        if (op.kind == remote_operator_kind::scan &&
            ((op.source->lower_endpoint_kind == remote_endpoint_kind::unbound &&
              !op.source->lower_key_expression_indexes.empty()) ||
             (op.source->upper_endpoint_kind == remote_endpoint_kind::unbound &&
              !op.source->upper_key_expression_indexes.empty()))) {
            return "unbound scan endpoint must not have keys";
        }
        return {};
    }

    std::optional<std::string> validate_filter_project(remote_operator const& op) {
        if (op.kind == remote_operator_kind::filter) {
            if (!op.filter_expression_index || expression_indexes.count(*op.filter_expression_index) == 0) {
                return id_error("operator", op.operator_id, "has an undefined filter expression");
            }
        } else if (op.filter_expression_index) {
            return id_error("operator", op.operator_id, "has an unexpected filter expression");
        }
        if (op.kind != remote_operator_kind::project && !op.project_columns.empty()) {
            return id_error("operator", op.operator_id, "has unexpected project columns");
        }
        for (auto const& column : op.project_columns) {
            if (variable_ids.count(column.destination_variable_id) == 0) {
                return id_error("stream variable", column.destination_variable_id, "is undefined");
            }
            if (!add_unique(defined_variable_ids, column.destination_variable_id)) {
                return id_error("stream variable", column.destination_variable_id, "is defined more than once");
            }
            if (expression_indexes.count(column.expression_index) == 0) {
                return id_error("project expression", column.expression_index, "is undefined");
            }
        }
        return {};
    }

    std::optional<std::string> validate_offer(remote_operator const& op) {
        if ((op.kind == remote_operator_kind::offer) != op.offer.has_value()) {
            return id_error("operator", op.operator_id, "has invalid offer fields");
        }
        if (op.offer) {
            if (external_relation_ids.count(op.offer->external_relation_id) == 0) {
                return id_error("external relation", op.offer->external_relation_id, "is undefined");
            }
            std::unordered_set<std::uint64_t> offered_columns{};
            for (auto const& column : op.offer->columns) {
                if (!offered_columns.emplace(column.destination_column_id).second) {
                    return "duplicate offer destination column";
                }
                if (variable_ids.count(column.source_variable_id) == 0) {
                    return id_error("stream variable", column.source_variable_id, "is undefined");
                }
                if (result_column_ids.count(column.destination_column_id) == 0) {
                    return id_error("result column", column.destination_column_id, "is undefined");
                }
            }
            if (offered_columns.size() != result_column_ids.size()) {
                return "offer does not bind every result column";
            }
        }
        return {};
    }

    /**
     * @brief indexes the operators by their connections.
     * @param consumers the operator position of each consumed value
     * @return the position of the single source, or the error
     */
    std::optional<std::string> index_operators(std::unordered_map<std::uint64_t, std::size_t>& consumers,
                                               std::size_t& source) {
        // Build the single chain from connection IDs, never from operator IDs or array positions.
        std::unordered_set<std::uint64_t> producers{};
        std::optional<std::size_t> found{};
        std::size_t offers{};
        for (std::size_t i = 0; i < block->operators.size(); ++i) {
            auto const& op = block->operators[i];
            if (op.kind == remote_operator_kind::scan || op.kind == remote_operator_kind::find) {
                if (found) {
                    return "operator graph must contain exactly one source";
                }
                found = i;
            }
            if (op.kind == remote_operator_kind::offer) {
                ++offers;
            }
            if (op.output_value_id && !producers.emplace(*op.output_value_id).second) {
                return "operator graph has duplicate value producers";
            }
            if (op.input_value_id && !consumers.emplace(*op.input_value_id, i).second) {
                return "operator graph must not branch";
            }
        }
        if (!found) {
            return "operator graph must contain exactly one source";
        }
        if (offers != 1) {
            return "operator graph must contain exactly one offer";
        }
        source = *found;
        return {};
    }

    /**
     * @brief follows the chain from the source to the offer and records the operator order.
     */
    std::optional<std::string> build_order(std::unordered_map<std::uint64_t, std::size_t> const& consumers,
                                           std::size_t source) {
        std::unordered_set<std::size_t> visited{};
        auto current = source;
        while (visited.emplace(current).second) {
            order.push_back(current);
            auto const& op = block->operators[current];
            if (op.kind == remote_operator_kind::offer) {
                break;
            }
            if (!op.output_value_id) {
                return "operator graph has no output value";
            }
            auto next = consumers.find(*op.output_value_id);
            if (next == consumers.end()) {
                return "operator graph has a disconnected output";
            }
            current = next->second;
        }
        if (order.size() != block->operators.size() ||
            block->operators[order.back()].kind != remote_operator_kind::offer) {
            return "operator graph contains a cycle or disconnected operators";
        }
        return {};
    }

    std::optional<std::string> validate_ordered_operator(remote_operator const& op, std::size_t position) {
        if (auto error = validate_operator_shape(op, position)) {
            return error;
        }
        if (auto error = validate_connections(op, position)) {
            return error;
        }
        if (auto error = validate_source(op)) {
            return error;
        }
        if (auto error = validate_filter_project(op)) {
            return error;
        }
        return validate_offer(op);
    }

    // The connection graph checks are order dependent and determine which plan error is reported first.
    std::optional<std::string> validate_operators() {
        std::unordered_map<std::uint64_t, std::size_t> consumers{};
        std::size_t source{};
        if (auto error = index_operators(consumers, source)) {
            return error;
        }
        if (auto error = build_order(consumers, source)) {
            return error;
        }
        for (std::size_t i = 0; i < order.size(); ++i) {
            if (auto error = validate_ordered_operator(block->operators[order[i]], i)) {
                return error;
            }
        }
        return {};
    }
    std::vector<std::size_t> order{};
    remote_execution_block const* block;
    bool* unsupported_{};
    std::unordered_set<std::uint64_t> value_ids{};
    std::unordered_set<std::uint64_t> variable_ids{};
    // stream variables defined by source or project columns; each is defined at most once, as the generator does
    std::unordered_set<std::uint64_t> defined_variable_ids{};
    std::unordered_set<std::uint64_t> external_relation_ids{};
    std::unordered_set<std::uint64_t> result_column_ids{};
    std::unordered_set<std::uint64_t> expression_indexes{};
    std::unordered_set<std::uint64_t> operator_ids{};
};
} // namespace

std::optional<std::string> validate_remote_execution_block(
    remote_execution_block const& block, std::vector<std::size_t>* operator_order, bool* unsupported) {
    if (unsupported) *unsupported = false;
    block_validator validator{block, unsupported};
    if (auto error = validator.validate()) {
        return error;
    }
    if (operator_order) {
        *operator_order = validator.take_operator_order();
    }
    return {};
}

// Only the canonical decimal form is accepted, so one definition ID has one wire representation.
[[nodiscard]] static std::optional<std::uint64_t> parse_definition_id(std::string_view identity) {
    std::uint64_t value{};
    auto const* first = identity.data();
    auto const* last = std::next(first, static_cast<std::ptrdiff_t>(identity.size()));
    auto [end, error] = std::from_chars(first, last, value);
    if (error != std::errc{} || end != last || identity != std::to_string(value)) {
        return std::nullopt;
    }
    return value;
}

// Keep field decoding in wire order so the first reported decode error remains stable.
static std::optional<std::string> decode_source(dqproto::Operator const& op, remote_operator& target,
                                                bool& unsupported) {
    auto lower_kind = decode(op.source().lower().kind());
    auto upper_kind = decode(op.source().upper().kind());
    if (!lower_kind || !upper_kind) {
        unsupported = true;
        return id_error("operator", op.operator_id(), "has unknown endpoint kind");
    }
    remote_source decoded_source{};
    decoded_source.table_name = op.source().storage().table_name();
    decoded_source.index_name = op.source().storage().index_name();
    auto const& identity = op.source().storage().remote_definition_id();
    if (!identity.empty()) {
        auto value = parse_definition_id(identity);
        if (!value) {
            return "invalid remote storage definition ID";
        }
        decoded_source.definition_id = value;
    }
    decoded_source.lower_endpoint_kind = *lower_kind;
    decoded_source.upper_endpoint_kind = *upper_kind;
    decoded_source.lower_key_expression_indexes.assign(op.source().lower().key_expression_indexes().begin(),
                                                   op.source().lower().key_expression_indexes().end());
    decoded_source.upper_key_expression_indexes.assign(op.source().upper().key_expression_indexes().begin(),
                                                   op.source().upper().key_expression_indexes().end());
    decoded_source.find_key_expression_indexes.assign(op.source().find_key_expression_indexes().begin(),
                                                  op.source().find_key_expression_indexes().end());
    decoded_source.lower_key_count = decoded_source.lower_key_expression_indexes.size();
    decoded_source.upper_key_count = decoded_source.upper_key_expression_indexes.size();
    decoded_source.find_key_count = decoded_source.find_key_expression_indexes.size();
    if (op.source().limit_presence_case() == dqproto::Source::kLimit) {
        decoded_source.limit = op.source().limit();
    }
    for (auto const& column : op.source().columns()) {
        decoded_source.columns.push_back({column.column_name(), column.destination_variable_id(),
            column.column_index_presence_case() == dqproto::SourceColumn::kColumnIndex
                ? std::optional<std::uint32_t>{column.column_index()} : std::nullopt,
            column.type_payload()});
    }
    target.source = std::move(decoded_source);
    return {};
}

// Keep field decoding in wire order so the first reported decode error remains stable.
static std::optional<std::string> decode_operator(dqproto::Operator const& op, remote_operator& target,
                                                  bool& unsupported) {
    auto kind = decode(op.kind());
    if (!kind) {
        unsupported = op.kind() != dqproto::OPERATOR_KIND_UNSPECIFIED;
        return id_error("operator", op.operator_id(), "has unknown kind");
    }
    target.operator_id = op.operator_id();
    target.kind = *kind;
    if (op.input_value_id_presence_case() == dqproto::Operator::kInputValueId) {
        target.input_value_id = op.input_value_id();
    }
    if (op.output_value_id_presence_case() == dqproto::Operator::kOutputValueId) {
        target.output_value_id = op.output_value_id();
    }
    if (op.has_source()) {
        if (auto error = decode_source(op, target, unsupported)) {
            return error;
        }
    }
    if (op.filter_expression_index_presence_case() == dqproto::Operator::kFilterExpressionIndex) {
        target.filter_expression_index = op.filter_expression_index();
    }
    for (auto const& column : op.project_columns()) {
        if (column.expression_index_presence_case() != dqproto::ProjectColumn::kExpressionIndex) {
            return "project expression index is missing";
        }
        target.project_columns.push_back({column.destination_variable_id(), column.expression_index()});
    }
    if (op.has_offer()) {
        remote_offer offer{};
        offer.external_relation_id = op.offer().external_relation_id();
        for (auto const& column : op.offer().columns()) {
            offer.columns.push_back({column.source_variable_id(), column.destination_column_id()});
        }
        target.offer = std::move(offer);
    }
    return {};
}

remote_execution_block_decode_result decode_remote_execution_block(std::string_view payload) {
    if (payload.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return failure("RemoteExecutionBlock payload is too large");
    }
    dqproto::RemoteExecutionBlock source{};
    if (!source.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        return failure("invalid RemoteExecutionBlock protobuf payload");
    }

    // An unknown format must not be interpreted as the current version's structure.
    if (source.version() == 0) return failure("missing RemoteExecutionBlock version");
    if (source.version() != remote_execution_block::current_version) return failure("unsupported RemoteExecutionBlock version", true);

    if (source.scalar_expressions_size() > static_cast<int>(remote_scalar_expression_limit)) {
        return failure("too many scalar expressions");
    }

    remote_execution_block block{};
    block.version = source.version();
    block.result_value_id = source.result_value_id();
    block.values.assign(source.value_ids().begin(), source.value_ids().end());
    block.stream_variables.assign(source.stream_variable_ids().begin(), source.stream_variable_ids().end());
    block.external_relations.assign(source.external_relation_ids().begin(), source.external_relation_ids().end());

    for (auto const& expression : source.scalar_expressions()) {
        auto kind = decode(expression.kind());
        if (!kind) {
            return failure(id_error("scalar expression", block.scalar_expressions.size(), "has unknown kind"),
                expression.kind() != dqproto::SCALAR_EXPRESSION_KIND_UNSPECIFIED);
        }
        remote_scalar_expression target{};
        target.kind = *kind;
        target.operator_kind = expression.operator_kind();
        target.value_kind = expression.value_kind();
        target.value = expression.value();
        target.type = expression.type();
        target.type_payload = expression.type_payload();
        target.literal_payload = expression.literal_payload();
        if (expression.variable_id_presence_case() == dqproto::ScalarExpression::kVariableId) {
            target.variable_id = expression.variable_id();
        }
        target.operand_expression_indexes.assign(expression.operand_expression_indexes().begin(),
                                             expression.operand_expression_indexes().end());
        block.scalar_expressions.emplace_back(std::move(target));
    }

    if (source.operators_size() > static_cast<int>(remote_operator_limit)) {
        return failure("too many operators");
    }
    for (auto const& op : source.operators()) {
        remote_operator target{};
        bool unsupported{};
        if (auto error = decode_operator(op, target, unsupported)) {
            return failure(std::move(*error), unsupported);
        }
        block.operators.emplace_back(std::move(target));
    }
    for (auto const& column : source.result_schema().columns()) {
        block.result_schema.push_back({column.column_id(), column.type(), column.nullable(), column.type_payload()});
    }

    std::vector<std::size_t> order{};
    bool unsupported{};
    if (auto error = validate_remote_execution_block(block, &order, &unsupported)) {
        return failure(std::move(*error), unsupported);
    }
    return {std::move(block), {}, false, std::move(order)};
}

} // namespace jogasaki::distributed_query
