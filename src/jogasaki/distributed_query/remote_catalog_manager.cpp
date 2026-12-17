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
#include "remote_catalog_manager.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>
#include <glog/logging.h>

#include <takatori/type/table.h>
#include <takatori/type/type_kind.h>
#include <takatori/util/downcast.h>
#include <takatori/util/reference_vector.h>
#include <yugawara/aggregate/configurable_provider.h>
#include <yugawara/aggregate/declaration.h>
#include <yugawara/function/configurable_provider.h>
#include <yugawara/function/declaration.h>
#include <yugawara/schema/configurable_provider.h>
#include <yugawara/schema/declaration.h>
#include <yugawara/storage/column.h>
#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index.h>
#include <yugawara/storage/table.h>
#include <yugawara/variable/criteria.h>
#include <yugawara/variable/nullity.h>

#include <jogasaki/logging.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/utils/finally.h>

namespace jogasaki::distributed_query {

namespace {

using index_type = remote_catalog_information::index_type;

} // namespace

[[nodiscard]] static bool valid_utf8(std::string_view text) noexcept {
    std::size_t i = 0;
    while (i < text.size()) {
        auto c = static_cast<unsigned char>(text[i]);
        if (c < 0x80U) {
            ++i;
            continue;
        }
        std::size_t length{};
        std::uint32_t code{};
        std::uint32_t minimum{};
        if ((c & 0xE0U) == 0xC0U) {
            length = 2;
            code = c & 0x1FU;
            minimum = 0x80U;
        } else if ((c & 0xF0U) == 0xE0U) {
            length = 3;
            code = c & 0x0FU;
            minimum = 0x800U;
        } else if ((c & 0xF8U) == 0xF0U) {
            length = 4;
            code = c & 0x07U;
            minimum = 0x10000U;
        } else {
            return false;
        }
        if (text.size() - i < length) {
            return false;
        }
        for (std::size_t k = 1; k < length; ++k) {
            auto next = static_cast<unsigned char>(text[i + k]);
            if ((next & 0xC0U) != 0x80U) {
                return false;
            }
            code = (code << 6U) | (next & 0x3FU);
        }
        // overlong forms, surrogates, and values above U+10FFFF
        if (code < minimum || code > 0x10FFFFU || (code >= 0xD800U && code <= 0xDFFFU)) {
            return false;
        }
        i += length;
    }
    return true;
}

[[nodiscard]] static bool valid_name(std::string_view name) noexcept {
    return !name.empty() && std::find(name.begin(), name.end(), '\0') == name.end() && valid_utf8(name);
}

// Column types accepted by local table definitions; remote execution does not widen them (Current Jogasaki Execution
// Constraints).
[[nodiscard]] static bool supported_column_type(takatori::type::data const& type) noexcept {
    using takatori::type::type_kind;
    switch (type.kind()) {
        case type_kind::int4:
        case type_kind::int8:
        case type_kind::float4:
        case type_kind::float8:
        case type_kind::decimal:
        case type_kind::character:
        case type_kind::octet:
        case type_kind::date:
        case type_kind::time_of_day:
        case type_kind::time_point:
        case type_kind::blob:
        case type_kind::clob:
            return true;
        default:
            return false;
    }
}

/**
 * @brief parameter and return types of function declarations other than the table type.
 * @details Function declarations are name and type resolution metadata only (L3-02); they are not executed remotely,
 * so built-in signatures with types that table columns reject are accepted. Types outside remote execution
 * RemoteDataType (array, record, row_reference, declared, extension, row_id) and types Tsurugi does not support (bit,
 * interval) are not.
 */
[[nodiscard]] static bool supported_signature_type(takatori::type::data const& type) noexcept {
    using takatori::type::type_kind;
    switch (type.kind()) {
        case type_kind::boolean:
        case type_kind::int1:
        case type_kind::int2:
        case type_kind::unknown:
            return true;
        default:
            return supported_column_type(type);
    }
}

[[nodiscard]] static std::string validate_return_type(remote_catalog_information::type_ptr const& type,
                                                      bool table_valued) {
    if (!type) {
        return "missing return type";
    }
    if (!table_valued) {
        return type->kind() == takatori::type::type_kind::table
                   ? "table type is returned only by a table-valued function"
                   : std::string{};
    }
    if (type->kind() != takatori::type::type_kind::table) {
        return "table-valued function must return a table type";
    }
    std::unordered_set<std::string> names{};
    for (auto const& column : takatori::util::unsafe_downcast<takatori::type::table>(*type).columns()) {
        if (!valid_name(column.name())) {
            return "invalid table type column name";
        }
        if (!names.emplace(column.name()).second) {
            return "duplicate table type column name";
        }
    }
    return {};
}

[[nodiscard]] static std::string
validate_parameter_types(std::vector<remote_catalog_information::type_ptr> const& types) {
    for (auto const& type : types) {
        if (!type) {
            return "missing parameter type";
        }
    }
    return {};
}

[[nodiscard]] static bool same_types(std::vector<remote_catalog_information::type_ptr> const& a,
                                     std::vector<remote_catalog_information::type_ptr> const& b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (!(*a[i] == *b[i])) {
            return false;
        }
    }
    return true;
}

// regular function features: exactly one of scalar_function and table_valued_function
[[nodiscard]] static std::optional<bool> table_valued(yugawara::function::function_feature_set const& features) {
    using yugawara::function::function_feature;
    bool scalar = false;
    bool table = false;
    for (auto feature : features) {
        if (feature == function_feature::scalar_function) {
            scalar = true;
        } else if (feature == function_feature::table_valued_function) {
            table = true;
        } else {
            return std::nullopt;
        }
    }
    if (scalar == table) {
        return std::nullopt;
    }
    return table;
}

/**
 * @brief validates function declarations of one kind in a schema.
 * @details Overloads are allowed; the same name with the same parameter types is ambiguous and rejected.
 */
template <class Function, class ReturnCheck>
[[nodiscard]] static std::string validate_functions(std::vector<index_type> const& members,
                                                    std::vector<Function> const& functions, ReturnCheck return_check,
                                                    char const* kind) {
    for (std::size_t i = 0; i < members.size(); ++i) {
        auto const& function = functions[members[i]];
        if (!valid_name(function.name)) {
            return std::string{"invalid "} + kind + " name";
        }
        if (auto error = validate_parameter_types(function.parameter_types); !error.empty()) {
            return error + " of " + kind + ": " + function.name;
        }
        if (auto error = return_check(function); !error.empty()) {
            return error + " of " + kind + ": " + function.name;
        }
        for (std::size_t j = 0; j < i; ++j) {
            auto const& other = functions[members[j]];
            if (other.name == function.name && same_types(other.parameter_types, function.parameter_types)) {
                return std::string{"duplicate "} + kind + " signature: " + function.name;
            }
        }
    }
    return {};
}

/**
 * @brief assigns the single owner of each element referenced from owner lists.
 * @return empty on success, or the violation
 */
template <class Owner, class Members>
[[nodiscard]] static std::string
assign_owners(std::vector<Owner> const& owners, Members members, std::size_t element_count,
              std::vector<std::optional<std::size_t>>& result, char const* element_kind) {
    result.assign(element_count, std::nullopt);
    for (std::size_t owner = 0; owner < owners.size(); ++owner) {
        for (auto element : members(owners[owner])) {
            if (element >= element_count) {
                return std::string{element_kind} + " index out of range";
            }
            if (result[element]) {
                return std::string{element_kind} + (*result[element] == owner ? " referenced twice by one owner"
                                                                              : " referenced by multiple owners");
            }
            result[element] = owner;
        }
    }
    for (auto const& owner : result) {
        if (!owner) {
            return std::string{"orphan "} + element_kind;
        }
    }
    return {};
}

namespace {

using owners_type = std::vector<std::optional<std::size_t>>;

} // namespace

[[nodiscard]] static std::string validate_table(remote_catalog_information const& info, index_type t) {
    auto const& table = info.tables[t];
    if (!valid_name(table.name)) {
        return "invalid table name";
    }
    if (table.columns.empty()) {
        return "table has no columns: " + table.name;
    }
    std::unordered_set<std::string> column_names{};
    for (auto c : table.columns) {
        auto const& column = info.columns[c];
        if (!valid_name(column.name)) {
            return "invalid column name in table " + table.name;
        }
        if (!column_names.emplace(column.name).second) {
            return "duplicate column name: " + column.name;
        }
        if (!column.type) {
            return "missing column type: " + column.name;
        }
    }
    return {};
}

[[nodiscard]] static std::string validate_index(remote_catalog_information const& info, index_type i,
                                                owners_type const& table_owner, owners_type const& index_owner,
                                                owners_type const& column_owner) {
    auto const& index = info.indices[i];
    if (!valid_name(index.name)) {
        return "invalid index name";
    }
    if (!index.table || *index.table >= info.tables.size()) {
        return "index table out of range: " + index.name;
    }
    if (table_owner[*index.table] != index_owner[i]) {
        return "index table is in another schema: " + index.name;
    }
    if (index.keys.empty()) {
        return "index has no keys: " + index.name;
    }
    std::unordered_set<index_type> used{};
    auto check = [&](std::optional<index_type> column) -> std::string {
        if (!column || *column >= info.columns.size()) {
            return "index column out of range: " + index.name;
        }
        if (column_owner[*column] != *index.table) {
            return "index column is not in its table: " + index.name;
        }
        if (!used.emplace(*column).second) {
            return "duplicate index column: " + index.name;
        }
        return {};
    };
    for (auto const& key : index.keys) {
        if (auto error = check(key.column); !error.empty()) {
            return error;
        }
    }
    // Keys and values each prohibit duplicates; a declared key may also be stored as a value.
    used.clear();
    for (auto value : index.values) {
        if (auto error = check(value); !error.empty()) {
            return error;
        }
    }
    return {};
}

[[nodiscard]] static std::string validate_schema(remote_catalog_information const& info,
                                                 remote_catalog_information::schema const& schema,
                                                 owners_type const& table_owner, owners_type const& index_owner,
                                                 owners_type const& column_owner) {
    std::unordered_set<std::string> table_names{};
    for (auto t : schema.tables) {
        if (!table_names.emplace(info.tables[t].name).second) {
            return "duplicate table name: " + info.tables[t].name;
        }
        if (auto error = validate_table(info, t); !error.empty()) {
            return error;
        }
    }
    std::unordered_set<std::string> index_names{};
    for (auto i : schema.indices) {
        if (!index_names.emplace(info.indices[i].name).second) {
            return "duplicate index name: " + info.indices[i].name;
        }
        if (auto error = validate_index(info, i, table_owner, index_owner, column_owner); !error.empty()) {
            return error;
        }
    }
    if (auto error = validate_functions(
            schema.functions, info.functions,
            [](remote_catalog_information::function const& f) -> std::string {
                if (f.remote_definition_id == yugawara::function::declaration::unresolved_definition_id) {
                    return "unresolved remote definition ID";
                }
                auto tvf = table_valued(f.features);
                if (!tvf) {
                    return "invalid function features";
                }
                return validate_return_type(f.return_type, *tvf);
            },
            "function");
        !error.empty()) {
        return error;
    }
    if (auto error = validate_functions(
            schema.aggregate_functions, info.aggregate_functions,
            [](remote_catalog_information::aggregate_function const& f) -> std::string {
                if (f.remote_definition_id == yugawara::aggregate::declaration::unresolved_definition_id) {
                    return "unresolved remote definition ID";
                }
                return validate_return_type(f.return_type, false);
            },
            "aggregate function");
        !error.empty()) {
        return error;
    }
    return {};
}

/**
 * @brief finds a parameter or return type of a function declaration outside the catalog transfer scope.
 * @return empty if every type is supported, or the reason
 */
template <class Function>
[[nodiscard]] static std::string find_unsupported_signature_type(Function const& function, char const* kind) {
    for (auto const& type : function.parameter_types) {
        if (type && !supported_signature_type(*type)) {
            return std::string{"unsupported parameter type of "} + kind + ": " + function.name;
        }
    }
    auto const& type = function.return_type;
    if (!type) {
        return {};
    }
    if (type->kind() != takatori::type::type_kind::table) {
        return supported_signature_type(*type) ? std::string{}
                                               : std::string{"unsupported return type of "} + kind + ": " +
                                                     function.name;
    }
    for (auto const& column : takatori::util::unsafe_downcast<takatori::type::table>(*type).columns()) {
        if (!supported_signature_type(column.type())) {
            return std::string{"unsupported table type column type of "} + kind + ": " + function.name;
        }
    }
    return {};
}

/**
 * @brief finds a data type outside the catalog transfer scope.
 * @details Such a catalog fails as unsupported rather than invalid (L3-02 data type). This runs after the structural
 * validation, so a malformed catalog is reported as invalid even if it also has such a type.
 * @return empty if every type is supported, or the reason
 */
[[nodiscard]] static std::string find_unsupported_type(remote_catalog_information const& info) {
    for (auto const& column : info.columns) {
        if (column.type && !supported_column_type(*column.type)) {
            return "unsupported column type: " + column.name;
        }
    }
    for (auto const& function : info.functions) {
        if (auto error = find_unsupported_signature_type(function, "function"); !error.empty()) {
            return error;
        }
    }
    for (auto const& function : info.aggregate_functions) {
        if (auto error = find_unsupported_signature_type(function, "aggregate function"); !error.empty()) {
            return error;
        }
    }
    return {};
}

/**
 * @brief validates the structure of the fetched catalog.
 * @details Whether each type is in the transfer scope is checked separately by find_unsupported_type().
 */
[[nodiscard]] static std::string validate(remote_catalog_information const& info) {
    std::vector<std::optional<std::size_t>> table_owner{};
    std::vector<std::optional<std::size_t>> index_owner{};
    std::vector<std::optional<std::size_t>> column_owner{};
    if (auto error = assign_owners(
            info.schemas, [](auto const& s) -> auto const& { return s.tables; }, info.tables.size(), table_owner,
            "table");
        !error.empty()) {
        return error;
    }
    if (auto error = assign_owners(
            info.schemas, [](auto const& s) -> auto const& { return s.indices; }, info.indices.size(), index_owner,
            "index");
        !error.empty()) {
        return error;
    }
    if (auto error = assign_owners(
            info.tables, [](auto const& t) -> auto const& { return t.columns; }, info.columns.size(), column_owner,
            "column");
        !error.empty()) {
        return error;
    }
    std::vector<std::optional<std::size_t>> function_owner{};
    std::vector<std::optional<std::size_t>> aggregate_owner{};
    if (auto error = assign_owners(
            info.schemas, [](auto const& s) -> auto const& { return s.functions; }, info.functions.size(),
            function_owner, "function");
        !error.empty()) {
        return error;
    }
    if (auto error = assign_owners(
            info.schemas, [](auto const& s) -> auto const& { return s.aggregate_functions; },
            info.aggregate_functions.size(), aggregate_owner, "aggregate function");
        !error.empty()) {
        return error;
    }

    std::unordered_set<std::string> schema_names{};
    for (auto const& schema : info.schemas) {
        if (!valid_name(schema.name)) {
            return "invalid schema name";
        }
        if (!schema_names.emplace(schema.name).second) {
            return "duplicate schema name: " + schema.name;
        }
        if (auto error = validate_schema(info, schema, table_owner, index_owner, column_owner); !error.empty()) {
            return error;
        }
    }
    return {};
}

/**
 * @brief resolve and apply: builds unpublished Yugawara objects and their mappings.
 * @param lease coordinator-side definition IDs of info.functions and info.aggregate_functions, in the same order.
 * Every restored function declaration shares it, so the IDs are released only after the last declaration is gone.
 * Function declarations get no remote executable location.
 * @pre validate(info) succeeded
 */
[[nodiscard]] static std::shared_ptr<remote_catalog_snapshot const>
build(remote_catalog_reference const& reference, remote_catalog_information const& info,
      std::shared_ptr<remote_function_id_lease const> const& lease) {
    // resolved symbol tables: transfer index -> built object, used only during this call
    std::vector<std::shared_ptr<yugawara::storage::table>> tables(info.tables.size());
    std::vector<std::size_t> column_positions(info.columns.size());
    for (std::size_t t = 0; t < info.tables.size(); ++t) {
        auto const& source = info.tables[t];
        auto table = std::make_shared<yugawara::storage::table>(
            source.name, takatori::util::reference_vector<yugawara::storage::column>{});
        for (auto c : source.columns) {
            auto const& column = info.columns[c];
            column_positions[c] = table->columns().size();
            table->columns().emplace_back(column.name, column.type,
                                          yugawara::variable::criteria{yugawara::variable::nullity{column.nullable}},
                                          yugawara::storage::column_value{}, yugawara::storage::column_feature_set{});
        }
        tables[t] = std::move(table);
    }
    remote_catalog_snapshot::locations_type locations{};
    remote_catalog_snapshot::definitions_type definitions{};
    auto schemas = std::make_shared<yugawara::schema::configurable_provider>();
    for (auto const& schema : info.schemas) {
        auto storage = std::make_shared<yugawara::storage::configurable_provider>();
        for (auto t : schema.tables) {
            storage->add_table(tables[t]);
            locations.emplace(tables[t].get(), reference.remote_server_name);
            definitions.emplace(tables[t].get(), remote_declaration_identity{reference.remote_server_name,
                                                                             remote_declaration_kind::table,
                                                                             info.tables[t].remote_definition_id});
        }
        for (auto i : schema.indices) {
            auto const& source = info.indices[i];
            auto const& table = tables[*source.table];
            std::vector<yugawara::storage::index::key> keys{};
            keys.reserve(source.keys.size());
            for (auto const& key : source.keys) {
                keys.emplace_back(table->columns()[column_positions[*key.column]], key.direction);
            }
            std::vector<yugawara::storage::index::column_ref> values{};
            values.reserve(source.values.size());
            for (auto value : source.values) {
                values.emplace_back(table->columns()[column_positions[value]]);
            }
            storage->add_index(
                yugawara::storage::index{table, source.name, std::move(keys), std::move(values), source.features});
            auto added = storage->find_index(source.name);
            if (!added) {
                throw std::logic_error{"index was not registered: " + source.name};
            }
            definitions.emplace(added.get(), remote_declaration_identity{reference.remote_server_name,
                                                                         remote_declaration_kind::index,
                                                                         source.remote_definition_id});
        }
        auto functions = std::make_shared<yugawara::function::configurable_provider>();
        for (auto f : schema.functions) {
            auto const& source = info.functions[f];
            auto owner = std::make_shared<
                std::pair<std::shared_ptr<remote_function_id_lease const>, yugawara::function::declaration>>(
                lease, yugawara::function::declaration{
                           static_cast<yugawara::function::declaration::definition_id_type>(lease->functions()[f]),
                           source.name, source.return_type, source.parameter_types, source.features});
            // Aliasing ownership retains the lease until the last declaration reference is released.
            auto declaration = std::shared_ptr<yugawara::function::declaration>{owner, &owner->second};
            functions->add(declaration);
            definitions.emplace(declaration.get(), remote_declaration_identity{reference.remote_server_name,
                                                                               remote_declaration_kind::function,
                                                                               source.remote_definition_id});
        }
        auto aggregates = std::make_shared<yugawara::aggregate::configurable_provider>();
        for (auto f : schema.aggregate_functions) {
            auto const& source = info.aggregate_functions[f];
            auto owner = std::make_shared<
                std::pair<std::shared_ptr<remote_function_id_lease const>, yugawara::aggregate::declaration>>(
                lease,
                yugawara::aggregate::declaration{
                    static_cast<yugawara::aggregate::declaration::definition_id_type>(lease->aggregate_functions()[f]),
                    source.name, source.return_type, source.parameter_types, source.incremental});
            auto declaration = std::shared_ptr<yugawara::aggregate::declaration>{owner, &owner->second};
            aggregates->add(declaration);
            definitions.emplace(declaration.get(),
                                remote_declaration_identity{reference.remote_server_name,
                                                            remote_declaration_kind::aggregate_function,
                                                            source.remote_definition_id});
        }
        schemas->add(yugawara::schema::declaration{std::nullopt, schema.name, storage, {}, functions, aggregates});
    }
    auto catalog = std::make_shared<yugawara::schema::catalog>(reference.catalog_name, std::nullopt, schemas);
    return std::make_shared<remote_catalog_snapshot>(remote_catalog_snapshot::catalogs_type{std::move(catalog)},
                                                     std::move(locations), std::move(definitions));
}

bool valid_remote_catalog_identifier(std::string_view name) noexcept {
    return valid_name(name) && name.substr(0, 2) != "__";
}

remote_catalog_manager::remote_catalog_manager(std::shared_ptr<remote_catalog_fetcher> fetcher,
                                               std::chrono::milliseconds fetch_timeout,
                                               std::shared_ptr<remote_function_id_registry> const& function_ids)
    : fetcher_(std::move(fetcher)), fetch_timeout_(fetch_timeout), function_ids_(function_ids) {}

std::shared_ptr<remote_catalog_manager::published const>
remote_catalog_manager::make_published(std::vector<remote_catalog_entry> entries,
                                       std::vector<std::shared_ptr<remote_catalog_snapshot const>> parts) {
    remote_catalog_snapshot::catalogs_type catalogs{};
    remote_catalog_snapshot::locations_type locations{};
    remote_catalog_snapshot::definitions_type definitions{};
    for (auto const& part : parts) {
        catalogs.insert(catalogs.end(), part->catalogs().begin(), part->catalogs().end());
        locations.insert(part->locations().begin(), part->locations().end());
        definitions.insert(part->definitions().begin(), part->definitions().end());
    }
    auto result = std::make_shared<published>();
    result->entries = std::make_shared<entry_list_type const>(std::move(entries));
    result->parts = std::move(parts);
    result->snapshot = std::make_shared<remote_catalog_snapshot const>(std::move(catalogs), std::move(locations),
                                                                       std::move(definitions));
    return result;
}

std::shared_ptr<remote_catalog_manager::published const> remote_catalog_manager::current() const noexcept {
    return std::atomic_load(std::addressof(published_));
}

error_code remote_catalog_manager::start() {
    if (started_) {
        return error_code::sql_execution_exception;
    }
    try {
        std::atomic_store(std::addressof(published_), make_published({}, {}));
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "remote catalog manager failed to start: " << e.what();
        return error_code::sql_execution_exception;
    }
    started_ = true;
    return error_code::none;
}

error_code remote_catalog_manager::create(remote_catalog_reference const& reference,
                                          remote_server_channel_manager const& channel_manager) {
    std::string diagnostic{};
    return create(reference, channel_manager, diagnostic);
}

error_code remote_catalog_manager::reserve_name(remote_catalog_reference const& reference, std::string& diagnostic) {
    if (!current()) {
        diagnostic = "remote catalog manager is not available";
        return error_code::sql_execution_exception;
    }
    if (reference.remote_server_name == "local") {
        diagnostic = "remote server name 'local' is reserved";
        return error_code::sql_execution_exception;
    }
    if (reference.catalog_name == "local") {
        // the name of the current catalog (L3-03)
        diagnostic = "remote catalog name 'local' is reserved";
        return error_code::sql_execution_exception;
    }
    if (!valid_remote_catalog_identifier(reference.catalog_name) ||
        !valid_remote_catalog_identifier(reference.remote_server_name)) {
        diagnostic = "invalid remote catalog or server name";
        return error_code::sql_execution_exception;
    }
    // reserves the name so that concurrent create() of the same name fails without RPC.
    // The name stays reserved while the catalog is published.
    if (decltype(names_)::const_accessor acc{}; !names_.insert(acc, reference.catalog_name)) {
        diagnostic = "remote catalog already exists: " + reference.catalog_name;
        return error_code::target_already_exists_exception;
    }
    return error_code::none;
}

error_code remote_catalog_manager::fetch(remote_catalog_reference const& reference,
                                         remote_server_channel_manager const& channel_manager,
                                         remote_catalog_information& info, std::string& diagnostic,
                                         std::shared_ptr<error::error_info>* failure) const {
    auto channel = channel_manager.find_channel(reference.remote_server_name);
    if (!channel) {
        diagnostic = "remote server is not configured: " + reference.remote_server_name;
        return error_code::sql_execution_exception;
    }
    if (!fetcher_) {
        diagnostic = "GetRemoteCatalog client is not implemented";
        return error_code::sql_execution_exception;
    }
    auto rc = fetcher_->fetch(reference, channel, std::chrono::system_clock::now() + fetch_timeout_, info, diagnostic,
                              failure);
    if (rc == error_code::none) {
        return rc;
    }
    diagnostic = "remote catalog fetch failed (" + std::string{to_string_view(rc)} + "): " + diagnostic;
    if (failure && !*failure) {
        // A fetcher reports an invalid catalog with its own failure; the code alone cannot tell it from an RPC error.
        auto message = rc == error_code::unsupported_runtime_feature_exception
                           ? "[distributed-query] unsupported remote catalog definition"
                           : "[distributed-query] remote catalog retrieval failed";
        *failure = create_error_info(rc, message, status::err_unknown);
    }
    return rc;
}

error_code remote_catalog_manager::resolve(remote_catalog_reference const& reference,
                                           remote_catalog_information const& info,
                                           std::shared_ptr<remote_function_id_lease>& lease,
                                           std::shared_ptr<remote_catalog_snapshot const>& part,
                                           std::string& diagnostic,
                                           std::shared_ptr<error::error_info>* failure) const {
    // semantic validation
    if (auto error = validate(info); !error.empty()) {
        diagnostic = "invalid remote catalog: " + error;
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:INVALID_REMOTE_CATALOG reason:" << error;
        if (failure) {
            *failure = create_error_info(error_code::sql_execution_exception,
                "[distributed-query] invalid remote catalog definition", status::err_invalid_state);
        }
        return error_code::sql_execution_exception;
    }
    // data types outside the transfer scope
    if (auto unsupported = find_unsupported_type(info); !unsupported.empty()) {
        diagnostic = "unsupported remote catalog: " + unsupported;
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:UNSUPPORTED_REMOTE_CATALOG reason:" << unsupported;
        if (failure) {
            *failure = create_error_info(error_code::unsupported_runtime_feature_exception,
                "[distributed-query] unsupported remote catalog definition", status::err_unsupported);
        }
        return error_code::unsupported_runtime_feature_exception;
    }
    // coordinator-side definition IDs
    if (auto reserved = reserve_function_ids(info, lease, diagnostic); reserved != error_code::none) {
        return reserved;
    }
    // apply: unpublished objects and mappings
    part = build(reference, info, lease);
    return error_code::none;
}

// Reservation, remote fetch, validation, and publication form one ordered state transition.
error_code remote_catalog_manager::create(remote_catalog_reference const& reference,
                                          remote_server_channel_manager const& channel_manager, std::string& diagnostic,
                                          std::shared_ptr<error::error_info>* failure) {
    diagnostic.clear();
    if (failure) failure->reset();
    bool name_reserved = false;
    // Construct the guard before reserving: even formatting a failure diagnostic may throw.
    utils::finally release_name{[this, &reference, &name_reserved] {
        if (name_reserved) {
            names_.erase(reference.catalog_name);
        }
    }};
    if (auto rc = reserve_name(reference, diagnostic); rc != error_code::none) {
        return rc;
    }
    name_reserved = true;
    auto started = std::chrono::steady_clock::now();
    error_code st = error_code::none;
    std::shared_ptr<remote_catalog_snapshot const> part{};
    remote_catalog_information info{};
    // released on any failure below, together with the unpublished declarations sharing it
    std::shared_ptr<remote_function_id_lease> lease{};
    try {
        st = fetch(reference, channel_manager, info, diagnostic, failure);
        if (st == error_code::none) {
            st = resolve(reference, info, lease, part, diagnostic, failure);
        }
    } catch (std::exception const& e) {
        diagnostic = std::string{"remote catalog construction failed: "} + e.what();
        st = error_code::sql_execution_exception;
        part.reset();
    } catch (...) {
        diagnostic = "remote catalog construction threw an unknown exception";
        st = error_code::sql_execution_exception;
        part.reset();
    }
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
    if (st == error_code::none) {
        st = publish(reference, part, diagnostic);
    }
    if (st != error_code::none) {
        LOG_LP(WARNING) << "create remote catalog failed catalog:" << reference.catalog_name
                        << " server:" << reference.remote_server_name << " code:" << st
                        << " elapsed_ms:" << elapsed.count() << " reason:" << diagnostic;
        return st;
    }
    // keep the name reserved for the published catalog
    name_reserved = false;
    LOG_LP(INFO) << "created remote catalog catalog:" << reference.catalog_name
                 << " server:" << reference.remote_server_name << " schemas:" << info.schemas.size()
                 << " tables:" << info.tables.size() << " columns:" << info.columns.size()
                 << " indices:" << info.indices.size() << " functions:" << info.functions.size()
                 << " aggregate_functions:" << info.aggregate_functions.size() << " elapsed_ms:" << elapsed.count();
    return error_code::none;
}

error_code remote_catalog_manager::reserve_function_ids(remote_catalog_information const& info,
                                                        std::shared_ptr<remote_function_id_lease>& lease,
                                                        std::string& diagnostic) const {
    if (info.functions.empty() && info.aggregate_functions.empty()) {
        return error_code::none;
    }
    auto registry = function_ids_.lock();
    if (!registry) {
        diagnostic = "remote function definition ID registry is not available";
        return error_code::sql_execution_exception;
    }
    if (auto rc = registry->reserve(info.functions.size(), info.aggregate_functions.size(), lease);
        rc != error_code::none) {
        diagnostic = "cannot reserve remote function definition IDs (" + std::string{to_string_view(rc)} + ")";
        return error_code::sql_execution_exception;
    }
    return error_code::none;
}

error_code remote_catalog_manager::publish(remote_catalog_reference const& reference,
                                           std::shared_ptr<remote_catalog_snapshot const> const& part,
                                           std::string& diagnostic) {
    auto expected = current();
    while (true) {
        if (!expected) {
            diagnostic = "remote catalog manager stopped during create";
            return error_code::sql_execution_exception;
        }
        std::shared_ptr<published const> desired{};
        try {
            auto entries = *expected->entries;
            auto parts = expected->parts;
            entries.push_back({reference, part->catalogs().front()});
            parts.push_back(part);
            desired = make_published(std::move(entries), std::move(parts));
        } catch (std::exception const& e) {
            diagnostic = std::string{"remote catalog publication failed: "} + e.what();
            return error_code::sql_execution_exception;
        }
        // on failure, expected is updated to the latest publication and the entries are built again from it
        if (std::atomic_compare_exchange_strong(std::addressof(published_), std::addressof(expected), desired)) {
            return error_code::none;
        }
    }
}

error_code remote_catalog_manager::drop(std::string_view catalog_name) {
    auto expected = current();
    while (true) {
        if (!expected) {
            return error_code::sql_execution_exception;
        }
        auto const& entries = *expected->entries;
        auto it = std::find_if(entries.begin(), entries.end(), [catalog_name](auto const& entry) {
            return entry.reference.catalog_name == catalog_name;
        });
        if (it == entries.end()) {
            return error_code::target_not_found_exception;
        }
        auto index = it - entries.begin();
        auto remaining = entries;
        auto parts = expected->parts;
        remaining.erase(remaining.begin() + index);
        parts.erase(parts.begin() + index);
        // snapshots obtained earlier keep the dropped catalog alive until released
        auto desired = make_published(std::move(remaining), std::move(parts));
        if (std::atomic_compare_exchange_strong(std::addressof(published_), std::addressof(expected), desired)) {
            break;
        }
    }
    // release the name only after the catalog is unpublished, so that a new create() never publishes it twice
    names_.erase(std::string{catalog_name});
    LOG_LP(INFO) << "dropped remote catalog catalog:" << catalog_name;
    return error_code::none;
}

std::shared_ptr<remote_catalog_manager::entry_list_type const> remote_catalog_manager::entries() const noexcept {
    if (auto p = current()) {
        return p->entries;
    }
    return {};
}

std::shared_ptr<::yugawara::schema::catalog const>
remote_catalog_manager::find_catalog(std::string_view catalog_name) const noexcept {
    auto p = current();
    if (!p) {
        return {};
    }
    for (auto const& entry : *p->entries) {
        if (entry.reference.catalog_name == catalog_name) {
            return entry.catalog;
        }
    }
    return {};
}

std::shared_ptr<remote_catalog_snapshot const> remote_catalog_manager::snapshot() const noexcept {
    if (auto p = current()) {
        return p->snapshot;
    }
    return {};
}

error_code remote_catalog_manager::stop() noexcept {
    if (stopped_) {
        return error_code::sql_execution_exception;
    }
    stopped_ = true;
    // a stopped instance never starts again
    started_ = true;
    std::atomic_store(std::addressof(published_), std::shared_ptr<published const>{});
    return error_code::none;
}

} // namespace jogasaki::distributed_query
