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
#include "compiler.h"

#include <algorithm>
#include <any>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <boost/cstdint.hpp>
#include <boost/dynamic_bitset/dynamic_bitset.hpp>
#include <boost/move/utility_core.hpp>
#include <glog/logging.h>

#include <takatori/descriptor/element.h>
#include <takatori/descriptor/relation.h>
#include <takatori/descriptor/variable.h>
#include <takatori/document/document_map.h>
#include <takatori/document/region.h>
#include <takatori/graph/graph.h>
#include <takatori/plan/aggregate.h>
#include <takatori/plan/forward.h>
#include <takatori/plan/graph.h>
#include <takatori/plan/group.h>
#include <takatori/plan/group_mode.h>
#include <takatori/plan/process.h>
#include <takatori/plan/step.h>
#include <takatori/plan/step_kind.h>
#include <takatori/relation/details/row_slice.h>
#include <takatori/relation/emit.h>
#include <takatori/relation/expression.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/relation/find.h>
#include <takatori/relation/graph.h>
#include <takatori/relation/join_find.h>
#include <takatori/relation/join_scan.h>
#include <takatori/relation/scan.h>
#include <takatori/relation/sort_direction.h>
#include <takatori/relation/step/offer.h>
#include <takatori/relation/write.h>
#include <takatori/relation/write_kind.h>
#include <takatori/statement/create_index.h>
#include <takatori/statement/create_table.h>
#include <takatori/statement/create_foreign_catalog.h>
#include <takatori/statement/drop_foreign_catalog.h>
#include <takatori/statement/drop_index.h>
#include <takatori/statement/drop_table.h>
#include <takatori/statement/execute.h>
#include <takatori/statement/grant_table.h>
#include <takatori/statement/revoke_table.h>
#include <takatori/statement/statement_kind.h>
#include <takatori/statement/truncate_table.h>
#include <takatori/statement/write.h>
#include <takatori/util/downcast.h>
#include <takatori/util/exception.h>
#include <takatori/util/infect_qualifier.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/optional_ptr.h>
#include <takatori/util/reference_iterator.h>
#include <takatori/util/reference_list_view.h>
#include <takatori/util/sequence_view.h>
#include <takatori/util/stacktrace.h>
#include <takatori/util/string_builder.h>
#include <yugawara/aggregate/declaration.h>
#include <yugawara/analyzer/index_estimator.h>
#include <yugawara/analyzer/parametric_index_estimator.h>
#include <yugawara/analyzer/variable_mapping.h>
#include <yugawara/analyzer/variable_resolution.h>
#include <yugawara/analyzer/variable_resolution_kind.h>
#include <yugawara/binding/extract.h>
#include <yugawara/binding/factory.h>
#include <yugawara/compiled_info.h>
#include <yugawara/compiler.h>
#include <yugawara/compiler_code.h>
#include <yugawara/compiler_options.h>
#include <yugawara/compiler_result.h>
#include <yugawara/restricted_feature.h>
#include <yugawara/runtime_feature.h>
#include <yugawara/schema/configurable_provider.h>
#include <yugawara/storage/index.h>
#include <yugawara/storage/table.h>
#include <yugawara/variable/basic_configurable_provider.h>
#include <yugawara/variable/declaration.h>
#include <mizugaki/analyzer/sql_analyzer.h>
#include <mizugaki/parser/sql_parser.h>

#include <jogasaki/constants.h>
#include <jogasaki/data/small_record_store.h>
#include <jogasaki/datastore/register_lob.h>
#include <jogasaki/dist/operation_location.h>
#include <jogasaki/dist/remote_catalog_provider.h>
#include <jogasaki/dist/remote_write_target.h>
#include <jogasaki/dist/remote_routing.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/common/create_index.h>
#include <jogasaki/executor/common/create_table.h>
#include <jogasaki/executor/common/foreign_catalog_statement.h>
#include <jogasaki/executor/common/drop_index.h>
#include <jogasaki/executor/common/drop_table.h>
#include <jogasaki/executor/common/empty.h>
#include <jogasaki/executor/common/execute.h>
#include <jogasaki/executor/common/grant_table.h>
#include <jogasaki/executor/common/graph.h>
#include <jogasaki/executor/common/revoke_table.h>
#include <jogasaki/executor/common/step.h>
#include <jogasaki/executor/common/truncate_table.h>
#include <jogasaki/executor/common/write_statement.h>
#include <jogasaki/executor/compare_info.h>
#include <jogasaki/executor/exchange/aggregate/aggregate_info.h>
#include <jogasaki/executor/exchange/aggregate/step.h>
#include <jogasaki/executor/exchange/forward/forward_info.h>
#include <jogasaki/executor/exchange/forward/step.h>
#include <jogasaki/executor/exchange/group/group_info.h>
#include <jogasaki/executor/exchange/group/step.h>
#include <jogasaki/executor/exchange/step.h>
#include <jogasaki/executor/function/incremental/aggregate_function_repository.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/process/impl/ops/emit.h>
#include <jogasaki/executor/process/impl/ops/write_kind.h>
#include <jogasaki/executor/process/io_exchange_map.h>
#include <jogasaki/executor/process/process_preparation.h>
#include <jogasaki/executor/process/processor_info.h>
#include <jogasaki/executor/process/relation_io_map.h>
#include <jogasaki/executor/process/step.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/record_meta.h>
#include <jogasaki/meta/variable_order.h>
#include <jogasaki/model/statement.h>
#include <jogasaki/model/step_kind.h>
#include <jogasaki/plan/check_blob_relay_availability.h>
#include <jogasaki/plan/compiler_context.h>
#include <jogasaki/plan/parameter_set.h>
#include <jogasaki/plan/plan_exception.h>
#include <jogasaki/plan/prepared_statement.h>
#include <jogasaki/plan/statement_work_level.h>
#include <jogasaki/plan/storage_processor.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/copy_field_data.h>
#include <jogasaki/utils/field_types.h>
#include <jogasaki/utils/value_to_any.h>

#define set_compile_error(ctx, code, msg, st) jogasaki::plan::impl::set_compile_error_impl(ctx, code, msg, __FILE__, line_number_string, st, "") //NOLINT
#define set_compile_error_with_stack(ctx, code, msg, st, stack) jogasaki::plan::impl::set_compile_error_impl(ctx, code, msg, __FILE__, line_number_string, st, stack) //NOLINT

namespace jogasaki::plan {

using takatori::util::maybe_shared_ptr;
using takatori::util::string_builder;
using takatori::util::throw_exception;
using takatori::util::unsafe_downcast;

///@private
namespace impl {

namespace statement = ::takatori::statement;
namespace relation = takatori::relation;

/**
 * @brief set error info to the compiler context
 * @param ctx compiler context to set error
 * @param info error info to be set
 */
static void set_compile_error_impl(
    compiler_context& ctx,
    jogasaki::error_code code,
    std::string_view message,
    std::string_view filepath,
    std::string_view position,
    status st,
    std::string_view stack
) {
    auto info = error::create_error_info_with_stack_impl(code, message, filepath, position, st, stack);
    ctx.error_info(info);
}

static void add_table_to_storage_list(
    takatori::descriptor::relation const& relation,
    std::shared_ptr<mirror_container> const& container,
    auth::action_set const& actions
) {
    auto& secondary_or_primary_index = yugawara::binding::extract<yugawara::storage::index>(relation);
    auto& table = secondary_or_primary_index.table();
    if (auto const& catalogs = container->remote_catalogs(); catalogs && catalogs->remote_server(table)) {
        if (actions != auth::action_set{auth::action_kind::select}) {
            throw_exception(plan_exception(create_error_info(
                error_code::unsupported_compiler_feature_exception,
                "Writing remote tables is not supported.", status::err_unsupported)));
        }
        auto catalog = catalogs->catalog_for(table);
        if (!catalog) {
            throw_exception(plan_exception(create_error_info(
                error_code::internal_exception,
                "Remote table has no owning catalog.", status::err_invalid_state)));
        }
        container->add_remote_catalog_dependency(catalog);
        // Remote declarations have no physical storage entry on the coordinator.
        return;
    }
    if(auto v = global::storage_manager()->find_by_name(table.simple_name()); v.has_value()) {
        // ideally preserve() should be called for the storages/actions list, but currently this function is called from
        // many places and storage count is not calculated
        auto& stgs = container->mutable_storage_operation().storages();
        auto& acts = container->mutable_storage_operation().actions();
        if(auto r = std::find(stgs.begin(), stgs.end(), v.value()); r != stgs.end()) {
            auto idx = std::distance(stgs.begin(), r);
            acts[idx].add_actions(actions);
            return;
        }
        // new storage
        stgs.add(v.value());
        acts.emplace_back(actions);
        return;
    }
    // The table is found in the provider, but its storage entry is not found by name. This happens transiently
    // if DROP TABLE removes the storage entry after the table definition is read, or persistently if the
    // table metadata and the storage entries are inconsistent. Fail here because the statement would run without
    // locking the table otherwise.
    VLOG_LP(log_warning) << "storage entry not found for the table registered in the provider. table:\""
                         << table.simple_name() << "\"";
    throw_exception(plan_exception(create_error_info(
        error_code::target_not_found_exception,
        string_builder{} << "Table \"" << table.simple_name() << "\" not found." << string_builder::to_string,
        status::err_not_found
    )));
}

static auth::action_set from(takatori::relation::write_kind kind) {
    switch(kind) {
        case takatori::relation::write_kind::insert: return auth::action_set{auth::action_kind::insert};
        case takatori::relation::write_kind::insert_skip: return auth::action_set{auth::action_kind::insert};
        case takatori::relation::write_kind::insert_overwrite: return auth::action_set{auth::action_kind::insert, auth::action_kind::update};
        case takatori::relation::write_kind::update: return auth::action_set{auth::action_kind::update};
        case takatori::relation::write_kind::delete_: return auth::action_set{auth::action_kind::delete_};
    }
    std::abort();
}

std::optional<std::size_t> row_slice_to_limit(takatori::relation::details::row_slice const& slice) {
    if(auto&& start = slice.start(); ! start.is_absent()) {
        if(auto value = start.immediate_if(); ! value || *value != 0) {
            throw_exception(plan_exception(create_error_info(
                error_code::unsupported_runtime_feature_exception,
                "Compiling statement resulted in unsupported row slice with start position.",
                status::err_unsupported
            )));
        }
    }
    auto&& count = slice.count();
    if(count.is_absent()) {
        return std::nullopt;
    }
    if(auto value = count.immediate_if()) {
        return *value;
    }
    throw_exception(plan_exception(create_error_info(
        error_code::unsupported_runtime_feature_exception,
        "Compiling statement resulted in unsupported row slice with variable row count.",
        status::err_unsupported
    )));
}

void validate_scan(takatori::relation::scan const& scan) {
    // only immediate row count without start position is supported (otherwise row_slice_to_limit() throws)
    (void) row_slice_to_limit(scan.row_slice());
}

void preprocess(
    takatori::plan::process const& process,
    compiled_info const& info,
    std::shared_ptr<mirror_container> const& container
) {
    container->set(
        std::addressof(process),
        executor::process::impl::create_block_variables_definition(process.operators(), info)
    );
    takatori::relation::sort_from_upstream(process.operators(), [&container, &info](takatori::relation::expression const& op){
        switch(op.kind()) {
            case takatori::relation::expression_kind::emit: {
                auto& e = unsafe_downcast<takatori::relation::emit>(op);
                container->external_writer_meta(executor::process::impl::ops::emit::create_meta(info, e.columns()));
                if(e.ordering().contains(takatori::relation::emit_ordering::preserve_output)) {
                    container->emits_ordered_relation(true);
                }
                container->work_level().set_minimum(statement_work_level_kind::key_operation);
                break;
            }
            case takatori::relation::expression_kind::find: {
                add_table_to_storage_list(
                    unsafe_downcast<takatori::relation::find>(op).source(),
                    container,
                    auth::action_set{auth::action_kind::select}
                );
                auto& f = unsafe_downcast<takatori::relation::find>(op);
                auto& secondary_or_primary_index = yugawara::binding::extract<yugawara::storage::index>(f.source());
                auto& table = secondary_or_primary_index.table();
                auto primary = table.owner()->find_primary_index(table);
                if(*primary == secondary_or_primary_index) {
                    // find uses primary index
                    container->work_level().set_minimum(statement_work_level_kind::key_operation);
                    break;
                }
                // find uses secondary index
                container->work_level().set_minimum(statement_work_level_kind::simple_crud);
                break;
            }
            case takatori::relation::expression_kind::values:
                container->work_level().set_minimum(statement_work_level_kind::key_operation);
                break;
            case takatori::relation::expression_kind::write: {
                auto& w = unsafe_downcast<takatori::relation::write>(op);
                add_table_to_storage_list(
                    w.destination(),
                    container,
                    from(w.operator_kind())
                );
                container->work_level().set_minimum(statement_work_level_kind::key_operation);
                break;
            }
            case takatori::relation::expression_kind::filter: //fall-thru
            case takatori::relation::expression_kind::project: //fall-thru
            // TODO check if UDF is not used for filter/project
                container->work_level().set_minimum(statement_work_level_kind::simple_crud);
                break;
            case takatori::relation::expression_kind::take_flat: //fall-thru
            case takatori::relation::expression_kind::offer: //fall-thru
                container->work_level().set_minimum(statement_work_level_kind::simple_multirecord_operation);
                break;
            case takatori::relation::expression_kind::join_scan:
                if(! global::config_pool()->enable_join_scan()) {
                    throw_exception(plan_exception(create_error_info(
                        error_code::unsupported_runtime_feature_exception,
                        "Compiling statement resulted in unsupported relational operator. "
                        "Specify configuration parameter enable_index_join=false to avoid this.",
                        status::err_unsupported
                    )));
                }
                add_table_to_storage_list(
                    unsafe_downcast<takatori::relation::join_scan>(op).source(),
                    container,
                    auth::action_set{auth::action_kind::select}
                );
                break;
            case takatori::relation::expression_kind::join_find:
                add_table_to_storage_list(
                    unsafe_downcast<takatori::relation::join_find>(op).source(),
                    container,
                    auth::action_set{auth::action_kind::select}
                );
                container->work_level().set_minimum(statement_work_level_kind::join);
                break;
            case takatori::relation::expression_kind::join_group: //fall-thru
            case takatori::relation::expression_kind::take_group: //fall-thru
            case takatori::relation::expression_kind::take_cogroup: //fall-thru
                // TODO check if UDF is not used
                container->work_level().set_minimum(statement_work_level_kind::join);
                break;
            case takatori::relation::expression_kind::aggregate_group:
                container->work_level().set_minimum(statement_work_level_kind::aggregate);
                break;
            case takatori::relation::expression_kind::scan: {
                auto& s = unsafe_downcast<takatori::relation::scan>(op);
                validate_scan(s);
                add_table_to_storage_list(
                    s.source(),
                    container,
                    auth::action_set{auth::action_kind::select}
                );
                container->work_level().set_minimum(statement_work_level_kind::infinity);
                break;
            }
            default:
                break;
    }
    });
}

std::pair<status, std::shared_ptr<mirror_container>> preprocess_mirror(
    maybe_shared_ptr<statement::statement> const& statement,
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    compiled_info info, compiler_context &ctx
) {
    // Compiler diagnostics have already been handled. Reject resolved remote update targets
    // before collecting local storage operations or creating executable runtime metadata.
    if (auto error = dist::validate_remote_write_target(*statement, ctx.remote_catalogs().get())) {
        ctx.error_info(error);
        return {error->status(), {}};
    }
    auto container = std::make_shared<mirror_container>();
    container->remote_catalogs(ctx.remote_catalogs());
    switch(statement->kind()) {
        case statement::statement_kind::execute:
            container->work_level().set_minimum(statement_work_level_kind::key_operation);
            takatori::plan::sort_from_upstream(
                unsafe_downcast<takatori::statement::execute>(*statement).execution_plan(),
                [&container, &info](takatori::plan::step const& s){
                    switch(s.kind()) {
                        case takatori::plan::step_kind::process: {
                            auto& process = unsafe_downcast<takatori::plan::process const>(s);  //NOLINT
                            preprocess(process, info, container);
                            break;
                        }
                        case takatori::plan::step_kind::group:
                            container->work_level().set_minimum(statement_work_level_kind::join);
                            break;
                        case takatori::plan::step_kind::aggregate:
                            // TODO check if UDF is not used
                            container->work_level().set_minimum(statement_work_level_kind::aggregate);
                            break;
                        case takatori::plan::step_kind::forward:
                            // TODO check if UDF is not used
                            container->work_level().set_minimum(statement_work_level_kind::simple_multirecord_operation);
                            break;
                        default:
                            break;
                    }
                }
            );
            break;
        case statement::statement_kind::write: {
            auto& w = unsafe_downcast<takatori::statement::write>(*statement);
            add_table_to_storage_list(
                w.destination(),
                container,
                from(w.operator_kind())
            );
            container->work_level().set_minimum(statement_work_level_kind::simple_write);
            break;
        }
        case statement::statement_kind::create_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::drop_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::create_index:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::drop_index:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::create_foreign_catalog: [[fallthrough]];
        case statement::statement_kind::drop_foreign_catalog:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::empty:
            break;
        case statement::statement_kind::grant_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::revoke_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::truncate_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        case statement::statement_kind::rename_column: [[fallthrough]];
        case statement::statement_kind::rename_index: [[fallthrough]];
        case statement::statement_kind::rename_table:
            container->work_level().set_minimum(statement_work_level_kind::infinity);
            break;
        default:
            throw_exception(std::logic_error{""});
    }
    container->host_variable_info(create_host_variable_info(provider, info));
    return {status::ok, container};
}

/**
 * @brief returns whether the analyzed statement writes to tables via relational operators
 * @details INSERT ... SELECT, UPDATE and DELETE statements are analyzed into execution plans with write operators.
 */
static bool has_write_operator(mizugaki::analyzer::sql_analyzer_result& r) {
    using result_kind = mizugaki::analyzer::sql_analyzer_result_kind;
    if(r.kind() != result_kind::execution_plan) {
        return false;
    }
    auto& graph = r.element<result_kind::execution_plan>();
    return std::any_of(graph.begin(), graph.end(), [](auto&& e) {
        return e.kind() == takatori::relation::expression_kind::write;
    });
}

template <mizugaki::analyzer::sql_analyzer_result_kind Kind>
static yugawara::compiler_result compile_internal(
    mizugaki::analyzer::sql_analyzer_result r,
    yugawara::compiler_options& c_options) {
    auto ptr = r.release<Kind>();
    return yugawara::compiler()(c_options, std::move(*ptr));
}

static error_code map_compiler_error(mizugaki::analyzer::sql_analyzer_code code) {
    using sac = mizugaki::analyzer::sql_analyzer_code;
    using ec = error_code;
    switch(code) {
        // entirely unknown error - use generic compiler error
        case sac::unknown: break;

        case sac::unsupported_feature: return ec::unsupported_compiler_feature_exception;
        case sac::malformed_syntax: return ec::syntax_exception;

        case sac::missing_context_of_default_value: return ec::value_analyze_exception;
        case sac::missing_context_of_null: return ec::value_analyze_exception;
        case sac::unsupported_decimal_value: return ec::value_analyze_exception;
        case sac::malformed_approximate_number: return ec::analyze_exception;
        case sac::unsupported_approximate_number: return ec::value_analyze_exception;
        case sac::malformed_quoted_string: return ec::analyze_exception;
        case sac::unsupported_string_value: return ec::value_analyze_exception;

        case sac::flexible_length_is_not_supported: return ec::type_analyze_exception;
        case sac::invalid_type_length: return ec::type_analyze_exception;
        case sac::invalid_numeric_scale: return ec::type_analyze_exception;

        case sac::schema_not_found: return ec::symbol_analyze_exception;
        case sac::table_not_found: return ec::symbol_analyze_exception;
        case sac::index_not_found: return ec::symbol_analyze_exception;
        case sac::view_not_found: return ec::symbol_analyze_exception;
        case sac::sequence_not_found: return ec::symbol_analyze_exception;
        case sac::column_not_found: return ec::symbol_analyze_exception;
        case sac::variable_not_found: return ec::symbol_analyze_exception;
        case sac::function_not_found: return ec::symbol_analyze_exception;
        case sac::symbol_not_found: return ec::symbol_analyze_exception;

        case sac::schema_already_exists: return ec::symbol_analyze_exception;
        case sac::table_already_exists: return ec::symbol_analyze_exception;
        case sac::index_already_exists: return ec::symbol_analyze_exception;
        case sac::view_already_exists: return ec::symbol_analyze_exception;
        case sac::sequence_already_exists: return ec::symbol_analyze_exception;
        case sac::column_already_exists: return ec::symbol_analyze_exception;
        case sac::variable_already_exists: return ec::symbol_analyze_exception;
        case sac::function_already_exists: return ec::symbol_analyze_exception;
        case sac::symbol_already_exists: return ec::symbol_analyze_exception;

        case sac::primary_index_not_found: return ec::symbol_analyze_exception;
        case sac::primary_index_already_exists: return ec::symbol_analyze_exception;
        case sac::invalid_constraint: return ec::analyze_exception;

        case sac::variable_ambiguous: return ec::symbol_analyze_exception;
        case sac::column_ambiguous: return ec::symbol_analyze_exception;
        case sac::function_ambiguous: return ec::symbol_analyze_exception;

        case sac::invalid_unsigned_integer: return ec::type_analyze_exception;

        case sac::inconsistent_table: return ec::analyze_exception;
        case sac::inconsistent_columns: return ec::analyze_exception;
        case sac::invalid_aggregation_column: return ec::symbol_analyze_exception;

        case sac::ambiguous_type: return ec::type_analyze_exception;
        case sac::inconsistent_type: return ec::type_analyze_exception;
        case sac::unresolved_variable: return ec::symbol_analyze_exception;
        case sac::inconsistent_elements: return ec::value_analyze_exception;

        case sac::catalog_not_found: return ec::symbol_analyze_exception;
        case sac::relation_ambiguous: return ec::symbol_analyze_exception;

        default: break;
    }
    return ec::compile_exception;
}

static error_code map_compiler_error(yugawara::compiler_code code) {
    using ycc = yugawara::compiler_code;
    using ec = error_code;
    switch(code) {
        case ycc::ambiguous_type: return ec::type_analyze_exception;
        case ycc::inconsistent_type: return ec::type_analyze_exception;
        case ycc::unsupported_type: return ec::unsupported_compiler_feature_exception;
        case ycc::unresolved_variable: return ec::symbol_analyze_exception;
        case ycc::unsupported_feature: return ec::unsupported_compiler_feature_exception;
        default: return ec::compile_exception;
    }
    std::abort();
}

static void handle_parse_error(
    mizugaki::parser::sql_parser_diagnostic const& error,
    compiler_context &ctx
) {
    std::stringstream msg{};
    msg << "compile failed with message:\"" << error.message() << "\"";
    // currently we pass sql text only, so error.document() doesn't contain much information
    msg << " region:\"" << error.region() << "\"";
    VLOG_LP(log_error) << msg.str();
    set_compile_error(ctx, error_code::syntax_exception, msg.str(), status::err_parse_error);
}

template <class T>
static void handle_compile_errors(
    T const& errors,
    status res,
    compiler_context &ctx
) {
    {
        // logging internal message
        std::stringstream msg{};
        msg << "compile failed. ";
        for(auto&& e : errors) {
            msg << "error:" << e.code() << " message:\"" << e.message() << "\" location:" << e.location() <<" ";
        }
        VLOG_LP(log_error) << msg.str();
    }
    if(errors.empty()) {
        set_compile_error(
            ctx,
            error_code::compile_exception,
            "unknown compile error occurred.",
            res
        );
        return;
    }

    // only the primary error is returned to caller
    auto& err = errors.at(0);
    auto code = map_compiler_error(err.code());
    auto msg =
        string_builder{} << "compile failed with error:" << err.code() << " message:\"" <<
            err.message() << "\" location:" << err.location() << string_builder::to_string;
    set_compile_error(ctx, code, msg, res);
}

#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
// Preserve the L3-04 generation status at each prepare/resolve entry.
static status set_remote_generation_error(compiler_context& ctx, std::string const& message, status code) {
    ctx.error_info(create_error_info(code == status::err_unsupported
        ? error_code::unsupported_compiler_feature_exception : error_code::compile_exception, message, code));
    return code;
}

// Failures of the operation location interface are reported as compile errors with their cause.
static status set_operation_location_error(compiler_context& ctx, std::string_view prefix, std::exception const& e) {
    auto message = string_builder{} << prefix << e.what() << string_builder::to_string;
    VLOG_LP(log_error) << message;
    set_compile_error(ctx, error_code::compile_exception, message, status::err_compiler_error);
    return status::err_compiler_error;
}
#endif

#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
static status capture_operation_locations(takatori::plan::graph_type const& graph,
    dist::operation_locations const& query, compiler_context& ctx,
    std::shared_ptr<dist::process_locations const>& locations) {
    dist::process_locations_result captured{};
    try {
        captured = dist::capture_process_locations(graph, query, ctx.remote_catalogs().get());
    } catch (std::exception const& e) {
        return set_operation_location_error(ctx, "operation location lookup failed: ", e);
    }
    if (!captured.error.empty()) {
        return set_remote_generation_error(ctx, captured.error, captured.code);
    }
    locations = std::move(captured.locations);
    return status::ok;
}
#endif

static status create_prepared_statement(
    yugawara::compiler_result result,
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    std::shared_ptr<storage_processor> const& sp,
    compiler_context &ctx,
    std::shared_ptr<plan::prepared_statement>& out
) {
    if(!result.success()) {
        auto res = status::err_compiler_error;
        handle_compile_errors(result.diagnostics(), res, ctx);
        return res;
    }
    std::shared_ptr<dist::process_locations const> locations{};
#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
    bool coordinated = result.statement().kind() == takatori::statement::statement_kind::execute
        && global::config_pool()->distributed_query_coordinator_enabled();
    if (coordinated && ctx.operation_locations()) {
        std::shared_ptr<dist::operation_locations const> operation_query{};
        // Extract while the compiler result still owns its statement and query.
        try {
            operation_query = ctx.operation_locations()(result);
        } catch (std::exception const& e) {
            return set_operation_location_error(ctx, "failed to obtain operation locations: ", e);
        }
        if (operation_query) {
            auto const& graph = unsafe_downcast<takatori::statement::execute>(result.statement()).execution_plan();
            if (auto st = capture_operation_locations(graph, *operation_query, ctx, locations); st != status::ok) {
                return st;
            }
        }
    }
#endif
    auto stmt = result.release_statement();
    stmt->runtime_hint() = sp->result();
    auto s = std::shared_ptr<::takatori::statement::statement>(std::move(stmt));
    auto info = result.info();
#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
    if (coordinated && !locations) {
        auto& graph = unsafe_downcast<takatori::statement::execute>(*s).execution_plan();
        // Development path without operation locations: split inline emit using the catalog snapshot.
        auto* fallback = std::getenv("JOGASAKI_DQ_REMOTE_EXECUTION_SERVER");
        // Mutates graph in place and replaces info with type mappings for the rewritten plan.
        info = dist::adapt_remote_outputs(graph, info, ctx.remote_catalogs().get(), fallback ? fallback : "");
        status code{};
        auto message = dist::validate_remote_plan(graph, ctx.remote_catalogs().get(), fallback ? fallback : "", &code);
        if (!message.empty()) {
            return set_remote_generation_error(ctx, message, code);
        }
    }
#endif
    auto [mirror_status, mirror] = preprocess_mirror(s, provider, info, ctx);
    if (mirror_status != status::ok) { return mirror_status; }
    mirror->reads_written_tables(ctx.statement_reads_written_tables());
    mirror->process_locations(std::move(locations));
    check_blob_relay_availability(*s, info);
    out = std::make_shared<plan::prepared_statement>(
        s,
        info,
        provider,
        std::move(mirror),
        ctx.sql_text()
    );
    return status::ok;
}

static status create_prepared_statement(
    mizugaki::analyzer::sql_analyzer_result r,
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    yugawara::compiler_options& c_options,
    std::shared_ptr<storage_processor> const& sp,
    compiler_context &ctx,
    std::shared_ptr<plan::prepared_statement>& out
) {
    using result_kind = mizugaki::analyzer::sql_analyzer_result_kind;
    yugawara::compiler_result result{};
    switch(r.kind()) {
        case result_kind::execution_plan: {
            result = compile_internal<result_kind::execution_plan>(std::move(r), c_options);
            break;
        }
        case result_kind::statement: {
            result = compile_internal<result_kind::statement>(std::move(r), c_options);
            break;
        }
        default:
            throw_exception(std::logic_error{""});
    }
    return create_prepared_statement(std::move(result), provider, sp, ctx, out);
}

/**
 * @brief adds the TOP-N runtime features enabled by the configuration
 * @param cfg the configuration
 * @param runtime_features the runtime features to add to
 */
static void add_topn_runtime_features(configuration const& cfg, yugawara::runtime_feature_set& runtime_features) {
    if(cfg.enable_scan_limit()) {
        runtime_features.insert(yugawara::runtime_feature::scan_limit);
    }
    if(cfg.enable_ordered_scan()) {
        runtime_features.insert(yugawara::runtime_feature::ordered_scan);
        // ordered_forward requires ordered_scan
        if(cfg.enable_ordered_forward()) {
            runtime_features.insert(yugawara::runtime_feature::ordered_forward);
        }
    }
    // backward_scan requires scan_limit or ordered_scan
    if(cfg.enable_backward_scan() && (cfg.enable_scan_limit() || cfg.enable_ordered_scan())) {
        runtime_features.insert(yugawara::runtime_feature::backward_scan);
    }
    if(cfg.enable_apply_preserves_order()) {
        runtime_features.insert(yugawara::runtime_feature::apply_preserves_order);
    }
}

/**
 * @brief compiles the analyzed statement
 * @param analysis the analysis result, which is consumed by this function
 * @param with_topn_features whether to give the TOP-N runtime features to the compiler
 * @param ctx the compiler context
 * @param out the prepared statement as the result
 * @return status::ok if successful, or error status otherwise
 */
static status compile_analysis(
    mizugaki::analyzer::sql_analyzer_result analysis,
    bool with_topn_features,
    compiler_context &ctx,
    std::shared_ptr<plan::prepared_statement>& out
) {
    auto cfg = global::config_pool();
    yugawara::runtime_feature_set runtime_features {
        //TODO enable features
//        yugawara::runtime_feature::broadcast_exchange,
        yugawara::runtime_feature::aggregate_exchange,
//        yugawara::runtime_feature::broadcast_join_scan,
        yugawara::runtime_feature::always_inline_scalar_local_variables,
    };

    if(cfg && with_topn_features) {
        add_topn_runtime_features(*cfg, runtime_features);
    }
    if(cfg && cfg->enable_index_join()) {
        runtime_features.insert(yugawara::runtime_feature::index_join);
    }
    if(cfg && cfg->enable_join_scan()) {
        runtime_features.insert(yugawara::runtime_feature::index_join_scan);
    }
    std::shared_ptr<yugawara::analyzer::index_estimator> indices{};
    if(cfg) {
        yugawara::analyzer::parametric_index_estimator::parameters_type params{};
        params.equivalent_selectivity() = cfg->index_equivalent_selectivity();
        params.full_bound_selectivity() = cfg->index_full_bound_selectivity();
        params.half_bound_selectivity() = cfg->index_half_bound_selectivity();
        params.selectivity_decay() = cfg->index_selectivity_decay();
        indices = std::make_shared<yugawara::analyzer::parametric_index_estimator>(params);
    }
    auto sp = std::make_shared<storage_processor>();
    yugawara::compiler_options c_options{
        runtime_features,
        sp,
        indices,
    };
    if(cfg) {
        c_options.enable_disjunction_range_hinting() = cfg->enable_disjunction_range_hinting();
        auto& selection = c_options.index_selection_parameters();
        selection.indirect_access_weight() = cfg->index_indirect_access_weight();
        selection.sort_cost() = cfg->index_sort_cost();
        selection.max_early_stop_limit_count() = cfg->index_max_early_stop_limit_count();
    }

    // Foreign catalog DDL requires coordinator catalog management, including text-only EXPLAIN.
    if (!cfg || !cfg->distributed_query_coordinator_enabled()) {
        c_options.restricted_features() += {
            yugawara::restricted_feature::statement_create_foreign_catalog,
            yugawara::restricted_feature::statement_drop_foreign_catalog,
        };
    }

    // Reject partitioned table DDL unless it is enabled, including text-only EXPLAIN.
    // The runtime support is not complete yet, and CREATE TABLE ... PARTITION BY silently creates a non-partitioned
    // table.
    if(! cfg || ! cfg->enable_partitioned_table()) {
        c_options.restricted_features() += {
            yugawara::restricted_feature::statement_create_table_partition,
            yugawara::restricted_feature::statement_create_table_virtual_column,
            yugawara::restricted_feature::statement_drop_partition,
        };
    }

    // restricted features - jogasaki does not implement yet
    if(! ctx.option().explain_by_text_only()) {
        c_options.restricted_features() += {
            yugawara::restricted_feature::relation_identify,
            yugawara::restricted_feature::relation_difference,
            yugawara::restricted_feature::relation_intersection,
            yugawara::restricted_feature::exchange_broadcast,
            yugawara::restricted_feature::exchange_discard,
            yugawara::restricted_feature::statement_write_delete,
            yugawara::restricted_feature::statement_write_update,
            yugawara::restricted_feature::statement_rename_column,
            yugawara::restricted_feature::statement_rename_index,
            yugawara::restricted_feature::statement_rename_table,
            // row slice with start position or variable row count is not supported by scan yet
            yugawara::restricted_feature::relation_scan_row_slice_start,
            yugawara::restricted_feature::relation_scan_row_slice_variable,
            // only immediate row count is supported for row slice of exchanges
            yugawara::restricted_feature::exchange_forward_row_slice_start,
            yugawara::restricted_feature::exchange_forward_row_slice_variable,
            yugawara::restricted_feature::exchange_group_row_slice_start,
            yugawara::restricted_feature::exchange_group_row_slice_variable,
        };
        if(cfg && ! cfg->enable_truncate()) {
            c_options.restricted_features() += {
                yugawara::restricted_feature::statement_truncate_table,
                yugawara::restricted_feature::statement_truncate_table_restart_identity,
            };
        }
    }

    return create_prepared_statement(std::move(analysis), ctx.variable_provider(), c_options, sp, ctx, out);
}

/**
 * @brief returns whether the compiled statement reads the tables written by the statement itself
 * @details the scan, find, join_find and join_scan operators read the tables (including their secondary indices),
 * and the write operator writes to the table
 */
static bool reads_written_tables(takatori::statement::statement const& statement) {
    if(statement.kind() != takatori::statement::statement_kind::execute) {
        return false;
    }
    std::unordered_set<yugawara::storage::table const*> read{};
    std::unordered_set<yugawara::storage::table const*> written{};
    auto table_of = [](takatori::descriptor::relation const& source) {
        return std::addressof(yugawara::binding::extract<yugawara::storage::index>(source).table());
    };
    takatori::plan::sort_from_upstream(
        unsafe_downcast<takatori::statement::execute>(statement).execution_plan(),
        [&](takatori::plan::step const& s) {
            if(s.kind() != takatori::plan::step_kind::process) {
                return;
            }
            for(auto&& op : unsafe_downcast<takatori::plan::process const>(s).operators()) {
                switch(op.kind()) {
                    case takatori::relation::expression_kind::scan:
                        read.emplace(table_of(unsafe_downcast<takatori::relation::scan const>(op).source()));
                        break;
                    case takatori::relation::expression_kind::find:
                        read.emplace(table_of(unsafe_downcast<takatori::relation::find const>(op).source()));
                        break;
                    case takatori::relation::expression_kind::join_find:
                        read.emplace(table_of(unsafe_downcast<takatori::relation::join_find const>(op).source()));
                        break;
                    case takatori::relation::expression_kind::join_scan:
                        read.emplace(table_of(unsafe_downcast<takatori::relation::join_scan const>(op).source()));
                        break;
                    case takatori::relation::expression_kind::write:
                        written.emplace(table_of(unsafe_downcast<takatori::relation::write const>(op).destination()));
                        break;
                    default: break;
                }
            }
        }
    );
    return std::any_of(written.begin(), written.end(), [&](auto* t) { return read.count(t) != 0; });
}
#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
/**
 * @brief expose remote tables to the development SQL analyzer.
 * @details Updates schema_provider and search_path; catalogs and their declarations are unchanged.
 */
static void add_remote_table_schemas(
    dist::remote_catalog_snapshot const& catalogs,
    yugawara::schema::configurable_provider& schema_provider,
    yugawara::schema::search_path& search_path
) {
    std::unordered_map<std::string, std::size_t> schema_counts{};
    for (auto const& remote_catalog : catalogs.catalogs()) {
        remote_catalog->schema_provider().each([&](auto const& remote_schema) { ++schema_counts[std::string{remote_schema->name()}]; });
    }
    for (auto const& remote_catalog : catalogs.catalogs()) {
        remote_catalog->schema_provider().each([&](auto const& remote_schema) {
            // Expose only tables to the development analyzer. Remote function declarations
            // have no coordinator implementation; retain them in the unmodified snapshot
            // for the formal symbol-location API instead of resolving them for local execution.
            auto table_schema = std::make_shared<yugawara::schema::declaration>(
                std::string{remote_schema->name()}, remote_schema->definition_id(),
                remote_schema->shared_storage_provider());
            search_path.elements().emplace_back(table_schema);
            // A unique remote schema can be qualified in the development catalog.
            // Local schemas retain precedence; cross-catalog ambiguity has no alias.
            if (schema_counts[std::string{remote_schema->name()}] == 1 && !schema_provider.find(remote_schema->name())) {
                schema_provider.add(yugawara::schema::declaration{*table_schema});
            }
        });
    }
}
#endif

static status prepare(
    std::string_view sql,
    compiler_context &ctx,
    std::shared_ptr<plan::prepared_statement>& out
) {
    ctx.sql_text(std::make_shared<std::string>(sql));
    mizugaki::parser::sql_parser parser{};


    // currently use common limit for all element kinds
    // choosing a number that test did not hit problems such as stack overflow
    std::size_t common_limit = 5000;
    auto&& limits = parser.options().element_limits();
    for(auto value = static_cast<std::size_t>(mizugaki::parser::sql_parser_element_kind_first);
        value <= static_cast<std::size_t>(mizugaki::parser::sql_parser_element_kind_last);
        ++value) {
        auto kind = static_cast<mizugaki::parser::sql_parser_element_kind>(value);
        limits[kind] = common_limit;
    }

    // common limit also applied to tree depth for now
    parser.options().tree_depth_limit() = common_limit;

    auto result = parser("<input>", std::string{sql});
    if(result.has_diagnostic()) {
        // warning or error raised
        // currently, handle all diagnostics as error
        handle_parse_error(result.diagnostic(), ctx);
        return status::err_parse_error;
    }

    auto& compilation_unit = result.value();
    auto schema_provider = std::make_shared<yugawara::schema::configurable_provider>();
    auto& schema = schema_provider->add(schema::declaration{
        std::nullopt,
        std::string{public_schema_name},
        ctx.storage_provider(),
        {}, // no variables under schema for now (host variables are passed to analyzer directly)
        ctx.function_provider(),
        ctx.aggregate_provider()
    });
    yugawara::schema::catalog catalog{std::string{default_catalog_name}};
    catalog.schema_provider(schema_provider);
    yugawara::schema::search_path schema_search_path{{schema}};
#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
    // Updates schema_search_path and schema_provider (also shared by catalog); the snapshot is unchanged.
    // Development adapter until Mizugaki's external-catalog API becomes available.
    // Local names retain precedence; only otherwise unresolved tables use the snapshot.
    if (ctx.remote_catalogs() && std::any_of(compilation_unit->statements().begin(), compilation_unit->statements().end(),
            [](auto const& statement) { return statement && statement->node_kind() == mizugaki::ast::statement::kind::select_statement; })) {
        add_remote_table_schemas(*ctx.remote_catalogs(), *schema_provider, schema_search_path);
    }
#endif

    mizugaki::analyzer::sql_analyzer_options opts{
        maybe_shared_ptr{std::addressof(catalog)},
        maybe_shared_ptr{std::addressof(schema_search_path)},
        schema
    };

    // allow null literals
    opts.allow_context_independent_null() = true;

    auto cfg = global::config_pool();
    if(cfg) {
        opts.lowercase_regular_identifiers() = cfg->lowercase_regular_identifiers();
        opts.system_zone_offset() = std::chrono::minutes{cfg->zone_offset()};
    }

    // function names are exception and always lowercased
    opts.lowercase_function_regular_identifiers() = true;

    mizugaki::analyzer::sql_analyzer analyzer{};

    // It's possible multiple statements are passed, but runtime only supports single statement for now.
    // Ignore empty statements and check only one non-empty statement exists.
    std::size_t cnt_non_empty = 0;
    std::size_t idx = 0;
    std::size_t idx_non_empty_or_zero = 0;
    for(auto&& s : compilation_unit->statements()) {
        if(s != nullptr && s->node_kind() != mizugaki::ast::statement::kind::empty_statement) {
            ++cnt_non_empty;
            idx_non_empty_or_zero = idx;
        }
        ++idx;
    }
    if(cnt_non_empty > 1 || compilation_unit->statements().empty()) {
        set_compile_error(
            ctx,
            error_code::unsupported_runtime_feature_exception,
            "unexpected number of statements",
            status::err_unsupported
        );
        return status::err_unsupported;
    }
    auto& stmt = compilation_unit->statements()[idx_non_empty_or_zero];
    mizugaki::placeholder_map placeholders{};
    auto analysis = analyzer(
        opts, *stmt, *compilation_unit, placeholders,
        takatori::util::optional_ptr<::yugawara::variable::provider const>{ctx.variable_provider().get()}
    );
    if(! analysis.is_valid()) {
        auto r = analysis.release<mizugaki::analyzer::sql_analyzer_result_kind::diagnostics>();
        handle_compile_errors(r, status::err_compiler_error, ctx);
        return status::err_compiler_error;
    }

    // The statement reading the tables written by itself can read the rows written by itself (Halloween problem,
    // tsurugi-issues#1491, #1492). The TOP-N runtime features are not given for such statement because they can
    // remove the exchanges between the scan and the write, and the result is passed to the executor
    // (mirror_container::reads_written_tables()) not to use iscan, which is more sensitive to the problem.
    // Such statement is judged by the compiled plan, so the statement with write operations is compiled without the
    // features first, and compiled again with them if it does not read the tables written by itself.
    // Note that whether the scan and the write are separated by an exchange is not used for the judgement, because
    // the forward exchange can run its upstream and downstream in parallel in the future.
    if(! has_write_operator(analysis)) {
        ctx.statement_reads_written_tables(false);
        return compile_analysis(std::move(analysis), true, ctx, out);
    }
    ctx.statement_reads_written_tables(true);
    if(auto rc = compile_analysis(std::move(analysis), false, ctx, out); rc != status::ok) {
        return rc;
    }
    if(! cfg || reads_written_tables(*out->statement())) {
        return status::ok;
    }
    mizugaki::placeholder_map placeholders_again{};
    auto reanalysis = analyzer(
        opts, *stmt, *compilation_unit, placeholders_again,
        takatori::util::optional_ptr<::yugawara::variable::provider const>{ctx.variable_provider().get()}
    );
    // the statement compiled first is not returned on errors below, which are not expected because the same statement
    // was analyzed and compiled successfully
    out.reset();
    if(! reanalysis.is_valid()) {
        auto r = reanalysis.release<mizugaki::analyzer::sql_analyzer_result_kind::diagnostics>();
        handle_compile_errors(r, status::err_compiler_error, ctx);
        return status::err_compiler_error;
    }
    ctx.statement_reads_written_tables(false);
    return compile_analysis(std::move(reanalysis), true, ctx, out);
}

static std::vector<takatori::relation::step::offer const*> enumerate_offers(takatori::plan::process const& process) {
    std::vector<takatori::relation::step::offer const*> result{};
    result.reserve(process.operators().size());
    takatori::relation::sort_from_upstream(
        process.operators(),
        [&result](takatori::relation::expression const& op){
            if(op.kind() == takatori::relation::expression_kind::offer) {
                result.emplace_back(std::addressof(unsafe_downcast<takatori::relation::step::offer const>(op)));
            }
        }
    );
    return result;
}

executor::process::step create(
    takatori::plan::process const& process,
    compiled_info const& info,
    std::shared_ptr<mirror_container> const& mirrors,
    variable_table const* host_variables
) {
    dist::process_location const* location{};
    if (auto const& locations = mirrors->process_locations()) {
        // Only processes queried at prepare time have a location; never guess one for other steps.
        location = locations->find(process);
        if (! location) {
            throw_exception(plan_exception(create_error_info(
                error_code::internal_exception,
                "process has no captured operation location",
                status::err_invalid_state
            )));
        }
    }
    auto& mirror = mirrors->at(std::addressof(process));
    auto pinfo = executor::process::prepare_processor(
        const_cast<relation::graph_type&>(process.operators()),
        info,
        mirror.first,
        mirror.second,
        host_variables);
    pinfo->statement_reads_written_tables(mirrors->reads_written_tables());
    if (location) {
        pinfo->captured_location(location->server);
    }

    yugawara::binding::factory bindings{};
    std::unordered_map<takatori::descriptor::relation, std::size_t> inputs{};
    std::unordered_map<takatori::relation::step::offer const*, std::size_t> outputs{};
    auto upstreams = process.upstreams();
    for(std::size_t i=0, n=upstreams.size(); i < n; ++i) {
        inputs[bindings(upstreams[i])] = i;
    }
    auto offers = enumerate_offers(process);
    for(std::size_t i=0, n=offers.size(); i < n; ++i) {
        outputs[offers[i]] = i;
    }
    return executor::process::prepare_process(std::move(pinfo),
        std::make_shared<executor::process::relation_io_map>(std::move(inputs), std::move(outputs)));
}

executor::exchange::forward::step create(
    takatori::plan::forward const& forward,
    compiled_info const& info
) {
    meta::variable_order column_order{
        meta::variable_ordering_enum_tag<meta::variable_ordering_kind::flat_record>,
        forward.columns(),
    };
    std::vector<meta::field_type> fields{};
    auto cnt = forward.columns().size();
    fields.reserve(cnt);
    for(auto&& c: forward.columns()) {
        fields.emplace_back(utils::type_for(info, c));
    }
    auto meta = std::make_shared<meta::record_meta>(
        std::move(fields),
        boost::dynamic_bitset{cnt}.flip() // currently assuming all fields are nullable
    );
    auto finfo = std::make_shared<executor::exchange::forward::forward_info>(
        std::move(meta),
        row_slice_to_limit(forward.row_slice()),
        forward.ordering().contains(takatori::plan::forward_ordering::respect_input),
        forward.ordering().contains(takatori::plan::forward_ordering::preserve_output)
    );
    return executor::exchange::forward::step{std::move(finfo), std::move(column_order)};
}

executor::exchange::group::step create(
    takatori::plan::group const& group,
    compiled_info const& info
) {
    // with issue #940, group keys are not included in columns, so merge before using them
    std::vector<takatori::descriptor::variable> columns_with_group_keys{group.columns()};
    columns_with_group_keys.reserve(columns_with_group_keys.size() + group.group_keys().size());
    for(auto&& k : group.group_keys()) {
        if(std::find(columns_with_group_keys.begin(), columns_with_group_keys.end(), k) ==
           columns_with_group_keys.end()) {
            columns_with_group_keys.emplace_back(k);
        }
    }
    meta::variable_order input_order{
        meta::variable_ordering_enum_tag<meta::variable_ordering_kind::flat_record>,
        columns_with_group_keys
    };
    meta::variable_order output_order{
        meta::variable_ordering_enum_tag<meta::variable_ordering_kind::group_from_keys>,
        columns_with_group_keys,
        group.group_keys()
    };
    std::vector<meta::field_type> fields{};
    auto sz = columns_with_group_keys.size();
    fields.reserve(sz);
    for(auto&& c: input_order) {
        fields.emplace_back(utils::type_for(info, c));
    }
    std::vector<std::size_t> key_indices{};
    key_indices.resize(group.group_keys().size());
    for(auto&& k : group.group_keys()) {
        key_indices[output_order.index(k)] = input_order.index(k);
    }

    std::vector<std::size_t> sort_key_indices{};
    std::vector<executor::ordering> sort_ordering{};
    auto ssz = group.sort_keys().size();
    sort_key_indices.reserve(ssz);
    sort_ordering.reserve(ssz);
    for(auto&& k : group.sort_keys()) {
        auto&& v = k.variable();
        auto ord = k.direction() == takatori::relation::sort_direction::ascendant ?
            executor::ordering::ascending :
            executor::ordering::descending;
        sort_key_indices.emplace_back(input_order.index(v));
        sort_ordering.emplace_back(ord);
    }
    return executor::exchange::group::step(
        std::make_shared<executor::exchange::group::group_info>(
            std::make_shared<meta::record_meta>(
                std::move(fields),
                boost::dynamic_bitset{sz}.flip() // currently assuming all fields are nullable
            ),
            std::move(key_indices),
            std::move(sort_key_indices),
            std::move(sort_ordering),
            row_slice_to_limit(group.row_slice())
        ),
        std::move(input_order),
        std::move(output_order)
    );
}

executor::exchange::aggregate::step create(
    takatori::plan::aggregate const& agg,
    compiled_info const& info
) {
    using executor::exchange::aggregate::aggregate_info;
    meta::variable_order input_order{
        meta::variable_ordering_enum_tag<meta::variable_ordering_kind::flat_record>,
        agg.source_columns(),
    };
    meta::variable_order output_order{
        meta::variable_ordering_enum_tag<meta::variable_ordering_kind::group_from_keys>,
        agg.destination_columns(),
        agg.group_keys()
    };

    std::vector<meta::field_type> fields{};
    for(auto&& c: agg.source_columns()) {
        fields.emplace_back(utils::type_for(info, c));
    }
    auto sz = fields.size();
    auto meta = std::make_shared<meta::record_meta>(
        std::move(fields),
        boost::dynamic_bitset{sz}.flip() // currently assuming all fields are nullable
    );
    std::vector<std::size_t> key_indices{};
    key_indices.resize(agg.group_keys().size());
    for(auto&& k : agg.group_keys()) {
        key_indices[output_order.index(k)] = input_order.index(k);
    }

    std::vector<aggregate_info::value_spec> specs{};
    auto& repo = global::incremental_aggregate_function_repository();
    for(auto&& e : agg.aggregations()) {
        std::vector<std::size_t> argument_indices{};
        for(auto& f : e.arguments()) {
            auto idx = input_order.index(f);
            argument_indices.emplace_back(idx);
        }
        auto& decl = yugawara::binding::extract<yugawara::aggregate::declaration>(e.function());
        auto f = repo.find(decl.definition_id());
        assert_with_exception(f != nullptr, f);
        specs.emplace_back(
            *f,
            argument_indices,
            utils::type_for(info, e.destination())
        );
    }
    return {
        std::make_shared<aggregate_info>(
            std::move(meta),
            std::move(key_indices),
            std::move(specs),
            agg.mode() == takatori::plan::group_mode::equivalence_or_whole && agg.group_keys().empty()
        ),
        std::move(input_order),
        std::move(output_order)
    };
}

std::shared_ptr<executor::process::impl::variable_table_info> create_host_variable_info(
    std::shared_ptr<::yugawara::variable::configurable_provider> const& provider,
    compiled_info const& info
) {
    if (provider == nullptr) {
        return {};
    }
    using ::yugawara::variable::declaration;
    std::size_t count = 0;
    std::unordered_map<takatori::descriptor::variable, std::size_t> map{};
    std::vector<meta::field_type> fields{};
    yugawara::binding::factory bindings{};
    std::unordered_map<std::string, takatori::descriptor::variable> names{};
    provider->each([&](std::shared_ptr<declaration const> const& decl){
        auto v = bindings(decl);
        if(auto r = info.variables().find(v)) {
            if (r.kind() == yugawara::analyzer::variable_resolution_kind::external) {
                fields.emplace_back(utils::type_for(decl->type()));
                map[v] = count;
                names.emplace(decl->name(), v);
                ++count;
            }
        }
    });
    boost::dynamic_bitset<std::uint64_t> nullability{};
    nullability.resize(count, true); // currently stream variables are all nullable
    return std::make_shared<executor::process::impl::variable_table_info>(
        std::move(map),
        names,
        std::make_shared<meta::record_meta>(std::move(fields), std::move(nullability))
    );
}

static status validate_host_variables(
    compiler_context& ctx,
    parameter_set const* parameters,
    std::shared_ptr<executor::process::impl::variable_table_info> const& info
) {
    if(! info) return status::ok;
    for(auto it = info->name_list_begin(); it != info->name_list_end(); ++it) {
        auto& name = it->first;
        auto p = parameters->find(name);
        if (! p.has_value()) {
            std::stringstream ss{};
            ss << "Value is not assigned for host variable '" << name << "'";
            auto res = status::err_unresolved_host_variable;
            VLOG_LP(log_error) << res << ": " << ss.str();
            set_compile_error(
                ctx,
                error_code::unresolved_placeholder_exception,
                ss.str(),
                res
            );
            return res;
        }
        auto& ptype = p.value().type();
        auto& vtype = info->meta()->at(info->at(name).index());
        // only following type differences are admissible:
        // - int4 parameter assigned for int8 host variable
        // - time_of_day or time_point parameter/host variables differ only in the existence of time zone offset
        // - parameter is null, i.e. its type is unknown
        if (ptype.kind() != meta::field_type_kind::unknown && ptype != vtype) {
            if (! (ptype.kind() == meta::field_type_kind::int4 && vtype.kind() == meta::field_type_kind::int8) &&
                ! (ptype.kind() == meta::field_type_kind::time_point && vtype.kind() == meta::field_type_kind::time_point) &&
                ! (ptype.kind() == meta::field_type_kind::time_of_day && vtype.kind() == meta::field_type_kind::time_of_day)) {
                std::stringstream ss{};
                ss << "parameter and host variable types are not compatible name:'"
                   << name << "' parameter:" << ptype << " variable:" << vtype;
                auto res = status::err_unresolved_host_variable;
                VLOG_LP(log_error) << res << ": " << ss.str();
                set_compile_error(ctx, error_code::parameter_exception, ss.str(), res);
                return res;
            }
        }
    }
    return status::ok;
}

std::shared_ptr<executor::process::impl::variable_table> create_host_variables(
    parameter_set const* parameters,
    std::shared_ptr<executor::process::impl::variable_table_info> const& info
) {
    if (parameters == nullptr || info == nullptr) {
        return {};
    }
    using ::yugawara::variable::declaration;
    auto vars = std::make_shared<executor::process::impl::variable_table>(*info);
    auto target = vars->store().ref();
    for(auto& [name, e] : *parameters) {
        if(! info->exists(name)) {
            VLOG_LP(log_debug) << "Parameter '" << name << "' is passed but not used by the statement";
            continue;
        }
        auto os = info->at(name);

        data::any a{};
        if (e.value().type_index() == data::value::index<lob::blob_locator>) {
            auto& loc = vars->add_lob_locator(e.value().ref<lob::blob_locator>());
            a = data::any{std::in_place_type<lob::blob_reference>, lob::blob_reference{loc}};
        } else if (e.value().type_index() == data::value::index<lob::clob_locator>) {
            auto& loc = vars->add_lob_locator(e.value().ref<lob::clob_locator>());
            a = data::any{std::in_place_type<lob::clob_reference>, lob::clob_reference{loc}};
        } else {
            // value_to_any does not support blob or clob
            utils::value_to_any(e.value(), a);
        }
        utils::copy_nullable_field(
            e.type(),
            target,
            os.value_offset(),
            os.nullity_offset(),
            a
        );
    }
    return vars;
}

static void create_mirror_for_write(
    compiler_context& ctx,
    maybe_shared_ptr<statement::statement> statement,
    compiled_info info,
    std::shared_ptr<mirror_container> const& mirrors,
    parameter_set const* parameters
) {
    auto vars = create_host_variables(parameters, mirrors->host_variable_info());
    auto& node = unsafe_downcast<statement::write>(*statement);
    auto& index = yugawara::binding::extract<yugawara::storage::index>(node.destination());
    auto write = std::make_shared<executor::common::write_statement>(
        executor::process::impl::ops::write_kind_from(node.operator_kind()),
        index,
        node,
        *ctx.resource(),
        info,
        vars.get()
    );
    assert_with_exception(
        node.operator_kind() == relation::write_kind::insert ||
            node.operator_kind() == relation::write_kind::insert_overwrite ||
            node.operator_kind() == relation::write_kind::insert_skip
    );
    ctx.executable_statement(
        std::make_shared<executable_statement>(
            std::move(statement),
            std::move(info),
            std::move(write),
            mirrors->host_variable_info(),
            std::move(vars),
            mirrors,
            ctx.sql_text_shared()
        )
    );
}
static void create_mirror_for_empty_statement(
    compiler_context& ctx,
    maybe_shared_ptr<statement::statement> statement,
    compiled_info info,
    std::shared_ptr<mirror_container> const& mirrors,
    parameter_set const* parameters
) {
    auto ops = std::make_shared<executor::common::empty>();
    auto vars = create_host_variables(parameters, mirrors->host_variable_info());
    ctx.executable_statement(
        std::make_shared<executable_statement>(
            std::move(statement),
            std::move(info),
            std::move(ops),
            mirrors->host_variable_info(),
            std::move(vars),
            mirrors,
            ctx.sql_text_shared()
        )
    );
}

static void create_mirror_for_ddl(
    compiler_context& ctx,
    maybe_shared_ptr<statement::statement> statement,
    compiled_info info,
    std::shared_ptr<mirror_container> const& mirrors,
    parameter_set const* parameters
) {
    maybe_shared_ptr<model::statement> ops{};
    switch(statement->kind()) {
        case statement::statement_kind::create_table: {
            auto& node = unsafe_downcast<statement::create_table>(*statement);
            ops = std::make_shared<executor::common::create_table>(node);
            break;
        }
        case statement::statement_kind::drop_table: {
            auto& node = unsafe_downcast<statement::drop_table>(*statement);
            ops = std::make_shared<executor::common::drop_table>(node);
            break;
        }
        case statement::statement_kind::create_index: {
            auto& node = unsafe_downcast<statement::create_index>(*statement);
            ops = std::make_shared<executor::common::create_index>(node);
            break;
        }
        case statement::statement_kind::drop_index: {
            auto& node = unsafe_downcast<statement::drop_index>(*statement);
            ops = std::make_shared<executor::common::drop_index>(node);
            break;
        }
        case statement::statement_kind::grant_table: {
            auto& node = unsafe_downcast<statement::grant_table>(*statement);
            ops = std::make_shared<executor::common::grant_table>(node);
            break;
        }
        case statement::statement_kind::revoke_table: {
            auto& node = unsafe_downcast<statement::revoke_table>(*statement);
            ops = std::make_shared<executor::common::revoke_table>(node);
            break;
        }
        case statement::statement_kind::truncate_table: {
            auto& node = unsafe_downcast<statement::truncate_table>(*statement);
            ops = std::make_shared<executor::common::truncate_table>(node);
            break;
        }
        case statement::statement_kind::create_foreign_catalog: {
            auto const& node = unsafe_downcast<statement::create_foreign_catalog>(*statement);
            dist::create_foreign_catalog_command command{
                {node.catalog_name(), node.server_name()},
                node.options().contains(statement::create_foreign_catalog_option_kind::if_catalog_not_exists),
                node.options().contains(statement::create_foreign_catalog_option_kind::if_server_exists),
            };
            ops = std::make_shared<executor::common::create_foreign_catalog>(std::move(command));
            break;
        }
        case statement::statement_kind::drop_foreign_catalog: {
            auto const& node = unsafe_downcast<statement::drop_foreign_catalog>(*statement);
            dist::drop_foreign_catalog_command command{
                node.catalog_name(),
                node.options().contains(statement::drop_foreign_catalog_option_kind::if_catalog_exists),
            };
            ops = std::make_shared<executor::common::drop_foreign_catalog>(std::move(command));
            break;
        }
        default:
            throw_exception(std::logic_error{""});
    }
    auto vars = create_host_variables(parameters, mirrors->host_variable_info());
    ctx.executable_statement(
        std::make_shared<executable_statement>(
            std::move(statement),
            std::move(info),
            std::move(ops),
            mirrors->host_variable_info(),
            std::move(vars),
            mirrors,
            ctx.sql_text_shared()
        )
    );
}

static void create_mirror_for_execute(
    compiler_context& ctx,
    maybe_shared_ptr<statement::statement> statement,
    compiled_info info,
    std::shared_ptr<mirror_container> const& mirrors,
    parameter_set const* parameters
) {
    auto vars = create_host_variables(parameters, mirrors->host_variable_info());
    std::unordered_map<takatori::plan::step const*, executor::common::step*> steps{};
    yugawara::binding::factory bindings{};
    auto mirror = std::make_shared<executor::common::graph>();
    takatori::plan::sort_from_upstream(
        unsafe_downcast<takatori::statement::execute>(*statement).execution_plan(),
        [&mirror, &info, &bindings, &steps, &vars, &mirrors](takatori::plan::step const& s){
            switch(s.kind()) {
                case takatori::plan::step_kind::forward: {
                    auto& forward = unsafe_downcast<takatori::plan::forward const>(s);  //NOLINT
                    auto* step = &mirror->emplace<executor::exchange::forward::step>(create(forward, info));
                    auto relation_desc = bindings(forward);
                    steps[&forward] = step;
                    break;
                }
                case takatori::plan::step_kind::group: {
                    auto& group = unsafe_downcast<takatori::plan::group const>(s);  //NOLINT
                    auto* step = &mirror->emplace<executor::exchange::group::step>(create(group, info));
                    auto relation_desc = bindings(group);
                    steps[&group] = step;
                    break;
                }
                case takatori::plan::step_kind::aggregate: {
                    auto& agg = unsafe_downcast<takatori::plan::aggregate const>(s);  //NOLINT
                    auto* step = &mirror->emplace<executor::exchange::aggregate::step>(create(agg, info));
                    auto relation_desc = bindings(agg);
                    steps[&agg] = step;
                    break;
                }
                case takatori::plan::step_kind::broadcast:
                    // TODO implement
                    throw_exception(std::logic_error{""});
                    break;
                case takatori::plan::step_kind::discard:
                    throw_exception(std::logic_error{""});
                    break;
                case takatori::plan::step_kind::process: {
                    auto& process = unsafe_downcast<takatori::plan::process const>(s);  //NOLINT
                    steps[&process] = &mirror->emplace<executor::process::step>(create(process, info, mirrors, vars.get()));
                    break;
                }
                default:
                    break;
            }
        }
    );

    using model::step_kind;
    for(auto&& [s, step] : steps) {
        auto map = std::make_shared<executor::process::io_exchange_map>();
        // For process steps, `relation_io_map` (built in `create()` above) is the single source
        // of truth for input/output indices. `io_exchange_map` is populated by looking up the
        // index for each upstream/downstream exchange from `relation_io_map`, so that both maps
        // agree on the index assigned to each input/output, rather than relying on two separate
        // enumerations producing entries in the same order.
        executor::process::relation_io_map const* rmap{};
        if(step->kind() == step_kind::process) {
            rmap = unsafe_downcast<executor::process::step>(step)->relation_io_map().get();
            map->reserve_input(rmap->input_count());
            map->reserve_output(rmap->output_count());
        }
        if(takatori::plan::has_upstream(*s)) {
            takatori::plan::enumerate_upstream(
                *s,
                [step=step, &steps, &map, rmap, &bindings](takatori::plan::step const& up){
                    *step << *steps[&up];
                    if(step->kind() == step_kind::process) {
                        auto& exchange = unsafe_downcast<takatori::plan::exchange const>(up);
                        auto idx = rmap->input_index(bindings(exchange));
                        map->add_input(idx, unsafe_downcast<executor::exchange::step>(steps[&up]));
                    }
                }
            );
        }
        if(step->kind() == step_kind::process) {
            // build outputs from the `offer` operators in the process's operator graph, rather
            // than from the step graph's downstream edges. A single process can contain multiple
            // `offer` operators that target the same downstream exchange (e.g. the arms of a
            // `UNION ALL` distributed by a `buffer` operator), and each such `offer` must get its
            // own output index/sink so that they don't end up sharing (and double-releasing) the
            // same exchange sink/writer.
            auto& process = unsafe_downcast<takatori::plan::process const>(*s);
            for(auto&& offer : enumerate_offers(process)) {
                auto& exchange = yugawara::binding::extract<takatori::plan::exchange>(offer->destination());
                auto idx = rmap->output_index(*offer);
                map->add_output(idx, unsafe_downcast<executor::exchange::step>(steps.at(&exchange)));
            }
            unsafe_downcast<executor::process::step>(step)->bind_io(std::move(map));
        }
    }
    ctx.executable_statement(std::make_shared<executable_statement>(
        std::move(statement),
        std::move(info),
        std::make_shared<executor::common::execute>(mirror),
        mirrors->host_variable_info(),
        std::move(vars),
        mirrors,
        ctx.sql_text_shared()
    ));
}

/**
 * @brief compile prepared statement, resolve parameters, and generate executable statement
 * @pre storage provider exists and populated in the compiler context
 */
static status create_executable_statement(compiler_context& ctx, parameter_set const* parameters) {
    using takatori::statement::statement_kind;
    auto p = ctx.prepared_statement();
    assert_with_exception(p != nullptr, p);
    if(auto res = validate_host_variables(ctx, parameters, p->mirrors()->host_variable_info()); res != status::ok) {
        return res;
    }
    ctx.sql_text(p->sql_text_shared()); // compiler context doesn't always have sql text, so copy from prepared statement
    switch(p->statement()->kind()) {
        case statement_kind::write:
            create_mirror_for_write(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::execute:
#ifdef ENABLE_DISTRIBUTED_QUERY_FIXTURES
            // Captured operation locations were validated at prepare time and are not rechecked by catalog.
            if (global::config_pool()->distributed_query_coordinator_enabled() && ! p->mirrors()->process_locations()) {
                auto* fallback = std::getenv("JOGASAKI_DQ_REMOTE_EXECUTION_SERVER");
                status code{};
                auto message = dist::validate_remote_plan(
                    unsafe_downcast<takatori::statement::execute>(*p->statement()).execution_plan(),
                    ctx.remote_catalogs().get(), fallback ? fallback : "", &code);
                if (!message.empty()) {
                    return set_remote_generation_error(ctx, message, code);
                }
            }
#endif
            create_mirror_for_execute(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::create_table:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::drop_table:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::create_index:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::drop_index:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::create_foreign_catalog: [[fallthrough]];
        case statement_kind::drop_foreign_catalog:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::empty:
            create_mirror_for_empty_statement(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::grant_table:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::revoke_table:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::truncate_table:
            create_mirror_for_ddl(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        case statement_kind::rename_column: [[fallthrough]];
        case statement_kind::rename_index: [[fallthrough]];
        case statement_kind::rename_table:
            // not implemented yet, but pass empty statement to avoid segv with explain statement
            create_mirror_for_empty_statement(ctx, p->statement(), p->compiled_info(), p->mirrors(), parameters);
            break;
        default:
            throw_exception(std::logic_error{""});
    }
    return status::ok;
}

} // namespace impl

static status handle_unexpected_compile_exception(
    std::exception const& e,
    std::string_view sql,
    compiler_context &ctx
) {
    std::stringstream ss{};
    if(auto* tr = takatori::util::find_trace(e); tr != nullptr) {
        ss << *tr;
    }
    set_compile_error_with_stack(
        ctx,
        error_code::compile_exception,
        string_builder{} << "unexpected compile error occurred:\"" <<
            e.what() << "\" sql:\"" << sql << "\"" << string_builder::to_string,
        status::err_compiler_error,
        ss.str()
    );
    return status::err_compiler_error;
}

status prepare(std::string_view sql, compiler_context &ctx) {
    try {
        std::shared_ptr<prepared_statement> stmt{};
        auto rc = impl::prepare(sql, ctx, stmt);
        if (rc == status::ok) {
            ctx.prepared_statement(std::move(stmt));
        }
        return rc;
    } catch (plan_exception const& e) {
        ctx.error_info(e.info());
        return e.info()->status();
    } catch (std::exception const& e) {
        return handle_unexpected_compile_exception(e, sql, ctx);
    }
}

status compile(
    compiler_context &ctx,
    parameter_set const* parameters
) {
    try {
        return impl::create_executable_statement(ctx, parameters);
    } catch (plan_exception const& e) {
        ctx.error_info(e.info());
        return e.info()->status();
    } catch (std::exception const& e) {
        // e.g. the table definition referenced by the prepared statement is dropped or replaced by DDL
        return handle_unexpected_compile_exception(e, ctx.sql_text(), ctx);
    }
}

status compile(
    std::string_view sql,
    compiler_context &ctx,
    parameter_set const* parameters
) {
    try {
        if(auto rc = prepare(sql, ctx); rc != status::ok) {
            return rc;
        }
        return impl::create_executable_statement(ctx, parameters);
    } catch (plan_exception const& e) {
        ctx.error_info(e.info());
        return e.info()->status();
    } catch (std::exception const& e) {
        return handle_unexpected_compile_exception(e, sql, ctx);
    }
}

}  // namespace jogasaki::plan
