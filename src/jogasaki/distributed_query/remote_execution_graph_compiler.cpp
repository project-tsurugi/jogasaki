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
#include "remote_execution_graph_compiler.h"

#include <exception>
#include <utility>

#include <takatori/relation/expression.h>
#include <takatori/relation/scan.h>
#include <takatori/relation/expression_kind.h>
#include <takatori/util/downcast.h>
#include <yugawara/analyzer/expression_analyzer.h>
#include <yugawara/analyzer/expression_mapping.h>
#include <yugawara/analyzer/variable_mapping.h>

#include <jogasaki/executor/process/process_preparation.h>

#include <jogasaki/distributed_query/remote_execution_sql_support.h>

namespace jogasaki::distributed_query {

remote_execution_graph_compile_result compile_remote_execution_graph(takatori::relation::graph_type const& graph) {
    takatori::relation::expression const* terminal{};
    for (auto const& expression : graph) {
        if (expression.kind() == takatori::relation::expression_kind::scan) {
            auto const& scan = takatori::util::unsafe_downcast<takatori::relation::scan>(expression);
            if (unsupported_remote_scan_endpoint(scan)) {
                return {{}, {}, "scan endpoint is outside remote execution SQL support", true};
            }
        }
        if (expression.kind() == takatori::relation::expression_kind::offer) {
            if (terminal != nullptr) {
                return {{}, {}, "remote graph has multiple offer operators"};
            }
            terminal = std::addressof(expression);
        }
    }
    if (terminal == nullptr) {
        return {{}, {}, "remote graph has no offer operator"};
    }

    auto expressions = std::make_shared<yugawara::analyzer::expression_mapping>();
    auto variables = std::make_shared<yugawara::analyzer::variable_mapping>();
    yugawara::analyzer::expression_analyzer analyzer{expressions, variables};
    analyzer.allow_unresolved(false);
    try {
        if (!analyzer.resolve(*terminal, true, true)) {
            return {{}, {}, "failed to resolve remote graph types"};
        }
        // Check inferred types, rather than trusting caller-supplied Portable IR annotations.
        bool unsupported{};
        auto type_of = [&](takatori::scalar::expression const& e) { return expressions->find(e).type().kind(); };
        expressions->each([&](takatori::scalar::expression const& expression, auto const&) {
            unsupported = unsupported_remote_expression(expression, type_of) || unsupported;
        });
        if (unsupported) {
            return {{}, {}, "type or operation is outside remote execution SQL support", true};
        }
        auto info = std::make_shared<yugawara::compiled_info>(expressions, variables);
        auto processor = executor::process::prepare_processor(graph, *info, {}, nullptr);
        return {std::move(info), std::move(processor), {}};
    } catch (std::exception const& e) {
        return {{}, {}, std::string{"failed to compile remote graph: "} + e.what()};
    }
}

} // namespace jogasaki::distributed_query
