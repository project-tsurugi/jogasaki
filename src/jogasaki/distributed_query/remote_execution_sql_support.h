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

#include <takatori/relation/scan.h>
#include <takatori/scalar/binary.h>
#include <takatori/scalar/binary_operator.h>
#include <takatori/scalar/cast.h>
#include <takatori/scalar/compare.h>
#include <takatori/scalar/expression.h>
#include <takatori/scalar/expression_kind.h>
#include <takatori/scalar/unary.h>
#include <takatori/scalar/unary_operator.h>
#include <takatori/type/type_kind.h>
#include <takatori/util/downcast.h>

namespace jogasaki::distributed_query {

/**
 * @brief returns whether the expression is outside the phase-1 remote execution SQL support.
 * @details The coordinator checks this when it generates a remote execution block (L3-04 R08), and the remote
 * node checks it again when it rebuilds the block (L3-06). Both must use this same rule.
 * @param expression the expression to check
 * @param type_of returns the type kind of an expression in the same graph
 */
template <class TypeOf>
[[nodiscard]] bool unsupported_remote_expression(
    takatori::scalar::expression const& expression,
    TypeOf const& type_of) {
    using k = takatori::type::type_kind;
    using takatori::util::unsafe_downcast;

    auto kind = type_of(expression);
    if (kind == k::int1 || kind == k::int2) {
        return true;
    }
    switch (expression.kind()) {
        case takatori::scalar::expression_kind::compare: {
            auto const& comparison = unsafe_downcast<takatori::scalar::compare>(expression);
            return type_of(comparison.left()) == k::boolean || type_of(comparison.right()) == k::boolean;
        }
        case takatori::scalar::expression_kind::binary: {
            auto const& binary = unsafe_downcast<takatori::scalar::binary>(expression);
            return binary.operator_kind() == takatori::scalar::binary_operator::concat && kind == k::octet;
        }
        case takatori::scalar::expression_kind::unary: {
            auto const& unary = unsafe_downcast<takatori::scalar::unary>(expression);
            return unary.operator_kind() == takatori::scalar::unary_operator::length &&
                   type_of(unary.operand()) == k::octet;
        }
        case takatori::scalar::expression_kind::cast: {
            auto const& cast = unsafe_downcast<takatori::scalar::cast>(expression);
            auto source_kind = type_of(cast.operand());
            return kind == k::boolean || source_kind == k::boolean || source_kind == k::date ||
                   source_kind == k::time_of_day || source_kind == k::time_point;
        }
        default:
            return false;
    }
}

/**
 * @brief returns whether the scan has an endpoint kind outside the phase-1 remote execution SQL support.
 * @details Yugawara sets only unbound, prefixed_inclusive, and prefixed_exclusive on scan endpoints,
 * so blocks compiled from SQL never contain the rejected kinds. The worker keeps this check
 * to reject blocks that the compiler did not produce; block generation does not call it.
 */
[[nodiscard]] inline bool unsupported_remote_scan_endpoint(takatori::relation::scan const& scan) noexcept {
    auto unsupported = [](takatori::relation::endpoint_kind kind) {
        return kind == takatori::relation::endpoint_kind::inclusive ||
               kind == takatori::relation::endpoint_kind::exclusive;
    };
    return unsupported(scan.lower().kind()) || unsupported(scan.upper().kind());
}

} // namespace jogasaki::distributed_query
