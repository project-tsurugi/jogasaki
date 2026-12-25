/*
 * Copyright 2026 Project Tsurugi.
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
#include "field_assignment.h"
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/conv/assignment.h>
#include <jogasaki/executor/conv/require_conversion.h>
#include <jogasaki/request_context.h>
#include <jogasaki/utils/fail.h>

namespace jogasaki::executor::conv {
static status reject_null(request_context& context) {
    set_error_context(context, error_code::not_null_constraint_violation_exception,
        "Null assigned for non-nullable field.", status::err_integrity_constraint_violation);
    return status::err_integrity_constraint_violation;
}
field_assignment::field_assignment(takatori::type::data const& source, takatori::type::data const& target,
    prepared_field destination, bool nullable)
    : source_type_(&source), target_type_(&target), destination_(destination), nullable_(nullable),
      requires_conversion_(to_require_conversion(source, target)) {}
field_assignment field_assignment::from_value(takatori::type::data const& source,
    takatori::type::data const& target, meta::field_type const& storage, field_position destination,
    bool nullable) {
    return {source, target, {data::field_operations::for_type(storage), destination}, nullable};
}
field_assignment field_assignment::from_record(takatori::type::data const& source,
    takatori::type::data const& target, meta::field_type const& source_storage, field_position origin,
    meta::field_type const& target_storage, field_position destination, bool nullable) {
    auto result = from_value(source, target, target_storage, destination, nullable);
    result.origin_.emplace(prepared_field{data::field_operations::for_type(source_storage), origin});
    return result;
}
status field_assignment::apply(data::any source, accessor::record_ref target,
    request_context& context, memory::lifo_paged_memory_resource* resource) const {
    if (source.error()) {
        set_error_context(context, error_code::value_evaluation_exception,
            "Cannot assign an evaluation error.", status::err_expression_evaluation_failure);
        return status::err_expression_evaluation_failure;
    }
    auto converted = source;
    if (requires_conversion_) {
        if (auto result = conduct_assignment_conversion(
                *source_type_, *target_type_, source, converted, context, resource);
            result != status::ok) {
            return result;
        }
    }
    auto const& position = destination_.position;
    if (nullable_) {
        destination_.operations.copy_nullable(target, position.value, position.nullity, converted);
        return status::ok;
    }
    if (converted.empty()) {
        return reject_null(context);
    }
    destination_.operations.copy(target, position.value, converted);
    return status::ok;
}
status field_assignment::apply(accessor::const_record_ref source, accessor::record_ref target,
    request_context& context, memory::lifo_paged_memory_resource* resource) const {
    if (!origin_) {
        fail_with_exception();
    }
    auto const& origin = origin_->position;
    if (!nullable_ && source.is_null(origin.nullity)) {
        return reject_null(context);
    }
    if (requires_conversion_) {
        data::any input;
        origin_->operations.read_nullable(source, origin.value, origin.nullity, input);
        return apply(input, target, context, resource);
    }
    auto const& position = destination_.position;
    if (nullable_) {
        destination_.operations.copy_nullable(
            target, position.value, position.nullity, source, origin.value, origin.nullity);
    } else {
        destination_.operations.copy(target, position.value, source, origin.value);
    }
    return status::ok;
}
}
