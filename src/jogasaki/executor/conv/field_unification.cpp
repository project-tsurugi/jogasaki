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
#include "field_unification.h"
#include <jogasaki/executor/conv/require_conversion.h>
#include <jogasaki/executor/conv/unify.h>
#include <jogasaki/utils/fail.h>

namespace jogasaki::executor::conv {
field_unification::field_unification(takatori::type::data const& source, takatori::type::data const& target,
    prepared_field destination)
    : source_type_(&source), target_type_(&target), destination_(destination),
      requires_conversion_(to_require_conversion(source, target)) {}
field_unification field_unification::from_value(takatori::type::data const& source,
    takatori::type::data const& target, meta::field_type const& storage, field_position destination) {
    return {source, target, {data::field_operations::for_type(storage), destination}};
}
field_unification field_unification::from_record(takatori::type::data const& source,
    takatori::type::data const& target, meta::field_type const& source_storage, field_position origin,
    meta::field_type const& target_storage, field_position destination) {
    auto result = from_value(source, target, target_storage, destination);
    result.origin_.emplace(prepared_field{data::field_operations::for_type(source_storage), origin});
    return result;
}
status field_unification::apply(data::any source, accessor::record_ref target,
    memory::lifo_paged_memory_resource* resource) const {
    if (source.error()) {
        return status::err_expression_evaluation_failure;
    }
    auto converted = source;
    if (requires_conversion_) {
        if (auto result = conduct_unifying_conversion(*source_type_, *target_type_, source, converted, resource);
            result != status::ok) {
            return result;
        }
    }
    auto const& position = destination_.position;
    destination_.operations.copy_nullable(target, position.value, position.nullity, converted);
    return status::ok;
}
status field_unification::apply(accessor::const_record_ref source, accessor::record_ref target,
    memory::lifo_paged_memory_resource* resource) const {
    if (!origin_) {
        fail_with_exception();
    }
    auto const& origin = origin_->position;
    if (requires_conversion_) {
        data::any input;
        origin_->operations.read_nullable(source, origin.value, origin.nullity, input);
        return apply(input, target, resource);
    }
    auto const& position = destination_.position;
    destination_.operations.copy_nullable(
        target, position.value, position.nullity, source, origin.value, origin.nullity);
    return status::ok;
}
}
