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
#pragma once
#include <optional>
#include <takatori/type/data.h>
#include <jogasaki/executor/conv/field_transfer.h>
#include <jogasaki/status.h>
namespace jogasaki::memory { class lifo_paged_memory_resource; }
namespace jogasaki::executor::conv {
/**
 * @brief prepared type unification inside an execution plan (VALUES rows and exchange inputs).
 * @details applies the unifying conversion and propagates NULL as is. It neither checks constraints nor
 * reports SQL errors; a failure is unexpected and the caller decides how to report it.
 * SQL types must outlive this object. Varlen storage belongs to the caller.
 */
class field_unification {
public:
    /** Prepare the unification of an evaluated value. */
    [[nodiscard]] static field_unification from_value(takatori::type::data const& source,
        takatori::type::data const& target, meta::field_type const& storage, field_position destination);
    /** Prepare the unification of a field in another record. */
    [[nodiscard]] static field_unification from_record(takatori::type::data const& source,
        takatori::type::data const& target, meta::field_type const& source_storage, field_position origin,
        meta::field_type const& target_storage, field_position destination);
    [[nodiscard]] status apply(data::any source, accessor::record_ref target,
        memory::lifo_paged_memory_resource* resource) const;
    /** @pre prepared by from_record() */
    [[nodiscard]] status apply(accessor::const_record_ref source, accessor::record_ref target,
        memory::lifo_paged_memory_resource* resource) const;
private:
    field_unification(takatori::type::data const& source, takatori::type::data const& target,
        prepared_field destination);
    takatori::type::data const* source_type_;
    takatori::type::data const* target_type_;
    prepared_field destination_;
    bool requires_conversion_;
    std::optional<prepared_field> origin_{};
};
}
