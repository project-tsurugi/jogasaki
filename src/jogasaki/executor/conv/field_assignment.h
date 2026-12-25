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
namespace jogasaki {
class request_context;
namespace memory { class lifo_paged_memory_resource; }
}
namespace jogasaki::executor::conv {
/**
 * @brief prepared SQL assignment to a column (INSERT and UPDATE).
 * @details applies the assignment conversion, checks the NOT NULL constraint and reports failures as SQL errors
 * to the request context. SQL types must outlive this object. Varlen storage belongs to the caller.
 */
class field_assignment {
public:
    /** Prepare the assignment of an evaluated value. */
    [[nodiscard]] static field_assignment from_value(takatori::type::data const& source,
        takatori::type::data const& target, meta::field_type const& storage, field_position destination,
        bool nullable);
    /** Prepare the assignment of a field in another record. */
    [[nodiscard]] static field_assignment from_record(takatori::type::data const& source,
        takatori::type::data const& target, meta::field_type const& source_storage, field_position origin,
        meta::field_type const& target_storage, field_position destination, bool nullable);
    [[nodiscard]] status apply(data::any source, accessor::record_ref target,
        request_context& context, memory::lifo_paged_memory_resource* resource) const;
    /** @pre prepared by from_record() */
    [[nodiscard]] status apply(accessor::const_record_ref source, accessor::record_ref target,
        request_context& context, memory::lifo_paged_memory_resource* resource) const;
private:
    field_assignment(takatori::type::data const& source, takatori::type::data const& target,
        prepared_field destination, bool nullable);
    takatori::type::data const* source_type_;
    takatori::type::data const* target_type_;
    prepared_field destination_;
    bool nullable_;
    bool requires_conversion_;
    std::optional<prepared_field> origin_{};
};
}
