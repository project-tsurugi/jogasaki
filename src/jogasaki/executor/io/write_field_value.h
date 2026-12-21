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

#include <chrono>
#include <cstddef>
#include <optional>
#include <string_view>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/field_type_traits.h>
#include <jogasaki/meta/time_of_day_field_option.h>
#include <jogasaki/meta/time_point_field_option.h>

namespace jogasaki::executor::io {

/**
 * @brief writes a non-null field value of the record in the serialized value format.
 * @details Values with time zone are written in the configured zone offset. BLOB, CLOB and other field types not
 * handled by this function are left to the caller, because how to refer to them depends on the destination.
 * @tparam ValueWriter the serializer::value_writer type
 * @param out the destination
 * @param record the record that holds the value
 * @param type the field type
 * @param offset the value offset of the field in the record
 * @return the result of the value writer
 * @return empty if the field type is left to the caller; nothing is written in that case
 */
template <class ValueWriter>
[[nodiscard]] std::optional<typename ValueWriter::result_type> write_field_value(
    ValueWriter& out,
    accessor::record_ref record,
    meta::field_type const& type,
    std::size_t offset
) {
    using k = meta::field_type_kind;
    switch (type.kind()) {
        case k::boolean: return out.write_int(record.get_value<runtime_t<k::boolean>>(offset));
        case k::int4: return out.write_int(record.get_value<runtime_t<k::int4>>(offset));
        case k::int8: return out.write_int(record.get_value<runtime_t<k::int8>>(offset));
        case k::float4: return out.write_float4(record.get_value<runtime_t<k::float4>>(offset));
        case k::float8: return out.write_float8(record.get_value<runtime_t<k::float8>>(offset));
        case k::decimal: return out.write_decimal(record.get_value<runtime_t<k::decimal>>(offset));
        case k::character: {
            auto value = record.get_value<runtime_t<k::character>>(offset);
            return out.write_character(static_cast<std::string_view>(value));
        }
        case k::octet: {
            auto value = record.get_value<runtime_t<k::octet>>(offset);
            return out.write_octet(static_cast<std::string_view>(value));
        }
        case k::date: return out.write_date(record.get_value<runtime_t<k::date>>(offset));
        case k::time_of_day: {
            auto value = record.get_value<runtime_t<k::time_of_day>>(offset);
            if (! type.option_unsafe<k::time_of_day>()->with_offset_) {
                return out.write_time_of_day(value);
            }
            auto zone = global::config_pool()->zone_offset();
            value += std::chrono::minutes(zone);
            return out.write_time_of_day_with_offset(value, zone);
        }
        case k::time_point: {
            auto value = record.get_value<runtime_t<k::time_point>>(offset);
            if (! type.option_unsafe<k::time_point>()->with_offset_) {
                return out.write_time_point(value);
            }
            auto zone = global::config_pool()->zone_offset();
            value += std::chrono::minutes(zone);
            return out.write_time_point_with_offset(value, zone);
        }
        default: return {};
    }
}

}  // namespace jogasaki::executor::io
