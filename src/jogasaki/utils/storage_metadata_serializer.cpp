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
#include "storage_metadata_serializer.h"

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <ratio>
#include <stdexcept>
#include <utility>
#include <vector>
#include <glog/logging.h>

#include <takatori/datetime/date.h>
#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>
#include <takatori/relation/sort_direction.h>
#include <takatori/type/character.h>
#include <takatori/type/data.h>
#include <takatori/type/date.h>
#include <takatori/type/decimal.h>
#include <takatori/type/lob.h>
#include <takatori/type/octet.h>
#include <takatori/type/primitive.h>
#include <takatori/type/time_of_day.h>
#include <takatori/type/time_point.h>
#include <takatori/type/type_kind.h>
#include <takatori/type/varying.h>
#include <takatori/type/with_time_zone.h>
#include <takatori/util/enum_set.h>
#include <takatori/util/exception.h>
#include <takatori/util/reference_extractor.h>
#include <takatori/util/reference_iterator.h>
#include <takatori/util/reference_list_view.h>
#include <takatori/util/reference_vector.h>
#include <takatori/util/string_builder.h>
#include <takatori/value/character.h>
#include <takatori/value/data.h>
#include <takatori/value/date.h>
#include <takatori/value/decimal.h>
#include <takatori/value/octet.h>
#include <takatori/value/primitive.h>
#include <takatori/value/time_of_day.h>
#include <takatori/value/time_point.h>
#include <takatori/value/value_kind.h>
#include <yugawara/storage/column.h>
#include <yugawara/storage/column_feature.h>
#include <yugawara/storage/column_value.h>
#include <yugawara/storage/column_value_kind.h>
#include <yugawara/storage/index_feature.h>
#include <yugawara/storage/partition/prefix_extractor.h>
#include <yugawara/storage/partition_key_element.h>
#include <yugawara/storage/sequence.h>
#include <yugawara/storage/table.h>
#include <yugawara/variable/criteria.h>
#include <yugawara/variable/nullity.h>

#include <jogasaki/auth/fill_action_set.h>
#include <jogasaki/error_code.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/proto/metadata/common.pb.h>
#include <jogasaki/proto/metadata/storage.pb.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/decimal.h>
#include <jogasaki/utils/find_function.h>
#include <jogasaki/utils/storage_metadata_exception.h>

namespace jogasaki::utils {

using takatori::util::throw_exception;
using takatori::util::string_builder;

storage_metadata_serializer::storage_metadata_serializer() noexcept = default;

namespace details {

static proto::metadata::common::AtomType from(takatori::type::data const& t) {
    using proto::metadata::common::AtomType;
    using k = takatori::type::type_kind;
    switch(t.kind()) {
        case k::boolean: return AtomType::BOOLEAN;
        case k::int1: return AtomType::INT1;
        case k::int2: return AtomType::INT2;
        case k::int4: return AtomType::INT4;
        case k::int8: return AtomType::INT8;
        case k::float4: return AtomType::FLOAT4;
        case k::float8: return AtomType::FLOAT8;
        case k::decimal: return AtomType::DECIMAL;
        case k::character: return AtomType::CHARACTER;
        case k::octet: return AtomType::OCTET;
        case k::bit: return AtomType::BIT;
        case k::date: return AtomType::DATE;
        case k::time_of_day: return AtomType::TIME_OF_DAY;  // possibly updated 'with time zone'
        case k::time_point: return AtomType::TIME_POINT;  // possibly updated 'with time zone'
        case k::blob: return AtomType::BLOB;
        case k::clob: return AtomType::CLOB;
        case k::datetime_interval: return AtomType::DATETIME_INTERVAL;
        case k::unknown: return AtomType::UNKNOWN;
        default: return AtomType::TYPE_UNSPECIFIED;
    }
    std::abort();
}

static void set_column_features(::jogasaki::proto::metadata::storage::TableColumn* col, yugawara::storage::column const& c) {
    for(auto&& f : c.features()) {
        switch(f) {
            case yugawara::storage::column_feature::synthesized:
                col->add_column_features(::jogasaki::proto::metadata::storage::TableColumnFeature::SYNTHESIZED);
                break;
            case yugawara::storage::column_feature::hidden:
                col->add_column_features(::jogasaki::proto::metadata::storage::TableColumnFeature::HIDDEN);
                break;
            case yugawara::storage::column_feature::read_only:
                col->add_column_features(::jogasaki::proto::metadata::storage::TableColumnFeature::READ_ONLY);
                break;
        }

    }
}

static void set_type(::jogasaki::proto::metadata::storage::TableColumn* col, yugawara::storage::column const& c) {
    auto typ = col->mutable_type();
    typ->set_atom_type(from(c.type()));
    switch(c.type().kind()) {
        using proto::metadata::common::AtomType;
        using k = takatori::type::type_kind;
        case k::decimal: {
            auto& d = static_cast<takatori::type::decimal const&>(c.type());  //NOLINT
            auto* opt = typ->mutable_decimal_option();
            if(d.precision().has_value()) {
                opt->set_precision(static_cast<std::int64_t>(*d.precision()));
            }
            if(d.scale().has_value()) {
                opt->set_scale(static_cast<std::int64_t>(*d.scale()));
            }
            break;
        }
        case k::character: {
            auto& d = static_cast<takatori::type::character const&>(c.type());  //NOLINT
            auto* op = typ->mutable_character_option();
            op->set_varying(d.varying());
            if(d.length().has_value()) {
                op->set_length(static_cast<std::int64_t>(*d.length()));
            }
            break;
        }
        case k::octet: {
            auto& d = static_cast<takatori::type::octet const&>(c.type());  //NOLINT
            auto* op = typ->mutable_octet_option();
            op->set_varying(d.varying());
            if(d.length().has_value()) {
                op->set_length(static_cast<std::int64_t>(*d.length()));
            }
            break;
        }
        case k::time_of_day: {
            auto& d = static_cast<takatori::type::time_of_day const&>(c.type());  //NOLINT
            typ->set_atom_type(d.with_time_zone() ? AtomType::TIME_OF_DAY_WITH_TIME_ZONE : AtomType::TIME_OF_DAY);
            break;
        }
        case k::time_point: {
            auto& d = static_cast<takatori::type::time_point const&>(c.type());  //NOLINT
            typ->set_atom_type(d.with_time_zone() ? AtomType::TIME_POINT_WITH_TIME_ZONE : AtomType::TIME_POINT);
            break;
        }
        default: break;
    }
}

/**
 * @brief set default
 * @throws storage_metadata_exception with error_code::unsupported_runtime_feature_exception if the default value
 * data type is not supported
 */
static void set_default(::jogasaki::proto::metadata::storage::TableColumn* col, yugawara::storage::column const& c) {
    switch(c.default_value().kind()) {
        case yugawara::storage::column_value_kind::nothing: {
            col->clear_default_value();
            break;
        }
        case yugawara::storage::column_value_kind::immediate: {
            auto& value = c.default_value().element<yugawara::storage::column_value_kind::immediate>();
            switch(value->kind()) {
                using proto::metadata::common::AtomType;
                using k = takatori::value::value_kind;
                case k::boolean: col->set_boolean_value(static_cast<takatori::value::boolean const&>(*value).get()); break; //NOLINT
                case k::int4: col->set_int4_value(static_cast<takatori::value::int4 const&>(*value).get()); break; //NOLINT
                case k::int8: col->set_int8_value(static_cast<takatori::value::int8 const&>(*value).get()); break; //NOLINT
                case k::float4: col->set_float4_value(static_cast<takatori::value::float4 const&>(*value).get()); break; //NOLINT
                case k::float8: col->set_float8_value(static_cast<takatori::value::float8 const&>(*value).get()); break; //NOLINT
                case k::decimal: {
                    auto p = static_cast<takatori::value::decimal const&>(*value).get();  //NOLINT
                    utils::decimal_buffer out{};
                    auto [hi, lo, sz] = utils::make_signed_coefficient_full(p);
                    utils::create_decimal(p.sign(), lo, hi, sz, out);
                    auto v = col->mutable_decimal_value();
                    v->set_unscaled_value(out.data(), sz);
                    v->set_exponent(p.exponent());
                    break;
                }
                case k::character: col->set_character_value(std::string{static_cast<takatori::value::character const&>(*value).get()}); break; //NOLINT
                case k::octet: col->set_octet_value(std::string{static_cast<takatori::value::octet const&>(*value).get()}); break; //NOLINT
                case k::date: col->set_date_value(static_cast<takatori::value::date const&>(*value).get().days_since_epoch()); break; //NOLINT
                case k::time_of_day: {
                    auto p = static_cast<takatori::value::time_of_day const&>(*value).get();  //NOLINT
                    auto& d = static_cast<takatori::type::time_of_day const&>(c.type());  //NOLINT
                    if(d.with_time_zone()) {
                        auto v = col->mutable_time_of_day_with_time_zone_value();
                        v->set_time_zone_offset(0); // UTC for now
                        v->set_offset_nanoseconds(p.time_since_epoch().count());
                    } else {
                        col->set_time_of_day_value(p.time_since_epoch().count());
                    }
                    break;
                }
                case k::time_point: {
                    auto p = static_cast<takatori::value::time_point const&>(*value).get();  //NOLINT
                    auto& d = static_cast<takatori::type::time_point const&>(c.type());  //NOLINT
                    if(d.with_time_zone()) {
                        auto v = col->mutable_time_point_with_time_zone_value();
                        v->set_time_zone_offset(0); // UTC for now
                        v->set_offset_seconds(p.seconds_since_epoch().count());
                        v->set_nano_adjustment(p.subsecond().count());
                    } else {
                        auto v = col->mutable_time_point_value();
                        v->set_offset_seconds(p.seconds_since_epoch().count());
                        v->set_nano_adjustment(p.subsecond().count());
                    }
                    break;
                }
                default: break;
            }
            break;
        }
        case yugawara::storage::column_value_kind::sequence: {
            auto& value = c.default_value().element<yugawara::storage::column_value_kind::sequence>();
            auto seq = col->mutable_identity_next();
            seq->mutable_name()->mutable_element_name()->assign(value->simple_name());
            seq->mutable_description()->assign(value->description());
            if(value->definition_id().has_value()) {
                seq->set_definition_id(*value->definition_id());
            }
            seq->set_increment_value(value->increment_value());
            seq->set_initial_value(value->initial_value());
            seq->set_max_value(value->max_value());
            seq->set_min_value(value->min_value());
            seq->set_cycle(value->cycle());
            break;
        }
        case yugawara::storage::column_value_kind::function: {
            auto& func = c.default_value().element<yugawara::storage::column_value_kind::function>();
            auto gen = col->mutable_generator();
            gen->set_definition_id(func->definition_id());
            break;
        }
    }
}

/**
 * @throws storage_metadata_exception with error_code::unsupported_runtime_feature_exception if the default value
 * data type is not supported
*/
static void serialize_table(
    yugawara::storage::table const& t,
    proto::metadata::storage::TableDefinition& tbl,
    metadata_serializer_option const& option = metadata_serializer_option{}
) {
    if(option.omit_definition_ids_ || ! t.definition_id()) {
        tbl.clear_definition_id_optional();
    } else {
        tbl.set_definition_id(*t.definition_id());
    }
    tbl.mutable_name()->mutable_element_name()->assign(t.simple_name());
    tbl.mutable_description()->assign(t.description());
    auto* cols = tbl.mutable_columns();
    for(auto&& c : t.columns()) {
        auto* col = cols->Add();
        col->mutable_name()->assign(c.simple_name());
        col->set_nullable(c.criteria().nullity().nullable());
        set_type(col, c);
        set_default(col, c);
        set_column_features(col, c);
        col->mutable_description()->assign(c.description());
    }
    static auth::authorized_users_action_set empty_user_actions{};
    static constexpr auth::action_set empty_actions{};
    auth::from_action_sets(
        option.authorized_actions_ ? *option.authorized_actions_ : empty_user_actions,
        option.public_actions_ ? *option.public_actions_ : empty_actions,
        tbl
    );
}

static ::jogasaki::proto::metadata::storage::Direction from(yugawara::storage::sort_direction direction) {
    switch(direction) {
        case takatori::relation::sort_direction::ascendant: return ::jogasaki::proto::metadata::storage::Direction::ASCEND;
        case takatori::relation::sort_direction::descendant: return ::jogasaki::proto::metadata::storage::Direction::DESCEND;
    }
    std::abort();
}

// returns the persistent form of the feature, or nullopt if the feature is not persistent
static std::optional<::jogasaki::proto::metadata::storage::IndexFeature> from(yugawara::storage::index_feature f) {
    switch(f) {
        case yugawara::storage::index_feature::primary: return ::jogasaki::proto::metadata::storage::IndexFeature::PRIMARY;
        case yugawara::storage::index_feature::find: return ::jogasaki::proto::metadata::storage::IndexFeature::FIND;
        case yugawara::storage::index_feature::scan: return ::jogasaki::proto::metadata::storage::IndexFeature::SCAN;
        case yugawara::storage::index_feature::unique: return ::jogasaki::proto::metadata::storage::IndexFeature::UNIQUE;
        case yugawara::storage::index_feature::unique_constraint: return ::jogasaki::proto::metadata::storage::IndexFeature::UNIQUE_CONSTRAINT;
        default: return std::nullopt;
    }
}

static proto::metadata::storage::TruncateUnit from(yugawara::storage::partition::date_unit unit) {
    using kind = yugawara::storage::partition::date_unit;
    switch(unit) {
        case kind::year: return proto::metadata::storage::TruncateUnit::YEAR;
        case kind::month: return proto::metadata::storage::TruncateUnit::MONTH;
        case kind::day: return proto::metadata::storage::TruncateUnit::DAY;
    }
    std::abort();
}

static proto::metadata::storage::TruncateUnit from(yugawara::storage::partition::timestamp_unit unit) {
    using kind = yugawara::storage::partition::timestamp_unit;
    switch(unit) {
        case kind::year: return proto::metadata::storage::TruncateUnit::YEAR;
        case kind::month: return proto::metadata::storage::TruncateUnit::MONTH;
        case kind::day: return proto::metadata::storage::TruncateUnit::DAY;
        case kind::hour: return proto::metadata::storage::TruncateUnit::HOUR;
        case kind::minute: return proto::metadata::storage::TruncateUnit::MINUTE;
        case kind::second: return proto::metadata::storage::TruncateUnit::SECOND;
    }
    std::abort();
}

static void serialize_prefix_extractor(
    yugawara::storage::partition::prefix_extractor const& extractor,
    proto::metadata::storage::PartitionKeyElement& out
) {
    using kind = yugawara::storage::partition::prefix_extractor_kind;
    switch(extractor.kind()) {
        case kind::nothing: break;
        case kind::character_prefix:
            out.mutable_character_prefix()->set_length(extractor.element<kind::character_prefix>().length());
            break;
        case kind::binary_prefix:
            out.mutable_binary_prefix()->set_length(extractor.element<kind::binary_prefix>().length());
            break;
        case kind::floor_division:
            out.mutable_floor_division()->set_integer_divisor(extractor.element<kind::floor_division>().divisor());
            break;
        case kind::floor_fractional:
            out.mutable_floor_fractional()->set_scale(
                static_cast<std::int32_t>(extractor.element<kind::floor_fractional>().scale())
            );
            break;
        case kind::date_truncate:
            out.mutable_date_truncate()->set_unit(from(extractor.element<kind::date_truncate>().unit()));
            break;
        case kind::timestamp_truncate: {
            auto const& e = extractor.element<kind::timestamp_truncate>();
            auto* t = out.mutable_timestamp_truncate();
            t->set_unit(from(e.unit()));
            if(e.unit() == yugawara::storage::partition::timestamp_unit::second) {
                t->set_scale(static_cast<std::int32_t>(e.second_scale()));
            }
            break;
        }
    }
}

static void serialize_partition(
    std::vector<yugawara::storage::partition_key_element> const& elements,
    proto::metadata::storage::PartitionDefinition& out
) {
    auto* columns = out.mutable_partition_key_columns();
    for(auto&& e : elements) {
        auto* pe = columns->Add();
        auto source = e.column().simple_name();
        pe->set_column(std::string{source});
        if(e.column_name() != source) {
            pe->set_name(std::string{e.column_name()});
        }
        serialize_prefix_extractor(e.prefix_extractor(), *pe);
    }
}

static void serialize_index(
    yugawara::storage::index const& idx,
    proto::metadata::storage::IndexDefinition& idef,
    metadata_serializer_option const& option
) {
    if(option.omit_definition_ids_ || ! idx.definition_id()) {
        idef.clear_definition_id_optional();
    } else {
        idef.set_definition_id(*idx.definition_id());
    }
    auto* name = idef.mutable_name();
    name->mutable_element_name()->assign(idx.simple_name());
    idef.mutable_description()->assign(idx.description());
    idef.set_synthesized(option.synthesized_);

    if(option.storage_key_.has_value()) {
        idef.set_storage_key(std::string{*option.storage_key_});
    }

    if(option.delete_reserved_.has_value()) {
        idef.set_delete_reserved(*option.delete_reserved_);
    }

    auto* keys = idef.mutable_keys();
    for(auto&& k : idx.keys()) {
        auto* ic = keys->Add();
        ic->mutable_name()->assign(k.column().simple_name());
        ic->set_direction(from(k.direction()));
    }
    auto* values = idef.mutable_values();
    for(auto&& v : idx.values()) {
        values->Add()->assign(static_cast<yugawara::storage::column const&>(v).simple_name());
    }

    auto* features = idef.mutable_index_features();
    for(auto&& f : idx.features()) {
        if(auto feature = from(f)) {
            features->Add(*feature);
        }
    }

    if(! idx.partition_key_columns().empty()) {
        serialize_partition(idx.partition_key_columns(), *idef.mutable_partition());
    }
}

} // namespace details

void storage_metadata_serializer::serialize(
    yugawara::storage::index const& idx,
    proto::metadata::storage::IndexDefinition& idef,
    metadata_serializer_option const& option
) {
    bool is_primary = idx.table().simple_name() == idx.simple_name();
    if(is_primary) {
        auto* tdef = idef.mutable_table_definition();
        auto& t = idx.table();
        details::serialize_table(t, *tdef, option);
        details::serialize_index(idx, idef, option);
    } else {
        details::serialize_index(idx, idef, option);
        idef.mutable_table_reference()->mutable_name()->mutable_element_name()->assign(idx.table().simple_name());
    }
}

void storage_metadata_serializer::serialize(
    yugawara::storage::index const& idx,
    std::string& out,
    metadata_serializer_option const& option
) {
    proto::metadata::storage::IndexDefinition idef{};
    serialize(idx, idef, option);

    std::stringstream ss{};
    if (! idef.SerializeToOstream(&ss)) {
        throw_exception(storage_metadata_exception{
            status::err_unknown,
            error_code::sql_execution_exception,
            "serialization failed",
        });
    }
    out = ss.str();
}

static std::shared_ptr<takatori::type::data const> type(::jogasaki::proto::metadata::storage::TableColumn const& column) {
    std::shared_ptr<takatori::type::data const> type{};
    switch(column.type().atom_type()) {
        case proto::metadata::common::BOOLEAN: type = std::make_shared<takatori::type::boolean>(); break;
        case proto::metadata::common::INT1: type = std::make_shared<takatori::type::int1>(); break;
        case proto::metadata::common::INT2: type = std::make_shared<takatori::type::int2>(); break;
        case proto::metadata::common::INT4: type = std::make_shared<takatori::type::int4>(); break;
        case proto::metadata::common::INT8: type = std::make_shared<takatori::type::int8>(); break;
        case proto::metadata::common::FLOAT4: type = std::make_shared<takatori::type::float4>(); break;
        case proto::metadata::common::FLOAT8: type = std::make_shared<takatori::type::float8>(); break;
        case proto::metadata::common::DECIMAL: {
            std::optional<std::size_t> precision{};
            std::optional<std::size_t> scale{};
            if(column.type().has_decimal_option()) {
                auto& opt = column.type().decimal_option();
                if(opt.precision_optional_case() != proto::metadata::common::DecimalTypeOption::PRECISION_OPTIONAL_NOT_SET) {
                    precision = opt.precision();
                }
                if(opt.scale_optional_case() != proto::metadata::common::DecimalTypeOption::SCALE_OPTIONAL_NOT_SET) {
                    scale = opt.scale();
                }
            }
            type = std::make_shared<takatori::type::decimal>(precision, scale);
            break;
        }
        case proto::metadata::common::CHARACTER: {
            bool varying = false;
            std::optional<std::size_t> length{};
            if(column.type().has_character_option()) {
                auto& opt = column.type().character_option();
                varying = opt.varying();
                if(opt.length_optional_case() != proto::metadata::common::CharacterTypeOption::LENGTH_OPTIONAL_NOT_SET) {
                    length = opt.length();
                }
            }
            type = std::make_shared<takatori::type::character>(takatori::type::varying_t{varying}, length);
            break;
        }
        case proto::metadata::common::OCTET: {
            bool varying = false;
            std::optional<std::size_t> length{};
            if(column.type().has_octet_option()) {
                auto& opt = column.type().octet_option();
                varying = opt.varying();
                if(opt.length_optional_case() != proto::metadata::common::OctetTypeOption::LENGTH_OPTIONAL_NOT_SET) {
                    length = opt.length();
                }
            }
            type = std::make_shared<takatori::type::octet>(takatori::type::varying_t{varying}, length);
            break;
        }
        case proto::metadata::common::DATE: type = std::make_shared<takatori::type::date>(); break;
        case proto::metadata::common::TIME_OF_DAY: {
            type = std::make_shared<takatori::type::time_of_day>(~takatori::type::with_time_zone);
            break;
        }
        case proto::metadata::common::TIME_POINT: {
            type = std::make_shared<takatori::type::time_point>(~takatori::type::with_time_zone);
            break;
        }
        case proto::metadata::common::TIME_OF_DAY_WITH_TIME_ZONE: {
            type = std::make_shared<takatori::type::time_of_day>(takatori::type::with_time_zone);
            break;
        }
        case proto::metadata::common::TIME_POINT_WITH_TIME_ZONE: {
            type = std::make_shared<takatori::type::time_point>(takatori::type::with_time_zone);
            break;
        }
        case proto::metadata::common::BLOB: type = std::make_shared<takatori::type::blob>(); break;
        case proto::metadata::common::CLOB: type = std::make_shared<takatori::type::clob>(); break;
        case proto::metadata::common::UNKNOWN: type = std::make_shared<takatori::type::unknown>(); break;
        default: break;
    }
    return type;
}

static takatori::decimal::triple to_triple(::jogasaki::proto::metadata::common::Decimal const& arg) {
    std::string_view buf{arg.unscaled_value()};
    auto exp = arg.exponent();
    return utils::read_decimal(buf, -exp);
}

static yugawara::storage::column_value default_value(
    ::jogasaki::proto::metadata::storage::TableColumn const& column,
    yugawara::storage::configurable_provider& provider,
    bool overwrite
) {
    using yugawara::storage::column_value;
    switch(column.default_value_case()) {
        case proto::metadata::storage::TableColumn::kBooleanValue: return column_value{std::make_shared<takatori::value::boolean const>(column.boolean_value())};
        case proto::metadata::storage::TableColumn::kInt4Value: return column_value{std::make_shared<takatori::value::int4 const>(column.int4_value())};
        case proto::metadata::storage::TableColumn::kInt8Value: return column_value{std::make_shared<takatori::value::int8 const>(column.int8_value())};
        case proto::metadata::storage::TableColumn::kFloat4Value: return column_value{std::make_shared<takatori::value::float4 const>(column.float4_value())};
        case proto::metadata::storage::TableColumn::kFloat8Value: return column_value{std::make_shared<takatori::value::float8 const>(column.float8_value())};
        case proto::metadata::storage::TableColumn::kDecimalValue: {
            auto& v = column.decimal_value();
            return column_value{std::make_shared<takatori::value::decimal const>(to_triple(v))};
        }
        case proto::metadata::storage::TableColumn::kCharacterValue: return column_value{std::make_shared<takatori::value::character const>(column.character_value())};
        case proto::metadata::storage::TableColumn::kOctetValue: return column_value{std::make_shared<takatori::value::octet const>(column.octet_value())};
        case proto::metadata::storage::TableColumn::kDateValue: {
            return column_value{std::make_shared<takatori::value::date const>(takatori::datetime::date{column.date_value()})};
        }
        case proto::metadata::storage::TableColumn::kTimeOfDayValue: {
            return column_value{std::make_shared<takatori::value::time_of_day const>(takatori::datetime::time_of_day{std::chrono::duration<std::uint64_t, std::nano>(column.time_of_day_value())})};
        }
        case proto::metadata::storage::TableColumn::kTimePointValue: {
            auto& v = column.time_point_value();
            return column_value{std::make_shared<takatori::value::time_point const>(takatori::datetime::time_point{std::chrono::duration<std::int64_t>{v.offset_seconds()}, std::chrono::nanoseconds{v.nano_adjustment()}})};
        }
        case proto::metadata::storage::TableColumn::kTimeOfDayWithTimeZoneValue: {
            auto& v = column.time_of_day_with_time_zone_value();
            return column_value{std::make_shared<takatori::value::time_of_day const>(takatori::datetime::time_of_day{std::chrono::duration<std::uint64_t, std::nano>(v.offset_nanoseconds())})};
        }
        case proto::metadata::storage::TableColumn::kTimePointWithTimeZoneValue: {
            auto& v = column.time_point_with_time_zone_value();
            return column_value{std::make_shared<takatori::value::time_point const>(takatori::datetime::time_point{std::chrono::duration<std::int64_t>{v.offset_seconds()}, std::chrono::nanoseconds{v.nano_adjustment()}})};
        }
        case proto::metadata::storage::TableColumn::kSequenceNext: return {}; //TODO
        case proto::metadata::storage::TableColumn::kIdentityNext: {
            auto& v = column.identity_next();
            assert_with_exception(v.has_name());
            auto seq = std::make_shared<yugawara::storage::sequence>(
                v.name().element_name(),
                v.initial_value(),
                v.increment_value(),
                v.min_value(),
                v.max_value(),
                v.cycle(),
                v.description()
            );
            if(v.definition_id_optional_case() != proto::metadata::storage::SequenceDefinition::DEFINITION_ID_OPTIONAL_NOT_SET) {
                seq->definition_id(v.definition_id());
            }

            try {
                provider.add_sequence(seq, overwrite);
            } catch (std::invalid_argument& e) {
                VLOG_LP(log_error) << "default_value: sequence already exists";
                return {};
            }
            return column_value{std::move(seq)};
        }
        case proto::metadata::storage::TableColumn::kGenerator: {
            auto& g = column.generator();
            auto id = g.definition_id();
            auto decl = utils::find_function(*global::regular_function_provider(), id);
            if(! decl) {
                VLOG_LP(log_error) << "default_value: function not found for given definition id:" << id;
                return {};
            }
            return column_value{std::move(decl)};
        }
        case proto::metadata::storage::TableColumn::DEFAULT_VALUE_NOT_SET: break;
        default: break;
    }
    return {};
}

static yugawara::storage::column::feature_set_type create_column_feature_set(
    ::jogasaki::proto::metadata::storage::TableColumn const& column
) {
    yugawara::storage::column::feature_set_type ret{};
    for(auto&& f : column.column_features()) {
        switch(f) {
            case ::jogasaki::proto::metadata::storage::TableColumnFeature::SYNTHESIZED:
                ret.insert(yugawara::storage::column_feature::synthesized);
                break;
            case ::jogasaki::proto::metadata::storage::TableColumnFeature::HIDDEN:
                ret.insert(yugawara::storage::column_feature::hidden);
                break;
            case ::jogasaki::proto::metadata::storage::TableColumnFeature::READ_ONLY:
                ret.insert(yugawara::storage::column_feature::read_only);
                break;
            default:
                // no-op
                break;
        }
    }
    return ret;
}

static yugawara::storage::column from(
    ::jogasaki::proto::metadata::storage::TableColumn const& column,
    yugawara::storage::configurable_provider& provider,
    bool overwrite
) {
    yugawara::variable::criteria criteria{yugawara::variable::nullity{column.nullable()}};
    return yugawara::storage::column{
        column.name(),
        type(column),
        std::move(criteria),
        default_value(column, provider, overwrite),
        create_column_feature_set(column),
        column.description()
    };
}

// deserialize table and add its depending definitions (base table, and sequence) to the provider
static void deserialize_table(
    ::jogasaki::proto::metadata::storage::TableDefinition const& tdef,
    std::shared_ptr<yugawara::storage::table>& out,
    yugawara::storage::configurable_provider& provider,
    bool overwrite,
    metadata_deserializer_option const& option
) {
    std::optional<yugawara::storage::table::definition_id_type> definition_id{};
    if(tdef.definition_id_optional_case() != proto::metadata::storage::TableDefinition::DefinitionIdOptionalCase::DEFINITION_ID_OPTIONAL_NOT_SET) {
        definition_id = tdef.definition_id();
    }
    if(option.definition_id_assigner_) {
        definition_id = option.definition_id_assigner_();
        if(! definition_id) {
            throw_exception(storage_metadata_exception{
                status::err_resource_limit_reached,
                error_code::sql_limit_reached_exception,
                "table/index definition ID space is exhausted",
            });
        }
    }
    takatori::util::reference_vector<yugawara::storage::column> columns{};
    for(auto&& c : tdef.columns()) {
        columns.emplace_back(from(c, provider, overwrite));
    }
    if(! tdef.has_name()) {
        throw_exception(storage_metadata_exception{
            status::err_unknown,
            error_code::sql_execution_exception,
            "missing table name in the definition"
        });
    }
    try {
        out = provider.add_table(std::make_shared<yugawara::storage::table>(
            definition_id,
            tdef.name().element_name(),
            std::move(columns),
            tdef.description()
        ), overwrite);
    } catch (std::invalid_argument& e) {
        throw_exception(storage_metadata_exception{
            status::err_already_exists,
            error_code::target_already_exists_exception,
            string_builder{} << "table \"" << tdef.name().element_name()
                             << "\" already exists" << string_builder::to_string
        });
    }
}

static takatori::relation::sort_direction direction(::jogasaki::proto::metadata::storage::Direction dir) {
    switch(dir) {
        case proto::metadata::storage::ASCEND: return takatori::relation::sort_direction::ascendant;
        case proto::metadata::storage::DESCEND: return takatori::relation::sort_direction::descendant;
        default: return takatori::relation::sort_direction::ascendant;
    }
    std::abort();
}

static yugawara::storage::column const* find_column(yugawara::storage::table const& tbl, std::string_view name) {
    for(auto&& c : tbl.columns()) {
        if(c.simple_name() == name) {
            return std::addressof(c);
        }
    }
    return nullptr;
}

static yugawara::storage::index_feature_set features(::jogasaki::proto::metadata::storage::IndexDefinition const& idef) {
    yugawara::storage::index_feature_set ret{};
    for(auto&& f : idef.index_features()) {
        switch(f) {
            case ::jogasaki::proto::metadata::storage::IndexFeature::PRIMARY: ret.insert(yugawara::storage::index_feature::primary); break;
            case ::jogasaki::proto::metadata::storage::IndexFeature::FIND: ret.insert(yugawara::storage::index_feature::find); break;
            case ::jogasaki::proto::metadata::storage::IndexFeature::SCAN: ret.insert(yugawara::storage::index_feature::scan); break;
            case ::jogasaki::proto::metadata::storage::IndexFeature::UNIQUE: ret.insert(yugawara::storage::index_feature::unique); break;
            case ::jogasaki::proto::metadata::storage::IndexFeature::UNIQUE_CONSTRAINT: ret.insert(yugawara::storage::index_feature::unique_constraint); break;
            default: break;
        }
    }
    // the secondary index entry key is the secondary key followed by the primary key (see
    // index::secondary_target::create_secondary_key()), so the entries with the same secondary key are ordered by
    // the primary key (tsurugi-issues#1589). This feature is not persistent, and it is given here because the index
    // is registered via deserialization both on creation (create_table/create_index) and on recovery.
    if (! ret.contains(yugawara::storage::index_feature::primary) &&
        global::config_pool()->enable_ties_ordered_by_primary_key()) {
        ret.insert(yugawara::storage::index_feature::ties_ordered_by_primary_key);
    }
    return ret;
}

[[noreturn]] static void throw_invalid_partition(std::string_view message) {
    throw_exception(storage_metadata_exception{
        status::err_unknown,
        error_code::sql_execution_exception,
        string_builder{} << "invalid partition definition: " << message << string_builder::to_string
    });
}

static yugawara::storage::partition::date_unit date_unit(proto::metadata::storage::TruncateUnit unit) {
    using kind = yugawara::storage::partition::date_unit;
    switch(unit) {
        case proto::metadata::storage::TruncateUnit::YEAR: return kind::year;
        case proto::metadata::storage::TruncateUnit::MONTH: return kind::month;
        case proto::metadata::storage::TruncateUnit::DAY: return kind::day;
        default: break;
    }
    throw_invalid_partition(string_builder{} << "unexpected date truncate unit:" << unit << string_builder::to_string);
}

static yugawara::storage::partition::timestamp_unit timestamp_unit(proto::metadata::storage::TruncateUnit unit) {
    using kind = yugawara::storage::partition::timestamp_unit;
    switch(unit) {
        case proto::metadata::storage::TruncateUnit::YEAR: return kind::year;
        case proto::metadata::storage::TruncateUnit::MONTH: return kind::month;
        case proto::metadata::storage::TruncateUnit::DAY: return kind::day;
        case proto::metadata::storage::TruncateUnit::HOUR: return kind::hour;
        case proto::metadata::storage::TruncateUnit::MINUTE: return kind::minute;
        case proto::metadata::storage::TruncateUnit::SECOND: return kind::second;
        default: break;
    }
    throw_invalid_partition(
        string_builder{} << "unexpected timestamp truncate unit:" << unit << string_builder::to_string
    );
}

static yugawara::storage::partition::prefix_extractor prefix_extractor(
    proto::metadata::storage::PartitionKeyElement const& pe
) {
    namespace partition = yugawara::storage::partition;
    using kind = proto::metadata::storage::PartitionKeyElement::PrefixExtractorCase;
    switch(pe.prefix_extractor_case()) {
        case kind::PREFIX_EXTRACTOR_NOT_SET: return {};
        case kind::kCharacterPrefix:
            if(pe.character_prefix().length() == 0) {
                throw_invalid_partition("zero length of character prefix");
            }
            return partition::character_prefix{pe.character_prefix().length()};
        case kind::kBinaryPrefix:
            if(pe.binary_prefix().length() == 0) {
                throw_invalid_partition("zero length of binary prefix");
            }
            return partition::binary_prefix{pe.binary_prefix().length()};
        case kind::kFloorDivision:
            if(pe.floor_division().integer_divisor() <= 0) {
                throw_invalid_partition("non-positive divisor of floor division");
            }
            return partition::floor_division{pe.floor_division().integer_divisor()};
        case kind::kFloorFractional:
            if(pe.floor_fractional().scale() < 0) {
                throw_invalid_partition("negative scale of floor fractional");
            }
            return partition::floor_fractional{static_cast<std::size_t>(pe.floor_fractional().scale())};
        case kind::kTimestampTruncate: {
            auto const& t = pe.timestamp_truncate();
            if(t.scale_optional_case() != proto::metadata::storage::TimestampTruncate::SCALE_OPTIONAL_NOT_SET &&
                t.unit() != proto::metadata::storage::TruncateUnit::SECOND) {
                throw_invalid_partition("scale of timestamp truncate with the unit other than second");
            }
            if(t.scale() < 0) {
                throw_invalid_partition("negative scale of timestamp truncate");
            }
            return partition::timestamp_truncate{timestamp_unit(t.unit()), static_cast<std::size_t>(t.scale())};
        }
        case kind::kDateTruncate: return partition::date_truncate{date_unit(pe.date_truncate().unit())};
    }
    throw_invalid_partition("unknown prefix extractor");
}

static std::vector<yugawara::storage::partition_key_element> partition_key_columns(
    proto::metadata::storage::PartitionDefinition const& def,
    yugawara::storage::index const& idx
) {
    // validate the conditions described in yugawara::storage::index::partition_key_columns()
    auto&& elements = def.partition_key_columns();
    if(elements.empty()) {
        throw_invalid_partition("no partition key elements");
    }
    auto&& keys = idx.keys();
    if(static_cast<std::size_t>(elements.size()) > keys.size()) {
        throw_invalid_partition("more partition key elements than the index keys");
    }
    std::vector<yugawara::storage::partition_key_element> ret{};
    ret.reserve(elements.size());
    for(std::size_t i = 0, n = elements.size(); i < n; ++i) {
        auto&& pe = elements.Get(static_cast<int>(i));
        auto&& c = keys[i].column();
        if(c.simple_name() != pe.column()) {
            throw_invalid_partition(
                string_builder{} << "partition key column '" << pe.column() << "' is not the index key at position "
                                 << i << string_builder::to_string
            );
        }
        auto extractor = prefix_extractor(pe);
        if(extractor && i != n - 1) {
            throw_invalid_partition(
                string_builder{} << "prefix extractor on the partition key column '" << pe.column()
                                 << "' that is not the last element" << string_builder::to_string
            );
        }
        if(! yugawara::storage::partition::is_applicable(extractor.kind(), c.type())) {
            throw_invalid_partition(
                string_builder{} << "prefix extractor " << extractor.kind()
                                 << " is not applicable to the partition key column '" << pe.column() << "'"
                                 << string_builder::to_string
            );
        }
        auto name = pe.name_optional_case() != proto::metadata::storage::PartitionKeyElement::NAME_OPTIONAL_NOT_SET ?
            pe.name() :
            pe.column();
        ret.emplace_back(c, std::move(name), extractor);
    }
    return ret;
}

static void deserialize_index(
    ::jogasaki::proto::metadata::storage::IndexDefinition const& idef,
    std::shared_ptr<yugawara::storage::table const> tbl,
    std::shared_ptr<yugawara::storage::index>& out,
    metadata_deserializer_option const& option
) {
    std::optional<yugawara::storage::index::definition_id_type> definition_id{};
    if(idef.definition_id_optional_case() != proto::metadata::storage::IndexDefinition::DefinitionIdOptionalCase::DEFINITION_ID_OPTIONAL_NOT_SET) {
        definition_id = idef.definition_id();
    }
    if(option.definition_id_assigner_) {
        definition_id = option.definition_id_assigner_();
        if(! definition_id) {
            throw_exception(storage_metadata_exception{
                status::err_resource_limit_reached,
                error_code::sql_limit_reached_exception,
                "table/index definition ID space is exhausted",
            });
        }
    }

    std::vector<yugawara::storage::index::key> keys{};
    for(auto&& k : idef.keys()) {
        auto* c = find_column(*tbl, k.name());
        if(c == nullptr) {
            throw_exception(storage_metadata_exception{
                status::err_unknown,
                error_code::sql_execution_exception,
                string_builder{} << "key column '" << k.name() << "' not found in the base table" << string_builder::to_string
            });
        }
        keys.emplace_back(*c ,direction(k.direction()));
    }

    std::vector<yugawara::storage::index::column_ref> values{};
    for(auto&& v : idef.values()) {
        auto* c = find_column(*tbl, v);
        if(c == nullptr) {
            throw_exception(storage_metadata_exception{
                status::err_unknown,
                error_code::sql_execution_exception,
                string_builder{} << "value column '" << v << "' not found in the base table" << string_builder::to_string
            });
        }
        values.emplace_back(*c);
    }

    std::string_view simple_name = idef.has_name() ? idef.name().element_name() : std::string_view{};

    out = std::make_shared<yugawara::storage::index>(
        definition_id,
        std::move(tbl),
        std::string{simple_name},
        std::move(keys),
        std::move(values),
        features(idef),
        idef.description()
    );
    if(idef.has_partition()) {
        out->partition_key_columns() = partition_key_columns(idef.partition(), *out);
    }
}

void storage_metadata_serializer::deserialize(
    std::string_view src,
    yugawara::storage::configurable_provider const& in,
    yugawara::storage::configurable_provider& out,
    bool overwrite,
    metadata_deserializer_option const& option
) {
    proto::metadata::storage::IndexDefinition idef{};
    if (! idef.ParseFromArray(src.data(), static_cast<int>(src.size()))) {
        throw_exception(storage_metadata_exception{
            status::err_unknown,
            error_code::sql_execution_exception,
            "storage metadata deserialize: parse error",
        });
    }
    deserialize(idef, in, out, overwrite, option);
}

void storage_metadata_serializer::deserialize(
    proto::metadata::storage::IndexDefinition const& idef,
    yugawara::storage::configurable_provider const& in,
    yugawara::storage::configurable_provider& out,
    bool overwrite,
    metadata_deserializer_option const& option
) {
    if(idef.has_table_definition()) {
        // primary index
        auto& tdef = idef.table_definition();
        std::shared_ptr<yugawara::storage::table> tbl{};
        deserialize_table(tdef, tbl, out, overwrite, option);
        std::shared_ptr<yugawara::storage::index> idx{};
        deserialize_index(idef, tbl, idx, option);
        try {
            out.add_index(idx, overwrite);
        } catch (std::invalid_argument& e) {
            throw_exception(storage_metadata_exception{
                status::err_already_exists,
                error_code::target_already_exists_exception,
                string_builder{} << "index \"" << idx->simple_name() << "\" already exists"
                                 << string_builder::to_string
            });
        }
        return;
    }
    // secondary index
    if(! idef.has_table_reference()) {
        throw_exception(storage_metadata_exception{
            status::err_unknown,
            error_code::sql_execution_exception,
            "metadata error: missing table reference in the index definition",
        });
    }
    auto& tabname = idef.table_reference().name().element_name();
    std::shared_ptr<yugawara::storage::table const> t{};
    if(t = out.find_table(tabname); t == nullptr) {
        if(t = in.find_table(idef.table_reference().name().element_name()); t == nullptr) {
            throw_exception(storage_metadata_exception{
                status::err_unknown,
                error_code::sql_execution_exception,
                "metadata error: missing table",
            });
        }
    }
    std::shared_ptr<yugawara::storage::index> idx{};
    deserialize_index(idef, t, idx, option);
    try {
        out.add_index(idx, overwrite);
    } catch (std::invalid_argument& e) {
        throw_exception(storage_metadata_exception{
            status::err_already_exists,
            error_code::target_already_exists_exception,
            string_builder{} << "index \"" << idx->simple_name() << "\" already exists"
                                << string_builder::to_string
        });
    }
}
}
