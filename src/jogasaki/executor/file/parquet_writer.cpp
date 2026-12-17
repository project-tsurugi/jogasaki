/*
 * Copyright 2018-2024 Project Tsurugi.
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
#include "parquet_writer.h"

#include <cstdint>
#include <decimal.hh>
#include <exception>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>
#include <arrow/io/file.h>
#include <arrow/result.h>
#include <arrow/util/logging.h>
#include <boost/filesystem.hpp>
#include <boost/filesystem/path.hpp>
#include <glog/logging.h>
#include <parquet/api/reader.h>
#include <parquet/api/writer.h>
#include <parquet/column_writer.h>
#include <parquet/exception.h>
#include <parquet/file_writer.h>
#include <parquet/platform.h>
#include <parquet/properties.h>
#include <parquet/schema.h>
#include <parquet/types.h>

#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/decimal/triple.h>
#include <takatori/util/exception.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/string_builder.h>

#include <jogasaki/accessor/binary.h>
#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/constants.h>
#include <jogasaki/executor/expr/details/decimal_context.h>
#include <jogasaki/executor/file/time_unit_kind.h>
#include <jogasaki/executor/file/utils.h>
#include <jogasaki/executor/file/writer_column_option.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/field_type_traits.h>
#include <jogasaki/meta/octet_field_option.h>
#include <jogasaki/meta/time_of_day_field_option.h>
#include <jogasaki/meta/time_point_field_option.h>
#include <jogasaki/utils/decimal.h>

namespace jogasaki::executor::file {

using takatori::util::maybe_shared_ptr;
using takatori::util::string_builder;
using takatori::util::throw_exception;

using parquet::ConvertedType;
using parquet::LogicalType;
using parquet::Repetition;
using parquet::Type;
using parquet::schema::GroupNode;
using parquet::schema::PrimitiveNode;

class parquet_writer::impl {
public:
    impl() = default;

    explicit impl(maybe_shared_ptr<meta::external_record_meta> meta, parquet_writer_option opt) :
        meta_(std::move(meta)),
        option_(opt)
    {}

    ~impl() noexcept {
        close();
    }

    impl(impl const&) = delete;
    impl& operator=(impl const&) = delete;
    impl(impl&&) noexcept = default;
    impl& operator=(impl&&) noexcept = default;

    bool write(accessor::record_ref ref);
    bool close();
    [[nodiscard]] std::string path() const noexcept {
        return path_.string();
    }
    [[nodiscard]] std::size_t write_count() const noexcept {
        return write_count_;
    }
    void new_row_group();
    [[nodiscard]] std::size_t row_group_max_records() const noexcept {
        //TODO row group size not used yet
        return 0;
    }

    bool init(std::string_view path);

    [[nodiscard]] std::string_view error_message() const noexcept {
        return error_message_;
    }

private:

    bool write_record(accessor::record_ref ref);
    void fail(std::string message);
    [[nodiscard]] std::string column_label(std::size_t colidx) const;

    std::pair<std::shared_ptr<parquet::schema::GroupNode>, std::vector<details::writer_column_option>> create_schema();
    bool write_boolean(std::size_t colidx, std::int8_t v, bool null = false);
    bool write_int4(std::size_t colidx, std::int32_t v, bool null = false);
    bool write_int8(std::size_t colidx, std::int64_t v, bool null = false);
    bool write_float4(std::size_t colidx, float v, bool null = false);
    bool write_float8(std::size_t colidx, double v, bool null = false);
    bool write_character(std::size_t colidx, accessor::text v, bool null = false);
    bool write_octet(std::size_t colidx, accessor::binary v, bool null = false);
    bool write_decimal(
        std::size_t colidx,
        runtime_t<meta::field_type_kind::decimal> v,
        bool null = false,
        details::writer_column_option const& colopt = {}
    );
    bool write_date(std::size_t colidx, runtime_t<meta::field_type_kind::date> v, bool null = false);
    bool write_time_of_day(std::size_t colidx, runtime_t<meta::field_type_kind::time_of_day> v, bool null = false);
    bool write_time_point(std::size_t colidx, runtime_t<meta::field_type_kind::time_point> v, bool null = false);

    template <class T>
    std::enable_if_t<std::is_same_v<T, accessor::text> || std::is_same_v<T, accessor::binary>, bool>
    write_character_or_octet(std::size_t colidx, T v, bool null);

    maybe_shared_ptr<meta::external_record_meta> meta_{};
    parquet_writer_option option_{};
    std::shared_ptr<::arrow::io::FileOutputStream> fs_{};
    std::shared_ptr<parquet::ParquetFileWriter> file_writer_{};
    parquet::RowGroupWriter* row_group_writer_{};
    std::vector<parquet::ColumnWriter*> column_writers_{};
    boost::filesystem::path path_{};
    std::size_t write_count_{};
    std::vector<details::writer_column_option> column_options_{};
    std::string error_message_{};
    bool failed_{};
};

void parquet_writer::impl::fail(std::string message) {
    VLOG_LP(log_error) << message;
    error_message_ = std::move(message);
}

std::string parquet_writer::impl::column_label(std::size_t colidx) const {
    auto name = meta_->field_name(colidx);
    return string_builder{} << "column=" << colidx << " name=" << (name ? *name : std::string_view{"<anonymous>"})
                            << string_builder::to_string;
}

void parquet_writer::impl::new_row_group() {
    if(row_group_writer_) {
        row_group_writer_->Close();
        column_writers_.clear();
    }
    row_group_writer_ = file_writer_->AppendBufferedRowGroup();
    column_writers_.reserve(meta_->field_count());
    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        column_writers_.emplace_back(row_group_writer_->column(static_cast<int>(i)));
    }
}

bool parquet_writer::impl::init(std::string_view path) {
    try {
        // execute_dump rejects unsupported types before execution, but check again before creating the file,
        // since the schema requires supported types
        for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
            if(! parquet_dump_supported(meta_->at(i).kind())) {
                throw_exception(std::domain_error{
                    string_builder{} << "unsupported type for Parquet dump: column=" << i
                                     << " type=" << meta_->at(i).kind() << string_builder::to_string
                });
            }
        }
        path_ = std::string{path};
        PARQUET_ASSIGN_OR_THROW(fs_ , ::arrow::io::FileOutputStream::Open(path_.string()));
        auto [schema, colopts] = create_schema();
        column_options_ = std::move(colopts);
        parquet::WriterProperties::Builder builder;
        builder.compression(parquet::Compression::SNAPPY);
        file_writer_ = parquet::ParquetFileWriter::Open(fs_, schema, builder.build());
        new_row_group();
    } catch (std::exception const& e) {
        // the caller adds the context, so keep the reason only
        VLOG_LP(log_error) << "Parquet writer init error: " << e.what();
        error_message_ = e.what();
        return false;
    }
    return true;
}

bool parquet_writer::impl::write(accessor::record_ref ref) {
    if(failed_) {
        return false;
    }
    if(! write_record(ref)) {
        // the record may be written partially, so the file must not be finished after this
        failed_ = true;
        return false;
    }
    return true;
}

bool parquet_writer::impl::write_record(accessor::record_ref ref) {
    try {
        using k = meta::field_type_kind;
        for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
            bool null = ref.is_null(meta_->nullity_offset(i)) && meta_->nullable(i);
            bool success{false};
            switch(meta_->at(i).kind()) {
                case k::boolean: success = write_boolean(i, ref.get_value<std::int8_t>(meta_->value_offset(i)), null); break;
                case k::int4: success = write_int4(i, ref.get_value<std::int32_t>(meta_->value_offset(i)), null); break;
                case k::int8: success = write_int8(i, ref.get_value<std::int64_t>(meta_->value_offset(i)), null); break;
                case k::float4: success = write_float4(i, ref.get_value<float>(meta_->value_offset(i)), null); break;
                case k::float8: success = write_float8(i, ref.get_value<double>(meta_->value_offset(i)), null); break;
                case k::character: success = write_character(i, ref.get_value<accessor::text>(meta_->value_offset(i)), null); break;
                case k::octet: success = write_octet(i, ref.get_value<accessor::binary>(meta_->value_offset(i)), null); break;
                case k::decimal: success = write_decimal(i, ref.get_value<runtime_t<meta::field_type_kind::decimal>>(meta_->value_offset(i)), null, column_options_[i]); break;
                case k::date: success = write_date(i, ref.get_value<runtime_t<meta::field_type_kind::date>>(meta_->value_offset(i)), null); break;
                case k::time_of_day: success = write_time_of_day(i, ref.get_value<runtime_t<meta::field_type_kind::time_of_day>>(meta_->value_offset(i)), null); break;
                case k::time_point: success = write_time_point(i, ref.get_value<runtime_t<meta::field_type_kind::time_point>>(meta_->value_offset(i)), null); break;
                default:
                    fail(string_builder{} << "unsupported type for Parquet dump (" << column_label(i)
                                          << " type=" << meta_->at(i).kind() << ")" << string_builder::to_string);
                    break;
            }
            if(! success) {
                return false;
            }
        }
    } catch (std::exception const& e) {
        fail(string_builder{} << "Parquet writer write error: " << e.what() << string_builder::to_string);
        return false;
    }
    ++write_count_;
    return true;
}

template <class T>
static bool write_null(T* writer) {
    int16_t definition_level = 0;
    writer->WriteBatch(1, &definition_level, nullptr, nullptr);
    return true;
}

bool parquet_writer::impl::write_boolean(std::size_t colidx, std::int8_t v, bool null) {
    auto* writer = static_cast<parquet::BoolWriter*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    int16_t definition_level = 1;
    bool value = v != 0;
    writer->WriteBatch(1, &definition_level, nullptr, &value);
    return true;
}

bool parquet_writer::impl::write_int4(std::size_t colidx, int32_t v, bool null) {
    auto* writer = static_cast<parquet::Int32Writer*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    int16_t definition_level = 1;
    writer->WriteBatch(1, &definition_level, nullptr, &v);
    return true;
}

bool parquet_writer::impl::write_int8(std::size_t colidx, std::int64_t v, bool null) {
    auto* writer = static_cast<parquet::Int64Writer*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    int16_t definition_level = 1;
    writer->WriteBatch(1, &definition_level, nullptr, &v);
    return true;
}

bool parquet_writer::impl::write_float4(std::size_t colidx, float v, bool null) {
    auto* writer = static_cast<parquet::FloatWriter*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    int16_t definition_level = 1;
    writer->WriteBatch(1, &definition_level, nullptr, &v);
    return true;
}

bool parquet_writer::impl::write_float8(std::size_t colidx, double v, bool null) {
    auto* writer = static_cast<parquet::DoubleWriter*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    int16_t definition_level = 1;
    writer->WriteBatch(1, &definition_level, nullptr, &v);
    return true;
}

template <class T>
std::enable_if_t<std::is_same_v<T, accessor::text> || std::is_same_v<T, accessor::binary>, bool>
parquet_writer::impl::write_character_or_octet(std::size_t colidx, T v, bool null) {
    auto* writer = static_cast<parquet::ByteArrayWriter*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }

    parquet::ByteArray value{};
    auto sv = static_cast<std::string_view>(v);
    int16_t definition_level = 1;
    value.ptr = reinterpret_cast<const uint8_t*>(sv.data());  //NOLINT
    value.len = sv.size();
    writer->WriteBatch(1, &definition_level, nullptr, &value);
    return true;
}

bool parquet_writer::impl::write_character(std::size_t colidx, accessor::text v, bool null) {
    return write_character_or_octet(colidx, v, null);
}

bool parquet_writer::impl::write_octet(std::size_t colidx, accessor::binary v, bool null) {
    return write_character_or_octet(colidx, v, null);
}

bool parquet_writer::impl::write_decimal(
    std::size_t colidx,
    runtime_t<meta::field_type_kind::decimal> v,
    bool null,
    details::writer_column_option const& colopt
) {
    auto* writer = static_cast<parquet::ByteArrayWriter*>(column_writers_[colidx]);  //NOLINT
    if (null) {
        return write_null(writer);
    }
    // this can run on threads that never evaluated expressions, so set up decimal context here
    expr::details::ensure_decimal_context();
    auto sv = static_cast<decimal::Decimal>(v);
    decimal::context.clear_status();
    auto y = sv.rescale(-static_cast<std::int64_t>(colopt.scale_));
    if((decimal::context.status() & MPD_Inexact) != 0) {
        // value error
        VLOG_LP(log_error) << "value error: decimal rescaling failed. src=" << v << " scale=" << colopt.scale_;
        error_message_ = string_builder{} << "decimal value cannot be represented in the dumped type ("
                                          << column_label(colidx) << " scale=" << colopt.scale_ << ")"
                                          << string_builder::to_string;
        return false;
    }
    utils::decimal_buffer out{};
    auto [hi, lo, sz] = utils::make_signed_coefficient_full(takatori::decimal::triple{y});
    utils::create_decimal(v.sign(), lo, hi, sz, out);

    parquet::ByteArray value{};
    int16_t definition_level = 1;
    value.ptr = reinterpret_cast<const uint8_t*>(out.data());  //NOLINT
    value.len = sz;
    writer->WriteBatch(1, &definition_level, nullptr, &value);
    return true;
}

bool parquet_writer::impl::write_date(std::size_t colidx, runtime_t<meta::field_type_kind::date> v, bool null) {
    auto d = static_cast<std::int32_t>(v.days_since_epoch());
    return write_int4(colidx, d, null);
}

bool parquet_writer::impl::write_time_of_day(std::size_t colidx, runtime_t<meta::field_type_kind::time_of_day> v, bool null) {
    auto ns = static_cast<std::int64_t>(v.time_since_epoch().count());
    return write_int8(colidx, ns, null);
}

bool parquet_writer::impl::write_time_point(std::size_t colidx, runtime_t<meta::field_type_kind::time_point> v, bool null) {
    if(null) {
        return write_int8(colidx, 0, null);
    }
    auto value = value_in_time_unit(v, option_.time_unit());
    if(! value) {
        VLOG_LP(log_error) << "value error: timestamp value cannot be represented in the time unit. src=" << v
                           << " time_unit=" << option_.time_unit();
        // unspecified time unit means nanosecond
        auto unit = option_.time_unit();
        if(unit == time_unit_kind::unspecified) {
            unit = time_unit_kind::nanosecond;
        }
        error_message_ = string_builder{} << "timestamp value cannot be represented in the time unit ("
                                          << column_label(colidx) << " time_unit=" << unit << ")"
                                          << string_builder::to_string;
        return false;
    }
    return write_int8(colidx, *value, null);
}

bool parquet_writer::impl::close() {
    if(failed_) {
        // the dump has failed, so leave the file unfinished without writing the pending records.
        // the stream is closed first so that the destructor of ParquetFileWriter cannot finish the file
        // (it ignores the error from closing).
        if(file_writer_) {
            (void) fs_->Close();
            column_writers_.clear();
            row_group_writer_ = nullptr;
            file_writer_.reset();
        }
        return false;
    }
    if(file_writer_) {
        try {
            file_writer_->Close();
            // Write the bytes to file
            DCHECK(fs_->Close().ok());
        } catch (std::exception const& e) {
            fail(string_builder{} << "Parquet writer close error: " << e.what() << string_builder::to_string);
            return false;
        }
        file_writer_.reset();
    }
    return true;
}

static parquet::LogicalType::TimeUnit::unit parquet_time_unit_from(time_unit_kind kind) {
    using k = time_unit_kind;
    using tu = parquet::LogicalType::TimeUnit;
    switch(kind) {
        // no secound supported by parquet
        case k::microsecond: return tu::MICROS;
        case k::millisecond: return tu::MILLIS;
        case k::nanosecond: return tu::NANOS;
        default: return tu::NANOS;
    }
    std::abort();
}

std::pair<std::shared_ptr<parquet::schema::GroupNode>, std::vector<details::writer_column_option>>
parquet_writer::impl::create_schema() {
    parquet::schema::NodeVector fields{};
    fields.reserve(meta_->field_count());
    std::vector<details::writer_column_option> options{};
    options.resize(meta_->field_count());
    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        std::string name{};
        if(auto o = meta_->field_name(i)) {
            name = o.value();
        }
        switch(meta_->at(i).kind()) {
            case meta::field_type_kind::boolean: {
                fields.push_back(PrimitiveNode::Make(name, Repetition::OPTIONAL, Type::BOOLEAN, ConvertedType::NONE));
                break;
            }
            case meta::field_type_kind::int4: {
                fields.push_back(
                    PrimitiveNode::Make(name, Repetition::OPTIONAL, LogicalType::Int(32, true), Type::INT32)
                );
                break;
            }
            case meta::field_type_kind::int8: {
                fields.push_back(
                    PrimitiveNode::Make(name, Repetition::OPTIONAL, LogicalType::Int(64, true), Type::INT64)
                );
                break;
            }
            case meta::field_type_kind::float4: {
                fields.push_back(PrimitiveNode::Make(name, Repetition::OPTIONAL, Type::FLOAT, ConvertedType::NONE));
                break;
            }
            case meta::field_type_kind::float8: {
                fields.push_back(PrimitiveNode::Make(name, Repetition::OPTIONAL, Type::DOUBLE, ConvertedType::NONE));
                break;
            }
            case meta::field_type_kind::character: {
                fields.push_back(
                    PrimitiveNode::Make(name, Repetition::OPTIONAL, LogicalType::String(), Type::BYTE_ARRAY)
                );
                break;
            }
            case meta::field_type_kind::octet: {
                fields.push_back(PrimitiveNode::Make(name, Repetition::OPTIONAL, Type::BYTE_ARRAY, ConvertedType::NONE));
                break;
            }
            case meta::field_type_kind::decimal: {
                auto opt = meta_->at(i).option<meta::field_type_kind::decimal>();
                std::size_t p = opt->precision_.has_value() ? *opt->precision_ : decimal_default_precision;
                std::size_t s = opt->scale_.has_value() ? *opt->scale_: dumped_decimal_default_scale;
                fields.push_back(PrimitiveNode::Make(
                    name,
                    Repetition::OPTIONAL,
                    LogicalType::Decimal(static_cast<std::int32_t>(p), static_cast<std::int32_t>(s)),
                    Type::BYTE_ARRAY)
                );
                options[i].precision_ = p;
                options[i].scale_ = s;
                break;
            }
            case meta::field_type_kind::date: {
                fields.push_back(PrimitiveNode::Make(name, Repetition::OPTIONAL, LogicalType::Date(), Type::INT32));
                break;
            }
            case meta::field_type_kind::time_of_day: {
                auto opt = meta_->at(i).option<meta::field_type_kind::time_of_day>();
                fields.push_back(PrimitiveNode::Make(
                    name,
                    Repetition::OPTIONAL,
                    LogicalType::Time(opt->with_offset_, parquet::LogicalType::TimeUnit::NANOS),
                    Type::INT64
                ));
                break;
            }
            case meta::field_type_kind::time_point: {
                auto opt = meta_->at(i).option<meta::field_type_kind::time_point>();
                fields.push_back(PrimitiveNode::Make(
                    name,
                    Repetition::OPTIONAL,
                    LogicalType::Timestamp(opt->with_offset_, parquet_time_unit_from(option_.time_unit())),
                    Type::INT64
                ));
                break;
            }
            default:
                break;
        }
    }
    return {
        std::static_pointer_cast<GroupNode>(GroupNode::Make("schema", Repetition::REQUIRED, fields)),
        std::move(options)
    };
}

parquet_writer::parquet_writer() :
    impl_(std::make_unique<impl>())
{}

parquet_writer::parquet_writer(maybe_shared_ptr<meta::external_record_meta> meta, parquet_writer_option opt) :
    impl_(std::make_unique<impl>(std::move(meta), opt))
{}

parquet_writer::~parquet_writer() noexcept = default;
parquet_writer::parquet_writer(parquet_writer&& other) noexcept = default;
parquet_writer& parquet_writer::operator=(parquet_writer&& other) noexcept = default;

bool parquet_writer::write(accessor::record_ref ref) {
    return impl_->write(ref);
}

bool parquet_writer::close() {
    return impl_->close();
}

std::string parquet_writer::path() const noexcept {
    return impl_->path();
}

std::size_t parquet_writer::write_count() const noexcept {
    return impl_->write_count();
}

void parquet_writer::new_row_group() {
    impl_->new_row_group();
}

std::size_t parquet_writer::row_group_max_records() const noexcept {
    return impl_->row_group_max_records();
}

std::string_view parquet_writer::error_message() const noexcept {
    return impl_->error_message();
}

std::shared_ptr<parquet_writer> parquet_writer::open(
    maybe_shared_ptr<meta::external_record_meta> meta,
    std::string_view path,
    parquet_writer_option opt,
    std::string* error_message
) {
    auto ret = std::make_shared<parquet_writer>(std::move(meta), opt);
    if(ret->impl_->init(path)) {
        return ret;
    }
    if(error_message != nullptr) {
        *error_message = ret->impl_->error_message();
    }
    return {};
}

}  // namespace jogasaki::executor::file
