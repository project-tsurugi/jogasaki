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
#include "arrow_writer.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>
#include <arrow/array/builder_base.h>
#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_decimal.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/io/file.h>
#include <arrow/ipc/options.h>
#include <arrow/ipc/type_fwd.h>
#include <arrow/ipc/writer.h>
#include <arrow/memory_pool.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <arrow/type_fwd.h>
#include <arrow/util/basic_decimal.h>
#include <arrow/util/decimal.h>
#include <arrow/util/logging.h>
#include <boost/filesystem.hpp>
#include <boost/filesystem/path.hpp>
#include <glog/logging.h>

#include <takatori/datetime/time_of_day.h>
#include <takatori/datetime/time_point.h>
#include <takatori/util/exception.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/string_builder.h>

#include <jogasaki/accessor/binary.h>
#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/constants.h>
#include <jogasaki/executor/file/time_unit_kind.h>
#include <jogasaki/executor/file/utils.h>
#include <jogasaki/executor/file/writer_column_option.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/meta/character_field_option.h>
#include <jogasaki/meta/decimal_field_option.h>
#include <jogasaki/meta/external_record_meta.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/meta/field_type_traits.h>
#include <jogasaki/meta/octet_field_option.h>
#include <jogasaki/meta/time_of_day_field_option.h>
#include <jogasaki/meta/time_point_field_option.h>

namespace jogasaki::executor::file {

using takatori::util::maybe_shared_ptr;
using takatori::util::string_builder;
using takatori::util::throw_exception;

class arrow_writer::impl {
public:
    impl() = default;

    explicit impl(maybe_shared_ptr<meta::external_record_meta> meta, arrow_writer_option opt) :
        meta_(std::move(meta)),
        option_(std::move(opt))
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
    [[nodiscard]] std::size_t calculated_batch_size() const noexcept {
        return calculated_batch_size_;
    }
    [[nodiscard]] std::size_t row_group_max_records() const noexcept {
        return calculated_batch_size_;
    }

    bool init(std::string_view path);

    [[nodiscard]] std::string_view error_message() const noexcept {
        return error_message_;
    }

private:

    bool write_record(accessor::record_ref ref);
    void fail(std::string message);
    [[nodiscard]] std::string column_label(std::size_t colidx) const;

    std::pair<std::shared_ptr<arrow::Schema>, std::vector<details::writer_column_option>> create_schema();
    bool write_boolean(std::size_t colidx, std::int8_t v);
    bool write_int1(std::size_t colidx, std::int32_t v);
    bool write_int2(std::size_t colidx, std::int32_t v);
    bool write_int4(std::size_t colidx, std::int32_t v);
    bool write_int8(std::size_t colidx, std::int64_t v);
    bool write_float4(std::size_t colidx, float v);
    bool write_float8(std::size_t colidx, double v);
    bool write_character(std::size_t colidx, accessor::text v, details::writer_column_option const& colopt);
    bool write_octet(std::size_t colidx, accessor::binary v, details::writer_column_option const& colopt);
    bool write_decimal(
        std::size_t colidx,
        runtime_t<meta::field_type_kind::decimal> v,
        details::writer_column_option const& colopt = {}
    );
    bool write_date(std::size_t colidx, runtime_t<meta::field_type_kind::date> v);
    bool write_time_of_day(std::size_t colidx, runtime_t<meta::field_type_kind::time_of_day> v);
    bool write_time_point(std::size_t colidx, runtime_t<meta::field_type_kind::time_point> v);
    void finish();

    void calculate_batch_size();
    std::size_t estimate_avg_record_size();

    maybe_shared_ptr<meta::external_record_meta> meta_{};
    arrow_writer_option option_{};
    std::shared_ptr<::arrow::io::FileOutputStream> fs_{};
    std::shared_ptr<arrow::ipc::RecordBatchWriter> record_batch_writer_{};
    std::shared_ptr<arrow::Schema> schema_{};

    std::vector<std::shared_ptr<arrow::ArrayBuilder>> array_builders_{};
    std::vector<std::shared_ptr<arrow::Array>> arrays_{};
    boost::filesystem::path path_{};
    std::size_t write_count_{};
    std::vector<details::writer_column_option> column_options_{};
    std::size_t calculated_batch_size_{};
    std::size_t row_group_write_count_{};
    std::string error_message_{};
    bool failed_{};
};

void arrow_writer::impl::fail(std::string message) {
    VLOG_LP(log_error) << message;
    error_message_ = std::move(message);
}

std::string arrow_writer::impl::column_label(std::size_t colidx) const {
    auto name = meta_->field_name(colidx);
    return string_builder{} << "column=" << colidx << " name=" << (name ? *name : std::string_view{"<anonymous>"})
                            << string_builder::to_string;
}

static std::shared_ptr<arrow::ArrayBuilder> create_array_builder(
    meta::field_type const& type,
    std::shared_ptr<arrow::DataType> const& arrow_type,
    arrow_writer_option const& opts
) {
    using k = meta::field_type_kind;
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    switch(type.kind()) {
        case k::boolean: return std::make_shared<arrow::BooleanBuilder>(pool);
        case k::int1: return std::make_shared<arrow::Int8Builder>(pool);
        case k::int2: return std::make_shared<arrow::Int16Builder>(pool);
        case k::int4: return std::make_shared<arrow::Int32Builder>(pool);
        case k::int8: return std::make_shared<arrow::Int64Builder>(pool);
        case k::float4: return std::make_shared<arrow::FloatBuilder>(pool);
        case k::float8: return std::make_shared<arrow::DoubleBuilder>(pool);
        case k::character: {
            if(type.option_unsafe<k::character>()->varying_ || ! opts.use_fixed_size_binary_for_char()) {
                return std::make_shared<arrow::StringBuilder>(pool);
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(arrow_type, pool);
        }
        case k::octet: {
            if(type.option_unsafe<k::octet>()->varying_) {
                return std::make_shared<arrow::BinaryBuilder>(pool);
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(arrow_type, pool);
        }
        case k::decimal: return std::make_shared<arrow::Decimal128Builder> (arrow_type, pool);
        case k::date: return std::make_shared<arrow::Date32Builder>(pool);
        case k::time_of_day: return std::make_shared<arrow::Time64Builder>(arrow_type, pool);
        case k::time_point: return std::make_shared<arrow::TimestampBuilder>(arrow_type, pool);
        default:
            break;
    }
    std::abort();
}

void arrow_writer::impl::finish() {
    arrays_.clear();
    arrays_.reserve(meta_->field_count());
    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        auto& e = arrays_.emplace_back();
        auto st = array_builders_[i]->Finish(&e);
        if(! st.ok()) {
            throw_exception(std::domain_error{
                string_builder{} << "finishing Arrow file failed with error: " << st << string_builder::to_string
            });
        }
    }
    std::shared_ptr<arrow::Table> table = arrow::Table::Make(schema_, arrays_);
    auto st = record_batch_writer_->WriteTable(*table);
    if(! st.ok()) {
        throw_exception(std::domain_error{
            string_builder{} << "writing Arrow table failed with error: " << st << string_builder::to_string
        });
    }
}

void arrow_writer::impl::new_row_group() {
    if(! array_builders_.empty()) {
        finish();
    }
    array_builders_.clear();
    array_builders_.reserve(meta_->field_count());
    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        array_builders_.emplace_back(
            create_array_builder(meta_->at(i), schema_->field(static_cast<int>(i))->type(), option_)
        );
    }
    row_group_write_count_ = 0;
}

static arrow::ipc::IpcWriteOptions create_options(arrow_writer_option const& in) {
    arrow::ipc::IpcWriteOptions options = arrow::ipc::IpcWriteOptions::Defaults();

    if(in.metadata_version() == "V1") {
        options.metadata_version = arrow::ipc::MetadataVersion::V1;
    } else if(in.metadata_version() == "V2") {
        options.metadata_version = arrow::ipc::MetadataVersion::V2;
    } else if(in.metadata_version() == "V3") {
        options.metadata_version = arrow::ipc::MetadataVersion::V3;
    } else if(in.metadata_version() == "V4") {
        options.metadata_version = arrow::ipc::MetadataVersion::V4;
    } else if(in.metadata_version() == "V5") {
        options.metadata_version = arrow::ipc::MetadataVersion::V5;
    } else {
        throw_exception(std::domain_error {
            string_builder{} << "invalid value '" << in.metadata_version() << "' for option metadata_version"
                             << string_builder::to_string
        });
    }

    options.alignment = in.alignment();
    if(in.min_space_saving() != 0) {
        options.min_space_savings = in.min_space_saving();
    }
    // TODO validate and pass codec
    return options;
}

std::size_t arrow_writer::impl::estimate_avg_record_size() {
    std::size_t sz{};
    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        using k = meta::field_type_kind;
        switch(meta_->at(i).kind()) {
            case k::boolean: sz += 1; break;
            case k::int1: sz += 1; break;
            case k::int2: sz += 2; break;
            case k::int4: sz += 4; break;
            case k::int8: sz += 8; break;
            case k::float4: sz += 4; break;
            case k::float8: sz += 8; break;
            case k::character: [[fallthrough]];
            case k::octet: {
                std::size_t len{100};  // arbitrary assumption on average length for varchar(*)/varbinary(*)
                if(column_options_[i].length_ != details::writer_column_option::undefined) {
                    len = column_options_[i].length_;
                }
                if(column_options_[i].varying_) {
                    // assume half of the length is used on average
                    sz += len / 2;
                } else {
                    sz += len;
                }
                break;
            }
            case k::decimal: sz += 16; break;
            case k::date: sz += 4; break;
            case k::time_of_day: sz += 8; break;
            case k::time_point: sz += 8; break;
            default:
                break;
        }
    }
    return sz;
}

void arrow_writer::impl::calculate_batch_size() {
    constexpr static std::size_t default_batch_in_bytes = 64UL * 1024UL * 1024UL;
    std::size_t avg_record_sz = estimate_avg_record_size();
    std::size_t size_from_bytes = option_.record_batch_in_bytes() / avg_record_sz;
    std::size_t default_size_from_bytes = default_batch_in_bytes / avg_record_sz;
    std::size_t size = option_.record_batch_size();
    if(size_from_bytes == 0 && size == 0) {
        calculated_batch_size_ = default_size_from_bytes;
        return;
    }
    if(size == 0) {
        calculated_batch_size_ = size_from_bytes;
        return;
    }
    if(size_from_bytes == 0) {
        calculated_batch_size_ = size;
        return;
    }
    calculated_batch_size_ = std::min(size_from_bytes, size);
}

bool arrow_writer::impl::init(std::string_view path) {
    try {
        // execute_dump rejects unsupported types before execution, but check again before creating the file,
        // since the schema and the array builders require supported types
        for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
            if(! arrow_dump_supported(meta_->at(i).kind())) {
                throw_exception(std::domain_error{
                    string_builder{} << "unsupported type for Arrow dump: column=" << i
                                     << " type=" << meta_->at(i).kind() << string_builder::to_string
                });
            }
        }
        path_ = std::string{path};
        {
            auto res = ::arrow::io::FileOutputStream::Open(path_.string());
            if(! res.ok()) {
                throw_exception(std::domain_error{res.status().ToString()});
            }
            fs_ = res.ValueUnsafe();
        }
        auto [schema, colopts] = create_schema();
        schema_ = schema;
        column_options_ = std::move(colopts);

        auto options = create_options(option_);

        {
            auto res = ::arrow::ipc::MakeFileWriter(fs_, schema_, options);
            if(! res.ok()) {
                throw_exception(std::domain_error{
                    string_builder{} << "creating Arrow file writer failed with error: " << res.status()
                                     << string_builder::to_string
                });
            }
            record_batch_writer_ = res.ValueUnsafe();
        }

        calculate_batch_size();
        new_row_group();
    } catch (std::exception const& e) {
        // the caller adds the context, so keep the reason only
        VLOG_LP(log_error) << "Arrow writer init error: " << e.what();
        error_message_ = e.what();
        return false;
    }
    return true;
}

bool arrow_writer::impl::write(accessor::record_ref ref) {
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

bool arrow_writer::impl::write_record(accessor::record_ref ref) {
    try {
        using k = meta::field_type_kind;
        if(row_group_write_count_ >= calculated_batch_size_) {
            new_row_group();
        }
        for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
            bool null = ref.is_null(meta_->nullity_offset(i)) && meta_->nullable(i);
            if(null) {
                (void) array_builders_[i]->AppendNull();
                continue;
            }
            bool success{false};
            switch(meta_->at(i).kind()) {
                case k::boolean: success = write_boolean(i, ref.get_value<std::int8_t>(meta_->value_offset(i))); break;
                case k::int1: success = write_int1(i, ref.get_value<std::int32_t>(meta_->value_offset(i))); break;
                case k::int2: success = write_int2(i, ref.get_value<std::int32_t>(meta_->value_offset(i))); break;
                case k::int4: success = write_int4(i, ref.get_value<std::int32_t>(meta_->value_offset(i))); break;
                case k::int8: success = write_int8(i, ref.get_value<std::int64_t>(meta_->value_offset(i))); break;
                case k::float4: success = write_float4(i, ref.get_value<float>(meta_->value_offset(i))); break;
                case k::float8: success = write_float8(i, ref.get_value<double>(meta_->value_offset(i))); break;
                case k::character: success = write_character(i, ref.get_value<accessor::text>(meta_->value_offset(i)), column_options_[i]); break;
                case k::octet: success = write_octet(i, ref.get_value<accessor::binary>(meta_->value_offset(i)), column_options_[i]); break;
                case k::decimal: success = write_decimal(i, ref.get_value<runtime_t<meta::field_type_kind::decimal>>(meta_->value_offset(i)), column_options_[i]); break;
                case k::date: success = write_date(i, ref.get_value<runtime_t<meta::field_type_kind::date>>(meta_->value_offset(i))); break;
                case k::time_of_day: success = write_time_of_day(i, ref.get_value<runtime_t<meta::field_type_kind::time_of_day>>(meta_->value_offset(i))); break;
                case k::time_point: success = write_time_point(i, ref.get_value<runtime_t<meta::field_type_kind::time_point>>(meta_->value_offset(i))); break;
                default:
                    fail(string_builder{} << "unsupported type for Arrow dump (" << column_label(i)
                                          << " type=" << meta_->at(i).kind() << ")" << string_builder::to_string);
                    break;
            }
            if(! success) {
                return false;
            }
        }
    } catch (std::exception const& e) {
        fail(string_builder{} << "Arrow writer write error: " << e.what() << string_builder::to_string);
        return false;
    }
    ++write_count_;
    ++row_group_write_count_;
    return true;
}

bool arrow_writer::impl::write_boolean(std::size_t colidx, std::int8_t v) {
    auto& builder = static_cast<arrow::BooleanBuilder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(v != 0);
    return true;
}

bool arrow_writer::impl::write_int1(std::size_t colidx, int32_t v) {
    auto& builder = static_cast<arrow::Int8Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(static_cast<std::int8_t>(v));
    return true;
}

bool arrow_writer::impl::write_int2(std::size_t colidx, int32_t v) {
    auto& builder = static_cast<arrow::Int16Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(static_cast<std::int16_t>(v));
    return true;
}

bool arrow_writer::impl::write_int4(std::size_t colidx, int32_t v) {
    auto& builder = static_cast<arrow::Int32Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(v);
    return true;
}

bool arrow_writer::impl::write_int8(std::size_t colidx, std::int64_t v) {
    auto& builder = static_cast<arrow::Int64Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(v);
    return true;
}

bool arrow_writer::impl::write_float4(std::size_t colidx, float v) {
    auto& builder = static_cast<arrow::FloatBuilder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(v);
    return true;
}

bool arrow_writer::impl::write_float8(std::size_t colidx, double v) {
    auto& builder = static_cast<arrow::DoubleBuilder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(v);
    return true;
}

bool arrow_writer::impl::write_character(std::size_t colidx, accessor::text v, details::writer_column_option const& colopt) {
    if(colopt.varying_ || ! option_.use_fixed_size_binary_for_char()) {
        auto& builder = static_cast<arrow::StringBuilder&>(*array_builders_[colidx]);  //NOLINT
        auto sv = static_cast<std::string_view>(v);
        (void) builder.Append(sv.data(), static_cast<int>(sv.size()));
        return true;
    }
    auto& builder = static_cast<arrow::FixedSizeBinaryBuilder&>(*array_builders_[colidx]);  //NOLINT
    auto sv = static_cast<std::string_view>(v);
    // arrow assumes the buffer has enough length, so check length first
    if(sv.size() != colopt.length_) {
        throw_exception(std::logic_error{
            string_builder{} << "invalid length(" << sv.size() << ") for character field with length "
                             << colopt.length_ << string_builder::to_string
        });
    }
    (void) builder.Append(sv);
    return true;
}

bool arrow_writer::impl::write_octet(std::size_t colidx, accessor::binary v, details::writer_column_option const& colopt) {
    if(colopt.varying_) {
        auto& builder = static_cast<arrow::BinaryBuilder&>(*array_builders_[colidx]);  //NOLINT
        auto sv = static_cast<std::string_view>(v);
        (void) builder.Append(sv.data(), static_cast<int>(sv.size()));
        return true;
    }
    auto& builder = static_cast<arrow::FixedSizeBinaryBuilder&>(*array_builders_[colidx]);  //NOLINT
    auto sv = static_cast<std::string_view>(v);
    // arrow assumes the buffer has enough length, so check length first
    if(sv.size() != colopt.length_) {
        throw_exception(std::logic_error{
            string_builder{} << "invalid length(" << sv.size() << ") for binary field with length "
                             << colopt.length_ << string_builder::to_string
        });
    }
    (void) builder.Append(sv);
    return true;
}

bool arrow_writer::impl::write_decimal(
    std::size_t colidx,
    runtime_t<meta::field_type_kind::decimal> v,
    details::writer_column_option const& colopt
) {
    auto rescaled = rescale_decimal(v, colopt.precision_, colopt.scale_);
    if(! rescaled) {
        VLOG_LP(log_error) << "value error: decimal value cannot be represented in the dumped type. src=" << v
                           << " precision=" << colopt.precision_ << " scale=" << colopt.scale_;
        error_message_ = string_builder{} << "decimal value cannot be represented in the dumped type ("
                                          << column_label(colidx) << " precision=" << colopt.precision_
                                          << " scale=" << colopt.scale_ << ")" << string_builder::to_string;
        return false;
    }
    auto& builder = static_cast<arrow::Decimal128Builder&>(*array_builders_[colidx]);  //NOLINT
    arrow::BasicDecimal128 d{arrow::Decimal128::WordArray{rescaled->coefficient_low(), rescaled->coefficient_high()}};
    if(rescaled->sign() < 0) {
        d.Negate();
    }
    (void) builder.Append(d);
    return true;
}

bool arrow_writer::impl::write_date(std::size_t colidx, runtime_t<meta::field_type_kind::date> v) {
    auto d = static_cast<std::int32_t>(v.days_since_epoch());
    auto& builder = static_cast<arrow::Date32Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(d);
    return true;
}

bool arrow_writer::impl::write_time_of_day(std::size_t colidx, runtime_t<meta::field_type_kind::time_of_day> v) {
    auto ns = static_cast<std::int64_t>(v.time_since_epoch().count());
    auto& builder = static_cast<arrow::Time64Builder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(ns);
    return true;
}

bool arrow_writer::impl::write_time_point(std::size_t colidx, runtime_t<meta::field_type_kind::time_point> v) {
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
    auto& builder = static_cast<arrow::TimestampBuilder&>(*array_builders_[colidx]);  //NOLINT
    (void) builder.Append(*value);
    return true;
}

bool arrow_writer::impl::close() {
    if(failed_) {
        // the dump has failed, so leave the file unfinished without writing the pending records
        if(! array_builders_.empty()) {
            array_builders_.clear();
            (void) fs_->Close();
        }
        return false;
    }
    if(! array_builders_.empty()) {
        try {
            finish();
            auto res = record_batch_writer_->Close();
            if(! res.ok()) {
                fail(string_builder{} << "Arrow writer close error: " << res << string_builder::to_string);
                return false;
            }
            (void) res;
            // Write the bytes to file
            DCHECK(fs_->Close().ok());
        } catch (std::exception const& e) {
            fail(string_builder{} << "Arrow writer close error: " << e.what() << string_builder::to_string);
            return false;
        }
        array_builders_.clear();
    }
    return true;
}

static arrow::TimeUnit::type arrow_time_unit_from(time_unit_kind kind) {
    using k = time_unit_kind;
    using t = arrow::TimeUnit::type;
    switch(kind) {
        case k::second: return t::SECOND;
        case k::millisecond: return t::MILLI;
        case k::microsecond: return t::MICRO;
        case k::nanosecond: return t::NANO;
        default: return t::NANO;
    }
    std::abort();
}

std::pair<std::shared_ptr<arrow::Schema>, std::vector<details::writer_column_option>> arrow_writer::impl::create_schema() {  //NOLINT(readability-function-cognitive-complexity)
    std::vector<std::shared_ptr<arrow::Field>> fields{};
    fields.reserve(meta_->field_count());
    std::vector<details::writer_column_option> options{};
    options.resize(meta_->field_count());

    for(std::size_t i=0, n=meta_->field_count(); i<n; ++i) {
        std::string name{};
        if(auto o = meta_->field_name(i)) {
            name = o.value();
        }
        std::shared_ptr<arrow::DataType> type{};
        switch(meta_->at(i).kind()) {
            case meta::field_type_kind::boolean: {
                type = arrow::boolean();
                break;
            }
            case meta::field_type_kind::int1: {
                type = arrow::int8();
                break;
            }
            case meta::field_type_kind::int2: {
                type = arrow::int16();
                break;
            }
            case meta::field_type_kind::int4: {
                type = arrow::int32();
                break;
            }
            case meta::field_type_kind::int8: {
                type = arrow::int64();
                break;
            }
            case meta::field_type_kind::float4: {
                type = arrow::float32();
                break;
            }
            case meta::field_type_kind::float8: {
                type = arrow::float64();
                break;
            }
            case meta::field_type_kind::character: {
                auto opt = meta_->at(i).option<meta::field_type_kind::character>();
                options[i].varying_ = opt->varying_;
                options[i].length_ =
                    opt->length_.has_value() ? opt->length_.value() : details::writer_column_option::undefined;
                if(opt->varying_ || ! option_.use_fixed_size_binary_for_char()) {
                    type = arrow::utf8();
                    break;
                }
                if(! opt->length_.has_value()) {
                    throw_exception(std::logic_error{"no length for char field"});
                }
                type = arrow::fixed_size_binary(static_cast<std::int32_t>(*opt->length_));
                break;
            }
            case meta::field_type_kind::octet: {
                auto opt = meta_->at(i).option<meta::field_type_kind::octet>();
                options[i].varying_ = opt->varying_;
                options[i].length_ =
                    opt->length_.has_value() ? opt->length_.value() : details::writer_column_option::undefined;
                if(opt->varying_) {
                    type = arrow::binary();
                    break;
                }
                if(! opt->length_.has_value()) {
                    throw_exception(std::logic_error{"no length for binary field"});
                }
                type = arrow::fixed_size_binary(static_cast<std::int32_t>(*opt->length_));
                break;
            }
            case meta::field_type_kind::decimal: {
                auto opt = meta_->at(i).option<meta::field_type_kind::decimal>();
                std::size_t p = opt->precision_.has_value() ? *opt->precision_ : decimal_default_precision;
                std::size_t s = opt->scale_.has_value() ? *opt->scale_: dumped_decimal_default_scale;
                type = arrow::decimal128(static_cast<std::int32_t>(p), static_cast<std::int32_t>(s));
                options[i].precision_ = p;
                options[i].scale_ = s;
                break;
            }
            case meta::field_type_kind::date: {
                type = arrow::date32();
                break;
            }
            case meta::field_type_kind::time_of_day: {
                auto opt = meta_->at(i).option<meta::field_type_kind::time_of_day>();
                (void) opt->with_offset_;
                // TODO handle offset
                type = arrow::time64(arrow::TimeUnit::type::NANO);
                break;
            }
            case meta::field_type_kind::time_point: {
                auto opt = meta_->at(i).option<meta::field_type_kind::time_point>();
                auto tz = opt->with_offset_ ? "UTC" : "";
                type = arrow::timestamp(arrow_time_unit_from(option_.time_unit()), tz);
                break;
            }
            default:
                break;
        }
        fields.emplace_back(arrow::field(name, type));
    }
    return {
        std::make_shared<arrow::Schema>(std::move(fields)),
        std::move(options)
    };
}

arrow_writer::arrow_writer() :
    impl_(std::make_unique<impl>())
{}

arrow_writer::arrow_writer(maybe_shared_ptr<meta::external_record_meta> meta, arrow_writer_option opt) :
    impl_(std::make_unique<impl>(std::move(meta), std::move(opt)))
{}

arrow_writer::~arrow_writer() noexcept = default;
arrow_writer::arrow_writer(arrow_writer&& other) noexcept = default;
arrow_writer& arrow_writer::operator=(arrow_writer&& other) noexcept = default;

bool arrow_writer::write(accessor::record_ref ref) {
    return impl_->write(ref);
}

bool arrow_writer::close() {
    return impl_->close();
}

std::string arrow_writer::path() const noexcept {
    return impl_->path();
}

std::size_t arrow_writer::write_count() const noexcept {
    return impl_->write_count();
}

void arrow_writer::new_row_group() {
    impl_->new_row_group();
}

std::size_t arrow_writer::calculated_batch_size() const noexcept {
    return impl_->calculated_batch_size();
}

std::size_t arrow_writer::row_group_max_records() const noexcept {
    return impl_->row_group_max_records();
}

std::string_view arrow_writer::error_message() const noexcept {
    return impl_->error_message();
}

std::shared_ptr<arrow_writer> arrow_writer::open(
    maybe_shared_ptr<meta::external_record_meta> meta,
    std::string_view path,
    arrow_writer_option opt,
    std::string* error_message
) {
    auto ret = std::make_shared<arrow_writer>(std::move(meta), std::move(opt));
    if(ret->impl_->init(path)) {
        return ret;
    }
    if(error_message != nullptr) {
        *error_message = ret->impl_->error_message();
    }
    return {};
}

}  // namespace jogasaki::executor::file
