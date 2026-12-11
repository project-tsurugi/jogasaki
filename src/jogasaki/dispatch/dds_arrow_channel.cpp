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
#include "dds_arrow_channel.h"

#include <atomic>
#include <cmath>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>

#include <jogasaki/accessor/binary.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/api/impl/record_meta.h>

namespace jogasaki::dispatch {
namespace {

void check(arrow::Status const& status) {
    if (!status.ok()) {
        throw std::runtime_error(status.ToString());
    }
}

template<class T>
T value(arrow::Result<T> result) {
    check(result.status());
    return std::move(result).ValueOrDie();
}

// Arrow's OutputStream hierarchy itself uses multiple inheritance; the adapter must implement that public API.
// NOLINTNEXTLINE(fuchsia-multiple-inheritance)
class transfer_output_stream final : public arrow::io::OutputStream {
public:
    explicit transfer_output_stream(std::shared_ptr<dds_transfer> transfer) : transfer_(std::move(transfer)) {}

    arrow::Status Close() override {
        closed_ = true;
        return arrow::Status::OK();
    }

    [[nodiscard]] bool closed() const override {
        return closed_;
    }

    [[nodiscard]] arrow::Result<std::int64_t> Tell() const override {
        return count_;
    }

    arrow::Status Write(void const* data, std::int64_t size) override {
        if (closed_ || size < 0) {
            return arrow::Status::Invalid("closed or invalid DDS stream");
        }
        try {
            transfer_->write(data, static_cast<std::size_t>(size));
            count_ += size;
        } catch (...) {
            return arrow::Status::IOError("DDS transfer failed");
        }
        return arrow::Status::OK();
    }

private:
    std::shared_ptr<dds_transfer> transfer_{};
    bool closed_{};
    std::int64_t count_{};
};

}  // namespace

namespace {

dds_arrow_type default_arrow_type(api::field_type_kind kind) {
    using kind_type = api::field_type_kind;
    switch (kind) {
        case kind_type::int4: return dds_arrow_type::int32;
        case kind_type::int8: return dds_arrow_type::int64;
        case kind_type::float4: return dds_arrow_type::float32;
        case kind_type::float8: return dds_arrow_type::float64;
        case kind_type::character: return dds_arrow_type::utf8;
        case kind_type::octet: return dds_arrow_type::binary;
        default: throw std::invalid_argument("unsupported DDS Arrow column type");
    }
}

bool convertible(api::field_type_kind kind, dds_arrow_type type) {
    using kind_type = api::field_type_kind;
    switch (kind) {
        case kind_type::int4:
        case kind_type::int8:
            return type == dds_arrow_type::int32 || type == dds_arrow_type::int64;
        case kind_type::float4:
        case kind_type::float8:
            return type == dds_arrow_type::float32 || type == dds_arrow_type::float64;
        case kind_type::character:
            return type == dds_arrow_type::utf8 || type == dds_arrow_type::large_utf8;
        case kind_type::octet:
            return type == dds_arrow_type::binary || type == dds_arrow_type::large_binary;
        default:
            return false;
    }
}

// whether some values of the kind are not representable in the type
bool narrowing(api::field_type_kind kind, dds_arrow_type type) {
    return (kind == api::field_type_kind::int8 && type == dds_arrow_type::int32)
        || (kind == api::field_type_kind::float8 && type == dds_arrow_type::float32);
}

std::shared_ptr<arrow::DataType> to_arrow(dds_arrow_type type) {
    switch (type) {
        case dds_arrow_type::int32: return arrow::int32();
        case dds_arrow_type::int64: return arrow::int64();
        case dds_arrow_type::float32: return arrow::float32();
        case dds_arrow_type::float64: return arrow::float64();
        case dds_arrow_type::utf8: return arrow::utf8();
        case dds_arrow_type::large_utf8: return arrow::large_utf8();
        case dds_arrow_type::binary: return arrow::binary();
        case dds_arrow_type::large_binary: return arrow::large_binary();
        case dds_arrow_type::unspecified: break;
    }
    throw std::invalid_argument("unsupported DDS Arrow type");
}

dds_arrow_type select_arrow_type(
    api::field_type_kind kind,
    std::string_view name,
    dds_type_conversion const& conversion,
    std::vector<bool>& used_columns) {
    auto result = default_arrow_type(kind);
    for (auto const& [sql_type, arrow_type] : conversion.type_mappings) {
        if (sql_type == kind && arrow_type != dds_arrow_type::unspecified) {
            result = arrow_type;
        }
    }
    for (std::size_t index = 0; index < conversion.column_mappings.size(); ++index) {
        auto const& [column, arrow_type] = conversion.column_mappings[index];
        if (column == name) {
            used_columns[index] = true;
            if (arrow_type != dds_arrow_type::unspecified) {
                result = arrow_type;
            }
        }
    }
    if (!convertible(kind, result)) {
        throw std::invalid_argument("unsupported DDS type conversion for column " + std::string{name});
    }
    return result;
}

dds_arrow_type from_arrow(arrow::DataType const& type) {
    switch (type.id()) {
        case arrow::Type::INT32: return dds_arrow_type::int32;
        case arrow::Type::INT64: return dds_arrow_type::int64;
        case arrow::Type::FLOAT: return dds_arrow_type::float32;
        case arrow::Type::DOUBLE: return dds_arrow_type::float64;
        case arrow::Type::STRING: return dds_arrow_type::utf8;
        case arrow::Type::LARGE_STRING: return dds_arrow_type::large_utf8;
        case arrow::Type::BINARY: return dds_arrow_type::binary;
        case arrow::Type::LARGE_BINARY: return dds_arrow_type::large_binary;
        default: return dds_arrow_type::unspecified;
    }
}

}  // namespace

std::shared_ptr<arrow::Schema> create_dds_arrow_schema(
    api::record_meta const& metadata,
    dds_type_conversion const& conversion) {
    std::vector<std::shared_ptr<arrow::Field>> fields{};
    fields.reserve(metadata.field_count());
    std::vector<bool> used_columns(conversion.column_mappings.size());
    for (std::size_t index = 0; index < metadata.field_count(); ++index) {
        auto kind = metadata.at(index).kind();
        auto name = std::string{metadata.field_name(index).value_or("")};
        auto type = select_arrow_type(kind, name, conversion, used_columns);
        bool nullable = metadata.nullable(index)
            || (narrowing(kind, type) && conversion.unrepresentable == dds_unrepresentable::null);
        fields.emplace_back(arrow::field(name, to_arrow(type), nullable));
    }
    for (std::size_t index = 0; index < used_columns.size(); ++index) {
        if (!used_columns[index]) {
            throw std::invalid_argument(
                "DDS type conversion refers to an unknown column " + conversion.column_mappings[index].first);
        }
    }
    return arrow::schema(std::move(fields));
}

std::string serialize_dds_arrow_schema(arrow::Schema const& schema) {
    auto buffer = value(arrow::ipc::SerializeSchema(schema));
    return buffer->ToString();
}

// writer_pool serializes access because max_writer_count() returns one. finish() runs only after the SQL completion
// callback, so this object does not add another lock.
class dds_arrow_channel::impl {
public:
    impl(
        std::shared_ptr<arrow::Schema> schema,
        dds_unrepresentable unrepresentable,
        std::shared_ptr<dds_transfer> transfer,
        std::atomic_bool const& cancelled) :
        schema_(std::move(schema)),
        unrepresentable_(unrepresentable),
        stream_(std::make_shared<transfer_output_stream>(std::move(transfer))),
        cancelled_(cancelled)
    {
        ipc_ = value(arrow::ipc::MakeStreamWriter(stream_, schema_));
        builders_.reserve(static_cast<std::size_t>(schema_->num_fields()));
        for (auto const& field : schema_->fields()) {
            builders_.emplace_back(value(arrow::MakeBuilder(field->type())));
        }
    }

private:
    friend class dds_arrow_channel;

    static constexpr std::size_t max_batch_rows = 1024;
    static constexpr std::size_t max_batch_bytes = std::size_t{1024} * 1024;

    void flush() {
        if (rows_ == 0) {
            return;
        }
        std::vector<std::shared_ptr<arrow::Array>> arrays{};
        arrays.reserve(builders_.size());
        for (auto& builder : builders_) {
            arrays.emplace_back(value(builder->Finish()));
        }
        auto batch = arrow::RecordBatch::Make(schema_, static_cast<std::int64_t>(rows_), std::move(arrays));
        check(batch->ValidateFull());
        check(ipc_->WriteRecordBatch(*batch));
        rows_ = 0;
        bytes_ = 0;
    }

    void unrepresentable(arrow::ArrayBuilder& builder) {
        if (unrepresentable_ == dds_unrepresentable::error) {
            throw std::runtime_error("DDS value is not representable in the Arrow type");
        }
        check(builder.AppendNull());
    }

    template <class Builder, class T>
    void append_as(arrow::ArrayBuilder& builder, T value) {
        check(dynamic_cast<Builder&>(builder).Append(value));
        bytes_ += sizeof(T);
    }

    template <class T>
    void append_number(arrow::ArrayBuilder& builder, T value) {
        switch (builder.type()->id()) {
            case arrow::Type::INT32:
                if constexpr (std::is_integral_v<T>) {
                    if (value < std::numeric_limits<std::int32_t>::min()
                        || value > std::numeric_limits<std::int32_t>::max()) {
                        unrepresentable(builder);
                        return;
                    }
                }
                append_as<arrow::Int32Builder>(builder, static_cast<std::int32_t>(value));
                return;
            case arrow::Type::INT64:
                append_as<arrow::Int64Builder>(builder, static_cast<std::int64_t>(value));
                return;
            case arrow::Type::FLOAT:
                if constexpr (std::is_floating_point_v<T>) {
                    if (std::isfinite(value) && std::fabs(value) > std::numeric_limits<float>::max()) {
                        unrepresentable(builder);
                        return;
                    }
                }
                append_as<arrow::FloatBuilder>(builder, static_cast<float>(value));
                return;
            case arrow::Type::DOUBLE:
                append_as<arrow::DoubleBuilder>(builder, static_cast<double>(value));
                return;
            default:
                throw std::runtime_error("unsupported DDS Arrow column type");
        }
    }

    void append_bytes(arrow::ArrayBuilder& builder, std::string_view value) {
        switch (builder.type()->id()) {
            case arrow::Type::STRING:
                check(dynamic_cast<arrow::StringBuilder&>(builder).Append(value));
                break;
            case arrow::Type::LARGE_STRING:
                check(dynamic_cast<arrow::LargeStringBuilder&>(builder).Append(value));
                break;
            case arrow::Type::BINARY:
                check(dynamic_cast<arrow::BinaryBuilder&>(builder).Append(value));
                break;
            case arrow::Type::LARGE_BINARY:
                check(dynamic_cast<arrow::LargeBinaryBuilder&>(builder).Append(value));
                break;
            default:
                throw std::runtime_error("unsupported DDS Arrow column type");
        }
        bytes_ += value.size();
    }

    void append_value(arrow::ArrayBuilder& builder, std::size_t index, accessor::record_ref record, std::size_t offset) {
        using kind = meta::field_type_kind;
        switch (metadata_->at(index).kind()) {
            case kind::int4: append_number(builder, record.get_value<std::int32_t>(offset)); break;
            case kind::int8: append_number(builder, record.get_value<std::int64_t>(offset)); break;
            case kind::float4: append_number(builder, record.get_value<float>(offset)); break;
            case kind::float8: append_number(builder, record.get_value<double>(offset)); break;
            case kind::character: {
                auto text = record.get_value<accessor::text>(offset);
                append_bytes(builder, std::string_view{text});
                break;
            }
            case kind::octet: {
                auto binary = record.get_value<accessor::binary>(offset);
                append_bytes(builder, std::string_view{binary});
                break;
            }
            default: throw std::runtime_error("unsupported DDS Arrow column type");
        }
    }

    executor::io::write_result append(accessor::record_ref record) {
        try {
            if (cancelled_.load() || failed_ || finished_ || !metadata_) {
                throw std::runtime_error("DDS output is cancelled or closed");
            }
            for (std::size_t index = 0; index < builders_.size(); ++index) {
                auto& builder = *builders_[index];
                if (metadata_->nullable(index) && record.is_null(metadata_->nullity_offset(index))) {
                    check(builder.AppendNull());
                    continue;
                }
                append_value(builder, index, record, metadata_->value_offset(index));
            }
            ++rows_;
            statistics_.add_total_record(1);
            if (rows_ >= max_batch_rows || bytes_ >= max_batch_bytes) {
                flush();
            }
            return executor::io::write_result::ok;
        } catch (...) {
            failed_ = true;
            return executor::io::write_result::error;
        }
    }

    class writer final : public executor::io::record_writer {
    public:
        explicit writer(std::shared_ptr<impl> state) : state_(std::move(state)) {}

        executor::io::write_result write(accessor::record_ref record) override {
            return state_->append(record);
        }

        void flush() override {
            if (state_->failed_ || state_->cancelled_.load()) {
                state_->failed_ = true;
                return;
            }
            try {
                state_->flush();
            } catch (...) {
                state_->failed_ = true;
            }
        }

        void release() override {
            flush();
        }

    private:
        std::shared_ptr<impl> state_{};
    };

    std::shared_ptr<arrow::Schema> schema_{};
    dds_unrepresentable unrepresentable_{};
    takatori::util::maybe_shared_ptr<meta::external_record_meta> metadata_{};
    std::shared_ptr<transfer_output_stream> stream_{};
    std::shared_ptr<arrow::ipc::RecordBatchWriter> ipc_{};
    std::vector<std::unique_ptr<arrow::ArrayBuilder>> builders_{};
    std::atomic_bool const& cancelled_;
    executor::io::record_channel_stats statistics_{};
    std::size_t rows_{};
    std::size_t bytes_{};
    bool failed_{};
    bool finished_{};
};

dds_arrow_channel::dds_arrow_channel(
    std::shared_ptr<arrow::Schema> schema,
    dds_unrepresentable unrepresentable,
    std::shared_ptr<dds_transfer> transfer,
    std::atomic_bool const& cancelled) :
    impl_(std::make_shared<impl>(std::move(schema), unrepresentable, std::move(transfer), cancelled))
{}

dds_arrow_channel::~dds_arrow_channel() = default;

status dds_arrow_channel::acquire(std::shared_ptr<executor::io::record_writer>& writer) {
    writer = std::make_shared<impl::writer>(impl_);
    return status::ok;
}

status dds_arrow_channel::meta(takatori::util::maybe_shared_ptr<meta::external_record_meta> metadata) {
    if (!metadata || metadata->field_count() != impl_->builders_.size()) {
        return status::err_invalid_argument;
    }
    try {
        api::impl::record_meta actual{metadata};
        for (std::size_t index = 0; index < actual.field_count(); ++index) {
            auto const& expected = *impl_->schema_->field(static_cast<int>(index));
            if (!convertible(actual.at(index).kind(), from_arrow(*expected.type()))
                || (actual.nullable(index) && !expected.nullable())) {
                return status::err_invalid_argument;
            }
        }
    } catch (...) {
        return status::err_invalid_argument;
    }
    impl_->metadata_ = std::move(metadata);
    return status::ok;
}

executor::io::record_channel_stats& dds_arrow_channel::statistics() {
    return impl_->statistics_;
}

executor::io::record_channel_kind dds_arrow_channel::kind() const noexcept {
    return executor::io::record_channel_kind::undefined;
}

std::optional<std::size_t> dds_arrow_channel::max_writer_count() {
    return 1;
}

void dds_arrow_channel::finish() {
    if (impl_->failed_ || impl_->cancelled_.load() || impl_->finished_) {
        throw std::runtime_error("DDS output is failed, cancelled, or closed");
    }
    impl_->flush();
    check(impl_->ipc_->Close());
    impl_->finished_ = true;
}

}  // namespace jogasaki::dispatch
