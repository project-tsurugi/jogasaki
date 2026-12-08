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
#include <stdexcept>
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

std::shared_ptr<arrow::Schema> create_dds_arrow_schema(api::record_meta const& metadata) {
    std::vector<std::shared_ptr<arrow::Field>> fields{};
    fields.reserve(metadata.field_count());
    for (std::size_t index = 0; index < metadata.field_count(); ++index) {
        std::shared_ptr<arrow::DataType> type{};
        using kind = api::field_type_kind;
        switch (metadata.at(index).kind()) {
            case kind::int4:
                type = arrow::int32();
                break;
            case kind::int8:
                type = arrow::int64();
                break;
            case kind::float4:
                type = arrow::float32();
                break;
            case kind::float8:
                type = arrow::float64();
                break;
            case kind::character:
                type = arrow::utf8();
                break;
            case kind::octet:
                type = arrow::binary();
                break;
            default:
                throw std::invalid_argument("unsupported DDS Arrow column type");
        }
        fields.emplace_back(arrow::field(
            std::string{metadata.field_name(index).value_or("")},
            std::move(type),
            metadata.nullable(index)));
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
        std::shared_ptr<dds_transfer> transfer,
        std::atomic_bool const& cancelled) :
        schema_(std::move(schema)),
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
                auto offset = metadata_->value_offset(index);
                switch (schema_->field(static_cast<int>(index))->type()->id()) {
                    case arrow::Type::INT32:
                        check(dynamic_cast<arrow::Int32Builder&>(builder).Append(
                            record.get_value<std::int32_t>(offset)));
                        bytes_ += sizeof(std::int32_t);
                        break;
                    case arrow::Type::INT64:
                        check(dynamic_cast<arrow::Int64Builder&>(builder).Append(
                            record.get_value<std::int64_t>(offset)));
                        bytes_ += sizeof(std::int64_t);
                        break;
                    case arrow::Type::FLOAT:
                        check(dynamic_cast<arrow::FloatBuilder&>(builder).Append(record.get_value<float>(offset)));
                        bytes_ += sizeof(float);
                        break;
                    case arrow::Type::DOUBLE:
                        check(dynamic_cast<arrow::DoubleBuilder&>(builder).Append(record.get_value<double>(offset)));
                        bytes_ += sizeof(double);
                        break;
                    case arrow::Type::STRING: {
                        auto text = record.get_value<accessor::text>(offset);
                        check(dynamic_cast<arrow::StringBuilder&>(builder).Append(std::string_view{text}));
                        bytes_ += text.size();
                        break;
                    }
                    case arrow::Type::BINARY: {
                        auto binary = record.get_value<accessor::binary>(offset);
                        check(dynamic_cast<arrow::BinaryBuilder&>(builder).Append(std::string_view{binary}));
                        bytes_ += binary.size();
                        break;
                    }
                    default:
                        throw std::runtime_error("unsupported DDS Arrow column type");
                }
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
    std::shared_ptr<dds_transfer> transfer,
    std::atomic_bool const& cancelled) :
    impl_(std::make_shared<impl>(std::move(schema), std::move(transfer), cancelled))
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
        auto actual = create_dds_arrow_schema(api::impl::record_meta{metadata});
        for (int index = 0; index < actual->num_fields(); ++index) {
            if (!actual->field(index)->type()->Equals(impl_->schema_->field(index)->type()) ||
                (actual->field(index)->nullable() && !impl_->schema_->field(index)->nullable())) {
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
