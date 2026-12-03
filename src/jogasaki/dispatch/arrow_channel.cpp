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
#include "arrow_channel.h"
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/api/impl/record_meta.h>
#include <jogasaki/accessor/binary.h>
#include <stdexcept>

namespace jogasaki::dispatch {
namespace {
void check(arrow::Status const& s) { if (!s.ok()) throw std::runtime_error(s.ToString()); }
template<class T> T value(arrow::Result<T> r) { check(r.status()); return std::move(r).ValueOrDie(); }
class output final : public arrow::io::OutputStream {
public:
    explicit output(transfer& sink) : sink_(sink) {}
    arrow::Status Close() override { closed_ = true; return arrow::Status::OK(); }
    bool closed() const override { return closed_; }
    arrow::Result<std::int64_t> Tell() const override { return count_; }
    arrow::Status Write(void const* data, std::int64_t size) override {
        if (closed_ || size < 0) return arrow::Status::Invalid("closed/invalid DDS stream");
        try { sink_.write(data, static_cast<std::size_t>(size)); count_ += size; }
        catch (...) { return arrow::Status::IOError("DDS transfer failed"); }
        return arrow::Status::OK();
    }
private:
    transfer& sink_;
    bool closed_{};
    std::int64_t count_{};
};
}
std::shared_ptr<arrow::Schema> arrow_schema(api::record_meta const& meta) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    for (std::size_t i=0; i<meta.field_count(); ++i) {
        std::shared_ptr<arrow::DataType> type;
        using k=api::field_type_kind;
        switch (meta.at(i).kind()) {
            case k::int4: type=arrow::int32(); break;
            case k::int8: type=arrow::int64(); break;
            case k::float4: type=arrow::float32(); break;
            case k::float8: type=arrow::float64(); break;
            case k::character: type=arrow::utf8(); break;
            case k::octet: type=arrow::binary(); break;
            default: throw std::invalid_argument("unsupported DDS Arrow column type");
        }
        fields.emplace_back(arrow::field(std::string(meta.field_name(i).value_or("")), type, meta.nullable(i)));
    }
    return arrow::schema(fields);
}
std::string serialize_schema(arrow::Schema const& schema) {
    auto b=value(arrow::ipc::SerializeSchema(schema));
    return {reinterpret_cast<char const*>(b->data()), static_cast<std::size_t>(b->size())};
}
// Jogasaki writer_pool serializes access with max_writer_count() == 1.
// finish() runs only after the SQL completion callback; no additional mutex is needed.
class arrow_channel::impl {
public:
    std::shared_ptr<arrow::Schema> schema;
    takatori::util::maybe_shared_ptr<jogasaki::meta::external_record_meta> metadata;
    std::shared_ptr<output> stream;
    std::shared_ptr<arrow::ipc::RecordBatchWriter> ipc;
    std::vector<std::unique_ptr<arrow::ArrayBuilder>> builders;
    cancellation const& cancel;
    executor::io::record_channel_stats stats{};
    std::size_t rows{}, bytes{};
    bool failed{}, finished{};
    impl(std::shared_ptr<arrow::Schema> s, transfer& sink, cancellation const& c)
        : schema(std::move(s)), stream(std::make_shared<output>(sink)), cancel(c) {
        ipc=value(arrow::ipc::MakeStreamWriter(stream, schema));
        for (auto const& field : schema->fields()) builders.emplace_back(value(arrow::MakeBuilder(field->type())));
    }
    void flush() {
        if (!rows) return;
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        for (auto& b : builders) arrays.emplace_back(value(b->Finish()));
        auto batch=arrow::RecordBatch::Make(schema, static_cast<std::int64_t>(rows), arrays);
        check(batch->ValidateFull());
        check(ipc->WriteRecordBatch(*batch));
        rows=bytes=0;
    }
    executor::io::write_result append(accessor::record_ref rec) {
        try {
            if (cancel.load() || failed || finished || !metadata) throw std::runtime_error("DDS cancelled/closed");
            for (std::size_t i=0; i<builders.size(); ++i) {
                auto& b=*builders[i];
                if (metadata->nullable(i) && rec.is_null(metadata->nullity_offset(i))) { check(b.AppendNull()); continue; }
                auto offset=metadata->value_offset(i);
                switch(schema->field(static_cast<int>(i))->type()->id()) {
                    case arrow::Type::INT32: check(static_cast<arrow::Int32Builder&>(b).Append(rec.get_value<std::int32_t>(offset))); bytes+=4; break;
                    case arrow::Type::INT64: check(static_cast<arrow::Int64Builder&>(b).Append(rec.get_value<std::int64_t>(offset))); bytes+=8; break;
                    case arrow::Type::FLOAT: check(static_cast<arrow::FloatBuilder&>(b).Append(rec.get_value<float>(offset))); bytes+=4; break;
                    case arrow::Type::DOUBLE: check(static_cast<arrow::DoubleBuilder&>(b).Append(rec.get_value<double>(offset))); bytes+=8; break;
                    case arrow::Type::STRING: {
                        auto text=rec.get_value<accessor::text>(offset);
                        check(static_cast<arrow::StringBuilder&>(b).Append(std::string_view(text)));
                        bytes+=text.size(); break;
                    }
                    case arrow::Type::BINARY: {
                        auto binary=rec.get_value<accessor::binary>(offset);
                        check(static_cast<arrow::BinaryBuilder&>(b).Append(std::string_view(binary)));
                        bytes+=binary.size(); break;
                    }
                    default: throw std::runtime_error("unsupported DDS type");
                }
            }
            ++rows;
            stats.add_total_record(1);
            if(rows>=1024 || bytes>=1024*1024) flush();
            return executor::io::write_result::ok;
        } catch (...) { failed=true; return executor::io::write_result::error; }
    }
    class writer final : public executor::io::record_writer {
    public:
        explicit writer(std::shared_ptr<impl> state) : state_(std::move(state)) {}
        executor::io::write_result write(accessor::record_ref rec) override { return state_->append(rec); }
        void flush() override {
            if (state_->failed || state_->cancel.load()) { state_->failed=true; return; }
            try { state_->flush(); } catch (...) { state_->failed=true; }
        }
        void release() override { flush(); }
    private:
        std::shared_ptr<impl> state_;
    };
};
arrow_channel::arrow_channel(std::shared_ptr<arrow::Schema> schema, transfer& sink, cancellation const& c)
    : impl_(std::make_shared<impl>(std::move(schema),sink,c)) {}
arrow_channel::~arrow_channel() = default;
status arrow_channel::acquire(std::shared_ptr<executor::io::record_writer>& out) {
    out=std::make_shared<impl::writer>(impl_); return status::ok;
}
status arrow_channel::meta(takatori::util::maybe_shared_ptr<jogasaki::meta::external_record_meta> m) {
    if (!m || m->field_count()!=impl_->builders.size()) return status::err_invalid_argument;
    try {
        auto actual=arrow_schema(api::impl::record_meta(m));
        for (int i=0; i<actual->num_fields(); ++i) {
            if (!actual->field(i)->type()->Equals(impl_->schema->field(i)->type()) ||
                (actual->field(i)->nullable() && !impl_->schema->field(i)->nullable()))
                return status::err_invalid_argument;
        }
    } catch (...) { return status::err_invalid_argument; }
    impl_->metadata=std::move(m); return status::ok;
}
executor::io::record_channel_stats& arrow_channel::statistics() { return impl_->stats; }
executor::io::record_channel_kind arrow_channel::kind() const noexcept { return executor::io::record_channel_kind::undefined; }
std::optional<std::size_t> arrow_channel::max_writer_count() { return 1; }
void arrow_channel::finish() {
    if (impl_->failed || impl_->cancel.load() || impl_->finished) throw std::runtime_error("DDS output failed/cancelled/closed");
    impl_->flush(); check(impl_->ipc->Close()); impl_->finished=true;
}
}
