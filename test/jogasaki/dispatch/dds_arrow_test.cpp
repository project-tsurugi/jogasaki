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
#include <gtest/gtest.h>
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <jogasaki/dispatch/arrow_channel.h>
#include <jogasaki/api/impl/record_meta.h>
#include <jogasaki/accessor/text.h>
#include <jogasaki/meta/record_meta.h>

namespace jogasaki::dispatch {
namespace {
struct sink final : transfer {
    std::string bytes;
    void write(void const* p,std::size_t n) override { bytes.append(static_cast<char const*>(p),n); }
    void finish() override {}
};
struct layout {
    std::shared_ptr<meta::record_meta> record;
    std::shared_ptr<meta::external_record_meta> external;
    layout() {
        using k=meta::field_type_kind;
        record=std::make_shared<meta::record_meta>(
            meta::record_meta::fields_type{meta::field_type(meta::field_enum_tag<k::int8>),meta::field_type(std::make_shared<meta::character_field_option>())},
            meta::record_meta::nullability_type{2,3});
        external=std::make_shared<meta::external_record_meta>(record,std::vector<std::optional<std::string>>{"id","name"});
    }
    std::shared_ptr<arrow::Schema> schema() { return arrow_schema(api::impl::record_meta(external)); }
};
TEST(dds_arrow_test, converts_real_record_layout_to_ipc_and_preserves_null) {
    layout l; sink out; cancellation c;
    arrow_channel channel(l.schema(),out,c);
    ASSERT_EQ(channel.meta(l.external),status::ok);
    std::shared_ptr<executor::io::record_writer> writer;
    ASSERT_EQ(channel.acquire(writer),status::ok);
    std::vector<std::uint64_t> memory((l.record->record_size()+7)/8);
    accessor::record_ref rec(memory.data(),memory.size()*8);
    rec.set_null(l.record->nullity_offset(0),false);
    rec.set_null(l.record->nullity_offset(1),false);
    rec.set_value<std::int64_t>(l.record->value_offset(0),42);
    rec.set_value<accessor::text>(l.record->value_offset(1),accessor::text("日本語"));
    ASSERT_EQ(writer->write(rec),executor::io::write_result::ok);
    rec.set_null(l.record->nullity_offset(1),true);
    ASSERT_EQ(writer->write(rec),executor::io::write_result::ok);
    writer->release(); channel.finish();
    auto input=std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(out.bytes));
    auto reader=arrow::ipc::RecordBatchStreamReader::Open(input).ValueOrDie();
    auto batch=reader->Next().ValueOrDie();
    ASSERT_EQ(batch->num_rows(),2);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(0))->Value(0),42);
    EXPECT_EQ(std::static_pointer_cast<arrow::StringArray>(batch->column(1))->GetString(0),"日本語");
    EXPECT_TRUE(batch->column(1)->IsNull(1));
    EXPECT_EQ(reader->Next().ValueOrDie(),nullptr);
}
TEST(dds_arrow_test, empty_result_has_schema_and_eos) {
    layout l; sink out; cancellation c;
    arrow_channel channel(l.schema(),out,c);
    channel.finish();
    auto reader=arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(out.bytes))).ValueOrDie();
    EXPECT_TRUE(reader->schema()->Equals(l.schema()));
    EXPECT_EQ(reader->Next().ValueOrDie(),nullptr);
}
TEST(dds_arrow_test, cancelled_output_cannot_be_finished) {
    layout l; sink out; cancellation c;
    arrow_channel channel(l.schema(),out,c);
    c.request();
    EXPECT_THROW(channel.finish(),std::runtime_error);
}
TEST(dds_arrow_test, multiple_batches_preserve_all_rows) {
    layout l; sink out; cancellation c;
    arrow_channel channel(l.schema(),out,c);
    ASSERT_EQ(channel.meta(l.external),status::ok);
    std::shared_ptr<executor::io::record_writer> writer;
    ASSERT_EQ(channel.acquire(writer),status::ok);
    std::vector<std::uint64_t> memory((l.record->record_size()+7)/8);
    accessor::record_ref rec(memory.data(),memory.size()*8);
    rec.set_null(l.record->nullity_offset(0),false);
    rec.set_null(l.record->nullity_offset(1),true);
    for(std::int64_t i=0;i<2050;++i) {
        rec.set_value<std::int64_t>(l.record->value_offset(0),i);
        ASSERT_EQ(writer->write(rec),executor::io::write_result::ok);
    }
    writer->release(); channel.finish();
    auto reader=arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(out.bytes))).ValueOrDie();
    std::int64_t count=0; int batches=0;
    while(auto batch=reader->Next().ValueOrDie()) {
        ++batches;
        auto ids=std::static_pointer_cast<arrow::Int64Array>(batch->column(0));
        for(std::int64_t i=0;i<ids->length();++i) EXPECT_EQ(ids->Value(i),count++);
    }
    EXPECT_EQ(count,2050); EXPECT_EQ(batches,3);
}
TEST(dds_arrow_test, unsupported_type_is_rejected_during_schema_creation) {
    auto record=std::make_shared<meta::record_meta>(
        meta::record_meta::fields_type{meta::field_type(meta::field_enum_tag<meta::field_type_kind::int1>)},
        meta::record_meta::nullability_type{1,0});
    auto external=std::make_shared<meta::external_record_meta>(record,std::vector<std::optional<std::string>>{"x"});
    EXPECT_THROW(arrow_schema(api::impl::record_meta(external)),std::invalid_argument);
}

}
}
