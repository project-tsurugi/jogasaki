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

#include <cstdint>
#include <string>
#include <string_view>

#include <google/protobuf/any.pb.h>

#include <jogasaki/distributed_query/remote_sql_error.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/proto/sql/response.pb.h>

namespace jogasaki::testing {
namespace {

void append_varint(std::string& out, std::uint64_t value) {
    while (value >= 0x80U) {
        out.push_back(static_cast<char>((value & 0x7fU) | 0x80U));
        value >>= 7U;
    }
    out.push_back(static_cast<char>(value));
}

void append_varint_field(std::string& out, std::uint32_t field, std::uint64_t value) {
    append_varint(out, static_cast<std::uint64_t>(field) << 3U);
    append_varint(out, value);
}

void append_bytes_field(std::string& out, std::uint32_t field, std::string_view value) {
    append_varint(out, (static_cast<std::uint64_t>(field) << 3U) | 2U);
    append_varint(out, value.size());
    out.append(value.data(), value.size());
}

std::string status_envelope(int code, std::string_view message, proto::sql::response::Error const* detail = nullptr) {
    std::string out{};
    append_varint_field(out, 1, static_cast<std::uint64_t>(code));
    append_bytes_field(out, 2, message);
    if (detail != nullptr) {
        google::protobuf::Any any{};
        any.set_type_url("type.googleapis.com/jogasaki.proto.sql.response.Error");
        any.set_value(detail->SerializeAsString());
        append_bytes_field(out, 3, any.SerializeAsString());
    }
    return out;
}

void append_sql_detail(std::string& envelope, proto::sql::response::Error const& detail) {
    google::protobuf::Any any{};
    any.set_type_url("type.googleapis.com/jogasaki.proto.sql.response.Error");
    any.set_value(detail.SerializeAsString());
    append_bytes_field(envelope, 3, any.SerializeAsString());
}

void append_any_detail(std::string& envelope, std::string_view type_url, std::string_view value) {
    google::protobuf::Any any{};
    any.set_type_url(std::string{type_url});
    any.set_value(std::string{value});
    append_bytes_field(envelope, 3, any.SerializeAsString());
}

} // namespace

TEST(remote_sql_error_test, preserves_public_sql_error_diagnostics) {
    error::error_info original{
        error_code::value_evaluation_exception,
        "division by zero",
        R"({"position":7})"};

    proto::sql::response::Error wire{};
    ASSERT_TRUE(wire.ParseFromString(distributed_query::serialize_remote_sql_error(original)));
    auto restored = distributed_query::restore_remote_sql_error(wire);

    ASSERT_TRUE(restored);
    EXPECT_EQ(error_code::value_evaluation_exception, restored->code());
    EXPECT_NE(status::ok, restored->status());
    EXPECT_EQ("division by zero", restored->message());
    EXPECT_EQ(R"({"position":7})", restored->supplemental_text());
}

TEST(remote_sql_error_test, sanitizes_diagnostics_before_serialization) {
    error::error_info original{
        error_code::value_evaluation_exception,
        "message\x80\n",
        "supplement\xff\t"};

    proto::sql::response::Error wire{};
    ASSERT_TRUE(wire.ParseFromString(distributed_query::serialize_remote_sql_error(original)));
    auto restored = distributed_query::restore_remote_sql_error(wire);

    ASSERT_TRUE(restored);
    EXPECT_EQ(error_code::value_evaluation_exception, restored->code());
    EXPECT_EQ(R"(message\x{80}\x{0a})", restored->message());
    EXPECT_EQ(R"(supplement\x{ff}\x{09})", restored->supplemental_text());
}

TEST(remote_sql_error_test, maps_unknown_or_unspecified_public_code_to_sql_execution_error) {
    for (auto code : {proto::sql::error::CODE_UNSPECIFIED, static_cast<proto::sql::error::Code>(999999)}) {
        SCOPED_TRACE(static_cast<int>(code));
        proto::sql::response::Error wire{};
        wire.set_code(code);
        wire.set_detail("unknown remote error");
        wire.set_supplemental_text("remote diagnostic");

        auto restored = distributed_query::restore_remote_sql_error(wire);

        ASSERT_TRUE(restored);
        EXPECT_EQ(error_code::sql_execution_exception, restored->code());
        EXPECT_NE(status::ok, restored->status());
        EXPECT_EQ("unknown remote error", restored->message());
        EXPECT_EQ("remote diagnostic", restored->supplemental_text());
    }
}

TEST(remote_sql_error_test, extracts_sql_detail_from_matching_status_envelope) {
    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    detail.set_detail("remote failure");
    auto bytes = status_envelope(2, "worker failed", &detail);
    bool protocol_error{};

    auto decoded = distributed_query::deserialize_remote_sql_error(bytes, 2, "worker failed", protocol_error);

    ASSERT_TRUE(decoded);
    EXPECT_FALSE(protocol_error);
    EXPECT_EQ(detail.code(), decoded->code());
    EXPECT_EQ(detail.detail(), decoded->detail());
}

TEST(remote_sql_error_test, rejects_mismatched_and_duplicate_status_fields) {
    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    auto mismatch = status_envelope(2, "worker failed", &detail);
    bool protocol_error{};
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(mismatch, 2, "different", protocol_error));
    EXPECT_TRUE(protocol_error);

    auto duplicate = status_envelope(2, "worker failed", &detail);
    append_varint_field(duplicate, 1, 2);
    protocol_error = false;
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(duplicate, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);
}

TEST(remote_sql_error_test, falls_back_when_sql_detail_is_missing_invalid_or_duplicated) {
    bool protocol_error{};
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error({}, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(std::string{"\x80", 1}, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);

    auto missing = status_envelope(2, "worker failed");
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(missing, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);

    auto unrelated = missing;
    append_any_detail(unrelated, "type.googleapis.com/example.OtherError", "other");
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(unrelated, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);

    auto unpack_failure = missing;
    append_any_detail(unpack_failure, "type.googleapis.com/jogasaki.proto.sql.response.Error", "not-protobuf");
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(unpack_failure, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);

    proto::sql::response::Error unspecified{};
    auto unspecified_envelope = status_envelope(2, "worker failed", &unspecified);
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(unspecified_envelope, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);

    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    auto duplicated = status_envelope(2, "worker failed", &detail);
    append_sql_detail(duplicated, detail);
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(duplicated, 2, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);
}

TEST(remote_sql_error_test, uses_sql_detail_only_for_matching_unknown_status) {
    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    auto bytes = status_envelope(2, "worker failed", &detail);
    bool protocol_error{};

    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 13, "worker failed", protocol_error));
    EXPECT_TRUE(protocol_error);

    auto no_detail = status_envelope(2, "worker failed");
    protocol_error = false;
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(no_detail, 5, "different", protocol_error));
    EXPECT_TRUE(protocol_error);

    auto internal = status_envelope(13, "worker failed", &detail);
    protocol_error = false;
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(internal, 13, "worker failed", protocol_error));
    EXPECT_FALSE(protocol_error);
}



TEST(remote_sql_error_test, mismatch_takes_precedence_over_invalid_sql_details) {
    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    auto duplicate = status_envelope(2, "inner", &detail);
    append_sql_detail(duplicate, detail);
    auto invalid = status_envelope(2, "inner");
    append_any_detail(invalid, "type.googleapis.com/jogasaki.proto.sql.response.Error", "not-protobuf");
    proto::sql::response::Error unspecified{};
    for (auto const& bytes : {duplicate, invalid, status_envelope(2, "inner", &unspecified)}) {
        bool protocol_error{};
        EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 2, "outer", protocol_error));
        EXPECT_TRUE(protocol_error);
    }
}

TEST(remote_sql_error_test, omitted_message_is_empty_and_duplicate_message_is_rejected) {
    proto::sql::response::Error detail{};
    detail.set_code(proto::sql::error::VALUE_EVALUATION_EXCEPTION);
    std::string bytes{};
    append_varint_field(bytes, 1, 2);
    append_sql_detail(bytes, detail);
    bool protocol_error{};
    EXPECT_TRUE(distributed_query::deserialize_remote_sql_error(bytes, 2, "", protocol_error));
    EXPECT_FALSE(protocol_error);
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 2, "outer", protocol_error));
    EXPECT_TRUE(protocol_error);
    append_bytes_field(bytes, 2, "");
    append_bytes_field(bytes, 2, "");
    EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 2, "", protocol_error));
    EXPECT_FALSE(protocol_error);
}

TEST(remote_sql_error_test, malformed_envelope_does_not_become_protocol_error) {
    std::string wrong_wire{};
    append_bytes_field(wrong_wire, 1, "wrong wire type");
    append_bytes_field(wrong_wire, 2, "inner");
    auto invalid_any = status_envelope(2, "inner");
    append_bytes_field(invalid_any, 3, std::string{"\x80", 1});
    for (auto const& bytes : {wrong_wire, invalid_any}) {
        bool protocol_error{};
        EXPECT_FALSE(distributed_query::deserialize_remote_sql_error(bytes, 2, "outer", protocol_error));
        EXPECT_FALSE(protocol_error);
    }
}

} // namespace jogasaki::testing
