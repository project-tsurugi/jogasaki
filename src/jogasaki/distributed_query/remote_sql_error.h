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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <google/protobuf/any.pb.h>
#include <google/protobuf/unknown_field_set.h>
#include <nlohmann/json.hpp>

#include <jogasaki/api/impl/fill_error.h>
#include <jogasaki/api/impl/map_error_code.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/proto/sql/response.pb.h>
#include <jogasaki/utils/sanitize_utf8.h>

namespace jogasaki::distributed_query {
// A gRPC status travels in trailing metadata, which the receiver limits to 8 KiB by default. Beyond that
// the receiver reports RESOURCE_EXHAUSTED and the SQL error is lost. The message is carried three times
// (status message, google.rpc.Status message, SQL error detail) and the details are base64 encoded,
// so keep the texts well below the limit. Internal errors carry a stack trace and exceed it otherwise.
constexpr std::size_t remote_sql_error_message_limit = 768;
constexpr std::size_t remote_sql_error_supplemental_text_limit = 1536;

// Cut at a character boundary so that the result stays valid UTF-8.
inline std::string bounded_remote_sql_error_text(std::string_view text, std::size_t limit) {
    if (text.size() <= limit) {
        return std::string{text};
    }
    auto end = limit;
    while (end > 0 && (static_cast<unsigned char>(text[end]) & 0xC0U) == 0x80U) {
        --end;
    }
    return std::string{text.substr(0, end)};
}

// The status message of a remote SQL error. It is the bounded form of the SQL error detail.
inline std::string remote_sql_error_message(error::error_info const& info) {
    return bounded_remote_sql_error_text(utils::sanitize_utf8(info.message()), remote_sql_error_message_limit);
}

// The supplemental text is a JSON object that may carry the stack trace of this node.
// The trace stays in this node's log; another node only learns where the error was raised.
inline std::string remote_sql_error_supplemental_text(std::string_view text, bool* removed = nullptr) {
    auto parsed = nlohmann::json::parse(text, nullptr, false);
    auto found = parsed.is_object() && parsed.contains("stacktrace");
    if (removed != nullptr) {
        *removed = found;
    }
    if (!found) {
        return std::string{text};
    }
    parsed.erase("stacktrace");
    return parsed.dump();
}

inline std::string serialize_remote_sql_error(error::error_info const& info) {
    proto::sql::response::Error out{};
    api::impl::fill_error(out, &info);
    out.set_supplemental_text(remote_sql_error_supplemental_text(out.supplemental_text()));
    out.set_detail(bounded_remote_sql_error_text(out.detail(), remote_sql_error_message_limit));
    out.set_supplemental_text(
        bounded_remote_sql_error_text(out.supplemental_text(), remote_sql_error_supplemental_text_limit));
    return out.SerializeAsString();
}
// The SQL wire contract carries a public error code, not the worker's internal status.
inline std::shared_ptr<error::error_info> restore_remote_sql_error(proto::sql::response::Error const& remote) {
    auto code = proto::sql::error::Code_IsValid(remote.code())
                    ? api::impl::map_error(remote.code()) : error_code::sql_execution_exception;
    if (code == error_code::none) code = error_code::sql_execution_exception;
    return std::make_shared<error::error_info>(code, remote.detail(), remote.supplemental_text());
}
namespace detail {
// Preserve field occurrences so duplicate envelope fields are not silently merged.
class remote_sql_status_decoder {
public:
    std::optional<proto::sql::response::Error> decode(std::string_view bytes, int outer_code,
                                                      std::string_view outer_message, bool& protocol_error) {
        protocol_error = false;
        if (bytes.empty() || bytes.size() > std::size_t{64} * 1024U * 1024U) return {};
        google::protobuf::UnknownFieldSet envelope{};
        if (!envelope.ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) return {};
        using field = google::protobuf::UnknownField;
        std::optional<int> code{};
        std::optional<std::string> message{};
        std::vector<google::protobuf::Any> details{};
        for (int i = 0; i < envelope.field_count(); ++i) {
            auto const& entry = envelope.field(i);
            switch (entry.number()) {
                case 1:
                    if (code || entry.type() != field::TYPE_VARINT ||
                        entry.varint() > static_cast<std::uint64_t>(std::numeric_limits<int>::max())) return {};
                    code = static_cast<int>(entry.varint());
                    break;
                case 2:
                    if (message || entry.type() != field::TYPE_LENGTH_DELIMITED) return {};
                    message = entry.length_delimited();
                    break;
                case 3:
                    if (entry.type() != field::TYPE_LENGTH_DELIMITED) return {};
                    details.emplace_back();
                    if (!details.back().ParseFromString(entry.length_delimited())) return {};
                    break;
                default:
                    break;
            }
        }
        if (!code) return {};
        // proto3 omits an empty message. Check envelope consistency before SQL detail validity.
        if (*code != outer_code || message.value_or("") != outer_message) {
            protocol_error = true;
            return {};
        }
        constexpr int grpc_status_unknown = 2;
        if (*code != grpc_status_unknown) return {};
        return decode_sql_detail(details);
    }

private:
    static std::optional<proto::sql::response::Error> decode_sql_detail(
        std::vector<google::protobuf::Any> const& details) {
        std::optional<proto::sql::response::Error> result{};
        for (auto const& detail : details) {
            if (detail.type_url() != "type.googleapis.com/jogasaki.proto.sql.response.Error") continue;
            if (result) return {};
            result.emplace();
            if (!result->ParseFromString(detail.value()) ||
                result->code() == proto::sql::error::CODE_UNSPECIFIED) return {};
        }
        return result;
    }
};
} // namespace detail
// Decode google.rpc.Status without coupling the SQL engine to Google RPC generated types.
inline std::optional<proto::sql::response::Error> deserialize_remote_sql_error(std::string_view bytes, int outer_code,
                                                                               std::string_view outer_message,
                                                                               bool& protocol_error) {
    return detail::remote_sql_status_decoder{}.decode(bytes, outer_code, outer_message, protocol_error);
}
} // namespace jogasaki::distributed_query
