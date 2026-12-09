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

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <google/protobuf/any.pb.h>
#include <google/protobuf/unknown_field_set.h>

#include <jogasaki/api/impl/map_error_code.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/proto/sql/response.pb.h>
#include <jogasaki/utils/sanitize_utf8.h>

namespace jogasaki::distributed_query {
inline std::string serialize_remote_sql_error(error::error_info const& info) {
    proto::sql::response::Error out{};
    out.set_code(api::impl::map_error(info.code()));
    out.set_detail(utils::sanitize_utf8(info.message()));
    out.set_supplemental_text(utils::sanitize_utf8(info.supplemental_text()));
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
