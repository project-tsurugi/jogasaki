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

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <tateyama/grpc/distributed_query/service_adapter.h>

#include <jogasaki/distributed_query/remote_execution_block.h>
#include <jogasaki/distributed_query/remote_execution_block_decoder.h>

namespace jogasaki::test_utils {

// The worker returns complete records through a record sink and nothing else.
// Tests that want one value to inspect collect the records, with the result schema of the block, here.
struct remote_execution_result {
    std::vector<distributed_query::remote_result_column> columns{};
    std::vector<std::string> encoded_rows{};
};

namespace detail {

inline void put_number(std::string& out, std::uint64_t value) {
    std::array<char, sizeof(value)> bytes{};
    std::memcpy(bytes.data(), &value, sizeof(value));
    out.append(bytes.data(), bytes.size());
}

inline void put_text(std::string& out, std::string_view text) {
    put_number(out, text.size());
    out.append(text);
}

inline bool get_number(std::string_view& in, std::uint64_t& value) {
    if (in.size() < sizeof(value)) {
        return false;
    }
    std::memcpy(&value, in.data(), sizeof(value));
    in.remove_prefix(sizeof(value));
    return true;
}

inline bool get_text(std::string_view& in, std::string& text) {
    std::uint64_t size{};
    if (!get_number(in, size) || in.size() < size) {
        return false;
    }
    text.assign(in.substr(0, size));
    in.remove_prefix(size);
    return true;
}

} // namespace detail

// A private form for passing collected records through the string payload that test doubles exchange.
inline std::string serialize_remote_execution_result(remote_execution_result const& result) {
    std::string out{};
    detail::put_number(out, result.columns.size());
    for (auto const& column : result.columns) {
        detail::put_number(out, column.column_id);
        detail::put_text(out, column.type);
        detail::put_number(out, column.nullable ? 1U : 0U);
        detail::put_text(out, column.type_payload);
    }
    detail::put_number(out, result.encoded_rows.size());
    for (auto const& row : result.encoded_rows) {
        detail::put_text(out, row);
    }
    return out;
}

inline std::optional<remote_execution_result> deserialize_remote_execution_result(std::string_view payload,
                                                                                  std::string& error) {
    remote_execution_result result{};
    std::uint64_t count{};
    auto fail = [&]() -> std::optional<remote_execution_result> {
        error = "invalid collected remote result";
        return std::nullopt;
    };
    if (!detail::get_number(payload, count)) {
        return fail();
    }
    for (std::uint64_t i = 0; i < count; ++i) {
        distributed_query::remote_result_column column{};
        std::uint64_t nullable{};
        if (!detail::get_number(payload, column.column_id) || !detail::get_text(payload, column.type) ||
            !detail::get_number(payload, nullable) || !detail::get_text(payload, column.type_payload)) {
            return fail();
        }
        column.nullable = nullable != 0;
        result.columns.emplace_back(std::move(column));
    }
    if (!detail::get_number(payload, count)) {
        return fail();
    }
    for (std::uint64_t i = 0; i < count; ++i) {
        std::string row{};
        if (!detail::get_text(payload, row)) {
            return fail();
        }
        result.encoded_rows.emplace_back(std::move(row));
    }
    if (!payload.empty()) {
        return fail();
    }
    return result;
}

inline std::vector<distributed_query::remote_result_column> remote_result_columns(std::string_view block_payload) {
    auto decoded = distributed_query::decode_remote_execution_block(block_payload);
    if (!decoded.block) {
        return {};
    }
    return decoded.block->result_schema;
}

/**
 * @brief run a remote process and collect every record.
 * @return the handler's result; on success its payload holds the collected records in serialized form
 */
template <class Handler>
tateyama::grpc::distributed_query::remote_process_result run_remote_process(
    Handler&& handler, std::string_view payload,
    tateyama::grpc::distributed_query::remote_process_handler::cancellation_check const& is_cancelled = {}) {
    remote_execution_result collected{};
    collected.columns = remote_result_columns(payload);
    auto result = handler.execute_records(payload, is_cancelled, [&](std::vector<std::string> const& rows) {
        collected.encoded_rows.insert(collected.encoded_rows.end(), rows.begin(), rows.end());
        return true;
    });
    if (result.success) {
        result.payload = serialize_remote_execution_result(collected);
    }
    return result;
}

/**
 * @brief run a remote process and pass each record batch to the sink in serialized form.
 */
template <class Handler>
tateyama::grpc::distributed_query::remote_process_result stream_remote_process(
    Handler&& handler, std::string_view payload,
    tateyama::grpc::distributed_query::remote_process_handler::cancellation_check const& is_cancelled,
    std::function<bool(std::string_view)> const& sink) {
    auto columns = remote_result_columns(payload);
    return handler.execute_records(payload, is_cancelled, [&](std::vector<std::string> const& rows) {
        return sink(serialize_remote_execution_result(remote_execution_result{columns, rows}));
    });
}

} // namespace jogasaki::test_utils
