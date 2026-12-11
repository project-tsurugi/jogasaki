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
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <tateyama/api/server/session_info.h>

#include <jogasaki/api/field_type_kind.h>
#include <jogasaki/transaction_type_kind.h>

namespace jogasaki::dispatch {

/**
 * @brief the kind of the credential in the connection options
 * @details the same as the credential in the Tateyama endpoint handshake
 */
enum class dds_credential_kind {
    /// @brief no credential
    none,
    /// @brief the encrypted and base64 encoded user name and password
    encrypted,
    /// @brief the token issued by the authentication manager
    remember_me,
};

/**
 * @brief the authenticated user of a DDS job (L2: Tsurugi connection option)
 */
struct dds_user {
    /// @brief the user name, or empty if authentication is disabled
    std::optional<std::string> name{};

    /// @brief the user type; table access is authorized only for standard users
    tateyama::api::server::user_type type{tateyama::api::server::user_type::administrator};
};

/**
 * @brief transaction options of the dispatched query (EXPERIMENTAL)
 */
struct dds_transaction_options {
    transaction_type_kind type{transaction_type_kind::rtx};
    std::string label{};
    std::vector<std::string> read_areas_inclusive{};
    std::vector<std::string> read_areas_exclusive{};
    std::optional<std::uint32_t> scan_parallel{};
};

/**
 * @brief Arrow type of a dispatched column
 */
enum class dds_arrow_type {
    unspecified,
    int32,
    int64,
    float32,
    float64,
    utf8,
    large_utf8,
    binary,
    large_binary,
};

/**
 * @brief how to handle a value that the Arrow type cannot represent
 */
enum class dds_unrepresentable {
    error,
    null,
};

/**
 * @brief type conversion options of the dispatched query (EXPERIMENTAL, DUMMY)
 * @details The details belong to the Arrow IPC data format L3. A column mapping takes precedence over a type mapping.
 */
struct dds_type_conversion {
    std::vector<std::pair<api::field_type_kind, dds_arrow_type>> type_mappings{};
    std::vector<std::pair<std::string, dds_arrow_type>> column_mappings{};
    dds_unrepresentable unrepresentable{dds_unrepresentable::error};
};

}  // namespace jogasaki::dispatch
