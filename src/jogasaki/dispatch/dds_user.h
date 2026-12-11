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

#include <optional>
#include <string>

#include <tateyama/api/server/session_info.h>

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

}  // namespace jogasaki::dispatch
