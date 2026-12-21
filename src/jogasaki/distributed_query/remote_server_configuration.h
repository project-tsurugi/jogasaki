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

#include <string>
#include <string_view>

namespace jogasaki::distributed_query {

/**
 * @brief the name of the local location (L3-03).
 * @details It is reserved: neither a remote server nor a remote catalog takes it. Phase 1 also uses it as the
 * name of the current catalog.
 */
inline constexpr std::string_view local_location_name{"local"};

enum class root_certificate_source {
    none,
    grpc_default_roots,
    pem,
};

struct remote_server_configuration {
    std::string name{};
    std::string uri{};
    bool secure{};
    root_certificate_source root_certificate{root_certificate_source::none};
    std::string pem_root_certs{};
};

} // namespace jogasaki::distributed_query
