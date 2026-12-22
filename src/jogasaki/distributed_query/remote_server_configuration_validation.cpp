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

#include "remote_server_configuration_validation.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <string_view>

#include <arpa/inet.h>

namespace jogasaki::distributed_query {

std::string_view remote_server_uri_scheme(std::string_view uri) noexcept {
    if (uri.substr(0, 4) == "dns:") return "dns";
    if (uri.substr(0, 5) == "unix:") return "unix";
    return "other";
}

bool valid_remote_server_uri(std::string_view uri, bool secure) noexcept {
    if (std::find(uri.begin(), uri.end(), '\0') != uri.end()) {
        return false;
    }
    constexpr std::string_view unix_prefix{"unix://"};
    if (uri.substr(0, unix_prefix.size()) == unix_prefix) {
        auto path = uri.substr(unix_prefix.size());
        return !secure && !path.empty() && path.front() == '/' &&
               path.find_first_of("?#") == std::string_view::npos;
    }
    constexpr std::string_view dns_prefix{"dns:///"};
    if (uri.substr(0, dns_prefix.size()) != dns_prefix) {
        return false;
    }
    auto target = uri.substr(dns_prefix.size());
    if (target.empty() || target.find_first_of("/\\@,;|?#%") != std::string_view::npos) {
        return false;
    }
    for (unsigned char c : target) {
        if (c <= 0x20U || c == 0x7fU) {
            return false;
        }
    }
    std::string_view port{};
    if (target.front() == '[') {
        auto end = target.find(']');
        if (end == std::string_view::npos || end + 1 >= target.size() || target[end + 1] != ':') {
            return false;
        }
        auto host = target.substr(1, end - 1);
        if (host.empty() || host.size() >= INET6_ADDRSTRLEN) {
            return false;
        }
        std::array<char, INET6_ADDRSTRLEN> text{};
        host.copy(text.data(), host.size());
        in6_addr address{};
        if (::inet_pton(AF_INET6, text.data(), &address) != 1) {
            return false;
        }
        port = target.substr(end + 2);
    } else {
        auto colon = target.find(':');
        if (colon == std::string_view::npos || colon == 0 || target.find_first_of("[]") != std::string_view::npos) {
            return false;
        }
        port = target.substr(colon + 1);
    }
    if (port.empty()) {
        return false;
    }
    unsigned int number{};
    auto [end, error] = std::from_chars(port.data(), port.data() + port.size(), number);
    return error == std::errc{} && end == port.data() + port.size() && number >= 1 && number <= 65535;
}

bool valid_remote_server_credentials(remote_server_configuration const& configuration) noexcept {
    if (!configuration.secure) {
        return configuration.root_certificate == root_certificate_source::none &&
               configuration.pem_root_certs.empty();
    }
    switch (configuration.root_certificate) {
        case root_certificate_source::grpc_default_roots:
            return configuration.pem_root_certs.empty();
        case root_certificate_source::pem:
            return !configuration.pem_root_certs.empty();
        case root_certificate_source::none:
            return false;
    }
    return false;
}

} // namespace jogasaki::distributed_query
