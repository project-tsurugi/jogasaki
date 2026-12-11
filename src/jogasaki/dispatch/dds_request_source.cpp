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
#include "dds_request_source.h"

#include <chrono>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include <unistd.h>

#include <tateyama/api/server/database_info.h>
#include <tateyama/api/server/session_info.h>
#include <tateyama/api/server/session_store.h>
#include <tateyama/framework/component_ids.h>
#include <tateyama/session/variable_set.h>

namespace jogasaki::dispatch {

namespace {

class dds_database_info final : public tateyama::api::server::database_info {
public:
    [[nodiscard]] process_id_type process_id() const noexcept override {
        return ::getpid();
    }
    [[nodiscard]] std::string_view name() const noexcept override {
        return {};
    }
    [[nodiscard]] time_type start_at() const noexcept override {
        return {};
    }
    [[nodiscard]] std::string_view instance_id() const noexcept override {
        return {};
    }
};

class dds_session_info final : public tateyama::api::server::session_info {
public:
    explicit dds_session_info(dds_user const& user) :
        name_(user.name),
        type_(user.type),
        start_at_(std::chrono::system_clock::now()) {
    }
    [[nodiscard]] id_type id() const noexcept override {
        return {};
    }
    [[nodiscard]] std::string_view label() const noexcept override {
        return {};
    }
    [[nodiscard]] std::string_view application_name() const noexcept override {
        return "data dispatch service";
    }
    [[nodiscard]] time_type start_at() const noexcept override {
        return start_at_;
    }
    [[nodiscard]] std::string_view connection_type_name() const noexcept override {
        return "grpc";
    }
    [[nodiscard]] std::string_view connection_information() const noexcept override {
        return {};
    }
    [[nodiscard]] std::optional<std::string_view> username() const noexcept override {
        if (!name_) {
            return std::nullopt;
        }
        return std::string_view{*name_};
    }
    [[nodiscard]] tateyama::api::server::user_type user_type() const noexcept override {
        return type_;
    }

private:
    std::optional<std::string> name_;
    tateyama::api::server::user_type type_;
    time_type start_at_;
};

class dds_request final : public tateyama::api::server::request {
public:
    explicit dds_request(dds_user const& user) : session_info_(user) {}

    [[nodiscard]] std::size_t session_id() const override {
        return 0;
    }
    [[nodiscard]] std::size_t service_id() const override {
        return tateyama::framework::service_id_sql;
    }
    [[nodiscard]] std::size_t local_id() const override {
        return 0;
    }
    [[nodiscard]] std::string_view payload() const override {
        return {};
    }
    [[nodiscard]] tateyama::api::server::database_info const& database_info() const noexcept override {
        return database_info_;
    }
    [[nodiscard]] tateyama::api::server::session_info const& session_info() const noexcept override {
        return session_info_;
    }
    [[nodiscard]] tateyama::api::server::session_store& session_store() noexcept override {
        return session_store_;
    }
    [[nodiscard]] tateyama::session::session_variable_set& session_variable_set() noexcept override {
        return session_variable_set_;
    }
    [[nodiscard]] bool has_blob(std::string_view) const noexcept override {
        return false;
    }
    [[nodiscard]] tateyama::api::server::blob_info const& get_blob(std::string_view) const override {
        throw std::runtime_error("DDS requests have no BLOB");
    }

private:
    dds_database_info database_info_{};
    dds_session_info session_info_;
    tateyama::api::server::session_store session_store_{};
    tateyama::session::session_variable_set session_variable_set_{};
};

}  // namespace

std::shared_ptr<tateyama::api::server::request> create_dds_request_source(dds_user const& user) {
    return std::make_shared<dds_request>(user);
}

}  // namespace jogasaki::dispatch
