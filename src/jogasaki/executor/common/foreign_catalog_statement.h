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

#include <jogasaki/model/statement.h>
#include <jogasaki/model/statement_kind.h>

namespace jogasaki {
class request_context;
}

namespace jogasaki::executor::common {

struct create_foreign_catalog_parameters {
    struct reference_type {
        std::string catalog_name{};
        std::string remote_server_name{};
    } reference{};
    bool if_catalog_not_exists{};
    bool if_server_exists{};
};

struct drop_foreign_catalog_parameters {
    std::string catalog_name{};
    bool if_catalog_exists{};
};

/**
 * @brief Runtime CREATE FOREIGN CATALOG statement.
 * @details Owns the command values and executes against the request's database-owned catalog manager.
 * @note Constructed from the Takatori CREATE statement in plan::create_mirror_for_ddl().
 */
class create_foreign_catalog : public model::statement {
public:
    create_foreign_catalog(
        std::string catalog_name,
        std::string server_name,
        bool if_catalog_not_exists,
        bool if_server_exists
    );
    explicit create_foreign_catalog(create_foreign_catalog_parameters parameters);
    [[nodiscard]] model::statement_kind kind() const noexcept override;
    bool operator()(request_context& context) const;

private:
    std::string catalog_name_{};
    std::string server_name_{};
    bool if_catalog_not_exists_{};
    bool if_server_exists_{};
};

/**
 * @brief Runtime DROP FOREIGN CATALOG statement.
 * @details Owns the command values; errors are reported through request_context as with existing DDL.
 * @note Constructed from the Takatori DROP statement in plan::create_mirror_for_ddl().
 */
class drop_foreign_catalog : public model::statement {
public:
    drop_foreign_catalog(std::string catalog_name, bool if_catalog_exists);
    explicit drop_foreign_catalog(drop_foreign_catalog_parameters parameters);
    [[nodiscard]] model::statement_kind kind() const noexcept override;
    bool operator()(request_context& context) const;

private:
    std::string catalog_name_{};
    bool if_catalog_exists_{};
};

} // namespace jogasaki::executor::common
