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

#include <iosfwd>
#include <memory>

#include <jogasaki/status.h>

namespace jogasaki {
class request_context;
}

namespace jogasaki::api {
class executable_statement;
}

namespace jogasaki::distributed_query {
class remote_catalog_manager;
class remote_catalog_snapshot;
class remote_function_id_generator;
class remote_server_channel_manager;
}

namespace jogasaki::error {
class error_info;
}

namespace jogasaki::plan {
class compiler_context;
}

namespace jogasaki::api::impl {

class database;
class prepared_statement;

class database_distributed_query_support {
public:
    database_distributed_query_support() = default;
    virtual ~database_distributed_query_support() = default;
    database_distributed_query_support(database_distributed_query_support const&) = delete;
    database_distributed_query_support& operator=(database_distributed_query_support const&) = delete;
    database_distributed_query_support(database_distributed_query_support&&) = delete;
    database_distributed_query_support& operator=(database_distributed_query_support&&) = delete;

    virtual status start(database& db) = 0;
    virtual void shutdown() = 0;

    virtual status configure_prepare(
        database& db,
        plan::compiler_context& context,
        std::shared_ptr<error::error_info>& out) = 0;

    virtual status configure_resolve(
        database& db,
        plan::compiler_context& context,
        prepared_statement const& statement,
        std::shared_ptr<error::error_info>& out) = 0;

    virtual void configure_request_context(request_context& context) = 0;
    virtual void explain(api::executable_statement const& executable, std::ostream& out) = 0;

    [[nodiscard]] virtual distributed_query::remote_server_channel_manager& remote_server_channels() noexcept = 0;
    [[nodiscard]] virtual std::shared_ptr<distributed_query::remote_catalog_snapshot const> remote_catalogs() const noexcept = 0;
    [[nodiscard]] virtual std::shared_ptr<distributed_query::remote_catalog_manager> remote_catalogs_manager() const noexcept = 0;
    [[nodiscard]] virtual std::shared_ptr<distributed_query::remote_function_id_generator> const& remote_function_ids() const noexcept = 0;
};

[[nodiscard]] std::unique_ptr<database_distributed_query_support> create_database_distributed_query_support();

}  // namespace jogasaki::api::impl
