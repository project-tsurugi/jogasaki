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

namespace jogasaki {
class request_context;
}

namespace jogasaki::api::impl {
class database;
}

namespace jogasaki::plan {
class executable_statement;
}

namespace jogasaki::executor {

/**
 * @brief retains remote catalog compilation metadata in the request context
 * @param context the request context
 * @param statement the executable statement
 */
void retain_remote_catalog_metadata(
    request_context& context,
    plan::executable_statement const& statement
);

/**
 * @brief validates that remote catalogs used by a statement are still registered
 * @param database the database owning the current catalog registrations
 * @param context the request context receiving an error on failure
 * @param statement the executable statement
 * @return true if all remote catalog dependencies are valid
 */
bool validate_remote_catalog_dependencies(
    api::impl::database& database,
    request_context& context,
    plan::executable_statement const& statement
);

} // namespace jogasaki::executor
