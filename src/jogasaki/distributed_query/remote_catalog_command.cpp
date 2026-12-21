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
#include "remote_catalog_command.h"

namespace jogasaki::distributed_query {

error_code execute_create_foreign_catalog(
    create_foreign_catalog_command const& command,
    remote_catalog_manager& catalogs,
    remote_server_channel_manager const& channels,
    std::string& diagnostic,
    std::shared_ptr<error::error_info>* failure
) {
    diagnostic.clear();
    if (failure) failure->reset();
    auto const& reference = command.reference;
    if (!catalogs.entries()) {
        diagnostic = "remote catalog manager is not available";
        return error_code::sql_execution_exception;
    }
    if (!valid_remote_catalog_identifier(reference.catalog_name) ||
        !valid_remote_catalog_identifier(reference.remote_server_name)) {
        diagnostic = "invalid remote catalog or server name";
        return error_code::sql_execution_exception;
    }
    if (reference.catalog_name == local_location_name) {
        // L3-03 keeps this name from remote catalogs; rejected like an invalid name before the existence checks.
        // It is not the name of the current catalog, which is default_catalog_name.
        diagnostic = "remote catalog name 'local' is reserved";
        return error_code::sql_execution_exception;
    }
    // As with CREATE TABLE / CREATE INDEX, the existence of the object being created is checked first.
    if (catalogs.find_catalog(reference.catalog_name)) {
        if (command.if_catalog_not_exists) {
            return error_code::none;
        }
        diagnostic = "remote catalog already exists: " + reference.catalog_name;
        return error_code::target_already_exists_exception;
    }
    if (reference.remote_server_name == local_location_name) {
        diagnostic = "remote server name 'local' is reserved";
        return error_code::sql_execution_exception;
    }
    if (!channels.find_channel(reference.remote_server_name)) {
        if (command.if_server_exists) {
            return error_code::none;
        }
        diagnostic = "remote server not found: " + reference.remote_server_name;
        return error_code::target_not_found_exception;
    }
    std::shared_ptr<error::error_info> local_failure{};
    auto* failure_out = failure ? failure : &local_failure;
    auto code = catalogs.create(reference, channels, diagnostic, failure_out);
    if (code == error_code::target_already_exists_exception && !*failure_out &&
        catalogs.find_catalog(reference.catalog_name) && command.if_catalog_not_exists) {
        // published by another create() after the check above
        diagnostic.clear();
        return error_code::none;
    }
    // A catalog whose creation is still in progress is reported as already existing even with IF NOT EXISTS,
    // as a concurrent CREATE TABLE of the same name is.
    return code;
}

error_code execute_drop_foreign_catalog(
    drop_foreign_catalog_command const& command,
    remote_catalog_manager& catalogs,
    std::string& diagnostic
) {
    diagnostic.clear();
    if (!catalogs.entries()) {
        diagnostic = "remote catalog manager is not available";
        return error_code::sql_execution_exception;
    }
    auto code = catalogs.drop(command.catalog_name);
    if (code == error_code::target_not_found_exception) {
        if (command.if_catalog_exists) {
            return error_code::none;
        }
        diagnostic = "remote catalog not found: " + command.catalog_name;
        return code;
    }
    if (code != error_code::none) {
        diagnostic = "remote catalog manager is not available";
    }
    return code;
}

}  // namespace jogasaki::distributed_query
