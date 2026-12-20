/*
 * Copyright 2018-2025 Project Tsurugi.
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
#include "get_storage_by_index_name.h"

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <takatori/util/string_builder.h>

#include <jogasaki/executor/global.h>
#include <jogasaki/sos/adapter/adapter.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/utils/fail.h>

namespace jogasaki::utils {

std::unique_ptr<sos::adapter::storage> get_storage_by_index_name(std::string_view index_name) {
    auto& smgr = *global::storage_manager();
    bool partitioned = false;
    std::optional<std::string> storage_key = smgr.get_storage_key_and_partitioned(index_name, partitioned);
    if (! storage_key) {
        return nullptr;
    }
    return partitioned ? sos::adapter::get_partitioned_storage(*storage_key)
                       : sos::adapter::get_ordinary_storage(*storage_key);
}

std::unique_ptr<sos::adapter::storage> get_existing_storage_by_index_name(std::string_view index_name) {
    using takatori::util::string_builder;
    auto ret = get_storage_by_index_name(index_name);
    if (! ret) {
        fail_with_exception_msg(
            string_builder{} << "storage for index \"" << index_name << "\" not found" << string_builder::to_string
        );
    }
    return ret;
}

}  // namespace jogasaki::utils
