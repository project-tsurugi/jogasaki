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
#include "driver.h"

#include <algorithm>

#include <glog/logging.h>

#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/utils/modify_status.h>
#include <jogasaki/utils/surrogate_id_utils.h>

namespace jogasaki::sos::driver {

// ---------------------------------------------------------------- instance

instance::instance(std::uint64_t id, std::unique_ptr<kvs::storage> management) :
    id_(id),
    storage_key_(utils::to_big_endian(id)),
    management_(std::move(management))
{}

std::uint64_t instance::id() const noexcept {
    return id_;
}

std::string_view instance::storage_key() const noexcept {
    return storage_key_;
}

kvs::storage& instance::management() noexcept {
    return *management_;
}

}  // namespace jogasaki::sos::driver
