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

#include <memory>

namespace data_relay_grpc::blob_relay {
class blob_relay_service;
}

namespace jogasaki::relay {

/**
 * @brief sets the BLOB relay service
 * @details This function is not thread-safe and must be called from a single thread.
 * @param arg the new relay service instance
 */
void set_blob_relay_service(std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service> arg);

/**
 * @brief returns the BLOB relay service
 * @details Once set by set_blob_relay_service(), the service can be shared by multiple threads.
 * @return reference to the BLOB relay service
 */
[[nodiscard]] std::shared_ptr<data_relay_grpc::blob_relay::blob_relay_service> const& get_blob_relay_service();

}  // namespace jogasaki::relay
