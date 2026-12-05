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

namespace tateyama::framework {
class environment;
}

namespace jogasaki::relay {

/**
 * @brief borrows the configured BLOB relay service from the framework environment
 * @param env the framework environment
 */
void setup_blob_relay(tateyama::framework::environment& env);

/**
 * @brief releases Jogasaki's reference to the BLOB relay service
 */
void shutdown_blob_relay() noexcept;

/**
 * @brief returns whether the BLOB relay service is available
 * @return true if the service is available
 */
[[nodiscard]] bool blob_relay_available() noexcept;

}  // namespace jogasaki::relay
