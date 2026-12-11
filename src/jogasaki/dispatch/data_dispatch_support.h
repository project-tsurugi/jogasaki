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

namespace tateyama::framework {
class environment;
}

namespace jogasaki::api {
class database;
}

namespace jogasaki::dispatch {

/**
 * @brief registers the data dispatch service to the gRPC server if it is enabled (EXPERIMENTAL)
 * @details This does nothing if Jogasaki is built without gRPC.
 * @param env the framework environment in setup phase
 * @return true if successful, or false if the configuration is invalid
 */
[[nodiscard]] bool setup_data_dispatch(tateyama::framework::environment& env);

/**
 * @brief makes the running database available to the data dispatch service
 * @param database the started database
 */
void start_data_dispatch(std::shared_ptr<api::database> database) noexcept;

/**
 * @brief stops providing the database to the data dispatch service
 */
void shutdown_data_dispatch() noexcept;

}  // namespace jogasaki::dispatch
