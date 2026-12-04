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
#include <shared_mutex>

namespace yugawara::function {
template<class Mutex>
class basic_configurable_provider;
}

namespace jogasaki {
class configuration;
}

namespace jogasaki::executor::function {

class scalar_function_repository;
class table_valued_function_repository;

class udf_support {
public:
    udf_support() = default;
    virtual ~udf_support() = default;
    udf_support(udf_support const&) = delete;
    udf_support& operator=(udf_support const&) = delete;
    udf_support(udf_support&&) = delete;
    udf_support& operator=(udf_support&&) = delete;

    virtual void initialize(
        configuration const& cfg,
        yugawara::function::basic_configurable_provider<std::shared_mutex>& provider,
        scalar_function_repository& scalar_functions,
        table_valued_function_repository& table_functions
    ) = 0;
    virtual void clear() noexcept = 0;
};

[[nodiscard]] std::unique_ptr<udf_support> create_udf_support();

}  // namespace jogasaki::executor::function
