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
#include "udf_support.h"

namespace jogasaki::executor::function {

namespace {

class disabled_udf_support final : public udf_support {
public:
    void initialize(
        configuration const&,
        yugawara::function::basic_configurable_provider<std::shared_mutex>&,
        scalar_function_repository&,
        table_valued_function_repository&
    ) override {}

    void clear() noexcept override {}
};

}  // namespace

std::unique_ptr<udf_support> create_udf_support() {
    return std::make_unique<disabled_udf_support>();
}

}  // namespace jogasaki::executor::function
