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
#include "function_registry.h"

#include <jogasaki/configuration.h>
#include <jogasaki/executor/function/builtin_functions.h>
#include <jogasaki/executor/function/builtin_scalar_functions.h>
#include <jogasaki/executor/function/incremental/builtin_functions.h>
#include <jogasaki/executor/function/udf_support.h>

namespace jogasaki::executor::function {

function_registry::function_registry() :
    udf_support_(create_udf_support())
{}

function_registry::~function_registry() = default;

void function_registry::initialize(configuration const& cfg) {
    clear_registrations();
    add_builtin_scalar_functions(
        *regular_provider_,
        scalar_functions_
    );
    udf_support_->initialize(cfg, *regular_provider_, scalar_functions_, table_functions_);
    incremental::add_builtin_aggregate_functions(
        *aggregate_provider_,
        incremental_functions_
    );
    add_builtin_aggregate_functions(
        *aggregate_provider_,
        aggregate_functions_
    );
}

void function_registry::clear_registrations() {
    scalar_functions_.clear();
    table_functions_.clear();
    aggregate_functions_.clear();
    incremental_functions_.clear();
    regular_provider_ = std::make_shared<yugawara::function::configurable_provider>();
    aggregate_provider_ = std::make_shared<yugawara::aggregate::configurable_provider>();
}

void function_registry::clear() {
    clear_registrations();
    udf_support_->clear();
}

}
