/*
 * Copyright 2018-2024 Project Tsurugi.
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
#include "write_create_context.h"

#include <utility>

#include <jogasaki/executor/wrt/insert_new_record.h>

#include "context_base.h"

namespace jogasaki::executor::process::impl::ops {

write_create_context::write_create_context(
    class abstract::task_context* ctx,
    variables_view variables,
    transaction_context* tx,
    context_base::memory_resource* resource,
    context_base::memory_resource* varlen_resource,
    std::unique_ptr<wrt::write_context> write_context
) :
    context_base(ctx, variables, resource, varlen_resource),
    tx_(tx),
    write_context_(std::move(write_context))
{}

write_create_context::~write_create_context() = default;

operator_kind write_create_context::kind() const noexcept {
    return operator_kind::write_create;
}

void write_create_context::release() {
    write_context_.reset();
}

transaction_context* write_create_context::transaction() const noexcept {
    return tx_;
}

wrt::write_context& write_create_context::write_context() noexcept {
    return *write_context_;
}

}  // namespace jogasaki::executor::process::impl::ops
