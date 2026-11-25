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
#pragma once

#include <memory>
#include <vector>

#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/executor/process/abstract/task_context.h>
#include <jogasaki/executor/process/impl/ops/operator_kind.h>
#include <jogasaki/executor/process/impl/variables_view.h>
#include <jogasaki/executor/process/processor_info.h>
#include <jogasaki/executor/process/step.h>
#include <jogasaki/kvs/iterator.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/transaction_context.h>

#include "context_base.h"

namespace jogasaki::executor::process::impl::ops {

/**
 * @brief find context
 */
class find_context : public context_base {
public:
    friend class find;
    /**
     * @brief create empty object
     */
    find_context() = default;

    /**
     * @brief create new object
     * @param ctx the parent task context
     * @param input_variables the input variable table
     * @param output_variables the output variable table
     */
    find_context(
        class abstract::task_context* ctx,
        variables_view variables,
        std::unique_ptr<sos::adapter::storage> stg,
        std::unique_ptr<sos::adapter::storage> secondary_stg,
        transaction_context* tx,
        memory_resource* resource,
        memory_resource* varlen_resource,
        kvs::transaction* strand
    );

    [[nodiscard]] operator_kind kind() const noexcept override;

    void release() override;

    [[nodiscard]] transaction_context* transaction() const noexcept;

    [[nodiscard]] kvs::transaction* strand() const noexcept;
private:
    std::unique_ptr<sos::adapter::storage> stg_{};
    std::unique_ptr<sos::adapter::storage> secondary_stg_{};
    transaction_context* tx_{};
    data::aligned_buffer key_{};
    kvs::transaction* strand_{};

    // frame variables for yield
    std::unique_ptr<sos::adapter::iterator> it_{};
    std::size_t keylen_{};
    std::string value_{};
    std::string key_scanned_{};

};

}  // namespace jogasaki::executor::process::impl::ops
