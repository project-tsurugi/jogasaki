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

#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "dds_execution_driver.h"
#include "dds_transfer.h"

namespace jogasaki::api {
class database;
}

namespace jogasaki::dispatch {

/** @brief SQL and distribution metadata produced by the DISPATCH compiler boundary */
struct dds_compiled_query {
    std::string query{};
    dds_distribution_metadata distribution{};
};

using dds_distribution_analyzer = std::function<dds_compiled_query(dds_analysis_request const&)>;
using dds_analysis_reporter = std::function<void(dds_distribution_metadata const&)>;
using dds_result_reporter = std::function<void(dds_execution_result, std::string_view)>;

/**
 * @brief connects DDS orchestration to Jogasaki SQL execution and an Arrow transfer
 * @details The distribution analyzer is the boundary to the DISPATCH compiler extension. This class performs the
 * Jogasaki prepare/resolve, starts a transaction with the requested options (RTX by default), replaces the query result channel with an Arrow IPC writer, and commits or
 * aborts the transaction. The transfer factory is the boundary to the scratchpad transport.
 */
class jogasaki_dds_runtime final : public dds_execution_runtime {
public:
    /**
     * @brief creates a Jogasaki DDS runtime
     * @param database the running Jogasaki database
     * @param analyzer the DISPATCH compiler boundary
     * @param transfer_factory the scratchpad transfer boundary
     * @param analysis_reporter the analysis response reporter
     * @param result_reporter the terminal result reporter
     */
    jogasaki_dds_runtime(
        std::shared_ptr<api::database> database,
        dds_distribution_analyzer analyzer,
        dds_transfer_factory transfer_factory,
        dds_analysis_reporter analysis_reporter,
        dds_result_reporter result_reporter);
    ~jogasaki_dds_runtime() override;

    jogasaki_dds_runtime(jogasaki_dds_runtime const&) = delete;
    jogasaki_dds_runtime& operator=(jogasaki_dds_runtime const&) = delete;
    jogasaki_dds_runtime(jogasaki_dds_runtime&&) = delete;
    jogasaki_dds_runtime& operator=(jogasaki_dds_runtime&&) = delete;

    void event_listener(dds_execution_event_listener* listener) noexcept override;
    void analyze(dds_analysis_request const& request) noexcept override;
    void report_analysis(dds_distribution_metadata const& metadata) noexcept override;
    void begin_transaction(dds_transaction_options const& transaction_options) noexcept override;
    void prepare_transfer(
        std::string_view transfer_ticket,
        dds_distribution_metadata const& metadata) noexcept override;
    void start_execution(dds_user const& user) noexcept override;
    void finish_transfer() noexcept override;
    void request_commit() noexcept override;
    void stop() noexcept override;
    void close_transfer() noexcept override;
    void request_abort() noexcept override;
    void report(dds_execution_result result, std::string_view diagnostic) noexcept override;

private:
    class impl;
    std::shared_ptr<impl> impl_{};
};

}  // namespace jogasaki::dispatch
