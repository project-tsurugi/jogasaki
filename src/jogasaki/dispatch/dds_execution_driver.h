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

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "dds_execution_state.h"
#include "dds_options.h"
#include "dds_user.h"

namespace jogasaki::dispatch {

/**
 * @brief protocol-independent request to analyze a data dispatch statement
 */
struct dds_analysis_request {
    std::string sql{};
    dds_type_conversion type_conversion{};
};

/**
 * @brief sort key reported by DDS analysis
 */
struct dds_sort_key {
    std::size_t column{};
    bool ascending{true};
    bool nulls_first{};
};

/**
 * @brief protocol-independent metadata produced by DDS analysis
 * @details serialized_schema contains an Arrow IPC serialized schema.
 */
struct dds_distribution_metadata {
    std::string destination{};
    std::string serialized_schema{};
    std::vector<std::size_t> partition_columns{};
    std::vector<dds_sort_key> sort_keys{};
};

/**
 * @brief protocol-independent request to execute an analyzed data dispatch statement
 */
struct dds_execution_request {
    std::string transfer_ticket{};
    dds_transaction_options transaction_options{};
    dds_user user{};
};

/**
 * @brief terminal result reported by a DDS execution
 */
enum class dds_execution_result {
    succeeded,
    failed,
    cancelled,
};

/**
 * @brief receives asynchronous completion events from a DDS runtime
 */
class dds_execution_event_listener {
public:
    dds_execution_event_listener() = default;
    virtual ~dds_execution_event_listener() = default;
    dds_execution_event_listener(dds_execution_event_listener const&) = delete;
    dds_execution_event_listener& operator=(dds_execution_event_listener const&) = delete;
    dds_execution_event_listener(dds_execution_event_listener&&) = delete;
    dds_execution_event_listener& operator=(dds_execution_event_listener&&) = delete;

    /**
     * @brief supplies successful analysis metadata
     * @param metadata the analyzed output and distribution metadata
     */
    virtual void analysis_succeeded(dds_distribution_metadata metadata) noexcept = 0;

    /**
     * @brief supplies a successful execution phase event
     * @param event the completed execution phase
     */
    virtual void notify(dds_execution_event event) noexcept = 0;

    /**
     * @brief supplies an operation failure
     * @param diagnostic the failure diagnostic
     */
    virtual void fail(std::string diagnostic) noexcept = 0;
};

/**
 * @brief boundary between DDS orchestration and concrete compiler, SQL, transaction, and transfer implementations
 * @details The concrete implementation owns the compiled statement and operation handles. It reports asynchronous
 * completion through dds_execution_driver. start_execution() must route emitted rows to the transfer prepared by
 * prepare_transfer(). All calls are serialized by the driver caller.
 */
class dds_execution_runtime {
public:
    dds_execution_runtime() = default;
    virtual ~dds_execution_runtime() = default;
    dds_execution_runtime(dds_execution_runtime const&) = delete;
    dds_execution_runtime& operator=(dds_execution_runtime const&) = delete;
    dds_execution_runtime(dds_execution_runtime&&) = delete;
    dds_execution_runtime& operator=(dds_execution_runtime&&) = delete;

    /**
     * @brief sets the listener for asynchronous runtime events
     * @param listener the listener, or nullptr to detach it
     */
    virtual void event_listener(dds_execution_event_listener* listener) noexcept {
        listener_ = listener;
    }

    /**
     * @brief starts analysis and compilation
     * @param request the statement to analyze
     */
    virtual void analyze(dds_analysis_request const& request) noexcept = 0;

    /**
     * @brief reports analysis metadata to the scheduler adapter
     * @param metadata the analyzed output and distribution metadata
     */
    virtual void report_analysis(dds_distribution_metadata const& metadata) noexcept = 0;

    /**
     * @brief begins the read transaction used by dispatch execution
     * @param transaction_options transaction options supplied by the scheduler
     */
    virtual void begin_transaction(dds_transaction_options const& transaction_options) noexcept = 0;

    /**
     * @brief opens the scratchpad transfer for the transaction
     * @param transfer_ticket opaque ticket supplied by the scheduler
     * @param metadata analyzed schema and distribution metadata
     */
    virtual void prepare_transfer(
        std::string_view transfer_ticket,
        dds_distribution_metadata const& metadata) noexcept = 0;

    /**
     * @brief starts SQL execution and routes its emitted rows to the prepared transfer
     * @param user the user whose table access is authorized
     */
    virtual void start_execution(dds_user const& user) noexcept = 0;

    /**
     * @brief completes the data stream and waits asynchronously for the scratchpad final response
     */
    virtual void finish_transfer() noexcept = 0;

    /**
     * @brief requests transaction commit after the scratchpad accepted the complete stream
     */
    virtual void request_commit() noexcept = 0;

    /**
     * @brief stops any outstanding analysis, transaction start, execution, or transfer operation
     */
    virtual void stop() noexcept = 0;

    /**
     * @brief releases an opened transfer
     */
    virtual void close_transfer() noexcept = 0;

    /**
     * @brief requests abort for a started transaction whose commit has not been requested
     */
    virtual void request_abort() noexcept = 0;

    /**
     * @brief reports a terminal DDS result to the scheduler adapter
     * @param result the terminal result
     * @param diagnostic the first failure diagnostic, or an empty string
     */
    virtual void report(dds_execution_result result, std::string_view diagnostic) noexcept = 0;

protected:
    [[nodiscard]] dds_execution_event_listener* event_listener() const noexcept {
        return listener_;
    }

private:
    dds_execution_event_listener* listener_{};
};

/**
 * @brief orchestrates one DDS analysis and execution without fixing wire or Arrow implementations
 * @details This object does not own the runtime. The caller must keep it alive and serialize all calls. Failure and
 * cancellation determine the terminal result immediately; cleanup calls are best effort and are not a completion
 * barrier.
 */
class dds_execution_driver : public dds_execution_event_listener {
public:
    /**
     * @brief creates a driver
     * @param runtime the runtime that performs compiler, SQL, transfer, and transaction operations
     */
    explicit dds_execution_driver(dds_execution_runtime& runtime) noexcept;

    ~dds_execution_driver() override;
    dds_execution_driver(dds_execution_driver const&) = delete;
    dds_execution_driver& operator=(dds_execution_driver const&) = delete;
    dds_execution_driver(dds_execution_driver&&) = delete;
    dds_execution_driver& operator=(dds_execution_driver&&) = delete;

    /**
     * @brief starts statement analysis
     * @param request the statement to analyze
     * @return true if analysis was started
     */
    bool analyze(dds_analysis_request request) noexcept;

    /**
     * @brief supplies successful analysis metadata
     * @param metadata the analyzed output and distribution metadata
     */
    void analysis_succeeded(dds_distribution_metadata metadata) noexcept override;

    /**
     * @brief starts execution after the scheduler has prepared the scratchpad
     * @param request the transfer ticket and transaction options
     * @return true if execution was started from the ready state
     */
    bool execute(dds_execution_request request) noexcept;

    /**
     * @brief accepts a successful asynchronous phase event
     * @param event one of transaction_started, transfer_prepared, execution_succeeded,
     * final_response_succeeded, or commit_succeeded
     * @details Events after failure or cancellation are ignored, except that a transaction started after them is
     * aborted.
     */
    void notify(dds_execution_event event) noexcept override;

    /**
     * @brief reports the first operation failure
     * @param diagnostic diagnostic text to return with the failed result
     */
    void fail(std::string diagnostic) noexcept override;

    /**
     * @brief requests cancellation
     */
    void cancel() noexcept;

    /**
     * @brief returns the current status
     * @return the current status
     */
    [[nodiscard]] dds_execution_status status() const noexcept;

private:
    void apply(dds_execution_event event) noexcept;
    void perform(dds_execution_action action) noexcept;
    void terminate(dds_execution_result result) noexcept;

    dds_execution_runtime& runtime_;
    dds_execution_state state_{};
    std::optional<dds_analysis_request> analysis_request_{};
    std::optional<dds_distribution_metadata> metadata_{};
    std::optional<dds_execution_request> execution_request_{};
    std::string diagnostic_{};
    bool transaction_started_{};
    bool transfer_opened_{};
    bool execution_started_{};
    bool commit_requested_{};
};

}  // namespace jogasaki::dispatch
