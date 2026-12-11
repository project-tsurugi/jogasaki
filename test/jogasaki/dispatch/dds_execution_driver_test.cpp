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
#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <jogasaki/dispatch/dds_execution_driver.h>

namespace jogasaki::dispatch {
namespace {

enum class runtime_call {
    analyze,
    report_analysis,
    begin_transaction,
    prepare_transfer,
    start_execution,
    finish_transfer,
    commit,
    stop,
    close_transfer,
    abort,
    report_succeeded,
    report_failed,
    report_cancelled,
};

class mock_runtime : public dds_execution_runtime {
public:
    void analyze(dds_analysis_request const& request) noexcept override {
        sql_ = request.sql;
        calls_.emplace_back(runtime_call::analyze);
    }

    void report_analysis(dds_distribution_metadata const& metadata) noexcept override {
        metadata_ = metadata;
        calls_.emplace_back(runtime_call::report_analysis);
    }

    void begin_transaction(dds_transaction_options const& transaction_options) noexcept override {
        transaction_options_ = transaction_options.label;
        calls_.emplace_back(runtime_call::begin_transaction);
    }

    void prepare_transfer(
        std::string_view transfer_ticket,
        dds_distribution_metadata const& metadata) noexcept override {
        transfer_ticket_ = transfer_ticket;
        metadata_ = metadata;
        calls_.emplace_back(runtime_call::prepare_transfer);
    }

    void start_execution(dds_user const&) noexcept override {
        calls_.emplace_back(runtime_call::start_execution);
    }

    void finish_transfer() noexcept override {
        calls_.emplace_back(runtime_call::finish_transfer);
    }

    void request_commit() noexcept override {
        calls_.emplace_back(runtime_call::commit);
    }

    void stop() noexcept override {
        calls_.emplace_back(runtime_call::stop);
    }

    void close_transfer() noexcept override {
        calls_.emplace_back(runtime_call::close_transfer);
    }

    void request_abort() noexcept override {
        calls_.emplace_back(runtime_call::abort);
    }

    void report(dds_execution_result result, std::string_view diagnostic) noexcept override {
        diagnostic_ = diagnostic;
        switch (result) {
            case dds_execution_result::succeeded:
                calls_.emplace_back(runtime_call::report_succeeded);
                return;
            case dds_execution_result::failed:
                calls_.emplace_back(runtime_call::report_failed);
                return;
            case dds_execution_result::cancelled:
                calls_.emplace_back(runtime_call::report_cancelled);
                return;
        }
    }

    [[nodiscard]] std::vector<runtime_call> const& calls() const noexcept {
        return calls_;
    }

    [[nodiscard]] std::string const& sql() const noexcept {
        return sql_;
    }

    [[nodiscard]] dds_distribution_metadata const& metadata() const noexcept {
        return metadata_;
    }

    [[nodiscard]] std::string const& transaction_options() const noexcept {
        return transaction_options_;
    }

    [[nodiscard]] std::string const& transfer_ticket() const noexcept {
        return transfer_ticket_;
    }

    [[nodiscard]] std::string const& diagnostic() const noexcept {
        return diagnostic_;
    }

private:
    std::vector<runtime_call> calls_{};
    std::string sql_{};
    dds_distribution_metadata metadata_{};
    std::string transaction_options_{};
    std::string transfer_ticket_{};
    std::string diagnostic_{};
};

class dds_execution_driver_test : public ::testing::Test {
protected:
    static dds_distribution_metadata metadata() {
        return {"scratchpad-A", "arrow-schema", {0}, {{1, false, true}}};
    }

    static void prepare_execution(dds_execution_driver& driver) {
        ASSERT_TRUE(driver.analyze({"dispatch select * from orders"}));
        driver.analysis_succeeded(metadata());
        ASSERT_TRUE(driver.execute({"ticket-1", dds_transaction_options{transaction_type_kind::rtx, "read-only"}}));
    }
};

TEST_F(dds_execution_driver_test, separates_analysis_from_execution_request) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};

    EXPECT_TRUE(driver.analyze({"dispatch select * from orders"}));
    EXPECT_FALSE(driver.analyze({"another statement"}));
    EXPECT_FALSE(driver.execute({"early-ticket", dds_transaction_options{transaction_type_kind::rtx, "read-only"}}));
    EXPECT_EQ((std::vector{runtime_call::analyze}), runtime.calls());
    EXPECT_EQ("dispatch select * from orders", runtime.sql());

    driver.analysis_succeeded(metadata());
    EXPECT_EQ((std::vector{runtime_call::analyze, runtime_call::report_analysis}), runtime.calls());
    EXPECT_EQ("scratchpad-A", runtime.metadata().destination);
    EXPECT_EQ("arrow-schema", runtime.metadata().serialized_schema);
}

TEST_F(dds_execution_driver_test, performs_full_successful_dds_flow) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);

    driver.notify(dds_execution_event::transaction_started);
    driver.notify(dds_execution_event::transfer_prepared);
    driver.notify(dds_execution_event::execution_succeeded);
    driver.notify(dds_execution_event::final_response_succeeded);
    driver.notify(dds_execution_event::commit_succeeded);

    EXPECT_EQ(
        (std::vector{
            runtime_call::analyze,
            runtime_call::report_analysis,
            runtime_call::begin_transaction,
            runtime_call::prepare_transfer,
            runtime_call::start_execution,
            runtime_call::finish_transfer,
            runtime_call::close_transfer,
            runtime_call::commit,
            runtime_call::report_succeeded,
        }),
        runtime.calls());
    EXPECT_EQ("read-only", runtime.transaction_options());
    EXPECT_EQ("ticket-1", runtime.transfer_ticket());
    EXPECT_EQ(dds_execution_status::succeeded, driver.status());
}

TEST_F(dds_execution_driver_test, fails_analysis_without_transaction_cleanup) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    ASSERT_TRUE(driver.analyze({"invalid dispatch"}));

    driver.fail("analysis failed");

    EXPECT_EQ(
        (std::vector{runtime_call::analyze, runtime_call::stop, runtime_call::report_failed}),
        runtime.calls());
    EXPECT_EQ("analysis failed", runtime.diagnostic());
}

TEST_F(dds_execution_driver_test, aborts_transaction_when_transfer_preparation_fails) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);
    driver.notify(dds_execution_event::transaction_started);

    driver.fail("scratchpad connection failed");

    EXPECT_EQ(
        (std::vector{
            runtime_call::analyze,
            runtime_call::report_analysis,
            runtime_call::begin_transaction,
            runtime_call::prepare_transfer,
            runtime_call::stop,
            runtime_call::abort,
            runtime_call::report_failed,
        }),
        runtime.calls());
}

TEST_F(dds_execution_driver_test, closes_transfer_and_aborts_when_execution_fails) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);
    driver.notify(dds_execution_event::transaction_started);
    driver.notify(dds_execution_event::transfer_prepared);

    driver.fail("row transfer failed");

    EXPECT_EQ(
        (std::vector{
            runtime_call::analyze,
            runtime_call::report_analysis,
            runtime_call::begin_transaction,
            runtime_call::prepare_transfer,
            runtime_call::start_execution,
            runtime_call::stop,
            runtime_call::close_transfer,
            runtime_call::abort,
            runtime_call::report_failed,
        }),
        runtime.calls());
}

TEST_F(dds_execution_driver_test, cancellation_uses_same_best_effort_cleanup) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);
    driver.notify(dds_execution_event::transaction_started);
    driver.notify(dds_execution_event::transfer_prepared);

    driver.cancel();

    EXPECT_EQ(
        (std::vector{
            runtime_call::analyze,
            runtime_call::report_analysis,
            runtime_call::begin_transaction,
            runtime_call::prepare_transfer,
            runtime_call::start_execution,
            runtime_call::stop,
            runtime_call::close_transfer,
            runtime_call::abort,
            runtime_call::report_cancelled,
        }),
        runtime.calls());
}

TEST_F(dds_execution_driver_test, aborts_transaction_started_after_cancellation) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);

    // the job is cancelled while the transaction is being started, and the transaction arrives afterwards
    driver.cancel();
    driver.notify(dds_execution_event::transaction_started);

    EXPECT_EQ(
        (std::vector{
            runtime_call::analyze,
            runtime_call::report_analysis,
            runtime_call::begin_transaction,
            runtime_call::stop,
            runtime_call::report_cancelled,
            runtime_call::abort,
        }),
        runtime.calls());
    EXPECT_EQ(dds_execution_status::cancelled, driver.status());
}

TEST_F(dds_execution_driver_test, does_not_abort_or_wait_for_cleanup_after_commit_request) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    prepare_execution(driver);
    driver.notify(dds_execution_event::transaction_started);
    driver.notify(dds_execution_event::transfer_prepared);
    driver.notify(dds_execution_event::execution_succeeded);
    driver.notify(dds_execution_event::final_response_succeeded);

    driver.fail("commit failed");

    EXPECT_EQ(runtime_call::commit, runtime.calls()[7]);
    EXPECT_EQ(runtime_call::report_failed, runtime.calls()[8]);
    EXPECT_EQ(9, runtime.calls().size());
}

TEST_F(dds_execution_driver_test, preserves_first_failure_and_ignores_late_events) {
    mock_runtime runtime{};
    dds_execution_driver driver{runtime};
    ASSERT_TRUE(driver.analyze({"dispatch select * from orders"}));

    driver.fail("first failure");
    driver.fail("late failure");
    driver.cancel();
    driver.notify(dds_execution_event::commit_succeeded);

    EXPECT_EQ("first failure", runtime.diagnostic());
    EXPECT_EQ(3, runtime.calls().size());
    EXPECT_EQ(dds_execution_status::failed, driver.status());
}

}  // namespace
}  // namespace jogasaki::dispatch
