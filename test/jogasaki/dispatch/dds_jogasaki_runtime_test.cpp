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

#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>

#include <jogasaki/api/database.h>
#include <jogasaki/dispatch/dds_execution_driver.h>
#include <jogasaki/dispatch/jogasaki_dds_runtime.h>

#include "jogasaki/api/api_test_base.h"

namespace jogasaki::dispatch {
namespace {

struct transfer_state {
    std::string bytes{};
    bool reject{};
    bool closed{};
};

class memory_transfer final : public dds_transfer {
public:
    explicit memory_transfer(std::shared_ptr<transfer_state> state) : state_(std::move(state)) {}

    void write(void const* data, std::size_t size) override {
        state_->bytes.append(static_cast<char const*>(data), size);
    }

    void finish() override {
        if (state_->reject) {
            throw std::runtime_error("scratchpad rejected DDS output");
        }
    }

    void close() noexcept override {
        state_->closed = true;
    }

private:
    std::shared_ptr<transfer_state> state_{};
};

// api_test_base requires implementing to_explain(), so the fixture follows the
// existing API test pattern of deriving from both bases.
class dds_jogasaki_runtime_test : public ::testing::Test, public testing::api_test_base {  // NOLINT(fuchsia-multiple-inheritance)
public:
    bool to_explain() override { return false; }

    void SetUp() override {
        db_setup();
        execute_statement("CREATE TABLE orders(customer_id BIGINT, order_id BIGINT PRIMARY KEY, amount INT)");
        execute_statement("INSERT INTO orders VALUES (1, 10, 150), (2, 20, 50), (1, 30, NULL)");
    }

    void TearDown() override {
        driver_.reset();
        runtime_.reset();
        db_teardown();
    }

    void create_runtime(bool reject = false, std::function<void()> on_transfer_opened = {}) {
        transfer_ = std::make_shared<transfer_state>();
        transfer_->reject = reject;
        result_ = std::make_shared<std::promise<dds_execution_result>>();
        result_future_ = result_->get_future();
        auto database = std::shared_ptr<api::database>{db_.get(), [](api::database*) {}};
        runtime_ = std::make_unique<jogasaki_dds_runtime>(
            std::move(database),
            [](dds_analysis_request const& request) {
                auto query = request.sql;
                auto marker = query.find(" DISPATCH ");
                if (marker != std::string::npos) {
                    query.resize(marker);
                }
                dds_distribution_metadata metadata{};
                metadata.destination = "compute-1";
                metadata.partition_columns = {0};
                dds_compiled_query compiled{};
                compiled.query = std::move(query);
                compiled.distribution = std::move(metadata);
                return compiled;
            },
            [state=transfer_, on_transfer_opened=std::move(on_transfer_opened)](std::string_view ticket)
                -> std::unique_ptr<dds_transfer> {
                if (ticket.empty()) {
                    return {};
                }
                if (on_transfer_opened) {
                    on_transfer_opened();
                }
                return std::make_unique<memory_transfer>(state);
            },
            [this](dds_distribution_metadata const& metadata) {
                analysis_ = metadata;
            },
            [this, promise=result_](dds_execution_result result, std::string_view diagnostic) {
                diagnostic_ = diagnostic;
                promise->set_value(result);
            });
        driver_ = std::make_unique<dds_execution_driver>(*runtime_);
    }

    dds_execution_result wait_for_result() {
        EXPECT_EQ(result_future_.wait_for(std::chrono::seconds{10}), std::future_status::ready);
        return result_future_.get();
    }

    [[nodiscard]] dds_execution_driver& driver() const {
        return *driver_;
    }

    [[nodiscard]] transfer_state const& transfer() const {
        return *transfer_;
    }

    [[nodiscard]] dds_distribution_metadata const& analysis() const {
        return analysis_;
    }

    [[nodiscard]] std::string const& diagnostic() const {
        return diagnostic_;
    }

    void stop_runtime() const {
        runtime_->stop();
    }

private:
    std::shared_ptr<transfer_state> transfer_{};
    std::shared_ptr<std::promise<dds_execution_result>> result_{};
    std::future<dds_execution_result> result_future_{};
    dds_distribution_metadata analysis_{};
    std::string diagnostic_{};
    std::unique_ptr<jogasaki_dds_runtime> runtime_{};
    std::unique_ptr<dds_execution_driver> driver_{};
};

TEST_F(dds_jogasaki_runtime_test, executes_query_into_arrow_and_commits_rtx) {
    create_runtime();
    ASSERT_TRUE(driver().analyze({
        "SELECT customer_id, order_id, amount FROM orders WHERE amount >= 100"
        " DISPATCH PARTITION BY customer_id"}));
    ASSERT_EQ(driver().status(), dds_execution_status::ready);
    ASSERT_FALSE(analysis().serialized_schema.empty());

    ASSERT_TRUE(driver().execute({"ticket-1", {}}));
    EXPECT_EQ(wait_for_result(), dds_execution_result::succeeded);
    EXPECT_TRUE(transfer().closed);

    auto reader = arrow::ipc::RecordBatchStreamReader::Open(
        std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(transfer().bytes))).ValueOrDie();
    auto batch = reader->Next().ValueOrDie();
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->num_rows(), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(0))->Value(0), 1);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int64Array>(batch->column(1))->Value(0), 10);
    EXPECT_EQ(std::static_pointer_cast<arrow::Int32Array>(batch->column(2))->Value(0), 150);
    EXPECT_EQ(reader->Next().ValueOrDie(), nullptr);
}

TEST_F(dds_jogasaki_runtime_test, rejects_invalid_sql_before_opening_transfer) {
    create_runtime();
    ASSERT_TRUE(driver().analyze({"SELECT missing_column FROM orders"}));
    EXPECT_EQ(wait_for_result(), dds_execution_result::failed);
    EXPECT_TRUE(transfer().bytes.empty());
    EXPECT_FALSE(transfer().closed);
}

TEST_F(dds_jogasaki_runtime_test, aborts_rtx_when_scratchpad_rejects_final_stream) {
    create_runtime(true);
    ASSERT_TRUE(driver().analyze({"SELECT customer_id FROM orders"}));
    ASSERT_TRUE(driver().execute({"ticket-2", {}}));
    EXPECT_EQ(wait_for_result(), dds_execution_result::failed);
    EXPECT_TRUE(transfer().closed);
}

TEST_F(dds_jogasaki_runtime_test, cancellation_interrupts_query_without_output) {
    // The job is cancelled before the query starts, and the query emits no rows. The query must stop at the
    // cancellation checks of the executor, not run to the end and fail only when the output is finished.
    create_runtime(false, [this] { stop_runtime(); });
    ASSERT_TRUE(driver().analyze({"SELECT customer_id FROM orders WHERE amount > 1000"}));
    ASSERT_TRUE(driver().execute({"ticket-3", {}}));
    EXPECT_EQ(wait_for_result(), dds_execution_result::failed);
    EXPECT_EQ(diagnostic(), "the operation has been canceled");
}

}  // namespace
}  // namespace jogasaki::dispatch
