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
#include "jogasaki_dds_runtime.h"

#include <atomic>
#include <stdexcept>
#include <utility>
#include <vector>

#include <takatori/util/maybe_shared_ptr.h>

#include <jogasaki/api/database.h>
#include <jogasaki/api/executable_statement.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/error/error_info.h>
#include <jogasaki/executor/executor.h>
#include <jogasaki/status.h>
#include <jogasaki/api/transaction_option.h>

#include "dds_arrow_channel.h"
#include "dds_request_source.h"

namespace jogasaki::dispatch {
namespace {

std::string diagnostic(status result, std::string_view message) {
    if (!message.empty()) {
        return std::string{message};
    }
    return "Jogasaki DDS operation failed with status " + std::to_string(static_cast<int>(result));
}

class prepared_statement_guard {
public:
    prepared_statement_guard(api::database& database, api::statement_handle handle) noexcept :
        database_(database),
        handle_(handle)
    {}

    ~prepared_statement_guard() {
        if (handle_) {
            (void) database_.destroy_statement(handle_);
        }
    }

    prepared_statement_guard(prepared_statement_guard const&) = delete;
    prepared_statement_guard& operator=(prepared_statement_guard const&) = delete;
    prepared_statement_guard(prepared_statement_guard&&) = delete;
    prepared_statement_guard& operator=(prepared_statement_guard&&) = delete;

private:
    api::database& database_;
    api::statement_handle handle_{};
};

// The rules of the metadata (nt-tsurugi-internal#238): the keys are output columns without duplicates, and
// unicast has no sort keys.
void validate_keys(dds_distribution_metadata const& metadata, std::size_t field_count) {
    std::vector<bool> partition(field_count);
    for (auto column : metadata.partition_columns) {
        if (column >= field_count) {
            throw std::invalid_argument("DDS partition column is outside query output");
        }
        if (partition[column]) {
            throw std::invalid_argument("DDS partition column is duplicated");
        }
        partition[column] = true;
    }
    if (metadata.partition_columns.empty() && !metadata.sort_keys.empty()) {
        throw std::invalid_argument("DDS unicast cannot have sort keys");
    }
    std::vector<bool> sort(field_count);
    for (auto const& key : metadata.sort_keys) {
        if (key.column >= field_count) {
            throw std::invalid_argument("DDS sort column is outside query output");
        }
        if (sort[key.column]) {
            throw std::invalid_argument("DDS sort column is duplicated");
        }
        sort[key.column] = true;
    }
}

}  // namespace

class jogasaki_dds_runtime::impl {
public:
    impl() = default;

private:
    friend class jogasaki_dds_runtime;

    std::shared_ptr<api::database> database_{};
    dds_distribution_analyzer analyzer_{};
    dds_transfer_factory transfer_factory_{};
    dds_analysis_reporter analysis_reporter_{};
    dds_result_reporter result_reporter_{};
    dds_execution_event_listener* listener_{};

    std::unique_ptr<api::executable_statement> statement_{};
    std::shared_ptr<arrow::Schema> schema_{};
    api::transaction_handle transaction_{};
    std::shared_ptr<dds_transfer> transfer_{};
    std::shared_ptr<dds_arrow_channel> channel_{};
    std::atomic_bool cancelled_{};

    void fail(std::string message) const noexcept {
        if (listener_ != nullptr) {
            listener_->fail(std::move(message));
        }
    }

    void notify(dds_execution_event event) const noexcept {
        if (listener_ != nullptr) {
            listener_->notify(event);
        }
    }

    void release_transaction() noexcept {
        if (!transaction_) {
            return;
        }
        (void) database_->destroy_transaction(transaction_);
        transaction_ = {};
    }
};

jogasaki_dds_runtime::jogasaki_dds_runtime(
    std::shared_ptr<api::database> database,
    dds_distribution_analyzer analyzer,
    dds_transfer_factory transfer_factory,
    dds_analysis_reporter analysis_reporter,
    dds_result_reporter result_reporter) :
    impl_(std::make_shared<impl>())
{
    if (!database || !analyzer || !transfer_factory || !analysis_reporter || !result_reporter) {
        throw std::invalid_argument("Jogasaki DDS runtime requires all dependencies");
    }
    impl_->database_ = std::move(database);
    impl_->analyzer_ = std::move(analyzer);
    impl_->transfer_factory_ = std::move(transfer_factory);
    impl_->analysis_reporter_ = std::move(analysis_reporter);
    impl_->result_reporter_ = std::move(result_reporter);
}

jogasaki_dds_runtime::~jogasaki_dds_runtime() = default;

void jogasaki_dds_runtime::event_listener(dds_execution_event_listener* listener) noexcept {
    dds_execution_runtime::event_listener(listener);
    impl_->listener_ = listener;
}

void jogasaki_dds_runtime::analyze(dds_analysis_request const& request) noexcept {
    try {
        auto compiled = impl_->analyzer_(request);
        if (compiled.query.empty() || compiled.distribution.destination.empty()) {
            throw std::invalid_argument("DDS compiler returned an incomplete distribution descriptor");
        }

        api::statement_handle prepared{};
        auto result = impl_->database_->prepare(compiled.query, prepared);
        if (result != status::ok) {
            throw std::runtime_error(diagnostic(result, "DDS SQL prepare failed"));
        }
        prepared_statement_guard guard{*impl_->database_, prepared};
        auto parameters = std::shared_ptr<api::parameter_set>{api::create_parameter_set()};
        std::unique_ptr<api::executable_statement> statement{};
        result = impl_->database_->resolve(
            prepared,
            takatori::util::maybe_shared_ptr<api::parameter_set const>{parameters},
            statement);
        if (result != status::ok || !statement || statement->meta() == nullptr) {
            throw std::runtime_error(diagnostic(result, "DDS SQL resolve requires query output"));
        }

        auto schema = create_dds_arrow_schema(*statement->meta(), request.type_conversion);
        validate_keys(compiled.distribution, statement->meta()->field_count());

        compiled.distribution.serialized_schema = serialize_dds_arrow_schema(*schema);
        impl_->statement_ = std::move(statement);
        impl_->schema_ = std::move(schema);
        if (impl_->listener_ != nullptr) {
            impl_->listener_->analysis_succeeded(std::move(compiled.distribution));
        }
    } catch (std::exception const& exception) {
        impl_->fail(exception.what());
    } catch (...) {
        impl_->fail("unexpected DDS analysis failure");
    }
}

void jogasaki_dds_runtime::report_analysis(dds_distribution_metadata const& metadata) noexcept {
    try {
        impl_->analysis_reporter_(metadata);
    } catch (...) {
        impl_->fail("DDS analysis response failed");
    }
}

void jogasaki_dds_runtime::begin_transaction(dds_transaction_options const& transaction_options) noexcept {
    auto type = transaction_options.type;
    if (type != transaction_type_kind::occ && type != transaction_type_kind::ltx && type != transaction_type_kind::rtx) {
        impl_->fail("DDS transaction type is invalid");
        return;
    }
    impl_->cancelled_.store(false);
    auto state = impl_;
    try {
        impl_->database_->create_transaction_async(
            [state](api::transaction_handle transaction, status result, std::string_view message) {
                if (result != status::ok || !transaction) {
                    state->fail(diagnostic(result, message));
                    return;
                }
                state->transaction_ = transaction;
                state->notify(dds_execution_event::transaction_started);
            },
            api::transaction_option{
                type,
                transaction_options.write_preserves,
                transaction_options.label,
                transaction_options.read_areas_inclusive,
                transaction_options.read_areas_exclusive,
                transaction_options.modifies_definitions,
                transaction_options.scan_parallel,
            });
    } catch (std::exception const& exception) {
        impl_->fail(exception.what());
    }
}

void jogasaki_dds_runtime::prepare_transfer(
    std::string_view transfer_ticket,
    dds_distribution_metadata const&) noexcept
{
    try {
        impl_->transfer_ = impl_->transfer_factory_(transfer_ticket);
        if (!impl_->transfer_) {
            throw std::runtime_error("DDS scratchpad transfer is unavailable");
        }
        impl_->channel_ = std::make_shared<dds_arrow_channel>(
            impl_->schema_,
            impl_->transfer_,
            impl_->cancelled_);
        impl_->notify(dds_execution_event::transfer_prepared);
    } catch (std::exception const& exception) {
        impl_->fail(exception.what());
    } catch (...) {
        impl_->fail("unexpected DDS transfer preparation failure");
    }
}

void jogasaki_dds_runtime::start_execution(dds_user const& user) noexcept {
    if (!impl_->transaction_ || !impl_->statement_ || !impl_->channel_) {
        impl_->fail("DDS execution resources are incomplete");
        return;
    }
    try {
        auto* database = dynamic_cast<api::impl::database*>(impl_->database_.get());
        if (database == nullptr) {
            throw std::invalid_argument("DDS execution requires a Jogasaki database implementation");
        }
        auto transaction = database->find_transaction(impl_->transaction_);
        if (!transaction) {
            throw std::runtime_error("DDS transaction is unavailable");
        }
        auto state = impl_;
        auto accepted = executor::execute_async_on_channel(
            *database,
            std::move(transaction),
            takatori::util::maybe_shared_ptr<api::executable_statement>{impl_->statement_.get()},
            takatori::util::maybe_shared_ptr<executor::io::record_channel>{impl_->channel_},
            [state](
                status result,
                std::shared_ptr<error::error_info> const& error,
                std::shared_ptr<request_statistics> const&) {
                if (result != status::ok) {
                    state->fail(diagnostic(result, error ? error->message() : std::string_view{}));
                    return;
                }
                state->notify(dds_execution_event::execution_succeeded);
            },
            request_info{
                0,
                create_dds_request_source(user),
                // the executor stops the query at its cancellation checks when the job is cancelled
                create_dds_response_source(std::shared_ptr<std::atomic_bool const>{state, &state->cancelled_})},
            false);
        if (!accepted) {
            throw std::runtime_error("DDS SQL execution was not accepted");
        }
    } catch (std::exception const& exception) {
        impl_->fail(exception.what());
    } catch (...) {
        impl_->fail("unexpected DDS SQL execution failure");
    }
}

void jogasaki_dds_runtime::finish_transfer() noexcept {
    try {
        impl_->channel_->finish();
        impl_->transfer_->finish();
        impl_->notify(dds_execution_event::final_response_succeeded);
    } catch (std::exception const& exception) {
        impl_->fail(exception.what());
    } catch (...) {
        impl_->fail("unexpected DDS transfer completion failure");
    }
}

void jogasaki_dds_runtime::request_commit() noexcept {
    auto state = impl_;
    impl_->transaction_.commit_async([state](status result, std::shared_ptr<api::error_info> const& error) {
        auto message = error ? std::string{error->message()} : std::string{};
        state->release_transaction();
        if (result != status::ok) {
            state->fail(diagnostic(result, message));
            return;
        }
        state->notify(dds_execution_event::commit_succeeded);
    });
}

void jogasaki_dds_runtime::stop() noexcept {
    impl_->cancelled_.store(true);
}

void jogasaki_dds_runtime::close_transfer() noexcept {
    impl_->channel_.reset();
    if (impl_->transfer_) {
        impl_->transfer_->close();
        impl_->transfer_.reset();
    }
}

void jogasaki_dds_runtime::request_abort() noexcept {
    if (impl_->transaction_) {
        (void) impl_->transaction_.abort_transaction();
        impl_->release_transaction();
    }
}

void jogasaki_dds_runtime::report(dds_execution_result result, std::string_view diagnostic_text) noexcept {
    try {
        impl_->result_reporter_(result, diagnostic_text);
    } catch (...) {
        // The terminal result has already been determined; reporting failure must not restart cleanup.
        return;
    }
}

}  // namespace jogasaki::dispatch
