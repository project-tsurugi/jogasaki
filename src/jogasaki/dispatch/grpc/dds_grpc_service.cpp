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
#include "dds_grpc_service.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <glog/logging.h>

#include <jogasaki/api/database.h>
#include <jogasaki/dispatch/dds_execution_driver.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/proto/dispatch/common.pb.h>
#include <jogasaki/proto/sql/request.pb.h>

namespace jogasaki::dispatch::grpc_adapter {

namespace control = ::tsurugi::dispatch::control::v1;
namespace shared = ::tsurugi::dispatch::experimental::v1;
namespace sql_request = ::jogasaki::proto::sql::request;

namespace {

using configuration = dds_grpc_service::configuration;

/**
 * @brief receives the results of one job
 */
class job_observer {
public:
    job_observer() = default;
    virtual ~job_observer() = default;
    job_observer(job_observer const&) = delete;
    job_observer& operator=(job_observer const&) = delete;
    job_observer(job_observer&&) = delete;
    job_observer& operator=(job_observer&&) = delete;

    virtual void analyzed(dds_distribution_metadata const& metadata) = 0;
    virtual void finished(dds_execution_result result, std::string_view diagnostic) = 0;
};

class job;

/**
 * @brief forwards runtime events to the job thread
 */
class job_listener final : public dds_execution_event_listener {
public:
    explicit job_listener(job& owner) noexcept : owner_(owner) {}

    void analysis_succeeded(dds_distribution_metadata metadata) noexcept override;
    void notify(dds_execution_event event) noexcept override;
    void fail(std::string diagnostic) noexcept override;

private:
    job& owner_;
};

/**
 * @brief runtime decorator that records outstanding asynchronous runtime operations
 * @details The job thread must outlive the asynchronous completion callbacks of the runtime.
 */
class tracking_runtime final : public dds_execution_runtime {
public:
    tracking_runtime(job& owner, std::unique_ptr<jogasaki_dds_runtime> runtime) noexcept :
        owner_(owner),
        runtime_(std::move(runtime))
    {}

    void event_listener(dds_execution_event_listener*) noexcept override {
        // The driver registers itself here, but runtime events are delivered through the job thread.
    }
    void analyze(dds_analysis_request const& request) noexcept override;
    void report_analysis(dds_distribution_metadata const& metadata) noexcept override;
    void begin_transaction(dds_transaction_options const& transaction_options) noexcept override;
    void prepare_transfer(std::string_view transfer_ticket, dds_distribution_metadata const& metadata) noexcept override;
    void start_execution(dds_user const& user) noexcept override;
    void finish_transfer() noexcept override;
    void request_commit() noexcept override;
    void stop() noexcept override;
    void close_transfer() noexcept override;
    void request_abort() noexcept override;
    void report(dds_execution_result result, std::string_view diagnostic) noexcept override;

    [[nodiscard]] jogasaki_dds_runtime& runtime() const noexcept {
        return *runtime_;
    }

private:
    job& owner_;
    std::unique_ptr<jogasaki_dds_runtime> runtime_;
};

/**
 * @brief executes one job on a dedicated thread
 * @details All driver and runtime calls run on the job thread, so they are serialized as the driver requires.
 */
class job final {
public:
    job(std::shared_ptr<configuration const> config, std::weak_ptr<job_observer> observer) :
        config_(std::move(config)),
        observer_(std::move(observer)),
        cancellation_(std::make_shared<dds_transfer_cancellation>())
    {}

    ~job() = default;
    job(job const&) = delete;
    job& operator=(job const&) = delete;
    job(job&&) = delete;
    job& operator=(job&&) = delete;

    static void start(std::shared_ptr<job> const& self) {
        std::thread([self] { self->run(); }).detach();
    }

    void analyze(dds_analysis_request request) {
        post([this, request = std::move(request)]() mutable { do_analyze(std::move(request)); });
    }

    void execute(dds_execution_request request) {
        post([this, request = std::move(request)]() mutable {
            if (driver_ && !driver_->execute(std::move(request))) {
                driver_->fail("DDS execution was requested in an invalid state");
            }
        });
    }

    /**
     * @brief requests cancellation
     * @details This wakes a blocked transfer immediately, and then cancels the driver on the job thread.
     */
    void cancel() {
        cancellation_->cancel();
        post([this] {
            if (driver_) {
                driver_->cancel();
            } else if (!finished_) {
                finish(dds_execution_result::cancelled, {});
            }
        });
    }

    void post(std::function<void()> task, bool async_completion = false) {
        {
            std::lock_guard lock{mutex_};
            if (async_completion && pending_ > 0) {
                --pending_;
            }
            tasks_.push_back(std::move(task));
        }
        condition_.notify_one();
    }

    /**
     * @brief records an asynchronous runtime operation started on the job thread
     */
    void begin_async() noexcept {
        ++pending_;
    }

    [[nodiscard]] bool on_job_thread() const noexcept {
        return std::this_thread::get_id() == thread_id_;
    }

    [[nodiscard]] bool in_sync_call() const noexcept {
        return on_job_thread() && sync_call_depth_ > 0;
    }

    void enter_sync_call() noexcept {
        ++sync_call_depth_;
    }

    void exit_sync_call() noexcept {
        --sync_call_depth_;
    }

    [[nodiscard]] dds_execution_driver* driver() const noexcept {
        return driver_.get();
    }

    void finish(dds_execution_result result, std::string_view diagnostic) {
        finished_ = true;
        if (auto observer = observer_.lock()) {
            observer->finished(result, diagnostic);
        }
    }

    void analyzed(dds_distribution_metadata const& metadata) {
        if (auto observer = observer_.lock()) {
            observer->analyzed(metadata);
        }
    }

private:
    std::shared_ptr<configuration const> config_;
    std::weak_ptr<job_observer> observer_;
    std::shared_ptr<dds_transfer_cancellation> cancellation_;

    std::mutex mutex_{};
    std::condition_variable condition_{};
    std::deque<std::function<void()>> tasks_{};
    std::atomic_size_t pending_{};

    // accessed only on the job thread
    std::thread::id thread_id_{};
    std::size_t sync_call_depth_{};
    bool finished_{};
    std::unique_ptr<job_listener> listener_{};
    std::unique_ptr<tracking_runtime> runtime_{};
    std::unique_ptr<dds_execution_driver> driver_{};

    [[nodiscard]] bool terminal() const noexcept {
        if (!driver_) {
            return finished_;
        }
        auto status = driver_->status();
        return status == dds_execution_status::succeeded
            || status == dds_execution_status::failed
            || status == dds_execution_status::cancelled;
    }

    void run() {
        thread_id_ = std::this_thread::get_id();
        while (true) {
            std::function<void()> task{};
            {
                std::unique_lock lock{mutex_};
                condition_.wait(lock, [this] {
                    return !tasks_.empty() || (terminal() && pending_ == 0);
                });
                if (tasks_.empty()) {
                    break;
                }
                task = std::move(tasks_.front());
                tasks_.pop_front();
            }
            task();
        }
        driver_.reset();
        runtime_.reset();
        listener_.reset();
    }

    void do_analyze(dds_analysis_request request) {
        if (driver_ || finished_) {
            return;
        }
        std::shared_ptr<api::database> database{};
        try {
            database = config_->database();
        } catch (...) {
            database.reset();
        }
        if (!database) {
            finish(dds_execution_result::failed, "database is not running");
            return;
        }
        try {
            auto opener = config_->transfer;
            auto cancellation = cancellation_;
            listener_ = std::make_unique<job_listener>(*this);
            auto runtime = std::make_unique<jogasaki_dds_runtime>(
                std::move(database),
                config_->analyzer,
                [opener, cancellation](std::string_view ticket) { return opener(ticket, cancellation); },
                [this](dds_distribution_metadata const& metadata) { analyzed(metadata); },
                [this](dds_execution_result result, std::string_view diagnostic) { finish(result, diagnostic); });
            runtime->event_listener(listener_.get());
            runtime_ = std::make_unique<tracking_runtime>(*this, std::move(runtime));
            driver_ = std::make_unique<dds_execution_driver>(*runtime_);
        } catch (std::exception const& e) {
            finish(dds_execution_result::failed, e.what());
            return;
        }
        if (!driver_->analyze(std::move(request))) {
            driver_->fail("DDS analysis was requested in an invalid state");
        }
    }
};

/**
 * @brief marks a synchronous runtime call on the job thread
 */
class sync_call_scope {
public:
    explicit sync_call_scope(job& owner) noexcept : owner_(owner) {
        owner_.enter_sync_call();
    }
    ~sync_call_scope() {
        owner_.exit_sync_call();
    }
    sync_call_scope(sync_call_scope const&) = delete;
    sync_call_scope& operator=(sync_call_scope const&) = delete;
    sync_call_scope(sync_call_scope&&) = delete;
    sync_call_scope& operator=(sync_call_scope&&) = delete;

private:
    job& owner_;
};

void job_listener::analysis_succeeded(dds_distribution_metadata metadata) noexcept {
    bool async = !owner_.in_sync_call();
    try {
        owner_.post([this, metadata = std::move(metadata)]() mutable {
            if (auto* driver = owner_.driver(); driver != nullptr) {
                driver->analysis_succeeded(std::move(metadata));
            }
        }, async);
    } catch (...) {
        // the job thread cannot be notified; the scheduler detects it by the control stream
        return;
    }
}

void job_listener::notify(dds_execution_event event) noexcept {
    bool async = !owner_.in_sync_call();
    try {
        owner_.post([this, event] {
            if (auto* driver = owner_.driver(); driver != nullptr) {
                driver->notify(event);
            }
        }, async);
    } catch (...) {
        // the job thread cannot be notified; the scheduler detects it by the control stream
        return;
    }
}

void job_listener::fail(std::string diagnostic) noexcept {
    bool async = !owner_.in_sync_call();
    try {
        owner_.post([this, diagnostic = std::move(diagnostic)]() mutable {
            if (auto* driver = owner_.driver(); driver != nullptr) {
                driver->fail(std::move(diagnostic));
            }
        }, async);
    } catch (...) {
        // the job thread cannot be notified; the scheduler detects it by the control stream
        return;
    }
}

void tracking_runtime::analyze(dds_analysis_request const& request) noexcept {
    sync_call_scope scope{owner_};
    runtime_->analyze(request);
}

void tracking_runtime::report_analysis(dds_distribution_metadata const& metadata) noexcept {
    sync_call_scope scope{owner_};
    runtime_->report_analysis(metadata);
}

void tracking_runtime::begin_transaction(dds_transaction_options const& transaction_options) noexcept {
    owner_.begin_async();
    runtime_->begin_transaction(transaction_options);
}

void tracking_runtime::prepare_transfer(
    std::string_view transfer_ticket,
    dds_distribution_metadata const& metadata) noexcept {
    sync_call_scope scope{owner_};
    runtime_->prepare_transfer(transfer_ticket, metadata);
}

void tracking_runtime::start_execution(dds_user const& user) noexcept {
    owner_.begin_async();
    runtime_->start_execution(user);
}

void tracking_runtime::finish_transfer() noexcept {
    sync_call_scope scope{owner_};
    runtime_->finish_transfer();
}

void tracking_runtime::request_commit() noexcept {
    owner_.begin_async();
    runtime_->request_commit();
}

void tracking_runtime::stop() noexcept {
    sync_call_scope scope{owner_};
    runtime_->stop();
}

void tracking_runtime::close_transfer() noexcept {
    sync_call_scope scope{owner_};
    runtime_->close_transfer();
}

void tracking_runtime::request_abort() noexcept {
    sync_call_scope scope{owner_};
    runtime_->request_abort();
}

void tracking_runtime::report(dds_execution_result result, std::string_view diagnostic) noexcept {
    sync_call_scope scope{owner_};
    runtime_->report(result, diagnostic);
}

bool is_blank(std::string_view text) noexcept {
    return std::all_of(text.begin(), text.end(), [](char c) {
        return std::isspace(static_cast<unsigned char>(c)) != 0;
    });
}

// The options are the same as those of the existing SQL service, except that the default type is RTX.
bool from_wire(sql_request::TransactionOption const& wire, dds_transaction_options& result) {
    switch (wire.type()) {
        case sql_request::TRANSACTION_TYPE_UNSPECIFIED:
        case sql_request::READ_ONLY: result.type = transaction_type_kind::rtx; break;
        case sql_request::SHORT: result.type = transaction_type_kind::occ; break;
        case sql_request::LONG: result.type = transaction_type_kind::ltx; break;
        default: return false;
    }
    result.label = wire.label();
    result.modifies_definitions = wire.modifies_definitions();
    for (auto const& table : wire.write_preserves()) {
        result.write_preserves.emplace_back(table.table_name());
    }
    for (auto const& table : wire.inclusive_read_areas()) {
        result.read_areas_inclusive.emplace_back(table.table_name());
    }
    for (auto const& table : wire.exclusive_read_areas()) {
        result.read_areas_exclusive.emplace_back(table.table_name());
    }
    if (wire.scan_parallel_opt_case() == sql_request::TransactionOption::kScanParallel) {
        if (wire.scan_parallel() < 0) {
            return false;
        }
        result.scan_parallel = static_cast<std::uint32_t>(wire.scan_parallel());
    }
    return true;
}

bool from_wire(shared::TypeConversionOptions const& wire, dds_type_conversion& result) {
    switch (wire.character_field_type()) {
        case shared::TypeConversionOptions::CHARACTER_FIELD_TYPE_UNSPECIFIED:
        case shared::TypeConversionOptions::CHARACTER_FIELD_TYPE_STRING:
            result.character_field_type = dds_character_field_type::string;
            break;
        case shared::TypeConversionOptions::CHARACTER_FIELD_TYPE_FIXED_SIZE_BINARY:
            result.character_field_type = dds_character_field_type::fixed_size_binary;
            break;
        default: return false;
    }
    switch (wire.timestamp_unit()) {
        case shared::TypeConversionOptions::TIMESTAMP_UNIT_UNSPECIFIED:
        case shared::TypeConversionOptions::TIMESTAMP_UNIT_NANOSECOND:
            result.timestamp_unit = dds_timestamp_unit::nanosecond;
            break;
        case shared::TypeConversionOptions::TIMESTAMP_UNIT_MICROSECOND:
            result.timestamp_unit = dds_timestamp_unit::microsecond;
            break;
        case shared::TypeConversionOptions::TIMESTAMP_UNIT_MILLISECOND:
            result.timestamp_unit = dds_timestamp_unit::millisecond;
            break;
        default: return false;
    }
    return true;
}

shared::Metadata to_wire(dds_distribution_metadata const& metadata) {
    shared::Metadata result{};
    result.set_arrow_schema(metadata.serialized_schema);
    for (auto column : metadata.partition_columns) {
        result.add_partition_columns(static_cast<std::uint32_t>(column));
    }
    for (auto const& key : metadata.sort_keys) {
        auto* out = result.add_sort_keys();
        out->set_column(static_cast<std::uint32_t>(key.column));
        out->set_direction(
            key.ascending ? shared::Metadata::SortKey::DIRECTION_ASC : shared::Metadata::SortKey::DIRECTION_DESC);
        // L2: the null order is always unspecified (the smallest value) for now.
        out->set_null_order(shared::Metadata::SortKey::NULL_ORDER_UNSPECIFIED);
    }
    return result;
}

/**
 * @brief the result of authenticating the client of a control stream
 */
struct authentication {
    std::optional<dds_user> user{};
    std::string error{"Open is required first"};
};

/**
 * @brief one control stream, which handles one job
 * @details This uses the callback gRPC API: the reactions run on gRPC threads, and the job thread runs the job.
 * The stream ends with OK after the terminal response, or with an error status and no terminal response (L3).
 * The callback API can finish the stream while a read is outstanding, so a failure of the SQL analysis or of
 * the execution ends the stream at once, without waiting for the peer to close its sending side.
 *
 * The next operation is decided with the lock and started without it, because gRPC may run a reaction inside
 * StartRead(), StartWrite() or Finish(). The object keeps itself alive until OnDone().
 */
class session final : public dds_control_reactor, public job_observer {
public:
    explicit session(std::shared_ptr<configuration const> config) : config_(std::move(config)) {}

    /**
     * @brief starts serving a new control stream
     * @return the reactor of the stream, which deletes itself when the stream is done
     */
    static dds_control_reactor* start(std::shared_ptr<configuration const> const& config) {
        auto self = std::make_shared<session>(config);
        self->job_ = std::make_shared<job>(config, self);
        job::start(self->job_);
        self->self_ = self;
        self->StartRead(&self->request_);
        return self.get();
    }

    void analyzed(dds_distribution_metadata const& metadata) override {
        std::unique_lock lock{mutex_};
        if (!final_status_ && phase_ == phase::analyzing) {
            destination_ = metadata.destination;
            phase_ = phase::analyzed;
            control::DispatchMessage out{};
            *out.mutable_analyzed()->mutable_metadata() = to_wire(metadata);
            out.mutable_analyzed()->add_destinations(metadata.destination);
            send_locked(std::move(out));
        }
        proceed(lock);
    }

    void finished(dds_execution_result result, std::string_view diagnostic) override {
        std::unique_lock lock{mutex_};
        if (!final_status_) {
            control::DispatchMessage out{};
            if (result == dds_execution_result::succeeded) {
                out.mutable_complete();
                terminal_locked(std::move(out));
            } else if (explicit_cancel_ || result == dds_execution_result::cancelled) {
                out.mutable_cancelled();
                terminal_locked(std::move(out));
            } else {
                // L3: a failure during the SQL analysis is an analysis failure, and a later one is an execution failure
                end_locked({
                    phase_ == phase::analyzing ? ::grpc::StatusCode::FAILED_PRECONDITION : ::grpc::StatusCode::ABORTED,
                    diagnostic.empty() ? std::string{"data dispatch failed"} : std::string{diagnostic},
                });
            }
        }
        proceed(lock);
    }

    void OnReadDone(bool ok) override {
        if (!ok) {
            // the peer closed its sending side, or the stream failed
            std::unique_lock lock{mutex_};
            abandon_locked("control stream closed");
            proceed(lock);
            return;
        }
        // authentication may take time (e.g. a request to the authentication server), so do it without the lock
        auto authenticated = first_ && request_.has_open() ? authenticate(request_.open()) : authentication{};
        first_ = false;
        std::unique_lock lock{mutex_};
        if (!final_status_) {
            authentication_ = std::move(authenticated);
            handle_locked(request_);
        }
        // the stream is finished soon if it has the final status, so the rest of the requests are not read
        starting_read_ = !final_status_;
        bool read = starting_read_;
        proceed(lock);
        if (!read) {
            return;
        }
        StartRead(&request_);
        lock.lock();
        starting_read_ = false;
        proceed(lock);
    }

    void OnWriteDone(bool ok) override {
        std::unique_lock lock{mutex_};
        writing_ = false;
        if (!ok) {
            output_.clear();
            abandon_locked("control stream closed");
        }
        proceed(lock);
    }

    void OnCancel() override {
        std::unique_lock lock{mutex_};
        abandon_locked("control stream cancelled");
        proceed(lock);
    }

    void OnDone() override {
        // may destroy this object
        auto self = std::move(self_);
    }

private:
    enum class phase {
        opening,
        opened,
        analyzing,
        analyzed,
        executing,
    };

    // keep only this many responses queued; a peer that does not read is disconnected
    static constexpr std::size_t max_output = 8;

    std::shared_ptr<configuration const> config_;
    std::shared_ptr<job> job_{};
    std::shared_ptr<session> self_{};  // released by OnDone()

    // accessed only by OnReadDone(); gRPC does not run two of them at a time
    bool first_{true};
    control::SchedulerMessage request_{};

    std::mutex mutex_{};
    std::deque<control::DispatchMessage> output_{};
    control::DispatchMessage response_{};  // the response being written
    phase phase_{phase::opening};
    std::string job_id_{};
    std::string destination_{};
    authentication authentication_{};
    dds_user user_{};
    bool explicit_cancel_{};
    bool writing_{};        // a write is started and OnWriteDone() is not called yet
    bool starting_read_{};  // OnReadDone() is about to start the next read
    bool finished_{};       // Finish() is called
    // how the stream ends; no more response is queued once this is set
    std::optional<::grpc::Status> final_status_{};

    [[nodiscard]] authentication authenticate(control::Open const& open) const {
        using credential_kind = dds_credential_kind;
        auto const& options = open.credential();
        auto kind = credential_kind::none;
        std::string_view credential{};
        switch (options.credential_opt_case()) {
            case shared::Credential::kEncryptedCredential:
                kind = credential_kind::encrypted;
                credential = options.encrypted_credential();
                break;
            case shared::Credential::kRememberMeCredential:
                kind = credential_kind::remember_me;
                credential = options.remember_me_credential();
                break;
            case shared::Credential::CREDENTIAL_OPT_NOT_SET:
                break;
        }
        try {
            if (auto user = config_->authenticator(kind, credential); user) {
                return {std::move(user), {}};
            }
            return {std::nullopt, kind == credential_kind::none ? "credential is required" : "credential is incorrect"};
        } catch (std::exception const& e) {
            return {std::nullopt, std::string{"authentication failed: "} + e.what()};
        }
    }

    /**
     * @brief starts the next write, or finishes the stream if everything is written
     * @param lock the lock of mutex_, which is released on return
     */
    void proceed(std::unique_lock<std::mutex>& lock) {
        if (finished_ || writing_) {
            lock.unlock();
            return;
        }
        if (!output_.empty()) {
            response_ = std::move(output_.front());
            output_.pop_front();
            writing_ = true;
            lock.unlock();
            StartWrite(&response_);
            return;
        }
        if (final_status_ && !starting_read_) {
            finished_ = true;
            auto status = *final_status_;
            lock.unlock();
            Finish(status);
            return;
        }
        lock.unlock();
    }

    void handle_locked(control::SchedulerMessage const& message) {
        if (phase_ == phase::opening) {
            open_locked(message);
            return;
        }
        switch (message.body_case()) {
            case control::SchedulerMessage::kHeartbeat: {
                control::DispatchMessage out{};
                out.mutable_heartbeat_ack()->set_sequence(message.heartbeat().sequence());
                send_locked(std::move(out));
                return;
            }
            case control::SchedulerMessage::kCancel:
                explicit_cancel_ = true;
                job_->cancel();
                return;
            case control::SchedulerMessage::kAnalyze:
                analyze_locked(message.analyze());
                return;
            case control::SchedulerMessage::kExecute:
                if (explicit_cancel_) {
                    return;
                }
                if (phase_ != phase::analyzed) {
                    reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid request order");
                    return;
                }
                execute_locked(message.execute());
                return;
            case control::SchedulerMessage::kOpen:
            case control::SchedulerMessage::BODY_NOT_SET:
                reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid request order");
                return;
        }
    }

    void open_locked(control::SchedulerMessage const& message) {
        auto const& open = message.open();
        if (message.body_case() != control::SchedulerMessage::kOpen
            || open.job_id().empty() || open.scheduler_id().empty()) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "Open is required first");
            return;
        }
        if (!authentication_.user) {
            reject_locked(::grpc::StatusCode::UNAUTHENTICATED, authentication_.error);
            return;
        }
        user_ = std::move(*authentication_.user);
        job_id_ = open.job_id();
        phase_ = phase::opened;
        control::DispatchMessage out{};
        out.mutable_accepted();
        send_locked(std::move(out));
    }

    void analyze_locked(control::Analyze const& request) {
        if (explicit_cancel_) {
            return;
        }
        if (phase_ != phase::opened) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid request order");
            return;
        }
        if (is_blank(request.sql())) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "SQL is empty");
            return;
        }
        dds_analysis_request analysis{};
        analysis.sql = request.sql();
        if (!from_wire(request.type_conversion(), analysis.type_conversion)) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid type conversion options");
            return;
        }
        phase_ = phase::analyzing;
        job_->analyze(std::move(analysis));
    }

    void execute_locked(control::Execute const& request) {
        auto const& ticket = request.ticket();
        // L3: the job ID and the destination must match; the other fields are passed to the scratchpad as they are
        if (!request.has_ticket() || ticket.job_id() != job_id_ || ticket.destination() != destination_
            || ticket.endpoint().empty()) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid transfer ticket");
            return;
        }
        dds_execution_request execution{};
        if (!from_wire(request.transaction(), execution.transaction_options)) {
            reject_locked(::grpc::StatusCode::INVALID_ARGUMENT, "invalid transaction options");
            return;
        }
        phase_ = phase::executing;
        execution.transfer_ticket = ticket.SerializeAsString();
        execution.user = user_;
        job_->execute(std::move(execution));
    }

    void send_locked(control::DispatchMessage message) {
        if (final_status_) {
            return;
        }
        // keep only the latest unsent heartbeat response
        if (message.has_heartbeat_ack() && !output_.empty() && output_.back().has_heartbeat_ack()) {
            output_.back() = std::move(message);
            return;
        }
        if (output_.size() >= max_output) {
            VLOG_LP(log_info) << "data dispatch control stream is not read by the peer";
            abandon_locked("control stream is not read by the peer");
            return;
        }
        output_.push_back(std::move(message));
    }

    /**
     * @brief queues the terminal response, and ends the stream normally after it
     */
    void terminal_locked(control::DispatchMessage message) {
        send_locked(std::move(message));
        end_locked(::grpc::Status::OK);
    }

    /**
     * @brief ends the stream with the status after the queued responses (L3: errors are reported by the status)
     */
    void end_locked(::grpc::Status status) {
        if (!final_status_) {
            final_status_ = std::move(status);
        }
    }

    /**
     * @brief rejects a request: cancels the job, and ends the stream with the error status
     */
    void reject_locked(::grpc::StatusCode code, std::string_view message) {
        if (final_status_) {
            return;
        }
        job_->cancel();
        end_locked({code, std::string{message}});
    }

    /**
     * @brief gives up the stream that the peer left: cancels the job, and drops the responses not written yet
     */
    void abandon_locked(std::string_view message) {
        if (final_status_) {
            return;
        }
        job_->cancel();
        output_.clear();
        end_locked({::grpc::StatusCode::CANCELLED, std::string{message}});
    }
};

}  // namespace

dds_grpc_service::dds_grpc_service(
    std::string dds_id,
    dds_database_provider database,
    dds_distribution_analyzer analyzer,
    dds_transfer_opener transfer,
    dds_authenticator authenticator) {
    if (dds_id.empty() || !database || !analyzer || !transfer || !authenticator) {
        throw std::invalid_argument("data dispatch service requires an ID, database, analyzer, transfer, and authenticator");
    }
    configuration_ = std::make_shared<configuration const>(configuration{
        std::move(dds_id),
        std::move(database),
        std::move(analyzer),
        std::move(transfer),
        std::move(authenticator),
    });
}

std::optional<dds_user> dds_without_authentication(dds_credential_kind, std::string_view) {
    return dds_user{};
}

dds_control_reactor* dds_grpc_service::Run(dds_control_context*) {
    return session::start(configuration_);
}

}  // namespace jogasaki::dispatch::grpc_adapter
