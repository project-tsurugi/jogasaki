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
#include <chrono>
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

namespace jogasaki::dispatch::grpc_adapter {

namespace control = ::tsurugi::dispatch::control::v1;
namespace shared = ::tsurugi::dispatch::experimental::v1;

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

bool from_wire(shared::TransactionOptions const& wire, dds_transaction_options& result) {
    switch (wire.type()) {
        case shared::TransactionOptions::TYPE_UNSPECIFIED:
        case shared::TransactionOptions::RTX: result.type = transaction_type_kind::rtx; break;
        case shared::TransactionOptions::OCC: result.type = transaction_type_kind::occ; break;
        case shared::TransactionOptions::LTX: result.type = transaction_type_kind::ltx; break;
        default: return false;
    }
    result.label = wire.label();
    result.read_areas_inclusive.assign(wire.read_areas_inclusive().begin(), wire.read_areas_inclusive().end());
    result.read_areas_exclusive.assign(wire.read_areas_exclusive().begin(), wire.read_areas_exclusive().end());
    if (wire.scan_parallel() != 0) {
        result.scan_parallel = wire.scan_parallel();
    }
    return true;
}

bool from_wire(shared::TypeConversionOptions::SqlType wire, api::field_type_kind& result) {
    using kind = api::field_type_kind;
    switch (wire) {
        case shared::TypeConversionOptions::INT4: result = kind::int4; return true;
        case shared::TypeConversionOptions::INT8: result = kind::int8; return true;
        case shared::TypeConversionOptions::FLOAT4: result = kind::float4; return true;
        case shared::TypeConversionOptions::FLOAT8: result = kind::float8; return true;
        case shared::TypeConversionOptions::CHARACTER: result = kind::character; return true;
        case shared::TypeConversionOptions::OCTET: result = kind::octet; return true;
        default: return false;
    }
}

bool from_wire(shared::TypeConversionOptions::ArrowType wire, dds_arrow_type& result) {
    switch (wire) {
        case shared::TypeConversionOptions::ARROW_TYPE_UNSPECIFIED: result = dds_arrow_type::unspecified; return true;
        case shared::TypeConversionOptions::INT32: result = dds_arrow_type::int32; return true;
        case shared::TypeConversionOptions::INT64: result = dds_arrow_type::int64; return true;
        case shared::TypeConversionOptions::FLOAT32: result = dds_arrow_type::float32; return true;
        case shared::TypeConversionOptions::FLOAT64: result = dds_arrow_type::float64; return true;
        case shared::TypeConversionOptions::UTF8: result = dds_arrow_type::utf8; return true;
        case shared::TypeConversionOptions::LARGE_UTF8: result = dds_arrow_type::large_utf8; return true;
        case shared::TypeConversionOptions::BINARY: result = dds_arrow_type::binary; return true;
        case shared::TypeConversionOptions::LARGE_BINARY: result = dds_arrow_type::large_binary; return true;
        default: return false;
    }
}

bool from_wire(shared::TypeConversionOptions const& wire, dds_type_conversion& result) {
    for (auto const& mapping : wire.type_mappings()) {
        api::field_type_kind kind{};
        dds_arrow_type type{};
        if (!from_wire(mapping.sql_type(), kind) || !from_wire(mapping.arrow_type(), type)) {
            return false;
        }
        result.type_mappings.emplace_back(kind, type);
    }
    for (auto const& mapping : wire.column_mappings()) {
        dds_arrow_type type{};
        if (mapping.column().empty() || !from_wire(mapping.arrow_type(), type)) {
            return false;
        }
        result.column_mappings.emplace_back(mapping.column(), type);
    }
    switch (wire.unrepresentable()) {
        case shared::TypeConversionOptions::ERROR: result.unrepresentable = dds_unrepresentable::error; break;
        case shared::TypeConversionOptions::NULL_VALUE: result.unrepresentable = dds_unrepresentable::null; break;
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
        out->set_direction(key.ascending ? shared::Metadata::SortKey::ASC : shared::Metadata::SortKey::DESC);
        out->set_null_order(shared::Metadata::SortKey::NULL_UNSPECIFIED);
    }
    // The data dispatch service never sorts. The scratchpad reorganizes the records.
    result.set_sorted(false);
    result.set_mode(metadata.partition_columns.empty() ? shared::Metadata::UNICAST : shared::Metadata::SHUFFLE);
    return result;
}

/**
 * @brief one control stream, which handles one job
 * @details This uses the synchronous gRPC API, which works with old gRPC (1.30) too. The gRPC handler thread writes
 * the responses, a reader thread reads the requests, and the job thread runs the job. After the terminal response
 * is written, the stream ends when the peer closes its sending side, or when close_timeout elapses.
 */
/**
 * @brief the result of authenticating the client of a control stream
 */
struct authentication {
    std::optional<dds_user> user{};
    std::string error{"Open is required first"};
};

class session final : public job_observer {
public:
    using stream_type = ::grpc::ServerReaderWriter<control::DdsMessage, control::SchedulerMessage>;

    session(::grpc::ServerContext* context, stream_type* stream, std::shared_ptr<configuration const> config) :
        context_(context),
        stream_(stream),
        config_(std::move(config))
    {}

    /**
     * @brief serves the control stream until it ends
     * @return the gRPC status of the stream
     */
    static ::grpc::Status serve(
        ::grpc::ServerContext* context,
        stream_type* stream,
        std::shared_ptr<configuration const> const& config) {
        auto self = std::make_shared<session>(context, stream, config);
        self->job_ = std::make_shared<job>(config, self);
        job::start(self->job_);
        std::thread reader{[&self] { self->read(); }};
        auto result = self->write();
        reader.join();
        {
            std::lock_guard lock{self->mutex_};
            self->done_ = true;
        }
        return result;
    }

    void analyzed(dds_distribution_metadata const& metadata) override {
        std::lock_guard lock{mutex_};
        if (closed_ || disconnected_ || phase_ != phase::analyzing) {
            return;
        }
        destination_ = metadata.destination;
        phase_ = phase::analyzed;
        control::DdsMessage out{};
        *out.mutable_analyzed()->mutable_metadata() = to_wire(metadata);
        out.mutable_analyzed()->add_destination_symbols(metadata.destination);
        send_locked(std::move(out));
    }

    void finished(dds_execution_result result, std::string_view diagnostic) override {
        std::lock_guard lock{mutex_};
        if (closed_ || disconnected_) {
            return;
        }
        control::DdsMessage out{};
        if (explicit_cancel_ && result != dds_execution_result::succeeded) {
            out.mutable_cancelled();
        } else if (result == dds_execution_result::succeeded) {
            out.mutable_complete();
        } else if (result == dds_execution_result::cancelled) {
            out.mutable_cancelled();
        } else {
            auto* error = out.mutable_error();
            error->set_code(phase_ == phase::analyzing ? control::SQL_ANALYSIS_FAILED : control::EXECUTION_FAILED);
            error->set_message(diagnostic.empty() ? std::string{"data dispatch failed"} : std::string{diagnostic});
        }
        terminal_locked(std::move(out));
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

    ::grpc::ServerContext* context_;
    stream_type* stream_;
    std::shared_ptr<configuration const> config_;
    std::shared_ptr<job> job_{};

    std::mutex mutex_{};
    std::condition_variable condition_{};
    std::deque<control::DdsMessage> output_{};
    phase phase_{phase::opening};
    std::string job_id_{};
    std::string destination_{};
    authentication authentication_{};
    dds_user user_{};
    bool explicit_cancel_{};
    bool closed_{};        // the terminal response is queued
    bool read_done_{};     // the peer closed its sending side
    bool disconnected_{};  // the stream failed or was abandoned
    bool done_{};          // serve() returned; context_ and stream_ are no longer valid

    [[nodiscard]] authentication authenticate(control::Open const& open) const {
        using credential_kind = dds_credential_kind;
        auto const& options = open.connection_options();
        auto kind = credential_kind::none;
        std::string_view credential{};
        switch (options.credential_case()) {
            case shared::ConnectionOptions::kEncryptedCredential:
                kind = credential_kind::encrypted;
                credential = options.encrypted_credential();
                break;
            case shared::ConnectionOptions::kRememberMeCredential:
                kind = credential_kind::remember_me;
                credential = options.remember_me_credential();
                break;
            case shared::ConnectionOptions::CREDENTIAL_NOT_SET:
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

    void read() {
        control::SchedulerMessage message{};
        bool first = true;
        while (stream_->Read(&message)) {
            // authentication may take time (e.g. a request to the authentication server), so do it without the lock
            auto authenticated = first && message.has_open() ? authenticate(message.open()) : authentication{};
            first = false;
            std::lock_guard lock{mutex_};
            if (closed_ || disconnected_) {
                // wait for the peer to close its sending side
                continue;
            }
            authentication_ = std::move(authenticated);
            handle_locked(message);
        }
        std::lock_guard lock{mutex_};
        read_done_ = true;
        if (!closed_) {
            disconnect_locked();
        }
        condition_.notify_all();
    }

    ::grpc::Status write() {
        std::unique_lock lock{mutex_};
        while (true) {
            condition_.wait(lock, [this] {
                return !output_.empty() || closed_ || disconnected_;
            });
            if (disconnected_) {
                break;
            }
            if (output_.empty()) {
                // the terminal response was written
                break;
            }
            auto message = std::move(output_.front());
            output_.pop_front();
            lock.unlock();
            bool ok = stream_->Write(message);
            lock.lock();
            if (!ok) {
                disconnect_locked();
            }
        }
        if (!disconnected_) {
            auto deadline = std::chrono::steady_clock::now() + config_->close_timeout;
            if (!condition_.wait_until(lock, deadline, [this] { return read_done_; })) {
                VLOG_LP(log_info) << "data dispatch control stream is not closed by the peer";
            }
        }
        bool cancelled = disconnected_;
        if (!read_done_) {
            // wakes the reader thread blocked in Read()
            context_->TryCancel();
        }
        return cancelled ? ::grpc::Status{::grpc::StatusCode::CANCELLED, "control stream closed"} : ::grpc::Status::OK;
    }

    void handle_locked(control::SchedulerMessage const& message) {
        if (phase_ == phase::opening) {
            open_locked(message);
            return;
        }
        switch (message.body_case()) {
            case control::SchedulerMessage::kHeartbeat: {
                control::DdsMessage out{};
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
                    error_locked(control::INVALID_REQUEST, "invalid request order");
                    return;
                }
                execute_locked(message.execute());
                return;
            case control::SchedulerMessage::kOpen:
            case control::SchedulerMessage::BODY_NOT_SET:
                error_locked(control::INVALID_REQUEST, "invalid request order");
                return;
        }
    }

    void open_locked(control::SchedulerMessage const& message) {
        auto const& open = message.open();
        if (message.body_case() != control::SchedulerMessage::kOpen
            || open.job_id().empty() || open.scheduler_id().empty()) {
            error_locked(control::INVALID_REQUEST, "Open is required first");
            return;
        }
        if (!authentication_.user) {
            error_locked(control::AUTHENTICATION_FAILED, authentication_.error);
            return;
        }
        user_ = std::move(*authentication_.user);
        job_id_ = open.job_id();
        phase_ = phase::opened;
        control::DdsMessage out{};
        out.mutable_accepted();
        send_locked(std::move(out));
    }

    void analyze_locked(control::Analyze const& request) {
        if (explicit_cancel_) {
            return;
        }
        if (phase_ != phase::opened) {
            error_locked(control::INVALID_REQUEST, "invalid request order");
            return;
        }
        if (is_blank(request.sql())) {
            error_locked(control::INVALID_REQUEST, "SQL is empty");
            return;
        }
        dds_analysis_request analysis{};
        analysis.sql = request.sql();
        if (!from_wire(request.type_conversion_options(), analysis.type_conversion)) {
            error_locked(control::INVALID_REQUEST, "invalid type conversion options");
            return;
        }
        phase_ = phase::analyzing;
        job_->analyze(std::move(analysis));
    }

    void execute_locked(control::Execute const& request) {
        auto const& ticket = request.ticket();
        if (!request.has_ticket() || ticket.job_id() != job_id_ || ticket.source_dds_id() != config_->dds_id
            || ticket.destination_symbol() != destination_ || ticket.scratchpad_endpoint().empty()) {
            error_locked(control::INVALID_REQUEST, "invalid transfer ticket");
            return;
        }
        dds_execution_request execution{};
        if (!from_wire(request.transaction_options(), execution.transaction_options)) {
            error_locked(control::INVALID_REQUEST, "invalid transaction options");
            return;
        }
        phase_ = phase::executing;
        execution.transfer_ticket = ticket.SerializeAsString();
        execution.user = user_;
        job_->execute(std::move(execution));
    }

    void send_locked(control::DdsMessage message) {
        if (closed_ || disconnected_) {
            return;
        }
        // keep only the latest unsent heartbeat response
        if (message.has_heartbeat_ack() && !output_.empty() && output_.back().has_heartbeat_ack()) {
            output_.back() = std::move(message);
            return;
        }
        if (output_.size() >= max_output) {
            VLOG_LP(log_info) << "data dispatch control stream is not read by the peer";
            disconnect_locked();
            return;
        }
        output_.push_back(std::move(message));
        condition_.notify_all();
    }

    void terminal_locked(control::DdsMessage message) {
        send_locked(std::move(message));
        closed_ = true;
        condition_.notify_all();
    }

    void error_locked(control::DdsErrorCode code, std::string_view message) {
        job_->cancel();
        control::DdsMessage out{};
        out.mutable_error()->set_code(code);
        out.mutable_error()->set_message(std::string{message});
        terminal_locked(std::move(out));
    }

    void disconnect_locked() {
        if (disconnected_) {
            return;
        }
        disconnected_ = true;
        job_->cancel();
        if (!done_) {
            // wakes the handler thread blocked in Write() and the reader thread blocked in Read()
            context_->TryCancel();
        }
        condition_.notify_all();
    }
};

}  // namespace

dds_grpc_service::dds_grpc_service(
    std::string dds_id,
    dds_database_provider database,
    dds_distribution_analyzer analyzer,
    dds_transfer_opener transfer,
    std::chrono::milliseconds close_timeout,
    dds_authenticator authenticator) {
    if (dds_id.empty() || !database || !analyzer || !transfer || close_timeout.count() < 0 || !authenticator) {
        throw std::invalid_argument("data dispatch service requires an ID, database, analyzer, transfer, and authenticator");
    }
    configuration_ = std::make_shared<configuration const>(configuration{
        std::move(dds_id),
        std::move(database),
        std::move(analyzer),
        std::move(transfer),
        close_timeout,
        std::move(authenticator),
    });
}

std::optional<dds_user> dds_without_authentication(dds_credential_kind, std::string_view) {
    return dds_user{};
}

::grpc::Status dds_grpc_service::Run(
    ::grpc::ServerContext* context,
    ::grpc::ServerReaderWriter<control::DdsMessage, control::SchedulerMessage>* stream) {
    return session::serve(context, stream, configuration_);
}

}  // namespace jogasaki::dispatch::grpc_adapter
