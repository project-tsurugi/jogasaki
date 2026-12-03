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
#include <jogasaki/dispatch/service.h>
#include <cctype>
#include <deque>
#include <mutex>
#include <stdexcept>

namespace jogasaki::dispatch {
namespace {
class reactor final : public ::grpc::ServerBidiReactor<wire::SchedulerMessage, wire::DdsMessage>, public std::enable_shared_from_this<reactor> {
    enum class phase { opening, idle, analyzing, prepared, executing };
    ::grpc::CallbackServerContext* context_;
    std::mutex mutex_{};
    std::string dds_id_;
    std::string job_id_{};
    std::shared_ptr<backend> backend_;
    std::unique_ptr<plan> plan_{};
    wire::SchedulerMessage input_{};
    std::deque<wire::DdsMessage> output_{};
    std::shared_ptr<reactor> lifetime_{};
    cancellation cancelled_{};
    phase phase_{phase::opening};
    bool busy_{false};
    bool explicit_cancel_{false};
    bool terminal_{false};
    bool writing_{false};
    bool finishing_{false};
    bool disconnected_{false};

    // All functions suffixed _locked run under mutex_. Start* are non-blocking.
    void finish_locked() {
        if (!finishing_ && !busy_ && !writing_ && (terminal_ || disconnected_)) {
            finishing_ = true;
            Finish(disconnected_ ? ::grpc::Status(::grpc::StatusCode::CANCELLED, "control closed")
                                 : ::grpc::Status::OK);
        }
    }
    void send_locked(wire::DdsMessage message) {
        if (disconnected_ || finishing_) return;
        // Keep only the latest unsent HB acknowledgement. Never mutate front()
        // while gRPC is writing it. Valid request order bounds non-HB responses.
        if (message.has_heartbeat_ack() && output_.size() > 1 && output_.back().has_heartbeat_ack()) {
            output_.back() = std::move(message);
            return;
        }
        if (output_.size() >= 8) {
            disconnected_ = true;
            cancelled_.request();
            context_->TryCancel();
            finish_locked();
            return;
        }
        output_.push_back(std::move(message));
        if (!writing_) {
            writing_ = true;
            StartWrite(&output_.front());
        }
    }
    void terminal_locked(wire::DdsMessage message) {
        if (terminal_ || disconnected_) { finish_locked(); return; }
        terminal_ = true;
        send_locked(std::move(message));
        finish_locked();
    }
    void error_locked(wire::DdsErrorCode code, char const* message) {
        cancelled_.request();
        wire::DdsMessage out;
        out.mutable_error()->set_code(code);
        out.mutable_error()->set_message(message);
        terminal_locked(std::move(out));
    }
    void cancelled_locked() {
        wire::DdsMessage out;
        out.mutable_cancelled();
        terminal_locked(std::move(out));
    }
    // Called without the transport mutex: completion is allowed to be inline.
    void start_analysis(std::string sql) {
        backend_->analyze(std::move(sql), cancelled_,
            [self=shared_from_this()](std::unique_ptr<plan> result, std::exception_ptr error) {
                std::lock_guard<std::mutex> lock(self->mutex_);
                self->busy_ = false;
                if (self->disconnected_ || self->terminal_) { self->finish_locked(); return; }
                if (self->explicit_cancel_) { self->cancelled_locked(); return; }
                if (error || !result || !result->result.has_metadata()
                    || result->result.destination_symbols_size() != 1
                    || result->result.destination_symbols(0).empty()) {
                    self->error_locked(wire::SQL_ANALYSIS_FAILED, "dispatch compiler is unavailable or analysis failed");
                    return;
                }
                self->plan_ = std::move(result);
                self->phase_ = phase::prepared;
                wire::DdsMessage out;
                *out.mutable_analyzed() = self->plan_->result;
                self->send_locked(std::move(out));
            });
    }
    void start_execution(wire::Execute request) {
        backend_->execute(*plan_, std::move(request), cancelled_,
            [self=shared_from_this()](std::exception_ptr error) {
                std::lock_guard<std::mutex> lock(self->mutex_);
                self->busy_ = false;
                if (self->disconnected_ || self->terminal_) { self->finish_locked(); return; }
                if (self->explicit_cancel_) { self->cancelled_locked(); return; }
                if (error) { self->error_locked(wire::EXECUTION_FAILED, "dispatch execution failed"); return; }
                wire::DdsMessage out; out.mutable_complete();
                self->terminal_locked(std::move(out));
            });
    }
public:
    reactor(::grpc::CallbackServerContext* context,
            std::string id, std::shared_ptr<backend> implementation)
        : context_(context), dds_id_(std::move(id)), backend_(std::move(implementation)) {
    }
    void start() {
        lifetime_ = shared_from_this();
        StartRead(&input_);
    }
    void OnReadDone(bool ok) override {
        auto hold = shared_from_this();
        std::unique_lock<std::mutex> lock(mutex_);
        std::function<void()> launch;
        if (!ok) {
            disconnected_ = true;
            cancelled_.request();
            finish_locked();
            return;
        }
        if (terminal_ || disconnected_) { finish_locked(); return; }
        auto kind = input_.body_case();
        if (phase_ == phase::opening) {
            if (kind != wire::SchedulerMessage::kOpen || input_.open().job_id().empty()
                    || input_.open().scheduler_id().empty() || input_.open().has_connection_options()) {
                error_locked(wire::INVALID_REQUEST, "Open required; auth options not integrated");
            } else {
                job_id_ = input_.open().job_id();
                phase_ = phase::idle;
                wire::DdsMessage out; out.mutable_accepted(); send_locked(std::move(out));
            }
        } else if (kind == wire::SchedulerMessage::kHeartbeat) {
            wire::DdsMessage out;
            out.mutable_heartbeat_ack()->set_sequence(input_.heartbeat().sequence());
            send_locked(std::move(out));
        } else if (kind == wire::SchedulerMessage::kCancel) {
            explicit_cancel_ = true;
            cancelled_.request();
            if (!busy_) cancelled_locked();
        } else if (explicit_cancel_) {
            // Ignore work already in flight behind a cancellation.
        } else if (kind == wire::SchedulerMessage::kAnalyze && phase_ == phase::idle) {
            auto const& sql = input_.analyze().sql();
            bool nonempty = false;
            for (unsigned char c : sql) if (!std::isspace(c)) nonempty = true;
            if (!nonempty) error_locked(wire::INVALID_REQUEST, "SQL is empty");
            else {
                phase_ = phase::analyzing;
                busy_ = true;
                launch = [this, sql] { start_analysis(sql); };
            }
        } else if (kind == wire::SchedulerMessage::kExecute && phase_ == phase::prepared) {
            auto const& request = input_.execute();
            auto const& ticket = request.ticket();
            if (!request.has_ticket() || request.has_transaction_options()
                    || ticket.job_id() != job_id_ || ticket.source_dds_id() != dds_id_
                    || ticket.destination_symbol() != plan_->result.destination_symbols(0)
                    || ticket.scratchpad_endpoint().empty()) {
                error_locked(wire::INVALID_REQUEST, "invalid ticket or unsupported TX options");
            } else {
                phase_ = phase::executing;
                busy_ = true;
                launch = [this, request] { start_execution(request); };
            }
        } else {
            error_locked(wire::INVALID_REQUEST, "invalid request order");
        }
        if (!terminal_ && !disconnected_) StartRead(&input_);
        lock.unlock();
        if (launch) {
            try { launch(); }
            catch (...) {
                std::lock_guard<std::mutex> guard(mutex_);
                busy_ = false;
                error_locked(wire::INTERNAL_ERROR, "could not submit DDS operation");
            }
        }
    }
    void OnWriteDone(bool ok) override {
        std::lock_guard<std::mutex> lock(mutex_);
        writing_ = false;
        output_.pop_front();
        if (!ok) { disconnected_ = true; cancelled_.request(); }
        if (!disconnected_ && !output_.empty()) {
            writing_ = true;
            StartWrite(&output_.front());
        } else finish_locked();
    }
    void OnCancel() override {
        std::lock_guard<std::mutex> lock(mutex_);
        disconnected_ = true;
        cancelled_.request();
        finish_locked();
    }
    void OnDone() override {
        // External completion callbacks retain this reactor through their final return.
        auto hold = std::move(lifetime_);
    }
};
} // namespace

service::service(std::string dds_id, std::shared_ptr<backend> implementation)
    : dds_id_(std::move(dds_id)), backend_(std::move(implementation)) {
    if (dds_id_.empty() || !backend_) throw std::invalid_argument("DDS id/backend required");
}
::grpc::ServerBidiReactor<wire::SchedulerMessage, wire::DdsMessage>* service::Run(
        ::grpc::CallbackServerContext* context) {
    auto result = std::make_shared<reactor>(context, dds_id_, backend_);
    result->start();
    return result.get();
}
} // namespace jogasaki::dispatch
