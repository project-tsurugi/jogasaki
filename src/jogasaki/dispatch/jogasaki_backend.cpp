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
#include "jogasaki_backend.h"
#include "arrow_channel.h"

#include <stdexcept>
#include <utility>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/scheduler/task_factory.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/executor/executor.h>

namespace jogasaki::dispatch {
namespace {
void check(status s) { if (s!=status::ok) throw std::runtime_error("Jogasaki DDS operation failed"); }
void check(cancellation const& c) { if(c.load()) throw std::runtime_error("DDS cancelled"); }
struct sql_plan final : plan {
    std::shared_ptr<api::database> database;
    api::statement_handle prepared{};
    std::shared_ptr<arrow::Schema> schema;
    ~sql_plan() override { if(prepared) database->destroy_statement(prepared); }
};
class cancel_response final : public tateyama::api::server::response {
    cancellation const& cancel_;
public:
    explicit cancel_response(cancellation const& c) : cancel_(c) {}
    void session_id(std::size_t) override {}
    void error(tateyama::proto::diagnostics::Record const&) override {}
    tateyama::status body_head(std::string_view) override { return tateyama::status::ok; }
    tateyama::status body(std::string_view) override { return tateyama::status::ok; }
    tateyama::status acquire_channel(std::string_view, std::shared_ptr<tateyama::api::server::data_channel>&, std::size_t) override { return tateyama::status::unknown; }
    tateyama::status release_channel(tateyama::api::server::data_channel&) override { return tateyama::status::unknown; }
    bool check_cancel() const override { return cancel_.load(); }
    tateyama::status add_blob(std::unique_ptr<tateyama::api::server::blob_info>) override { return tateyama::status::unknown; }
};
}
jogasaki_backend::jogasaki_backend(database_provider db, distribution_analyzer analyzer, transfer_factory sink)
    : database_(std::move(db)), analyze_distribution_(std::move(analyzer)), transfer_(std::move(sink)) {
    if(!database_ || !analyze_distribution_ || !transfer_) throw std::invalid_argument("DDS dependencies required");
}
std::unique_ptr<plan> jogasaki_backend::compile(std::string const& sql, cancellation const& cancel, std::shared_ptr<api::database> database) {
    check(cancel);
    auto d=analyze_distribution_(sql);
    if(d.query.empty() || d.destination.empty()) throw std::invalid_argument("invalid distribution descriptor");
    auto p=std::make_unique<sql_plan>();
    p->database=std::move(database);
    if(!p->database) throw std::runtime_error("Jogasaki is not started");
    check(p->database->prepare(d.query, p->prepared));
    check(cancel);
    std::unique_ptr<api::executable_statement> statement;
    check(p->database->resolve(p->prepared, std::shared_ptr{api::create_parameter_set()}, statement));
    if(!statement || !statement->meta()) throw std::invalid_argument("DDS requires query output");
    p->schema=arrow_schema(*statement->meta()); // Reject unsupported types before any transaction/transfer.
    auto* m=p->result.mutable_metadata();
    m->set_arrow_schema(serialize_schema(*p->schema));
    m->set_mode(shared::Metadata::UNICAST);
    m->set_sorted(false); // Sort keys describe receiver reorganization; never claim source order.
    auto fields=statement->meta()->field_count();
    for(auto key:d.partition_columns) {
        if(key>=fields) throw std::invalid_argument("partition key outside query output");
        m->add_partition_columns(key);
    }
    for(auto const& key:d.sort_keys) {
        if(key.column()>=fields || (key.direction()!=shared::Metadata::SortKey::ASC && key.direction()!=shared::Metadata::SortKey::DESC)
           || (key.null_order()!=shared::Metadata::SortKey::FIRST && key.null_order()!=shared::Metadata::SortKey::LAST))
            throw std::invalid_argument("invalid sort key");
        *m->add_sort_keys()=key;
    }
    p->result.add_destination_symbols(d.destination);
    check(cancel);
    return p;
}
void jogasaki_backend::analyze(std::string sql, cancellation const& cancel, analysis_done done) {
    // Use the existing scheduler, so compilation cannot block gRPC heartbeat reactions.
    struct analysis {
        std::shared_ptr<api::database> database;
        std::unique_ptr<plan> result;
        std::exception_ptr error;
        analysis_done done;
    };
    auto state = std::make_shared<analysis>();
    state->done = std::move(done);
    try {
        state->database = database_();
        auto* db = dynamic_cast<api::impl::database*>(state->database.get());
        if (!db) throw std::runtime_error("Jogasaki is not started");
        auto rctx = api::impl::create_request_context(*db, nullptr, nullptr,
            std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()), {}, false);
        rctx->job()->callback([state, rctx] {
            state->done(std::move(state->result), state->error);
        });
        db->task_scheduler()->schedule_task(scheduler::create_custom_task(rctx.get(),
            [this, state, rctx, sql=std::move(sql), &cancel] {
                try { state->result = compile(sql, cancel, state->database); }
                catch (...) { state->error = std::current_exception(); }
                scheduler::submit_teardown(*rctx);
                return model::task_result::complete;
            }, model::task_transaction_kind::none));
    } catch (...) { state->done({}, std::current_exception()); }
}
namespace {
// Like the existing SQL service's callback_control: resources live through completion.
// All transitions are sequenced by Jogasaki callbacks, not a DDS waiting thread.
struct execution : std::enable_shared_from_this<execution> {
    sql_plan& prepared;
    cancellation& cancel;
    backend::execution_done done;
    api::transaction_handle tx{};
    std::unique_ptr<transfer> sink;
    std::shared_ptr<arrow_channel> channel;

    execution(sql_plan& p, cancellation& c, backend::execution_done d)
        : prepared(p), cancel(c), done(std::move(d)) {}
    void complete(std::exception_ptr error = {}) {
        // This is reached only before SQL starts or after its completion callback.
        if (tx) {
            if (error) tx.abort_transaction();
            auto rc = prepared.database->destroy_transaction(tx);
            tx = {};
            if (!error && rc != status::ok)
                error = std::make_exception_ptr(std::runtime_error("DDS transaction release failed"));
        }
        // Jogasaki finish_job releases the writer pool before the SQL callback.
        // No writer can access the borrowed sink when it is released below.
        channel.reset();
        sink.reset();
        done(error);
    }
    void sql_completed(status result) {
        try {
            check(result);
            check(cancel);
            channel->finish();
            sink->finish();
            check(cancel);
        } catch (...) { complete(std::current_exception()); return; }
        // No access to mutable operation state after submitting a possibly-inline callback.
        tx.commit_async([self=shared_from_this()](status result, std::shared_ptr<api::error_info>) {
            std::exception_ptr error;
            try { check(result); } catch (...) { error = std::current_exception(); }
            self->complete(error);
        });
    }
    void started(api::transaction_handle handle, status result, shared::Ticket const& ticket,
                 transfer_factory const& factory) {
        tx = handle;
        try {
            check(result);
            check(cancel);
            sink = factory(ticket, cancel);
            if (!sink) throw std::runtime_error("DDS transfer unavailable");
            channel = std::make_shared<arrow_channel>(prepared.schema, *sink, cancel);
            auto response = std::make_shared<cancel_response>(cancel);
            auto& db = dynamic_cast<api::impl::database&>(*prepared.database);
            auto tx_context = db.find_transaction(tx);
            if (!tx_context) throw std::runtime_error("DDS transaction missing");
            if (!executor::execute_async(db, tx_context, prepared.prepared,
                std::shared_ptr{api::create_parameter_set()}, channel,
                [self=shared_from_this()](status result, std::shared_ptr<error::error_info>,
                                        std::shared_ptr<request_statistics>) {
                    self->sql_completed(result);
                }, false, request_info{0, {}, response}))
                throw std::runtime_error("SQL execution was not accepted");
        } catch (...) { complete(std::current_exception()); }
    }
};
}
void jogasaki_backend::execute(plan& base, wire::Execute request, cancellation& cancel, execution_done done) {
    sql_plan* p;
    try {
        check(cancel);
        p = &dynamic_cast<sql_plan&>(base);
    } catch (...) { done(std::current_exception()); return; }
    auto state = std::make_shared<execution>(*p, cancel, std::move(done));
    p->database->create_transaction_async(
        [state, ticket=request.ticket(), factory=transfer_](api::transaction_handle tx, status result, std::string_view) {
            state->started(tx, result, ticket, factory);
        }, api::transaction_option(transaction_type_kind::rtx));
}
}
