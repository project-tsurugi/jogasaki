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
#include "executor.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <optional>
#include <sstream>
#include <type_traits>
#include <utility>
#include <vector>
#include <glog/logging.h>

#include <takatori/util/downcast.h>
#include <takatori/util/string_builder.h>
#include <sharksfin/ErrorCode.h>
#include <sharksfin/StatusCode.h>
#include <sharksfin/api.h>

#include <jogasaki/api/executable_statement.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/executable_statement.h>
#include <jogasaki/api/impl/prepared_statement.h>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/api/impl/result_set.h>
#include <jogasaki/api/impl/result_store_channel.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/api/statement_handle_internal.h>
#include <jogasaki/api/transaction_handle.h>
#include <jogasaki/commit_common.h>
#include <jogasaki/commit_profile.h>
#include <jogasaki/commit_response.h>
#include <jogasaki/configuration.h>
#include <jogasaki/data/result_store.h>
#include <jogasaki/durability_common.h>
#include <jogasaki/durability_manager.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/common/execute.h>
#include <jogasaki/executor/common/graph.h>
#include <jogasaki/executor/common/write_statement.h>
#include <jogasaki/executor/distributed_query_execution_support.h>
#include <jogasaki/executor/file/loader.h>
#include <jogasaki/executor/file/utils.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/io/dump_channel.h>
#include <jogasaki/executor/io/dump_config.h>
#include <jogasaki/executor/io/null_record_channel.h>
#include <jogasaki/executor/io/record_channel.h>
#include <jogasaki/executor/io/record_channel_adapter.h>
#include <jogasaki/executor/io/record_channel_stats.h>
#include <jogasaki/executor/process/impl/variable_table.h>
#include <jogasaki/external_log/event_logging.h>
#include <jogasaki/external_log/events.h>
#include <jogasaki/kvs/error.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/model/task.h>
#include <jogasaki/plan/executable_statement.h>
#include <jogasaki/plan/mirror_container.h>
#include <jogasaki/plan/prepared_statement.h>
#include <jogasaki/plan/statement_work_level.h>
#include <jogasaki/request_info.h>
#include <jogasaki/request_logging.h>
#include <jogasaki/scheduler/flat_task.h>
#include <jogasaki/scheduler/job_context.h>
#include <jogasaki/scheduler/request_detail.h>
#include <jogasaki/scheduler/statement_scheduler.h>
#include <jogasaki/scheduler/task_factory.h>
#include <jogasaki/scheduler/task_scheduler.h>
#include <jogasaki/sos/adapter/adapter.h>
#include <jogasaki/storage/reference_scope.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/abort_error.h>
#include <jogasaki/utils/append_request_info.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/create_statement_handle_error.h>
#include <jogasaki/utils/external_log_utils.h>
#include <jogasaki/utils/hex.h>

namespace jogasaki::executor {

using takatori::util::unsafe_downcast;
using takatori::util::string_builder;

constexpr static std::string_view log_location_prefix = "/:jogasaki:executor ";

namespace details {

static bool execute_internal(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    maybe_shared_ptr<api::executable_statement> const& statement,
    maybe_shared_ptr<executor::io::record_channel> const& channel,
    error_info_stats_callback on_completion, //NOLINT(performance-unnecessary-value-param)
    bool sync,
    request_info const& req_info
) {
    assert_with_exception(channel);
    auto req = std::make_shared<scheduler::request_detail>(scheduler::request_detail_kind::execute_statement);
    req->status(scheduler::request_detail_status::accepted);
    req->transaction_id(tx->transaction_id());
    auto const& stmt = static_cast<api::impl::executable_statement*>(statement.get())->body(); //NOLINT
    req->statement_text(stmt->sql_text_shared());
    log_request(*req);

    // Set transaction_id in channel option if record_channel_adapter is used
    if (auto* adapter = dynamic_cast<executor::io::record_channel_adapter*>(channel.get())) {
        executor::io::channel_option opt{};
        opt.transaction_id_ = tx->surrogate_id();
        adapter->option(opt);
    }

    auto& s = unsafe_downcast<api::impl::executable_statement&>(*statement);
    auto rctx = create_request_context(
        database,
        std::move(tx),
        channel,
        s.resource(),
        req_info,
        static_cast<bool>(stmt->mirrors()->external_writer_meta()),
        std::move(req),
        nullptr,
        stmt->mirrors()->emits_ordered_relation()
    );
    rctx->lightweight(
        stmt->mirrors()->work_level().value() <=
        static_cast<std::int32_t>(rctx->configuration()->lightweight_job_level())
    );
    return execute_async_on_context(
        database,
        std::move(rctx),
        statement,
        std::move(on_completion),
        sync,
        req_info
    );
}

// storage keys of the write preserves and read areas passed to the kvs transaction
struct table_area_keys {
    kvs::transaction_option::write_preserves_type write_preserves_{};  //NOLINT
    kvs::transaction_option::read_areas_type read_areas_inclusive_{};  //NOLINT
    kvs::transaction_option::read_areas_type read_areas_exclusive_{};  //NOLINT
};

static std::shared_ptr<kvs::transaction_option const> from(api::transaction_option const& option, table_area_keys keys) {
    auto type = kvs::transaction_option::transaction_type::occ;
    if(option.readonly()) {
        type = kvs::transaction_option::transaction_type::read_only;
    } else if (option.is_long()) {
        type = kvs::transaction_option::transaction_type::ltx;
    }
    return std::make_shared<kvs::transaction_option>(
        type,
        std::move(keys.write_preserves_),
        std::move(keys.read_areas_inclusive_),
        std::move(keys.read_areas_exclusive_)
    );
}

// Add transaction references to the (primary) storage entries of the write preserves and read areas, so that
// the storages are not deleted by the maintenance thread while the transaction uses them even if the tables are
// dropped or truncated (the transaction doesn't hold storage locks for them).
// The storage keys of the referenced entries are returned, and they must be passed to the kvs transaction instead of
// the names. The names may be re-pointed to other entries by DDL (e.g. TRUNCATE) after the references are added, and
// resolving the names again lets the kvs transaction use the storages that have no reference.
static status reference_table_areas(
    api::transaction_option const& options,
    storage::reference_scope& refs,
    std::vector<storage::storage_entry>& out,
    table_area_keys& keys
) {
    auto& smgr = *global::storage_manager();
    std::pair<std::vector<std::string> const*, std::vector<std::string>*> const areas[] = {  //NOLINT
        {&options.write_preserves(), &keys.write_preserves_},
        {&options.read_areas_inclusive(), &keys.read_areas_inclusive_},
        {&options.read_areas_exclusive(), &keys.read_areas_exclusive_},
    };
    for(auto&& [names, area_keys] : areas) {
        for(auto&& name : *names) {
            auto e = smgr.find_by_name(name);
            auto ctrl = e ? smgr.find_entry(e.value()) : nullptr;
            if(! ctrl) {
                VLOG_LP(log_error) << "Specified storage '" << name << "' is not found.";
                return status::err_invalid_argument;
            }
            // the primary entry can be unknown for the secondary index created without DDL (e.g. by api for testing)
            if(auto primary = ctrl->is_primary() ? e : ctrl->primary_entry()) {
                refs.add_storage(primary.value());
                out.emplace_back(primary.value());
            }
            // The entry may have been dropped or replaced before the reference was added, and the storage may have
            // been deleted then. Once the reference is added, the maintenance thread doesn't delete it (the storages
            // of secondary indices are protected by the reference to their primary), so checking after adding the
            // reference is enough.
            auto key = smgr.is_current_entry(e.value()) ? smgr.get_storage_key(e.value()) : std::nullopt;
            if(! key) {
                VLOG_LP(log_error) << "Specified storage '" << name << "' is not found.";
                return status::err_invalid_argument;
            }
            area_keys->emplace_back(std::move(key.value()));
        }
    }
    return status::ok;
}

static std::function<void()> create_transaction_hook{};  //NOLINT

static status init(
    api::impl::database& database,
    std::shared_ptr<api::transaction_option const> options,
    std::shared_ptr<transaction_context>& out
) {
    // keep references until they are taken over by the transaction context
    storage::reference_scope refs{*global::storage_manager()};
    std::vector<storage::storage_entry> referenced{};
    table_area_keys keys{};
    if(auto res = reference_table_areas(*options, refs, referenced, keys); res != status::ok) {
        return res;
    }
    if(create_transaction_hook) {
        create_transaction_hook();
    }
    std::unique_ptr<kvs::transaction> kvs_tx{};
    auto opt = from(*options, std::move(keys));
    if(auto res = kvs::transaction::create_transaction(*database.kvs_db(), kvs_tx, *opt); res != status::ok) {
        return res;
    }
    out = wrap(std::move(kvs_tx), std::move(options));
    out->state(transaction_state_kind::init);
    for(auto&& e : referenced) {
        out->add_storage_ref(e);
    }
    return status::ok;
}

}

status commit(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    api::commit_option option  //NOLINT(performance-unnecessary-value-param)
) {
    std::atomic<status> ret{};
    auto jobid = commit_async(
            database,
            std::move(tx),
            [&](
                status st,
                std::shared_ptr<error::error_info> info  //NOLINT(performance-unnecessary-value-param)
            ){
                ret.store(st);
                if(st != status::ok) {
                    VLOG(log_error) << log_location_prefix << (info ? info->message() : "");
                }
            },
            option,
            request_info{}
    );
    database.task_scheduler()->wait_for_progress(jobid);
    return ret;
}

void abort_transaction(
    std::shared_ptr<transaction_context> tx,  //NOLINT(performance-unnecessary-value-param)
    request_info const& req_info
) {
    termination_state ts{};
    if (! tx->termination_mgr().try_set_going_to_abort(ts)) {
        // abort request does not return success/failure or the state of the tx
        return;
    }
    tx->state(transaction_state_kind::going_to_abort);
    if (! ts.task_empty()) {
        return;
    }
    (void) tx->abort_transaction();
    log_end_of_tx(*tx, true, req_info);
}

status execute(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    api::executable_statement& statement,
    std::unique_ptr<api::result_set>& result,
    std::shared_ptr<error::error_info>& error,
    std::shared_ptr<request_statistics>& stats,
    request_info const& req_info
) {
    auto store = std::make_unique<data::result_store>();
    auto ch = std::make_shared<api::impl::result_store_channel>(maybe_shared_ptr{store.get()});
    status ret{};
    details::execute_internal(
            database,
            std::move(tx),
            maybe_shared_ptr{std::addressof(statement)},
            ch,
            [&](
                status st,
                std::shared_ptr<error::error_info> info,  //NOLINT(performance-unnecessary-value-param)
                std::shared_ptr<request_statistics> statistics  //NOLINT(performance-unnecessary-value-param)
            ) {
                ret = st;
                error = std::move(info);
                stats = std::move(statistics);
            },
            true,
            req_info
    );
    auto& s = unsafe_downcast<api::impl::executable_statement&>(statement);
    if (s.body()->is_execute()) {
        result = std::make_unique<api::impl::result_set>(std::move(store));
    }
    return ret;
}

status execute(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    api::statement_handle prepared,
    std::shared_ptr<api::parameter_set> parameters,
    std::unique_ptr<api::result_set>& result,
    std::shared_ptr<error::error_info>& error,
    std::shared_ptr<request_statistics>& stats,
    request_info const& req_info
) {
    auto store = std::make_unique<data::result_store>();
    auto ch = std::make_shared<api::impl::result_store_channel>(maybe_shared_ptr{store.get()});
    status ret{};
    execute_async(database, std::move(tx), prepared, std::move(parameters), ch,
        [&](
            status st,
            std::shared_ptr<error::error_info> info,   //NOLINT(performance-unnecessary-value-param)
            std::shared_ptr<request_statistics> statistics //NOLINT(performance-unnecessary-value-param)
        ){
            ret = st;
            error = std::move(info);
            stats = std::move(statistics);
    }, true, req_info);
    result = std::make_unique<api::impl::result_set>(std::move(store));
    return ret;
}

bool execute_async(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,  //NOLINT(performance-unnecessary-value-param)
    std::shared_ptr<api::impl::prepared_statement> stmt,  //NOLINT(performance-unnecessary-value-param)
    std::shared_ptr<api::parameter_set> parameters,
    maybe_shared_ptr<executor::io::record_channel> const& channel,
    error_info_stats_callback on_completion,
    bool sync,
    request_info const& req_info
) {
    auto req = std::make_shared<scheduler::request_detail>(scheduler::request_detail_kind::execute_statement);
    req->status(scheduler::request_detail_status::accepted);
    req->statement_text(stmt->body()->sql_text_shared());
    log_request(*req);

    auto request_ctx = create_request_context(
        database,
        tx,
        channel,
        std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
        req_info,
        stmt->has_result_records(),
        req,
        nullptr,
        stmt->body()->mirrors()->emits_ordered_relation()
    );
    request_ctx->req_info(req_info);
    request_ctx->lightweight(
        stmt->body()->mirrors()->work_level().value() <=
        static_cast<std::int32_t>(request_ctx->configuration()->lightweight_job_level())
    );
    auto& ts = *database.task_scheduler();
    auto jobid = request_ctx->job()->id();

    req->status(scheduler::request_detail_status::submitted);
    log_request(*req);
    ts.schedule_task(scheduler::flat_task{
        scheduler::task_enum_tag<scheduler::flat_task_kind::resolve>,
        request_ctx,
        std::make_shared<scheduler::statement_context>(
            std::move(stmt),
            std::move(parameters),
            std::addressof(database),
            tx,
            std::move(on_completion)
        )
    });
    if(sync) {
        ts.wait_for_progress(jobid);
    }
    return true;

}

bool execute_async(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,  //NOLINT(performance-unnecessary-value-param)
    api::statement_handle prepared,
    std::shared_ptr<api::parameter_set> parameters,
    maybe_shared_ptr<executor::io::record_channel> const& channel,
    error_info_stats_callback on_completion,
    bool sync,
    request_info const& req_info
) {
    auto stmt = get_statement(prepared);
    if (stmt == nullptr) {
        auto err = create_statement_handle_error(prepared);
        auto rc = err->status();
        on_completion(rc, std::move(err), nullptr);
        return false;
    }
    return execute_async(
        database,
        std::move(tx),
        std::move(stmt),
        std::move(parameters),
        channel,
        std::move(on_completion),
        sync,
        req_info
    );
}

bool execute_async(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    maybe_shared_ptr<api::executable_statement> const& statement,
    maybe_shared_ptr<api::data_channel> const& channel,
    error_info_stats_callback on_completion,  //NOLINT(performance-unnecessary-value-param)
    request_info const& req_info,
    bool sync
) {
    return details::execute_internal(
        database,
        std::move(tx),
        statement,
        channel ? maybe_shared_ptr<executor::io::record_channel>{std::make_shared<executor::io::record_channel_adapter>(
                      channel
                  )}
                : maybe_shared_ptr<executor::io::record_channel>{std::make_shared<executor::io::null_record_channel>()},
        std::move(on_completion),
        sync,
        req_info
    );
}

// returns the error for the first output column whose type the dump format cannot write, or nullptr
static std::shared_ptr<error::error_info> check_dump_column_types(
    plan::executable_statement const& exec,
    io::dump_file_format_kind format
) {
    auto const& meta = exec.mirrors()->external_writer_meta();
    if(! meta) {
        // the statement has no result records, which is reported by validate_statement
        return {};
    }
    // the dump writes parquet unless arrow is specified
    bool arrow = format == io::dump_file_format_kind::arrow;
    for(std::size_t i = 0, n = meta->field_count(); i < n; ++i) {
        auto kind = meta->at(i).kind();
        if(arrow ? file::arrow_dump_supported(kind) : file::parquet_dump_supported(kind)) {
            continue;
        }
        auto name = meta->field_name(i);
        auto msg = string_builder{} << (arrow ? "Arrow" : "Parquet")
                                    << " dump does not support the type of the output column (column="
                                    << i << " name=" << (name ? *name : std::string_view{"<anonymous>"})
                                    << " type=" << kind << ")" << string_builder::to_string;
        VLOG_LP(log_error) << msg;
        auto res = status::err_unsupported;
        return create_error_info(error_code::unsupported_runtime_feature_exception, msg, res);
    }
    return {};
}

bool execute_dump(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,
    maybe_shared_ptr<api::executable_statement> const& statement,
    maybe_shared_ptr<api::data_channel> const& channel,
    std::string_view directory,
    error_info_callback on_completion,
    io::dump_config const& cfg,
    request_info const& req_info
) {
    // check before execution so that an empty result is rejected as well
    auto& s = unsafe_downcast<api::impl::executable_statement&>(*statement);
    if(auto err = check_dump_column_types(*s.body(), cfg.file_format_); err) {
        auto st = err->status();
        if(tx) {
            abort_transaction(tx, req_info);
        }
        on_completion(st, std::move(err));
        return true;  // false is for unrecoverable abnormal error. This case is normal error.
    }
    auto dump_ch = std::make_shared<executor::io::dump_channel>(
        std::make_shared<executor::io::record_channel_adapter>(channel),
        directory,
        cfg
    );
    return details::execute_internal(
        database,
        std::move(tx),
        statement,
        dump_ch,
        [on_completion=std::move(on_completion), dump_ch, cfg](
            status st,
            std::shared_ptr<error::error_info> info,
            std::shared_ptr<request_statistics> stats  //NOLINT(performance-unnecessary-value-param)
        ) {
            (void) stats; // no stats for dump yet
            if(st != status::ok) {
                if (! cfg.keep_files_on_error_) {
                    dump_ch->clean_output_files();
                }
            }
            on_completion(st, std::move(info));
        },
        false,
        req_info
    );
}


static bool validate_statement(
    plan::executable_statement const& exec,
    maybe_shared_ptr<executor::io::record_channel> const& ch,
    error_info_stats_callback on_completion //NOLINT(performance-unnecessary-value-param)
) {
    if(!exec.mirrors()->external_writer_meta() &&
        dynamic_cast<executor::io::record_channel_adapter*>(ch.get())) {
        // result_store_channel is for testing and error handling is not needed
        // null_record_channel is to discard the results and is correct usage
        auto msg = "statement has no result records, but called with API expecting result records";
        VLOG_LP(log_error) << msg;
        auto res = status::err_illegal_operation;
        on_completion(res, create_error_info(error_code::inconsistent_statement_exception, msg, res), nullptr);
        return false;
    }
    return true;
}

static void external_log_stmt_start(
    request_context& rctx,
    request_info const& req_info,
    maybe_shared_ptr<api::executable_statement> const& statement
) {
    (void) rctx;
    (void) req_info;
    (void) statement;
    (void) string_builder{};
    if(rctx.stats()) {
        rctx.stats()->start_time(request_statistics::clock::now());
    }
#ifdef ENABLE_ALTIMETER
    auto tx_id = rctx.transaction()->transaction_id();
    auto tx_type = utils::tx_type_from(*rctx.transaction());
    auto const& job = rctx.job();
    auto jobid = job->id();
    auto jobidstr = string_builder{} << utils::hex(jobid) << string_builder::to_string;
    auto& stmt = static_cast<api::impl::executable_statement*>(statement.get())->body();  //NOLINT
    std::string params{};
    if(stmt->host_variables()) {
        params = string_builder{} << *stmt->host_variables() << string_builder::to_string;
    }
    external_log::stmt_start(
        req_info,
        "",
        tx_id,
        tx_type,
        jobidstr,
        stmt->sql_text(),
        params,
        rctx.transaction()->label()
    );
#endif
}

static void external_log_stmt_end(
    request_context& rctx,
    request_info const& req_info,
    maybe_shared_ptr<api::executable_statement> const& statement
) {
    (void) rctx;
    (void) req_info;
    (void) statement;
    (void) string_builder{};
    if(rctx.stats()) {
        rctx.stats()->end_time(request_statistics::clock::now());
    }
#ifdef ENABLE_ALTIMETER
    auto tx_id = rctx.transaction()->transaction_id();
    auto tx_type = utils::tx_type_from(*rctx.transaction());
    auto const& job = rctx.job();
    auto jobid = job->id();
    auto jobidstr = string_builder{} << utils::hex(jobid) << string_builder::to_string;

    auto& stmt = static_cast<api::impl::executable_statement*>(statement.get())->body();  //NOLINT
    auto result = utils::result_from(rctx.status_code());

    std::string state_code{};
    if(rctx.error_info()) {
        state_code = string_builder{} << "SQL-" << std::setw(5) << std::setfill('0')
                                     << static_cast<std::int64_t>(rctx.error_info()->code())
                                     << string_builder::to_string;
    }
    std::int64_t inserted{};
    std::int64_t updated{};
    std::int64_t deleted{};
    std::int64_t merged{};
    std::int64_t fetched{};
    std::int64_t duration_time_ns{};
    if(rctx.stats()) {
        if(auto cnt = rctx.stats()->counter(counter_kind::inserted).count(); cnt.has_value()) {
            inserted = cnt.value();
        }
        if(auto cnt = rctx.stats()->counter(counter_kind::updated).count(); cnt.has_value()) {
            updated = cnt.value();
        }
        if(auto cnt = rctx.stats()->counter(counter_kind::deleted).count(); cnt.has_value()) {
            deleted = cnt.value();
        }
        if(auto cnt = rctx.stats()->counter(counter_kind::merged).count(); cnt.has_value()) {
            merged = cnt.value();
        }
        if(auto cnt = rctx.stats()->counter(counter_kind::fetched).count(); cnt.has_value()) {
            fetched = cnt.value();
        }
        duration_time_ns = rctx.stats()->duration<std::chrono::nanoseconds>().count();
    }
    std::string params{};
    if(stmt->host_variables()) {
        params = string_builder{} << *stmt->host_variables() << string_builder::to_string;
    }
    external_log::stmt_end(
        req_info,
        "",
        tx_id,
        tx_type,
        jobidstr,
        stmt->sql_text(),
        params,
        result,
        state_code,
        fetched,
        inserted,
        updated,
        deleted,
        merged,
        duration_time_ns,
        rctx.transaction()->label()
    );
#endif
}

static void external_log_stmt_explain(
    api::impl::database& database,
    request_context& rctx,
    request_info const& req_info,
    maybe_shared_ptr<api::executable_statement> const& statement
) {
    (void) database;
    (void) rctx;
    (void) req_info;
    (void) statement;
    (void) string_builder{};
#ifdef ENABLE_ALTIMETER
    if(auto& req = req_info.request_source()) {
        auto& vars = req->session_variable_set();
        auto v = vars.get(session_variable_sql_plan_recording);
        bool* p = std::get_if<bool>(std::addressof(v));
        if(p != nullptr && ! *p) {
            return;
        }
        // p is nullptr if session variable is not set. Then use global config.
        if(p == nullptr && ! global::config_pool()->plan_recording()) {
            return;
        }
    }
    auto tx_id = rctx.transaction()->transaction_id();
    auto tx_type = utils::tx_type_from(*rctx.transaction());
    auto const& job = rctx.job();
    auto jobid = job->id();
    auto jobidstr = string_builder{} << utils::hex(jobid) << string_builder::to_string;
    std::stringstream ss{};
    (void) database.explain(*statement, ss);
    external_log::stmt_explain(
        req_info,
        tx_id,
        tx_type,
        jobidstr,
        ss.str(),
        rctx.transaction()->label()
    );
#endif
}

static bool acquire_shared_lock(
    request_context& rctx,  //NOLINT
    plan::executable_statement const& e
) {
    auto& smgr = *global::storage_manager();
    auto stgs = e.mirrors()->storage_operation().storage();
    if(auto lock = smgr.create_shared_lock(stgs, rctx.transaction()->storage_lock().get())) {
        rctx.storage_lock(std::move(lock));
        return true;
    }
    return false;
}

static bool validate_transaction(
    transaction_context& tx,
    error_info_stats_callback on_completion //NOLINT(performance-unnecessary-value-param)
) {
    // validate active transaction
    if (tx.state() != transaction_state_kind::init &&
        tx.state() != transaction_state_kind::active &&
        tx.state() != transaction_state_kind::unknown // for unknown, let tx engine to check if it's active
    ) {
        auto res = status::err_inactive_transaction;
        on_completion(res,
            create_error_info(
                error_code::inactive_transaction_exception,
                "Current transaction is inactive (maybe aborted already.)",
                res
            ), nullptr);
        return false;
    }
    return true;
}

static bool validate_authorization(
    request_context& rctx,
    plan::executable_statement& e,
    request_info const& req_info,
    error_info_stats_callback on_completion //NOLINT(performance-unnecessary-value-param)
) {
    if(! rctx.req_info().request_source() || rctx.req_info().request_source()->session_info().user_type() != tateyama::api::server::user_type::standard) {
        // authorization is checked only for standard user
        return true;
    }
    auto user = rctx.req_info().request_source()->session_info().username();
    if(! user.has_value()) {
        // skip check if username is empty
        return true;
    }
    auto& smgr = *global::storage_manager();
    auto const& required_ops = e.mirrors()->storage_operation();
    for(auto&& [stg_id, acts] : required_ops) {
        auto stg = smgr.find_entry(stg_id);
        if(! stg) {
            // skip authorization for missing storage
            // we don't treat this as authorization failure,
            // but expect subsequent process to fail since operation target is missing
            continue;
        }
        if(stg->allows_user_actions(user.value(), acts)) {
            continue;
        }
        // permission error
        if(rctx.transaction()) {
            abort_transaction(rctx.transaction(), req_info);
        }
        auto res = status::err_illegal_operation;
        if(VLOG_IS_ON(log_error)) {
            auto& authorized = stg->authorized_actions().find_user_actions(user.value());
            VLOG_LP(log_error) << "insufficient authorization user:\"" << user.value() << "\" table:\"" << stg->name().value_or(stg->original_name())
                               << "\" requested:" << acts << " public:" << stg->public_actions()
                               << " authorized:" << authorized;
        }
        // TODO investigate what can be notified to clients
        on_completion(
            res,
            create_error_info(
                error_code::permission_error,
                "insufficient authorization for the requested operation",
                res
            ),
            nullptr
        );
        return false;
    }
    return true;
}

// Any error in a DML request aborts the transaction, so that the partial writes made by the failed statement
// are never committed. Operators abort the transaction only on some errors (e.g. writing records) and others only
// stop the processing (e.g. expression evaluation error), so abort here regardless of the error kind.
static void abort_transaction_on_error(request_context& rctx, request_info const& req_info) {
    if(rctx.transaction() && rctx.error_info()) {
        abort_transaction(rctx.transaction(), req_info);
    }
}

bool execute_async_on_context(  //NOLINT(readability-function-cognitive-complexity)
    api::impl::database& database,
    std::shared_ptr<request_context> rctx,  //NOLINT
    maybe_shared_ptr<api::executable_statement> const& statement,
    error_info_stats_callback on_completion, //NOLINT(performance-unnecessary-value-param)
    bool sync,
    request_info const& req_info
) {
    auto& s = unsafe_downcast<api::impl::executable_statement&>(*statement);
    if(! validate_statement(*s.body(), rctx->record_channel(), on_completion)) {
        return false;
    }
    rctx->enable_stats();
    auto& e = s.body();
    // Retain compilation metadata; admission below checks only registrations used by this plan.
    retain_remote_catalog_metadata(*rctx, *e);
    auto job = rctx->job();
    auto& ts = *rctx->scheduler();

    external_log_stmt_start(*rctx, req_info, statement);
    external_log_stmt_explain(database, *rctx, req_info, statement);

    // currently only DML is checked, but in future, DDL should be checked too.
    if (e->is_execute() || (!e->is_ddl() && !e->is_empty())) {
        if(! validate_authorization(*rctx, *e, req_info, on_completion)) {
            return true; // false is for unrecoverable abnormal error. This case is normal error.
        }
    }

    if(rctx->transaction() && ! validate_transaction(*rctx->transaction(), on_completion)) {
        return true; // inactive tx error - this is normal error so return true
    }

    if (!validate_remote_catalog_dependencies(database, *rctx, *e)) {
        if (rctx->transaction()) {
            abort_transaction(rctx->transaction(), req_info);
        }
        external_log_stmt_end(*rctx, req_info, statement);
        on_completion(rctx->status_code(), rctx->error_info(), rctx->stats());
        if (auto req = job->request()) {
            req->status(scheduler::request_detail_status::finishing);
            log_request(*req, false);
        }
        ts.unregister_job(job->id());
        return true;
    }
    // acquire shared lock for DML operations
    if (e->is_execute() || (!e->is_ddl() && !e->is_empty())) {
        if (! acquire_shared_lock(*rctx, *e)) {
            if(rctx->transaction()) {
                abort_transaction(rctx->transaction(), req_info);
            }
            auto msg = "DML operation was blocked by DDL operation";
            auto res = status::err_illegal_operation;
            on_completion(res,
                create_error_info(
                    error_code::sql_execution_exception,
                    msg,
                    res
                ), nullptr);
            utils::print_error(*rctx, msg);
            return true; // false is for unrecoverable abnormal error. This case is normal error.
        }
        // pin primary storages in the transaction so that lazy deletion waits for tx completion
        if (rctx->transaction()) {
            rctx->transaction()->add_storages_ref(e->mirrors()->storage_operation().storage());
        }
        if(auto res = sos::adapter::begin_statement(*rctx, e->mirrors()->storage_operation().storage());
           res != status::ok) {
            if(rctx->transaction()) {
                abort_transaction(rctx->transaction(), req_info);
            }
            auto msg = "failed to begin the statement";
            on_completion(res,
                create_error_info(
                    error_code::sql_execution_exception,
                    msg,
                    res
                ), nullptr);
            utils::print_error(*rctx, msg);
            return true; // false is for unrecoverable abnormal error. This case is normal error.
        }
    }

    if (e->is_execute()) {
        auto* stmt = unsafe_downcast<executor::common::execute>(e->operators().get());
        auto& g = stmt->operators();
        job->callback([statement, on_completion, rctx, job, req_info](){  // callback is copy-based
            // let lambda own the statement so that they live longer by the end of callback
            (void)statement;
            if(rctx->record_channel()) {
                auto k = rctx->record_channel()->kind();
                if(k != executor::io::record_channel_kind::dump_channel && k != executor::io::record_channel_kind::null_record_channel) {
                    auto fetched = static_cast<std::int64_t>(rctx->record_channel()->statistics().total_record_count());
                    rctx->stats()->counter(counter_kind::fetched).count(fetched);
                }
            }
            rctx->storage_lock(nullptr); // release storage lock as soon as request complete
            external_log_stmt_end(*rctx, req_info, statement);
            abort_transaction_on_error(*rctx, req_info);
            on_completion(rctx->status_code(), rctx->error_info(), rctx->stats());
        });

        auto jobid = job->id();
        if(auto req = job->request()) {
            req->status(scheduler::request_detail_status::submitted);
            log_request(*req);
        }
        ts.schedule_task(scheduler::flat_task{
            scheduler::task_enum_tag<scheduler::flat_task_kind::bootstrap>,
            rctx.get(),
            g
        });
        if(sync) {
            ts.wait_for_progress(jobid);
        }
        return true;
    }
    if(!e->is_ddl() && !e->is_empty()) {
        // write on tasked mode
        auto* stmt = unsafe_downcast<executor::common::write_statement>(e->operators().get());
        job->callback([statement, on_completion, rctx, req_info](){  // callback is copy-based
            // let lambda own the statement so that they live longer by the end of callback
            (void)statement;
            rctx->storage_lock(nullptr); // release storage lock as soon as request complete
            external_log_stmt_end(*rctx, req_info, statement);
            abort_transaction_on_error(*rctx, req_info);
            on_completion(rctx->status_code(), rctx->error_info(), rctx->stats());
        });

        auto jobid = job->id();
        if(auto req = job->request()) {
            req->status(scheduler::request_detail_status::submitted);
            log_request(*req);
        }
        ts.schedule_task(scheduler::flat_task{
            scheduler::task_enum_tag<scheduler::flat_task_kind::write>,
            rctx.get(),
            stmt,
        });
        if(sync) {
            ts.wait_for_progress(jobid);
        }
        return true;
    }
    // DDL
    scheduler::statement_scheduler sched{ database.configuration(), *database.task_scheduler()};
    sched.schedule(*e->operators(), *rctx);
    external_log_stmt_end(*rctx, req_info, statement);
    if(rctx->transaction() && rctx->status_code() != status::ok) {
        abort_transaction(rctx->transaction(), req_info);
    }
    on_completion(rctx->status_code(), rctx->error_info(), rctx->stats());
    if(auto req = job->request()) {
        req->status(scheduler::request_detail_status::finishing);
        log_request(*req, rctx->status_code() == status::ok);
    }
    ts.unregister_job(job->id());
    return true;
}

bool execute_load(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx,  //NOLINT(performance-unnecessary-value-param)
    api::statement_handle prepared,
    maybe_shared_ptr<api::parameter_set const> parameters,
    std::vector<std::string> files,
    error_info_callback on_completion,
    request_info const& req_info
) {
    (void) req_info;
    auto req = std::make_shared<scheduler::request_detail>(scheduler::request_detail_kind::load);
    req->status(scheduler::request_detail_status::accepted);
    auto stmt = get_statement(prepared);
    if (stmt == nullptr) {
        auto err = create_statement_handle_error(prepared);
        auto rc = err->status();
        on_completion(rc, std::move(err));
        return false;
    }
    req->statement_text(stmt->body()->sql_text_shared());  //NOLINT
    log_request(*req);

    auto rctx = create_request_context(
        database,
        tx,
        nullptr,
        std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
        req_info,
        false,
        req
    );
    auto ldr = std::make_shared<executor::file::loader>(
        std::move(files),
        std::move(stmt),
        std::move(parameters),
        tx,
        database
    );
    rctx->job()->callback([on_completion=std::move(on_completion), rctx, ldr](){  // callback is copy-based
        (void)ldr; // to keep ownership
        on_completion(rctx->status_code(), rctx->error_info());
    });
    auto& ts = *rctx->scheduler();
    req->status(scheduler::request_detail_status::submitted);
    log_request(*req);

    ts.schedule_task(scheduler::flat_task{
        scheduler::task_enum_tag<scheduler::flat_task_kind::load>,
        rctx.get(),
        std::move(ldr)
    });
    return true;
}

static bool is_last(commit_response_kind_set const& response_kinds, commit_response_kind kind) {
    auto f = std::find(response_kinds.begin(), response_kinds.end(), kind);
    if(f == response_kinds.end()) {
        return false;
    }
    return ++f == response_kinds.end();
}

static void process_commit_callback(
    ::sharksfin::StatusCode st,
    ::sharksfin::ErrorCode ec,
    ::sharksfin::durability_marker_type marker,
    std::size_t const& jobid,
    std::shared_ptr<request_context> const& rctx,
    std::string const& txid,
    api::impl::database& database,
    api::commit_option const& option
) {
    [[maybe_unused]] auto inprocess_requests = database.requests_inprocess();
    if(database.stop_requested()) return;
    (void) ec;
    VLOG(log_debug_timing_event) << "/:jogasaki:timing:committing_end "
        << txid
        << " job_id:"
        << utils::hex(jobid);
    auto res = kvs::resolve(st);
    if(res != status::ok) {
        auto msg = utils::create_abort_message(*rctx);
        auto code = res == status::err_inactive_transaction ?
            error_code::inactive_transaction_exception :
            error_code::cc_exception;
        set_error_context(*rctx, code, msg, res);
        submit_commit_response(rctx, commit_response_kind::accepted, true, false, false);
        return;
    }
    rctx->transaction()->durability_marker(marker);

    // if auto dispose
    if (option.auto_dispose_on_success()) {
        api::transaction_handle handle{rctx->transaction()->surrogate_id(), rctx->transaction()->option()->session_id()};
        if (auto rc = database.destroy_transaction(handle); rc != jogasaki::status::ok) {
            VLOG(log_error) << log_location_prefix << "unexpected error destroying transaction: " << rc;
        }
    }
    auto response_kinds = rctx->commit_ctx()->response_kinds();
    bool last_less_equals_accepted = is_last(response_kinds, commit_response_kind::accepted);
    if(response_kinds.contains(commit_response_kind::accepted)) {
        static constexpr auto body = [](
            std::shared_ptr<request_context> const& rctx,
            bool last_less_equals_accepted
        ) {
            if(last_less_equals_accepted) {
                log_end_of_tx_and_commit_request(*rctx);
            }
            rctx->commit_ctx()->on_response()(commit_response_kind::accepted);
            if(last_less_equals_accepted) {
                // if the last response is accepted or requested, we can finish job and clean up resource here
                // (teardown is submitted after the commit task finishes, see commit_context::arrive_for_teardown())
                submit_commit_teardown_if_last(*rctx);
            }
        };
        if(global::config_pool()->direct_commit_callback()) {
            body(rctx, last_less_equals_accepted);
            return;
        }
        auto& ts = *rctx->scheduler();
        ts.schedule_task(
            scheduler::create_custom_task(rctx.get(), [rctx, last_less_equals_accepted]() {
                body(rctx, last_less_equals_accepted);
                return model::task_result::complete;
            }, model::task_transaction_kind::none)
        );
    }
    if(last_less_equals_accepted) {
        return;
    }
    // commit_response = stored, propagated, or undefined
    // current marker should have been set at least once on callback registration
    if(marker <= database.durable_manager()->current_marker()) {
        submit_commit_response(rctx, commit_response_kind::stored, false, false, false);
        return;
    }
    database.durable_manager()->add_to_waitlist(rctx);
}

scheduler::job_context::job_id_type commit_async(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx, //NOLINT(performance-unnecessary-value-param)
    commit_response_callback on_response,
    commit_response_kind_set response_kinds,
    commit_error_callback on_error,
    api::commit_option option,
    request_info const& req_info
) {
    // currently response_kinds contains at most one element
    assert_with_exception(response_kinds.size() <= 1, response_kinds);
    assert_with_exception(
        response_kinds.empty() || response_kinds.contains(commit_response_kind::accepted) ||
        response_kinds.contains(commit_response_kind::stored), response_kinds
    );

    auto req = std::make_shared<scheduler::request_detail>(scheduler::request_detail_kind::commit);
    req->status(scheduler::request_detail_status::accepted);
    req->transaction_id(tx->transaction_id());
    log_request(*req);

    auto rctx = create_request_context(
        database,
        tx,
        nullptr,
        std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
        req_info,
        false,
        req
    );
    rctx->commit_ctx(std::make_shared<commit_context>(std::move(on_response), response_kinds, std::move(on_error)));

    auto jobid = rctx->job()->id();
    std::string txid{tx->transaction_id()};

    auto cr = option.commit_response() != commit_response_kind::undefined ?
        option.commit_response() :
        database.config()->default_commit_response();
    assert_with_exception((cr == commit_response_kind::accepted || cr == commit_response_kind::stored), cr);
    tx->commit_response(cr);

    auto t = scheduler::create_custom_task(rctx.get(),
        [&database, rctx, jobid, txid, option]() {
        VLOG(log_debug_timing_event) << "/:jogasaki:timing:committing "
            << txid
            << " job_id:"
            << utils::hex(jobid);

        // used only for errors detected before calling the cc engine commit. Since the commit callback is never
        // registered in that case, the response side won't arrive, so submit teardown directly without
        // commit_context::arrive_for_teardown(). Once commit() is called, teardown must go through
        // submit_commit_teardown_if_last() below, otherwise the commit job is never torn down.
        auto handle_error = [](request_context& rctx) {
            log_end_of_tx_and_commit_request(rctx);
            rctx.commit_ctx()->on_error()(commit_response_kind::available, rctx.status_code(), rctx.error_info());
            scheduler::submit_teardown(rctx, true);
        };

        termination_state ts{};
        if (! rctx->transaction()->termination_mgr().try_set_going_to_commit(ts)) {
            set_error_context(
                *rctx,
                error_code::inactive_transaction_exception,
                "the other request already made to terminate the transaction",
                status::err_inactive_transaction
            );
            handle_error(*rctx);
            return model::task_result::complete;
        }
        if (! ts.task_empty()) {
            rctx->transaction()->state(transaction_state_kind::going_to_abort);
            set_error_context(
                *rctx,
                error_code::restricted_operation_exception,
                "commit requested while other transaction operations are on-going",
                status::err_illegal_operation
            );
            handle_error(*rctx);
            return model::task_result::complete;
        }

        rctx->transaction()->state(transaction_state_kind::going_to_commit);
        rctx->transaction()->profile()->set_commit_requested();
        [[maybe_unused]] auto b = rctx->transaction()->commit(
            [jobid, rctx, txid, &database, option](
                ::sharksfin::StatusCode st,
                ::sharksfin::ErrorCode ec,
                ::sharksfin::durability_marker_type marker
            ){
                rctx->transaction()->profile()->set_precommit_cb_invoked();
                process_commit_callback(st, ec, marker, jobid, rctx, txid, database, option);

                // release storage lock and storage reference scope as soon as commit callback completes
                // TODO when commit fails for tx with DDL, we need to repair storage metadata and then unlock
                rctx->transaction()->reset_storage_ref_scope();
                rctx->transaction()->storage_lock(nullptr);
            });
        // The cc engine commit call has returned. Usually the commit processing (including log flush if it's done
        // synchronously) has finished here, but for LTX waiting for preceding transactions the commit continues
        // and the callback is invoked later from another thread.
        // Submit teardown here if the response has already been processed. Otherwise the response side does it.
        // This avoids the teardown task to be resubmitted repeatedly while this task is waiting for the log flush.
        // Do not return before this call, otherwise the commit job is never torn down.
        submit_commit_teardown_if_last(*rctx);
        return model::task_result::complete;
    }, model::task_transaction_kind::none);
    rctx->job()->callback([rctx, txid, jobid](){
        // no-op just log and keep rctx
        VLOG_LP(log_trace) << "commit job end job_id:" << utils::hex(jobid) << " " << txid;
    });
    std::weak_ptr wrctx{rctx};
    rctx->job()->completion_readiness([wrctx=std::move(wrctx)]() {
        // The job completion needs to wait for the commit callback released by cc engine.
        // Because otherwise callback destruction (and that of req. and tx contexts) in cc engine results in
        // api call (such as shirakami::leave) made from inside cc engine.
        // This kind of reentrancy is not assured by the cc engine api, so the job completion should be delayed
        // so that teardown becomes the last to release those context objects.
        return wrctx.use_count() <= 1;
    });
    auto& ts = *rctx->scheduler();
    req->status(scheduler::request_detail_status::submitted);
    log_request(*req);
    ts.schedule_task(std::move(t));
    return jobid;
}

scheduler::job_context::job_id_type commit_async(
    api::impl::database& database,
    std::shared_ptr<transaction_context> tx, //NOLINT(performance-unnecessary-value-param)
    error_info_callback on_completion, //NOLINT(performance-unnecessary-value-param)
    api::commit_option option,
    request_info const& req_info
) {
    auto cr = option.commit_response() != commit_response_kind::undefined ?
        option.commit_response() :
        database.config()->default_commit_response();
    commit_response_kind_set responses{};
    if(cr == commit_response_kind::accepted || cr == commit_response_kind::available) {
        // currently accepted and available are treated the same
        responses.insert(commit_response_kind::accepted);
        cr = commit_response_kind::accepted;
    }
    if(cr == commit_response_kind::stored || cr == commit_response_kind::propagated) {
        responses.insert(commit_response_kind::stored);
        cr = commit_response_kind::stored;
    }
    option.commit_response(cr);
    return commit_async(
        database,
        std::move(tx),
        [on_completion](commit_response_kind) {
            on_completion(status::ok, std::make_shared<error::error_info>());
        },
        responses,
        [on_completion](commit_response_kind, status st, std::shared_ptr<error::error_info> error) {
            on_completion(st, std::move(error));
        },
        option,
        req_info
    );
}

status create_transaction(
    std::shared_ptr<transaction_context>& out,
    std::shared_ptr<api::transaction_option const> options
) {
    std::shared_ptr<transaction_context> ret{};
    if(auto res = details::init(*global::database_impl(), std::move(options), ret); res != status::ok) {
        return res;
    }
    out = std::move(ret);
    out->profile()->enabled(global::config_pool()->profile_commits());
    return status::ok;
}

void create_transaction_hook_for_testing(std::function<void()> hook) {
    details::create_transaction_hook = std::move(hook);
}

}  // namespace jogasaki::executor
