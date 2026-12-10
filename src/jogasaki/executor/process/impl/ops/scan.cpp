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
#include "scan.h"

#include <chrono>
#include <cstddef>
#include <utility>
#include <vector>

#include <takatori/descriptor/element.h>
#include <takatori/relation/sort_direction.h>
#include <takatori/util/downcast.h>
#include <takatori/util/infect_qualifier.h>
#include <takatori/util/reference_iterator.h>
#include <yugawara/binding/factory.h>
#include <yugawara/storage/column.h>
#include <yugawara/variable/criteria.h>
#include <yugawara/variable/nullity.h>

#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/data/small_record_store.h>
#include <jogasaki/error_code.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/process/impl/bound.h>
#include <jogasaki/executor/process/impl/ops/index_field_mapper.h>
#include <jogasaki/executor/process/impl/ops/write_existing.h>
#include <jogasaki/executor/process/impl/scan_range.h>
#include <jogasaki/executor/process/impl/variable_table.h>
#include <jogasaki/index/field_factory.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/iterator.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/request_cancel_config.h>
#include <jogasaki/request_context.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/cancel_request.h>
#include <jogasaki/utils/field_types.h>
#include <jogasaki/utils/get_storage_by_index_name.h>
#include <jogasaki/utils/handle_generic_error.h>
#include <jogasaki/utils/handle_kvs_errors.h>
#include <jogasaki/utils/lazy_checkpoint_holder.h>
#include <jogasaki/utils/modify_status.h>

#include "cancel_if_needed.h"
#include "context_helper.h"
#include "details/encode_key.h"
#include "details/error_abort.h"
#include "operator_base.h"
#include "scan_context.h"

namespace jogasaki::executor::process::impl::ops {

using takatori::util::unsafe_downcast;

scan::scan(
    operator_base::operator_index_type index,
    processor_info const& info,
    operator_base::block_index_type block_index,
    std::string_view storage_name,
    std::string_view secondary_storage_name,
    std::vector<index::field_info> key_fields,
    std::vector<index::field_info> value_fields,
    std::vector<details::secondary_index_field_info> secondary_key_fields,
    std::unique_ptr<operator_base> downstream,
    std::optional<std::size_t> limit,
    bool use_iscan,
    bool reverse
) :
    record_operator(index, info, block_index),
    use_secondary_(! secondary_storage_name.empty()),
    storage_name_(storage_name),
    secondary_storage_name_(secondary_storage_name),
    downstream_(std::move(downstream)),
    field_mapper_(
        use_secondary_,
        std::move(key_fields),
        std::move(value_fields),
        std::move(secondary_key_fields)
    ),
    limit_(limit),
    use_iscan_(use_iscan),
    reverse_(reverse)
{}

scan::scan(
    operator_base::operator_index_type index,
    processor_info const& info,
    operator_base::block_index_type block_index,
    yugawara::storage::index const& primary_idx,
    sequence_view<column const> columns,
    yugawara::storage::index const* secondary_idx,
    std::unique_ptr<operator_base> downstream,
    std::optional<std::size_t> limit,
    bool use_iscan,
    bool reverse
) :
    scan(
        index,
        info,
        block_index,
        primary_idx.simple_name(),
        secondary_idx != nullptr ? secondary_idx->simple_name() : "",
        index::create_fields(primary_idx, columns, info.vars_info_list()[block_index], true, true),
        index::create_fields(primary_idx, columns, info.vars_info_list()[block_index], false, true),
        create_secondary_key_fields(secondary_idx),
        std::move(downstream),
        limit,
        use_iscan,
        reverse
    )
{}

operation_status scan::process_record(abstract::task_context* context) {
    assert_with_exception(context != nullptr, context);
    context_helper ctx{*context};
    ctx.acquire_strand_if_needed();
    auto* p = ctx.find_context<scan_context>(index());
    auto stg = utils::get_existing_storage_by_index_name(storage_name());
    if (! p) {
        p = ctx.make_context<scan_context>(
            index(),
            block_index(),
            std::move(stg),
            use_secondary_ ? utils::get_existing_storage_by_index_name(secondary_storage_name()) : nullptr,
            ctx.transaction(),
            unsafe_downcast<impl::scan_range const>(ctx.task_context()->range()),  //NOLINT
            ctx.resource(),
            ctx.varlen_resource(),
            ctx.strand()
        );
    }
    return (*this)(*p, context);
}

operation_status scan::operator()(  //NOLINT(readability-function-cognitive-complexity)
    scan_context& ctx,
    abstract::task_context* context
) {
    if (ctx.aborted()) {
        return operation_status_kind::aborted;
    }
    if (ctx.state() == context_state::yielding) {
        assert_with_exception(ctx.it_ != nullptr);
        // scan is the top level operator (operators tree root), so the resume after yield is fairly simple than
        // other passive operators because there is no need to consider saving the contexts on the upstream operators.
        // We can resume simply by skipping open scan and calling next on the iterator.
        ctx.state(context_state::running_operator_body);
    }
    if(ctx.it_ == nullptr){
        if (ctx.range_->is_empty() || (limit_ && *limit_ == 0)){
            // range keys contain null, or the row count is zero. Nothing should match.
            finish(context);
            return operation_status_kind::ok;
        }
        if(auto res = open(ctx); res != status::ok) {
           // res can be status::err_type_mismatch, then ctx already filled with error info
           finish(context);
           return error_abort(ctx, res);
        }
        ctx.cp_.set_checkpoint();
    }
    auto target = ctx.variables().ref();
    auto resource = ctx.varlen_resource();
    status st{};
    std::size_t loop_count = 0;
    auto scan_block_size = global::config_pool()->scan_block_size();
    auto scan_yield_interval = static_cast<std::int64_t>(global::config_pool()->scan_yield_interval());
    auto previous_time = std::chrono::steady_clock::now();
    // A remote worker request lives only within its RPC, so RPC cancellation is always observed.
    auto cancel_enabled = utils::request_cancel_enabled(request_cancel_kind::scan)
        || (ctx.req_context() != nullptr && ctx.req_context()->remote_worker());
    while(true) {
        if(ctx.state() != context_state::calling_child) {
            if (cancel_enabled && cancel_if_needed(ctx)) {
                finish(context);
                return operation_status_kind::aborted;
            }
            if((st = ctx.it_->next()) != status::ok) {
                handle_kvs_errors(*ctx.req_context(), st);
                break;
            }
            std::string_view k{};
            std::string_view v{};
            ctx.cp_.release();
            if((st = ctx.it_->read_key(k)) != status::ok) {
                utils::modify_concurrent_operation_status(*ctx.transaction(), st, true);
                if(st == status::not_found) {
                    continue;
                }
                handle_kvs_errors(*ctx.req_context(), st);
                break;
            }
            if((st = ctx.it_->read_value(v)) != status::ok) {
                utils::modify_concurrent_operation_status(*ctx.transaction(), st, true);
                if (st == status::not_found) {
                    continue;
                }
                handle_kvs_errors(*ctx.req_context(), st);
                break;
            }
            auto& tx = ctx.strand() != nullptr ? *ctx.strand() : *ctx.tx_->object();
            if(st = field_mapper_.process(k, v, target, *ctx.stg_, tx, resource, *ctx.req_context());
               st != status::ok) {
                handle_kvs_errors(*ctx.req_context(), st);
                break;
            }
            ++ctx.record_count_;
        }
        if (downstream_) {
            ctx.state(context_state::calling_child);
            auto st2 = unsafe_downcast<record_operator>(downstream_.get())->process_record(context);
            if(st2.kind() == operation_status_kind::yield) {
                return operation_status_kind::yield;
            }
            if(st2.kind() == operation_status_kind::aborted) {
                ctx.cp_.reset();
                ctx.abort();
                finish(context);
                return operation_status_kind::aborted;
            }
            ctx.state(context_state::running_operator_body);
            if(st2.kind() == operation_status_kind::early_stop) {
                // the downstream requires no more records (e.g. forward with row count) - finish normally
                st = status::not_found;
                break;
            }
        }
        if (limit_ && *limit_ <= ctx.record_count_) {
            // reached the row count of the scan - finish normally
            st = status::not_found;
            break;
        }
        if (scan_block_size != 0 && scan_block_size <= loop_count ){
            loop_count = 0;
            auto current_time = std::chrono::steady_clock::now();
            auto elapsed_time =
                std::chrono::duration_cast<std::chrono::milliseconds>(current_time - previous_time);
            if (elapsed_time.count() >= scan_yield_interval) {
                ++ctx.yield_count_;
                VLOG_LP(log_trace_fine
                ) << "scan operator yields count:"
                  << ctx.yield_count_ << " loop_count:" << loop_count << " elapsed(us):"
                  << std::chrono::duration_cast<std::chrono::microseconds>(current_time - previous_time).count();
                ctx.state(context_state::yielding);
                return operation_status_kind::yield;
            }
        }
        loop_count++;
    }
    ctx.cp_.reset();
    finish(context);
    if (st != status::not_found) {
        return error_abort(ctx, st);
    }
    return operation_status_kind::ok;
}

operator_kind scan::kind() const noexcept {
    return operator_kind::scan;
}

std::string_view scan::storage_name() const noexcept {
    return storage_name_;
}

std::string_view scan::secondary_storage_name() const noexcept {
    return secondary_storage_name_;
}

void scan::finish(abstract::task_context* context) {
    if (! context) return;
    context_helper ctx{*context};
    if(auto* p = ctx.find_context<scan_context>(index())) {
        close(*p);
        p->release();
    }
    if (downstream_) {
        unsafe_downcast<record_operator>(downstream_.get())->finish(context);
    }
}
status scan::open(scan_context& ctx) {  //NOLINT(readability-make-member-function-const)
    auto& stg = use_secondary_ ? *ctx.secondary_stg_ : *ctx.stg_;
    const auto range = ctx.range_;
    const auto& begin = range->begin();
    const auto& end = range->end();
    auto& tx = ctx.strand() != nullptr ? *ctx.strand() : *ctx.tx_->object();
    kvs::scan_options options{};
    options.legacy_scan_ = ! use_iscan_;
    // the scan range (begin and end) is in the order of the index key also for the reverse scan
    options.reverse_ = reverse_;
    if(auto res = stg.content_scan(
            *ctx.req_context(),
            tx,
            begin.key(),
            begin.endpointkind(),
            end.key(),
            end.endpointkind(),
            options,
            ctx.it_
        ); res != status::ok) {
        handle_kvs_errors(*ctx.req_context(), res);
        handle_generic_error(*ctx.req_context(), res, error_code::sql_execution_exception);
        return res;
    }
    return status::ok;
}


std::optional<std::size_t> scan::limit() const noexcept {
    return limit_;
}

bool scan::use_iscan() const noexcept {
    return use_iscan_;
}

bool scan::reverse() const noexcept {
    return reverse_;
}

void scan::close(scan_context& ctx) {
    ctx.it_.reset();
}

std::vector<details::secondary_index_field_info> scan::create_secondary_key_fields(
    yugawara::storage::index const* idx
) {
    if (idx == nullptr) {
        return {};
    }
    std::vector<details::secondary_index_field_info> ret{};
    ret.reserve(idx->keys().size());
    yugawara::binding::factory bindings{};
    for(auto&& k : idx->keys()) {
        auto kc = bindings(k.column());
        auto t = utils::type_for(k.column().type());
        auto spec = k.direction() == relation::sort_direction::ascendant ?
            kvs::spec_key_ascending : kvs::spec_key_descending; // no storage spec with fields for read
        ret.emplace_back(
            t,
            k.column().criteria().nullity().nullable(),
            spec
        );
    }
    return ret;
}

void scan::dump() const noexcept {
    int width = 28;
    auto downstream_ptr = (downstream_ ? downstream_.get() : nullptr);
    operator_base::dump();
    std::string head = "        ";
    std::cerr << "    record_operator:\n"
       << "      scan:\n"
       << head << std::left << std::setw(width) << "use_secondary_:"
       << std::hex << (use_secondary_ ? "true" : "false") << "\n"
       << head << std::setw(width) << "storage_name_:"
       << storage_name_ << "\n"
       << head << std::setw(width) << "secondary_storage_name_:"
       << secondary_storage_name_ << "\n"
       << head << std::setw(width) << "downstream_:"
       << downstream_ptr <<  std::endl;
    if (downstream_) {
         downstream_ptr->dump("          ");
         std::cerr << "              "
             << to_parent_operator_name(*downstream_) << ":" << std::endl;
    }
    std::cerr << head << std::setw(width) << "field_mapper_:"
       << "not implemented yet" << std::endl;
}

}  // namespace jogasaki::executor::process::impl::ops
