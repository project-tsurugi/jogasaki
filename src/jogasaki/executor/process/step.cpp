/*
 * Copyright 2018-2024 Project Tsurugi.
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
#include "step.h"

#include <memory>
#include <type_traits>
#include <utility>
#include <vector>

#include <takatori/util/downcast.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/reference_extractor.h>
#include <takatori/util/reference_iterator.h>
#include <takatori/util/sequence_view.h>

#include <jogasaki/executor/exchange/forward/step.h>
#include <jogasaki/executor/exchange/shuffle/step.h>
#include <jogasaki/executor/exchange/step.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/executor/process/abstract/process_executor.h>
#include <jogasaki/executor/process/impl/ops/io_info.h>
#include <jogasaki/executor/process/processor_info.h>
#include <jogasaki/executor/process/requires_single_partition.h>
#include <jogasaki/model/flow.h>
#include <jogasaki/model/port.h>
#include <jogasaki/utils/fail.h>

#include "flow.h"

namespace jogasaki::executor::process {

using jogasaki::executor::process::impl::ops::io_info;
using takatori::util::unsafe_downcast;

std::shared_ptr<io_info> step::create_io_info() {
    auto io = std::make_shared<class io_info>();

    // build inputs/outputs from io_exchange_map_ rather than input_ports()/output_ports() so that
    // the resulting indices are consistent with relation_io_map_, which is also derived from
    // takatori::plan::process::upstreams()/downstreams(). output_ports() order is not guaranteed
    // to follow downstreams() order because output ports are registered as a side-effect of
    // visiting downstream exchanges in an unordered_map, whose iteration order is unrelated to
    // downstreams() order.
    std::vector<impl::ops::input_info> inputs{};
    for(std::size_t i=0, n=io_exchange_map_->input_count(); i < n; ++i) {
        auto& xchg = *io_exchange_map_->input_at(i);
        switch(xchg.kind()) {
            case model::step_kind::forward: {
                auto& fwd = unsafe_downcast<exchange::forward::step>(xchg);
                inputs.emplace_back(
                    fwd.output_meta(),
                    fwd.output_order()
                );
                break;
            }
            case model::step_kind::group:
            case model::step_kind::aggregate:
            {
                auto& grp = unsafe_downcast<exchange::shuffle::step>(xchg);
                inputs.emplace_back(
                    grp.output_meta(),
                    grp.output_order()
                );
                break;
            }
            default:
                fail_with_exception();
        }
    }
    std::vector<impl::ops::output_info> outputs{};
    for(std::size_t i=0, n=io_exchange_map_->output_count(); i < n; ++i) {
        auto& xchg = *io_exchange_map_->output_at(i);
        switch(xchg.kind()) {
            case model::step_kind::forward:
            case model::step_kind::group:
            case model::step_kind::aggregate: {
                outputs.emplace_back(
                    xchg.input_meta(),
                    xchg.input_order()
                );
                break;
            }
            default:
                fail_with_exception();
        }
    }
    return std::make_shared<class io_info>(
        std::move(inputs),
        std::move(outputs),
        io_info::external_output_entity_type{}
    );
}

step::step(
    std::shared_ptr<processor_info> info,
    std::shared_ptr<class relation_io_map> relation_io_map,
    std::shared_ptr<class io_info> io_info,
    std::shared_ptr<variable_table const> host_variables
) :
    info_(std::move(info)),
    io_info_(std::move(io_info)),
    relation_io_map_(std::move(relation_io_map)),
    host_variables_(std::move(host_variables))
{}

std::shared_ptr<variable_table const> const& step::host_variables() const noexcept {
    return host_variables_;
}

model::step_kind step::kind() const noexcept {
    return model::step_kind::process;
}

std::size_t step::partitions() const noexcept {
    if (info_->details().has_scan_operator() ||
        info_->details().has_find_operator() ||
        info_->details().has_values_operator()) {
        return 1;
    }
    if (auto&& exchanges = io_exchange_map(); exchanges && requires_single_partition(*info_, *exchanges)) {
        // the process outputting ordered relation must not be split (tsurugi-issues#1589 R4). The upstream group or
        // aggregate exchange also provides single partition, as it is created for the partitions of this process.
        return 1;
    }
    return global::config_pool()->default_partitions();
}

void step::bind_io(std::shared_ptr<class io_exchange_map> exchanges) {
    if (io_info_) {
        fail_with_exception_msg("process I/O bindings must be initialized only once");
    }
    // Relation slots and runtime exchanges must describe the same inputs and outputs.
    // Otherwise operators can read or write using an incorrect slot index.
    auto const& relations = relation_io_map();
    if (!relations || !exchanges || exchanges->input_count() != relations->input_count() ||
        exchanges->output_count() != relations->output_count()) {
        fail_with_exception_msg("process relation and runtime I/O bindings disagree");
    }
    // Every slot needs an exchange: create_io_info() dereferences these pointers
    // to obtain column types and order.
    for (std::size_t i = 0; i < exchanges->input_count(); ++i) {
        if (!exchanges->input_at(i)) {
            fail_with_exception_msg("unbound process input slot");
        }
    }
    for (std::size_t i = 0; i < exchanges->output_count(); ++i) {
        if (!exchanges->output_at(i)) {
            fail_with_exception_msg("unbound process output slot");
        }
    }
    io_exchange_map(std::move(exchanges));
    io_info_ = create_io_info();
}

void step::activate(request_context& rctx) {
    if (!io_info_) {
        fail_with_exception_msg("process I/O metadata must be prepared before activation");
    }
    data_flow_object(
        rctx,
        std::make_unique<flow>(
            std::addressof(rctx),
            this,
            info_
        )
    );
}

void step::notify_prepared(request_context&) {
    // check if main inputs are already available
    // raise providing to start main tasks running soon
}

void step::notify_completed(request_context&) {
    // destroy process buffer
}

void step::partitions(std::size_t num) noexcept {
    partitions_ = num;
}

void step::executor_factory(std::shared_ptr<abstract::process_executor_factory> factory) noexcept {
    executor_factory_ = std::move(factory);
}

std::shared_ptr<abstract::process_executor_factory> const& step::executor_factory() const noexcept {
    return executor_factory_;
}

void step::io_info(std::shared_ptr<class io_info> arg) noexcept {
    io_info_ = std::move(arg);
}

std::shared_ptr<class io_info> const& step::io_info() const noexcept {
    return io_info_;
}

void step::relation_io_map(std::shared_ptr<class relation_io_map> arg) noexcept {
    relation_io_map_ = std::move(arg);
}

std::shared_ptr<class relation_io_map> const& step::relation_io_map() const noexcept {
    return relation_io_map_;
}

void step::io_exchange_map(std::shared_ptr<class io_exchange_map> arg) noexcept {
    io_exchange_map_ = std::move(arg);
}

std::shared_ptr<class io_exchange_map> const& step::io_exchange_map() const noexcept {
    return io_exchange_map_;
}
}
