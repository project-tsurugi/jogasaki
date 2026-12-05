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
#include "lob_processing.h"

#include <type_traits>

#include <takatori/util/string_builder.h>

#include <jogasaki/configuration.h>
#include <jogasaki/data/any.h>
#include <jogasaki/executor/expr/error.h>
#include <jogasaki/executor/expr/evaluator_context.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/lob/lob_reference.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/utils/assign_reference_tag.h>

namespace jogasaki::executor::expr {

using takatori::util::string_builder;

namespace {

constexpr std::uint64_t BLOB_CLOB_PADDING = 0xFFFFFFFFFFFFFFFFULL;

template <typename T>
std::enable_if_t<std::is_same_v<T, lob::clob_reference> || std::is_same_v<T, lob::blob_reference>, data::any>
pre_process_lob(T var, evaluator_context& ctx) {
    // assign lob reference tag before passing lob reference to functions
    if (global::config_pool()->udf_pass_mock_tag()) {
        var.reference_tag(BLOB_CLOB_PADDING);
        return {std::in_place_type<T>, var};
    }
    auto tag = utils::assign_reference_tag(
        ctx.transaction()->surrogate_id(),
        var.object_id()
    );
    if (! tag.has_value()) {
        ctx.add_error(
            {error_kind::unknown,
             string_builder{} << "unexpected error occurred during generating reference tag tx_id:"
                              << ctx.transaction()->surrogate_id() << " object_id:" << var.object_id()
                              << string_builder::to_string}
        );
        return data::any{std::in_place_type<class error>, error_kind::unknown};
    }
    var.reference_tag(tag);
    return {std::in_place_type<T>, var};
}

}  // namespace

data::any pre_process_if_lob(data::any in, evaluator_context& ctx) {
    if(in.type_index() == data::any::index<runtime_t<meta::field_type_kind::blob>>) {
        auto var = in.to<runtime_t<meta::field_type_kind::blob>>();
        return pre_process_lob<runtime_t<meta::field_type_kind::blob>>(var, ctx);
    }
    if(in.type_index() == data::any::index<runtime_t<meta::field_type_kind::clob>>) {
        auto var = in.to<runtime_t<meta::field_type_kind::clob>>();
        return pre_process_lob<runtime_t<meta::field_type_kind::clob>>(var, ctx);
    }
    return in;
}

}  // namespace jogasaki::executor::expr
