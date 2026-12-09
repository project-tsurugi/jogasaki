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
#include "partitioned.h"

#include <exception>

#include <glog/logging.h>

#include <jogasaki/index/field_factory.h>
#include <jogasaki/kvs/coding_context.h>
#include <jogasaki/kvs/readable_stream.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/request_context.h>
#include <jogasaki/utils/handle_kvs_errors.h>

namespace jogasaki::sos::adapter {

// ---------------------------------------------------------------- partition_spec

status make_partition_spec(yugawara::storage::index const& index, partition_spec& out) {
    auto&& pkeys = index.partition_key_columns();
    for(auto&& e : pkeys) {
        if(e.prefix_extractor()) {
            return status::err_unsupported;
        }
    }
    auto fields = index::index_fields(index, true);
    partition_spec ret{};
    ret.key_fields_.reserve(fields.size());
    for(auto&& f : fields) {
        ret.key_fields_.emplace_back(partition_spec::key_field{f.type_, f.spec_, f.nullable_});
    }
    ret.partition_key_count_ = pkeys.size();
    out = std::move(ret);
    return status::ok;
}

}  // namespace jogasaki::sos::adapter
