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
#pragma once



#include <string>

#include <jogasaki/distributed_query/remote_execution_block.h>

namespace tateyama::grpc::proto {
class RemoteExecutionBlock;
}

namespace jogasaki::distributed_query {

[[nodiscard]] tateyama::grpc::proto::RemoteExecutionBlock encode_remote_execution_block(
    remote_execution_block const& block);

[[nodiscard]] std::string serialize_remote_execution_block_proto(
    remote_execution_block const& block);

} // namespace jogasaki::distributed_query
