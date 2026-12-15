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

#include <tateyama/proto/distributed_query/remote_catalog.pb.h>

#include <jogasaki/distributed_query/remote_catalog_information.h>
#include <jogasaki/error_code.h>

namespace jogasaki::distributed_query {

/**
 * @brief coordinator-side decoder of a complete L3-02 RemoteCatalog into remote_catalog_information.
 * @details Performs wire validation only: RemoteDataType payloads, enum values, required messages and index ranges.
 * Optional indices stay absent rather than becoming 0. Ownership, names and semantic validation are handled by
 * the catalog management layer after decoding.
 */
class remote_catalog_decoder {
public:
    /**
     * @return error_code::none,
     * error_code::unsupported_runtime_feature_exception for an unknown oneof case or enum value, or a remote execution
     * excluded type (BIT, INTERVAL),
     * error_code::sql_execution_exception for a missing oneof value or required message, an unspecified or duplicate
     * enum value, an invalid type parameter, or an index out of range;
     * destination is unchanged on failure
     */
    [[nodiscard]] error_code decode(
        ::tateyama::grpc::proto::RemoteCatalog const& source,
        remote_catalog_information& destination,
        std::string& diagnostic) const;
};

}  // namespace jogasaki::distributed_query
