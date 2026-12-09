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
#include <gtest/gtest.h>

#include <type_traits>

#include <jogasaki/distributed_query/remote_rpc_error.h>

namespace jogasaki::testing {

TEST(remote_rpc_error_test, classifies_transport_statuses) {
    auto timeout = distributed_query::classify_remote_rpc_error(grpc::StatusCode::DEADLINE_EXCEEDED);
    EXPECT_EQ(status::err_time_out, timeout.result);
    EXPECT_EQ(error_code::sql_request_timeout_exception, timeout.code);

    auto unavailable = distributed_query::classify_remote_rpc_error(grpc::StatusCode::UNAVAILABLE);
    EXPECT_EQ(status::err_io_error, unavailable.result);
    EXPECT_EQ(error_code::sql_execution_exception, unavailable.code);

    auto unsupported = distributed_query::classify_remote_rpc_error(grpc::StatusCode::UNIMPLEMENTED);
    EXPECT_EQ(status::err_unsupported, unsupported.result);
    EXPECT_EQ(error_code::unsupported_runtime_feature_exception, unsupported.code);

    EXPECT_EQ("[distributed-query] GetRemoteCatalog timed out",
              distributed_query::remote_rpc_message("GetRemoteCatalog", timeout));
}

TEST(remote_rpc_error_test, classifies_unknown_status_as_unclassified_error) {
    auto unknown = distributed_query::classify_remote_rpc_error(grpc::StatusCode::UNKNOWN);
    EXPECT_EQ(status::err_unknown, unknown.result);
    EXPECT_EQ(error_code::sql_execution_exception, unknown.code);
    EXPECT_EQ("failed: unclassified RPC error", unknown.reason);
}

TEST(remote_rpc_error_test, classifies_success_and_internal_failures) {
    auto ok = distributed_query::classify_remote_rpc_error(grpc::StatusCode::OK);
    EXPECT_EQ(status::ok, ok.result);
    EXPECT_EQ(error_code::none, ok.code);

    for (auto code : {grpc::StatusCode::DATA_LOSS, grpc::StatusCode::INTERNAL}) {
        auto internal = distributed_query::classify_remote_rpc_error(code);
        EXPECT_EQ(error_code::sql_execution_exception, internal.code);
    }
}

static_assert(noexcept(distributed_query::classify_remote_rpc_error(grpc::StatusCode::OK)));

} // namespace jogasaki::testing
