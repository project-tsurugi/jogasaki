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

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <jogasaki/distributed_query/remote_server_configuration_validation.h>

namespace jogasaki::testing {

TEST(remote_server_configuration_validation_test, reports_only_recognized_uri_schemes) {
    EXPECT_EQ("dns", distributed_query::remote_server_uri_scheme("dns:///worker:49381"));
    EXPECT_EQ("unix", distributed_query::remote_server_uri_scheme("unix:///tmp/dq.sock"));
    for (auto uri : {"", "private-target", "private-host:49381", "user:secret@host"}) {
        EXPECT_EQ("other", distributed_query::remote_server_uri_scheme(uri));
    }
}

TEST(remote_server_configuration_validation_test, accepts_supported_targets) {
    for (auto uri : {"dns:///worker:1", "dns:///worker.example:65535", "dns:///127.0.0.1:0080", "dns:///[::1]:12345"}) {
        EXPECT_TRUE(distributed_query::valid_remote_server_uri(uri, false)) << uri;
        EXPECT_TRUE(distributed_query::valid_remote_server_uri(uri, true)) << uri;
    }
    EXPECT_TRUE(distributed_query::valid_remote_server_uri("unix:///tmp/dq.sock", false));
}

TEST(remote_server_configuration_validation_test, rejects_unsupported_targets) {
    for (auto uri : {"", "dns:///", "dns:///host", "dns:///:12345", "dns:///host:0", "dns:///host:65536",
                     "dns:///a:1,b:2", "dns:///user@host:1", "dns:///host:1/path", "dns:///ho st:1",
                     "dns:///::1:1", "dns:///[broken]:1", "unix://relative", "host:1"}) {
        EXPECT_FALSE(distributed_query::valid_remote_server_uri(uri, false)) << uri;
    }
    EXPECT_FALSE(distributed_query::valid_remote_server_uri("unix:///tmp/dq.sock", true));
    EXPECT_FALSE(distributed_query::valid_remote_server_uri(std::string{"dns:///h:1\0x", 12}, false));
}

TEST(remote_server_configuration_validation_test, accepts_consistent_credentials) {
    using source = distributed_query::root_certificate_source;
    EXPECT_TRUE(distributed_query::valid_remote_server_credentials({"worker", "dns:///worker:1", false, source::none, {}}));
    EXPECT_TRUE(distributed_query::valid_remote_server_credentials({"worker", "dns:///worker:1", true, source::grpc_default_roots, {}}));
    EXPECT_TRUE(distributed_query::valid_remote_server_credentials({"worker", "dns:///worker:1", true, source::pem, "pem-data"}));
}

TEST(remote_server_configuration_validation_test, rejects_inconsistent_credentials) {
    using source = distributed_query::root_certificate_source;
    for (auto const& configuration : std::vector<distributed_query::remote_server_configuration>{
             {"worker", "dns:///worker:1", false, source::grpc_default_roots, {}},
             {"worker", "dns:///worker:1", false, source::pem, "pem-data"},
             {"worker", "dns:///worker:1", true, source::none, {}},
             {"worker", "dns:///worker:1", true, source::grpc_default_roots, "unexpected"},
             {"worker", "dns:///worker:1", true, source::pem, {}},
         }) {
        EXPECT_FALSE(distributed_query::valid_remote_server_credentials(configuration));
    }
}

} // namespace jogasaki::testing
