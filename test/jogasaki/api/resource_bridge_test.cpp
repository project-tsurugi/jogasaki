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
#include <ctime>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <glog/logging.h>
#include <sstream>
#include <string>
#include <string_view>
#include <unistd.h>
#include <boost/property_tree/ini_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <gtest/gtest.h>
#ifdef JOGASAKI_ENABLE_GRPC
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/distributed_query/test_root_certificate.h>
#include <tateyama/grpc/distributed_query/service_adapter.h>
#include <jogasaki/utils/finally.h>
#endif
#include <tateyama/framework/transactional_kvs_resource.h>
#include <jogasaki/kvs/database.h>

#include <takatori/util/downcast.h>
#include <tateyama/api/configuration.h>

#include <jogasaki/api/resource/bridge.h>
#include <jogasaki/commit_response.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/scheduler/serial_task_scheduler.h>
#include <jogasaki/scheduler/statement_scheduler.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/process/impl/variable_table_info.h>
#include <jogasaki/meta/field_type_kind.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/model/port.h>
#include <jogasaki/scheduler/hybrid_execution_mode.h>

#include "api_test_base.h"

namespace jogasaki::api::resource {

using namespace std::literals::string_literals;
using namespace jogasaki;
using namespace jogasaki::model;
using namespace jogasaki::executor;
using namespace jogasaki::scheduler;
using namespace jogasaki::mock;

using takatori::util::unsafe_downcast;

using kind = meta::field_type_kind;

class resource_bridge_test :
    public ::testing::Test,
    public testing::api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        auto cfg = std::make_shared<configuration>();
        db_setup(cfg);
    }

    void TearDown() override {
        db_teardown();
    }
};

using namespace std::string_view_literals;

static constexpr std::string_view default_configuration {  // NOLINT
    "[sql]\n"
        "thread_pool_size=50\n"
        "enable_index_join=false\n"
        "stealing_enabled=true\n"
        "default_partitions=5\n"
        "stealing_wait=1\n"
        "task_polling_wait=0\n"
        "lightweight_job_level=0\n"
        "enable_hybrid_scheduler=true\n"
        "commit_response=PROPAGATED\n"
    "[datastore]\n"
        "log_location=\n"
};

TEST_F(resource_bridge_test, resource_cfg) {
    std::stringstream ss{
        "[sql]\n"
        "thread_pool_size=99\n"
        "busy_worker=true\n"
        "enable_index_join=true\n"
        "[datastore]\n"
        "log_location=LOCATION\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};

    auto c = api::resource::convert_config(cfg);
    EXPECT_EQ(99, c->thread_pool_size());
    EXPECT_TRUE(c->busy_worker());
    EXPECT_TRUE(c->enable_index_join());

    // convert_config handles config entries necessary for jogasaki db initialization
    EXPECT_EQ("", c->db_location());
}

TEST_F(resource_bridge_test, cfg_default_value) {
    // verify default configuration is applied if input config stream has no entry
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    EXPECT_EQ(50, c->thread_pool_size());
}

TEST_F(resource_bridge_test, enum_cfg) {
    {
        std::stringstream ss{
            "[sql]\n"
        };
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        ASSERT_TRUE(c);
        EXPECT_EQ(commit_response_kind::propagated, c->default_commit_response());
    }
    {
        std::stringstream ss{
            "[sql]\n"
            "commit_response=AVAILABLE\n"
        };
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        ASSERT_TRUE(c);
        EXPECT_EQ(commit_response_kind::available, c->default_commit_response());
    }
    {
        std::stringstream ss{
            "[sql]\n"
            "commit_response=bad_value\n"
        };
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        EXPECT_FALSE(c);
    }
}

TEST_F(resource_bridge_test, invalid_entry) {
    // verify detect invalid value and exception caught
    std::stringstream ss{
        "[sql]\n"
        "thread_pool_size=bad_string_value\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    EXPECT_FALSE(c);
}

static constexpr std::string_view udf_default_configuration {
    "[udf]\n"
    "endpoint=dns:///localhost:50051\n"
    "secure=false\n"
    "[grpc_server]\n"
    "endpoint=dns:///localhost:52345\n"
    "secure=false\n"
};

TEST_F(resource_bridge_test, udf_secure_default_value) {
    std::stringstream ss{
        "[udf]\n"
        "endpoint=A\n"
    };
    tateyama::api::configuration::whole cfg{ss, udf_default_configuration};

    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ("A", c->endpoint());
    ASSERT_EQ(1, c->secure_values().size());
    EXPECT_FALSE(c->secure_values()[0]);
    EXPECT_FALSE(c->secure());
    EXPECT_EQ("dns:///localhost:52345", c->grpc_server_endpoint());
    EXPECT_FALSE(c->grpc_server_secure());
}

TEST_F(resource_bridge_test, udf_multi_secure_cfg) {
    std::stringstream ss{
        "[udf]\n"
        "endpoint=A | B | C\n"
        "secure=false | true | false\n"
        "[grpc_server]\n"
        "endpoint=X | Y | Z\n"
        "secure=true\n"
    };
    tateyama::api::configuration::whole cfg{ss, udf_default_configuration};

    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ("A | B | C", c->endpoint());
    ASSERT_EQ(3, c->secure_values().size());
    EXPECT_FALSE(c->secure_values()[0]);
    EXPECT_TRUE(c->secure_values()[1]);
    EXPECT_FALSE(c->secure_values()[2]);
    EXPECT_FALSE(c->secure()); // legacy scalar accessor returns the first UDF value
    EXPECT_EQ("X | Y | Z", c->grpc_server_endpoint());
    EXPECT_TRUE(c->grpc_server_secure()); // grpc_server.secure remains scalar
}

TEST_F(resource_bridge_test, invalid_udf_multi_secure_cfg) {
    std::stringstream ss{
        "[udf]\n"
        "secure=false|invalid|true\n"
    };
    tateyama::api::configuration::whole cfg{ss, udf_default_configuration};

    auto c = api::resource::convert_config(cfg);
    EXPECT_FALSE(c);
}


TEST_F(resource_bridge_test, index_selection_cfg) {
    // verify the parameters for the index selection of the compiler are read
    std::stringstream ss{
        "[sql]\n"
        "dev_index_equivalent_selectivity=0.2\n"
        "dev_index_full_bound_selectivity=0.4\n"
        "dev_index_half_bound_selectivity=1\n"
        "dev_index_selectivity_decay=0\n"
        "dev_index_indirect_access_weight=0.5\n"
        "dev_index_sort_cost=0\n"
        "dev_index_max_early_stop_limit_count=0\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_DOUBLE_EQ(0.2, c->index_equivalent_selectivity());
    EXPECT_DOUBLE_EQ(0.4, c->index_full_bound_selectivity());
    EXPECT_DOUBLE_EQ(1.0, c->index_half_bound_selectivity());
    EXPECT_DOUBLE_EQ(0.0, c->index_selectivity_decay());
    EXPECT_DOUBLE_EQ(0.5, c->index_indirect_access_weight());
    EXPECT_DOUBLE_EQ(0.0, c->index_sort_cost());
    EXPECT_EQ(0, c->index_max_early_stop_limit_count());
}

TEST_F(resource_bridge_test, index_selection_cfg_default_value) {
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_DOUBLE_EQ(0.1, c->index_equivalent_selectivity());
    EXPECT_DOUBLE_EQ(0.3, c->index_full_bound_selectivity());
    EXPECT_DOUBLE_EQ(0.6, c->index_half_bound_selectivity());
    EXPECT_DOUBLE_EQ(1.0, c->index_selectivity_decay());
    EXPECT_DOUBLE_EQ(2.0, c->index_indirect_access_weight());
    EXPECT_DOUBLE_EQ(0.1, c->index_sort_cost());
    EXPECT_EQ(10000, c->index_max_early_stop_limit_count());
}

TEST_F(resource_bridge_test, index_selection_cfg_out_of_range) {
    // verify the values out of the range (including NaN, infinity and negative integer) are rejected
    for(auto&& entry : {
        "dev_index_equivalent_selectivity=0",
        "dev_index_equivalent_selectivity=1.5",
        "dev_index_equivalent_selectivity=nan",
        "dev_index_full_bound_selectivity=0",
        "dev_index_half_bound_selectivity=1.01",
        "dev_index_selectivity_decay=-0.1",
        "dev_index_selectivity_decay=1.1",
        "dev_index_selectivity_decay=nan",
        "dev_index_indirect_access_weight=0",
        "dev_index_indirect_access_weight=inf",
        "dev_index_sort_cost=-1",
        "dev_index_sort_cost=nan",
        "dev_index_sort_cost=inf",
        "dev_index_max_early_stop_limit_count=-1",
    }) {
        SCOPED_TRACE(entry);
        std::stringstream ss{"[sql]\n"s + entry + "\n"};
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        EXPECT_FALSE(c);
    }
}

TEST_F(resource_bridge_test, table_metadata_lock_shards_cfg) {
    std::stringstream ss{
        "[sql]\n"
        "dev_table_metadata_lock_shards=4\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(4, c->table_metadata_lock_shards());
}

TEST_F(resource_bridge_test, table_metadata_lock_shards_cfg_default_value) {
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(0, c->table_metadata_lock_shards());
}

TEST_F(resource_bridge_test, table_metadata_lock_shards_cfg_empty_value) {
    // empty value is regarded as omitted, and the default of the compiler is used
    std::stringstream ss{
        "[sql]\n"
        "dev_table_metadata_lock_shards=\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(0, c->table_metadata_lock_shards());
}

TEST_F(resource_bridge_test, table_metadata_lock_shards_cfg_empty_default_value) {
    // the default configuration file (src/defaults/sql.ini) gives empty value as the default
    std::string_view default_with_empty{
        "[sql]\n"
            "dev_table_metadata_lock_shards=\n"
        "[datastore]\n"
            "log_location=\n"
    };
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_with_empty};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(0, c->table_metadata_lock_shards());
}

TEST_F(resource_bridge_test, table_metadata_lock_shards_cfg_out_of_range) {
    for(auto&& entry : {
        "dev_table_metadata_lock_shards=0",
        "dev_table_metadata_lock_shards=-1",
    }) {
        SCOPED_TRACE(entry);
        std::stringstream ss{"[sql]\n"s + entry + "\n"};
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        EXPECT_FALSE(c);
    }
}

TEST_F(resource_bridge_test, request_factory_uses_same_scheduler_for_request_statement_and_job) {
    scheduler::serial_task_scheduler override{};
    for (auto* selected : {static_cast<scheduler::task_scheduler*>(nullptr),
                          static_cast<scheduler::task_scheduler*>(&override)}) {
        auto* expected = selected ? selected : db_impl()->task_scheduler();
        auto request = api::impl::create_request_context(*db_impl(), {}, {}, {}, {}, false, {}, selected);
        EXPECT_EQ(expected, request->scheduler().get());
        EXPECT_EQ(expected, std::addressof(request->stmt_scheduler()->get_task_scheduler()));
        EXPECT_NO_THROW(expected->unregister_job(request->job()->id()));
    }
}
TEST_F(resource_bridge_test, maintenance_and_quiescent_bridge_do_not_create_database) {
    for (auto mode : {framework::boot_mode::maintenance_standalone, framework::boot_mode::maintenance_server,
                      framework::boot_mode::quiescent_server}) {
        framework::environment env{mode, {}};
        bridge resource{};
        EXPECT_TRUE(resource.setup(env)); EXPECT_TRUE(resource.start(env));
        EXPECT_EQ(nullptr, resource.database());
        EXPECT_TRUE(resource.shutdown(env));
    }
}

#ifdef JOGASAKI_ENABLE_GRPC
TEST_F(resource_bridge_test, missing_remote_servers_fail_start_and_allow_retry) {
    ASSERT_EQ(status::ok, db_impl()->stop());
    auto cfg = db_impl()->configuration();
    cfg->distributed_query_coordinator_enabled(true);
    cfg->distributed_query_remote_servers({});
    EXPECT_EQ(status::err_invalid_argument, db_impl()->start());
    cfg->distributed_query_remote_servers({{"worker", "dns:///localhost:12345", false, distributed_query::root_certificate_source::none, {}}});
    // nothing listens on the worker: catalog management starts empty and does not call GetRemoteCatalog
    ASSERT_EQ(status::ok, db_impl()->start());
    auto manager = db_impl()->remote_catalogs_manager();
    ASSERT_TRUE(manager);
    ASSERT_TRUE(manager->entries());
    EXPECT_TRUE(manager->entries()->empty());
    EXPECT_TRUE(db_impl()->remote_server_channels().find_channel("worker"));
    auto channel = db_impl()->remote_server_channels().find_channel("worker");
    ASSERT_EQ(status::ok, db_impl()->stop());
    ASSERT_EQ(status::ok, db_impl()->start());
    EXPECT_NE(channel, db_impl()->remote_server_channels().find_channel("worker"));
}

TEST_F(resource_bridge_test, distributed_query_roles_are_independent) {
    for (bool coordinator : {false, true}) {
        for (bool remote : {false, true}) {
            std::stringstream ss{};
            ss << "[distributed_query_coordinator]\nenabled=" << (coordinator ? "true" : "false")
               << "\n[distributed_query_remote]\nenabled=" << (remote ? "true" : "false")
               << "\n[distributed_query_client]\nname=worker\nuri=dns:///localhost:12345\n";
            tateyama::api::configuration::whole cfg{ss, "[distributed_query_coordinator]\nenabled=false\n[distributed_query_remote]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
            auto converted = api::resource::convert_config(cfg);
            ASSERT_TRUE(converted);
            EXPECT_EQ(coordinator, converted->distributed_query_coordinator_enabled());
            EXPECT_EQ(coordinator ? 1U : 0U, converted->distributed_query_remote_servers().size());
        }
    }
}

TEST_F(resource_bridge_test, disabled_coordinator_ignores_invalid_client_settings) {
    for (auto const& role : {"", "[distributed_query_coordinator]\nenabled=false\n"}) {
        std::stringstream ss{std::string{role} + "[distributed_query_client]\nname=worker\nuri=invalid\nsecure=invalid\n"};
        tateyama::api::configuration::whole cfg{ss, "[distributed_query_coordinator]\nenabled=false\n[distributed_query_remote]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
        auto converted = api::resource::convert_config(cfg);
        ASSERT_TRUE(converted);
        EXPECT_FALSE(converted->distributed_query_coordinator_enabled());
        EXPECT_TRUE(converted->distributed_query_remote_servers().empty());
    }
}

TEST_F(resource_bridge_test, enabled_coordinator_requires_remote_servers) {
    for (auto const& client : {"", "[distributed_query_client]\nname=\nuri=\n"}) {
        std::stringstream ss{std::string{"[distributed_query_coordinator]\nenabled=true\n"} + client};
        tateyama::api::configuration::whole cfg{ss, "[distributed_query_coordinator]\nenabled=false\n[distributed_query_remote]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
        EXPECT_FALSE(api::resource::convert_config(cfg));
    }
}

TEST_F(resource_bridge_test, invalid_coordinator_flag_is_rejected) {
    std::stringstream ss{"[distributed_query_coordinator]\nenabled=invalid\n"};
    tateyama::api::configuration::whole cfg{ss, "[distributed_query_coordinator]\nenabled=false\n[distributed_query_remote]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
    EXPECT_FALSE(api::resource::convert_config(cfg));
}

TEST_F(resource_bridge_test, reserved_or_duplicate_remote_server_names_are_rejected) {
    for (auto const* client : {
             "name=local\nuri=dns:///localhost:12345\n",
             "name=worker|worker\nuri=dns:///localhost:12345|dns:///localhost:12346\n",
         }) {
        SCOPED_TRACE(client);
        std::stringstream ss{std::string{"[distributed_query_coordinator]\nenabled=true\n[distributed_query_client]\n"} + client};
        tateyama::api::configuration::whole cfg{ss, "[distributed_query_coordinator]\nenabled=false\n[distributed_query_remote]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
        EXPECT_FALSE(api::resource::convert_config(cfg));
    }
}

TEST_F(resource_bridge_test, disabled_coordinator_does_not_initialize_channels_or_catalogs) {
    ASSERT_EQ(status::ok, db_impl()->stop());
    auto cfg = db_impl()->configuration();
    cfg->distributed_query_coordinator_enabled(false);
    cfg->distributed_query_remote_servers({{"worker", "dns:///localhost:12345", false, distributed_query::root_certificate_source::none, {}}});
    ASSERT_EQ(status::ok, db_impl()->start());
    EXPECT_FALSE(db_impl()->remote_server_channels().find_channel("worker"));
    EXPECT_FALSE(db_impl()->remote_catalogs());
}

class remote_bridge_lifecycle_test : public ::testing::Test {
public:
    void SetUp() override {
        temporary_.prepare();
        kvs_ = kvs::database::open({{"location", temporary_.path()}});
        ASSERT_TRUE(kvs_);
        std::stringstream input{};
        input << "[sql]\nthread_pool_size=2\n[datastore]\nlog_location=" << temporary_.path()
              << "\n[distributed_query_remote]\nenabled=true\n";
        auto cfg = std::make_shared<tateyama::api::configuration::whole>(input, std::string{default_configuration} + "\n[distributed_query_remote]\nenabled=false\n[distributed_query_coordinator]\nenabled=false\n");
        env_ = std::make_unique<framework::environment>(framework::boot_mode::database_server, cfg);
        env_->resource_repository().add(std::make_shared<framework::transactional_kvs_resource>(kvs_->handle()));
        resource_ = std::make_unique<bridge>();
        ASSERT_TRUE(resource_->setup(*env_));
    }
    void TearDown() override {
        if (resource_ && env_) resource_->shutdown(*env_);
        resource_.reset();
        env_.reset();
        if (kvs_) EXPECT_TRUE(kvs_->close());
        kvs_.reset(); temporary_.clean();
    }
    void add_adapter() {
        env_->resource_repository().add(
            std::make_shared<tateyama::grpc::distributed_query::service_adapter>());
    }
protected:
    test::temporary_folder temporary_{};
    std::shared_ptr<kvs::database> kvs_{};
    std::unique_ptr<framework::environment> env_{};
    std::unique_ptr<bridge> resource_{};
};
TEST_F(remote_bridge_lifecycle_test, missing_adapter_failure_can_retry_after_shutdown) {
    EXPECT_FALSE(resource_->start(*env_));
    add_adapter();
    ASSERT_TRUE(resource_->start(*env_));
    ASSERT_TRUE(resource_->shutdown(*env_));
    ASSERT_TRUE(resource_->start(*env_));
}
TEST_F(remote_bridge_lifecycle_test, missing_adapter_stop_failure_is_retried_on_shutdown) {
    ASSERT_FALSE(resource_->start(*env_));
    ASSERT_NE(nullptr, resource_->database());
    auto& database = impl::get_impl(*resource_->database());
    auto pending_request = database.requests_inprocess();
    EXPECT_EQ(2U, database.requests_inprocess().count());
    // Retain a request reference so the missing-adapter cleanup takes the stop timeout path.
    EXPECT_FALSE(resource_->start(*env_));
    EXPECT_NE(nullptr, database.task_scheduler());
    pending_request.reset();
    EXPECT_EQ(1U, database.requests_inprocess().count());

    ASSERT_TRUE(resource_->shutdown(*env_));
    EXPECT_EQ(nullptr, database.task_scheduler());
    if (database.task_scheduler()) {
        EXPECT_EQ(status::ok, database.stop());
    }

    add_adapter();
    ASSERT_TRUE(resource_->start(*env_));
}

namespace {
class configuration_log_capture final : public google::LogSink {
public:
    void send(google::LogSeverity severity, char const*, char const*, int,
              std::tm const*, char const* message, std::size_t length) override {
        if (severity != google::GLOG_INFO) return;
        std::lock_guard lock{mutex_};
        messages_.append(message, length).append("\n");
    }
    [[nodiscard]] std::string messages() const {
        std::lock_guard lock{mutex_};
        return messages_;
    }
private:
    mutable std::mutex mutex_{};
    std::string messages_{};
};
}

TEST(resource_bridge_configuration_test, logs_roles_and_server_settings_without_certificate_or_full_uri) {
    test::temporary_folder directory{};
    directory.prepare();
    auto cleanup = utils::finally([&] { directory.clean(); });
    auto certificate = std::filesystem::path{directory.path()} / "private-root.pem";
    { std::ofstream out{certificate}; out << ::jogasaki::testing::remote_test_root_certificate; }
    auto minloglevel = FLAGS_minloglevel;
    FLAGS_minloglevel = 0;
    auto restore_logging = utils::finally([&] { FLAGS_minloglevel = minloglevel; });
    for (bool remote_enabled : {false, true}) {
        SCOPED_TRACE(remote_enabled);
        configuration_log_capture capture{};
        google::AddLogSink(&capture);
        auto remove_sink = utils::finally([&] { google::RemoveLogSink(&capture); });
        std::stringstream input{};
        input << "[distributed_query_coordinator]\nenabled=true\n"
              << "[distributed_query_remote]\nenabled=" << std::boolalpha << remote_enabled << "\n"
              << "[distributed_query_client]\nname=worker|second\n"
              << "uri=dns:///worker.example.test:49381|unix:///tmp/private-dq.sock\n"
              << "secure=true|false\nroot_cert=" << certificate.string() << "|unused-secret.pem\n";
        auto config = std::make_shared<tateyama::api::configuration::whole>(input,
            std::string{default_configuration} + "\n[distributed_query_coordinator]\nenabled=false\n"
            "[distributed_query_remote]\nenabled=false\n[distributed_query_client]\n"
            "name=\nuri=\nsecure=false\nroot_cert=grpc_default\n");
        framework::environment env{framework::boot_mode::database_server, config};
        bridge resource{};
        ASSERT_TRUE(resource.setup(env));
        auto messages = capture.messages();
        EXPECT_NE(std::string::npos, messages.find("distributed_query_coordinator.enabled=1"));
        EXPECT_NE(std::string::npos, messages.find(std::string{"distributed_query_remote.enabled="} + (remote_enabled ? "1" : "0")));
        EXPECT_NE(std::string::npos, messages.find("event:validated server_count:2"));
        EXPECT_NE(std::string::npos, messages.find("event:server name:worker uri_scheme:dns secure:true"));
        EXPECT_NE(std::string::npos, messages.find("event:server name:second uri_scheme:unix secure:false"));
        for (auto const& secret : {"BEGIN CERTIFICATE", "private-root.pem", "unused-secret.pem",
                                   "worker.example.test", "/tmp/private-dq.sock"}) {
            EXPECT_EQ(std::string::npos, messages.find(secret)) << secret;
        }
    }
}

TEST(resource_bridge_configuration_test, rejects_invalid_remote_enabled_during_setup) {
    std::stringstream input{"[distributed_query_remote]\nenabled=invalid\n"};
    auto config = std::make_shared<tateyama::api::configuration::whole>(input,
        std::string{default_configuration} + "\n[distributed_query_remote]\nenabled=false\n");
    framework::environment env{framework::boot_mode::database_server, config};
    bridge resource{};
    bool result{true};
    EXPECT_NO_THROW(result = resource.setup(env));
    EXPECT_FALSE(result);
    EXPECT_EQ(nullptr, resource.database());
}
TEST_F(resource_bridge_test, rejects_invalid_client_lists_and_uris_when_enabled) {
    for (auto const& client : {
        "name=worker|second\nuri=dns:///localhost:12345\n",
        "name=worker\nuri=dns:///localhost:12345\nsecure=true|false\n",
        "name=first|second\nuri=dns:///localhost:12345|dns:///localhost:12346\nsecure=false\n",
        "name=first|second\nuri=dns:///localhost:12345|dns:///localhost:12346\nroot_cert=grpc_default\n",
        "name=worker\nuri=dns:///localhost:12345\nsecure=\n",
        "name=worker\nuri=dns:///localhost:12345\nroot_cert=grpc_default|grpc_default\n",
        "name=worker\nuri=unsupported://host\n",
        "name=worker\nuri=dns:///localhost:12345\nsecure=invalid\n",
        "name=worker\nuri=dns:///localhost:12345\nsecure=true\nroot_cert=relative-missing.pem\n"}) {
        SCOPED_TRACE(client);
        std::stringstream input{std::string{"[distributed_query_coordinator]\nenabled=true\n[distributed_query_client]\n"} + client};
        tateyama::api::configuration::whole config{input,
            "[distributed_query_coordinator]\nenabled=false\n[distributed_query_client]\nname=\nuri=\nsecure=false\nroot_cert=grpc_default\n"};
        EXPECT_FALSE(api::resource::convert_config(config));
    }
}
TEST(resource_bridge_configuration_test, tls_defaults_cover_each_server) {
    constexpr std::string_view base_defaults{
        "[distributed_query_coordinator]\nenabled=false\n[distributed_query_client]\n"
        "name=\nuri=\n"};
    for (bool declared_defaults : {false, true}) {
        auto defaults = std::string{base_defaults};
        if (declared_defaults) defaults += "secure=false\nroot_cert=grpc_default\n";
        for (std::size_t count : {1U, 2U}) {
            for (bool tls : {false, true}) {
                SCOPED_TRACE(::testing::Message{} << "declared defaults=" << declared_defaults << ", servers=" << count << ", explicit TLS=" << tls);
                std::stringstream input{};
                input << "[distributed_query_coordinator]\nenabled=true\n[distributed_query_client]\n"
                      << "name=first" << (count == 2 ? "|second" : "") << "\n"
                      << "uri=dns:///localhost:12345" << (count == 2 ? "|dns:///localhost:12346" : "") << "\n";
                if (tls) input << "secure=true" << (count == 2 ? "|true" : "") << "\n";
                tateyama::api::configuration::whole config{input, defaults};
                auto converted = api::resource::convert_config(config);
                ASSERT_TRUE(converted);
                ASSERT_EQ(count, converted->distributed_query_remote_servers().size());
                for (auto const& server : converted->distributed_query_remote_servers()) {
                    EXPECT_EQ(tls, server.secure);
                    EXPECT_EQ(tls ? distributed_query::root_certificate_source::grpc_default_roots
                                  : distributed_query::root_certificate_source::none, server.root_certificate);
                    EXPECT_TRUE(server.pem_root_certs.empty());
                }
            }
        }
    }
}

TEST_F(resource_bridge_test, resolves_relative_certificate_and_defers_certificate_validation_to_grpc) {
    test::temporary_folder directory{};
    directory.prepare();
    auto cleanup = utils::finally([&] { directory.clean(); });
    auto certificate = std::filesystem::path{directory.path()} / "root.pem";
    auto parse = [&] {
        std::stringstream input{"[distributed_query_coordinator]\nenabled=true\n[distributed_query_client]\nname=worker\nuri=dns:///localhost:12345\nsecure=true\nroot_cert=root.pem\n"};
        tateyama::api::configuration::whole config{input,
            "[distributed_query_coordinator]\nenabled=false\n[distributed_query_client]\nname=\nuri=\n"};
        config.base_path(directory.path());
        return api::resource::convert_config(config);
    };
    EXPECT_FALSE(parse());
    { std::ofstream out{certificate}; out << "not a PEM certificate"; }
    auto unparsed = parse();
    ASSERT_TRUE(unparsed);
    ASSERT_EQ(1U, unparsed->distributed_query_remote_servers().size());
    EXPECT_EQ("not a PEM certificate", unparsed->distributed_query_remote_servers().front().pem_root_certs);
    std::string pem{::jogasaki::testing::remote_test_root_certificate};
    { std::ofstream out{certificate}; out << pem; }
    auto converted = parse();
    ASSERT_TRUE(converted);
    ASSERT_EQ(1U, converted->distributed_query_remote_servers().size());
    auto const& server = converted->distributed_query_remote_servers().front();
    EXPECT_EQ(distributed_query::root_certificate_source::pem, server.root_certificate);
    EXPECT_EQ(pem, server.pem_root_certs);
}

TEST_F(remote_bridge_lifecycle_test, database_start_failure_allows_retry) {
    // Create the database once without an adapter; the bridge stops it again.
    ASSERT_FALSE(resource_->start(*env_));
    ASSERT_NE(nullptr, resource_->database());
    add_adapter();
    auto configuration = impl::get_impl(*resource_->database()).configuration();
    configuration->distributed_query_coordinator_enabled(true);
    configuration->distributed_query_remote_servers({});
    EXPECT_FALSE(resource_->start(*env_));
    configuration->distributed_query_coordinator_enabled(false);
    ASSERT_TRUE(resource_->start(*env_));
}
#endif

static std::string read_default_configuration_file() {
    std::ifstream in{JOGASAKI_DEFAULT_CONFIGURATION_FILE};
    std::stringstream ss{};
    ss << in.rdbuf();
    return ss.str();
}

TEST_F(resource_bridge_test, default_configuration_file_has_sql_section_only) {
    // tateyama-bootstrap rejects a default configuration file whose section is defined elsewhere,
    // so the file provided by jogasaki must not have sections other than [sql]
    auto content = read_default_configuration_file();
    ASSERT_FALSE(content.empty());
    boost::property_tree::ptree tree{};
    std::istringstream in{content};
    boost::property_tree::read_ini(in, tree);
    ASSERT_EQ(1, tree.size());
    EXPECT_EQ("sql", tree.begin()->first);
}

TEST_F(resource_bridge_test, default_configuration_file_values) {
    // verify the default configuration file is accepted by convert_config and gives the expected values
    auto content = read_default_configuration_file();
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, content};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_LT(0, c->thread_pool_size());  // empty value - jogasaki decides from the number of cores
    EXPECT_TRUE(c->enable_index_join());
    EXPECT_EQ(5, c->default_partitions());
    EXPECT_EQ(commit_response_kind::stored, c->default_commit_response());
    EXPECT_EQ(100, c->maintenance_interval_ms());
    EXPECT_EQ(0, c->table_metadata_lock_shards());  // empty value - configuration is not changed
    EXPECT_EQ(8192, c->compiler_stack_guard_size_kb());
    EXPECT_EQ(256, c->compiler_stack_guard_margin_kb());
    EXPECT_EQ(3000, c->compiler_tree_depth_limit());
}

TEST_F(resource_bridge_test, compiler_tree_depth_limit_cfg) {
    for(std::size_t value : {0, 1, 5000}) {
        std::stringstream ss{"[sql]\ndev_compiler_tree_depth_limit="s + std::to_string(value) + "\n"};
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        ASSERT_TRUE(c);
        EXPECT_EQ(value, c->compiler_tree_depth_limit());
    }
}

TEST_F(resource_bridge_test, compiler_tree_depth_limit_cfg_default_value) {
    std::stringstream ss{"[sql]\n"};
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(3000, c->compiler_tree_depth_limit());
}

TEST_F(resource_bridge_test, compiler_tree_depth_limit_cfg_out_of_range) {
    std::stringstream ss{"[sql]\ndev_compiler_tree_depth_limit=-1\n"};
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    EXPECT_FALSE(api::resource::convert_config(cfg));
}

TEST_F(resource_bridge_test, compiler_stack_guard_cfg) {
    std::stringstream ss{
        "[sql]\n"
        "dev_compiler_stack_guard_size_kb=1024\n"
        "dev_compiler_stack_guard_margin_kb=64\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(1024, c->compiler_stack_guard_size_kb());
    EXPECT_EQ(64, c->compiler_stack_guard_margin_kb());
}

TEST_F(resource_bridge_test, compiler_stack_guard_cfg_default_value) {
    std::stringstream ss{
        "[sql]\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(8192, c->compiler_stack_guard_size_kb());
    EXPECT_EQ(256, c->compiler_stack_guard_margin_kb());
}

TEST_F(resource_bridge_test, compiler_stack_guard_cfg_max_size) {
    std::stringstream ss{
        "[sql]\n"
        "dev_compiler_stack_guard_size_kb=2097152\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(2097152, c->compiler_stack_guard_size_kb());
}

TEST_F(resource_bridge_test, compiler_stack_guard_cfg_disabled) {
    std::stringstream ss{
        "[sql]\n"
        "dev_compiler_stack_guard_size_kb=0\n"
    };
    tateyama::api::configuration::whole cfg{ss, default_configuration};
    auto c = api::resource::convert_config(cfg);
    ASSERT_TRUE(c);
    EXPECT_EQ(0, c->compiler_stack_guard_size_kb());
}

TEST_F(resource_bridge_test, compiler_stack_guard_cfg_out_of_range) {
    for(auto&& entry : {
        "dev_compiler_stack_guard_size_kb=-1",
        "dev_compiler_stack_guard_size_kb=2097153",
        "dev_compiler_stack_guard_size_kb=256",  // not greater than the margin
        "dev_compiler_stack_guard_margin_kb=63",
        "dev_compiler_stack_guard_margin_kb=8192",  // not less than the size
    }) {
        SCOPED_TRACE(entry);
        std::stringstream ss{"[sql]\n"s + entry + "\n"};
        tateyama::api::configuration::whole cfg{ss, default_configuration};
        auto c = api::resource::convert_config(cfg);
        EXPECT_FALSE(c);
    }
}

}
