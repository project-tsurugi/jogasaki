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
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <boost/property_tree/ini_parser.hpp>
#include <boost/property_tree/ptree.hpp>
#include <gtest/gtest.h>

#include <takatori/util/downcast.h>
#include <tateyama/api/configuration.h>

#include <jogasaki/api/resource/bridge.h>
#include <jogasaki/commit_response.h>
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
