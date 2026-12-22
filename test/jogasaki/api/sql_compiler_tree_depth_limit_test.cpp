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
#include <cstddef>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>
#include <gtest/gtest.h>

#include <jogasaki/configuration.h>
#include <jogasaki/error_code.h>
#include <jogasaki/mock/basic_record.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace jogasaki;

/**
 * @brief tests the limit of the depth of the SQL syntax tree (dev_compiler_tree_depth_limit)
 */
class sql_compiler_tree_depth_limit_test :
    public ::testing::Test,
    public api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void TearDown() override {
        db_teardown();
    }

protected:
    static std::shared_ptr<configuration> create_config() {
        auto cfg = std::make_shared<configuration>();
        cfg->trace_external_log(false);
        cfg->plan_recording(false);
        return cfg;
    }

    void setup_table(std::shared_ptr<configuration> cfg) {
        db_setup(std::move(cfg));
        execute_statement("CREATE TABLE t (c0 int)");
        execute_statement("INSERT INTO t VALUES (1)");
    }

    // each term makes the syntax tree deeper by one level
    static std::string or_terms(std::size_t n) {
        std::stringstream ss{};
        ss << "SELECT c0 FROM t WHERE c0 = 0";
        for(std::size_t i = 1; i < n; ++i) {
            ss << " OR c0 = " << i;
        }
        return ss.str();
    }

    void test_accepted(std::size_t n) {
        std::vector<mock::basic_record> result{};
        execute_query(or_terms(n), result);
        EXPECT_EQ(1, result.size());
    }

    // syntax_exception is raised by the limit of the parser, while the stack guard raises sql_limit_reached_exception
    void test_rejected(std::size_t n) {
        test_stmt_err(or_terms(n), error_code::syntax_exception);
    }
};

TEST_F(sql_compiler_tree_depth_limit_test, default_limit) {
    // the tree is a little deeper than the number of the terms
    setup_table(create_config());
    test_accepted(2900);
    test_rejected(3000);
}

TEST_F(sql_compiler_tree_depth_limit_test, custom_limit) {
    auto cfg = create_config();
    cfg->compiler_tree_depth_limit(200);
    setup_table(cfg);
    test_accepted(150);
    test_rejected(200);
}

TEST_F(sql_compiler_tree_depth_limit_test, no_limit) {
    auto cfg = create_config();
    cfg->compiler_tree_depth_limit(0);
    setup_table(cfg);
    test_accepted(3100);
}

}
