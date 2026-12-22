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
#include <string_view>
#include <unordered_map>
#include <vector>
#include <gtest/gtest.h>

#include <takatori/util/stack_guard.h>

#include <jogasaki/api/field_type_kind.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/configuration.h>
#include <jogasaki/error_code.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/status.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace std::literals::string_literals;
using namespace jogasaki;

/**
 * @brief tests the stack guard region of the SQL compiler (dev_compiler_stack_guard_size_kb)
 */
class sql_compiler_stack_guard_test :
    public ::testing::Test,
    public api_test_base {

public:
    // change this flag to debug with explain
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        if (! takatori::util::run_with_stack_guard([] { return takatori::util::is_stack_guard_active(); })) {
            GTEST_SKIP() << "takatori is built without the stack guard";
        }
        auto cfg = std::make_shared<configuration>();
        cfg->trace_external_log(false);
        cfg->plan_recording(false);
        // a small region, so that the compiler exhausts it with a statement under the limits of the parser
        cfg->compiler_stack_guard_size_kb(region_size_kb);
        cfg->compiler_stack_guard_margin_kb(64);
        db_setup(cfg);
    }

    void TearDown() override {
        if (IsSkipped()) {
            return;
        }
        db_teardown();
    }

protected:
    static constexpr std::size_t region_size_kb = 1024;

    static std::string deep_or(std::size_t n, std::string_view first = "0") {
        std::stringstream ss{};
        ss << "SELECT count(*) FROM t WHERE c0 = " << first;
        for(std::size_t i = 1; i < n; ++i) {
            ss << " OR c0 = " << i;
        }
        return ss.str();
    }
};

TEST_F(sql_compiler_stack_guard_test, shallow) {
    execute_statement("CREATE TABLE t (c0 int)");
    execute_statement("INSERT INTO t VALUES (1)");
    std::vector<mock::basic_record> result{};
    execute_query(deep_or(10), result);
    ASSERT_EQ(1, result.size());
}

TEST_F(sql_compiler_stack_guard_test, too_deep) {
    // NOTE: the syntax tree must be under the limits of the parser in jogasaki, so that only the guard rejects it
    execute_statement("CREATE TABLE t (c0 int)");
    test_stmt_err(deep_or(2000), error_code::sql_limit_reached_exception);
}

TEST_F(sql_compiler_stack_guard_test, too_deep_with_placeholders) {
    // the statement with placeholders is also compiled in prepare()
    execute_statement("CREATE TABLE t (c0 int)");
    api::statement_handle prepared{};
    std::unordered_map<std::string, api::field_type_kind> variables{
        {"p0", api::field_type_kind::int4},
    };
    EXPECT_EQ(status::err_resource_limit_reached,
        db_->prepare(deep_or(2000, ":p0"), variables, prepared));
}

}
