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
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <takatori/plan/forward.h>
#include <takatori/plan/graph.h>
#include <takatori/plan/process.h>
#include <takatori/plan/step.h>

#include <jogasaki/distributed_query/operation_location.h>

namespace jogasaki::testing {

namespace {

class dummy_operation_locations final : public distributed_query::operation_locations {
public:
    using steps_type = std::unordered_map<takatori::plan::step const*, location_id_set_type>;
    using names_type = std::unordered_map<location_id_type, std::string>;

    dummy_operation_locations(steps_type steps, names_type names) :
        steps_(std::move(steps)),
        names_(std::move(names))
    {}

    [[nodiscard]] location_id_set_type find(takatori::plan::step const& step) const override {
        queried_.emplace_back(std::addressof(step));
        return steps_.at(std::addressof(step));
    }

    [[nodiscard]] std::string location_name(location_id_type id) const override {
        return names_.at(id);
    }

    [[nodiscard]] std::vector<takatori::plan::step const*> const& queried() const noexcept {
        return queried_;
    }

private:
    steps_type steps_{};
    names_type names_{};
    mutable std::vector<takatori::plan::step const*> queried_{};
};

TEST(operation_location_test, captures_compiler_result_without_changing_graph) {
    takatori::plan::graph_type graph{};
    auto& local = graph.insert(takatori::plan::process{});
    graph.insert(takatori::plan::forward{});
    auto& first_remote = graph.insert(takatori::plan::process{});
    auto& second_remote = graph.insert(takatori::plan::process{});
    dummy_operation_locations query{
        {
            {std::addressof(local), {0, 7}},
            {std::addressof(first_remote), {7}},
            {std::addressof(second_remote), {8}},
        },
        {{7, "worker-a"}, {8, "worker-b"}},
    };

    auto result = distributed_query::capture_process_locations(graph, query);

    ASSERT_EQ(error_code::none, result.code) << result.error;
    ASSERT_TRUE(result.locations);
    EXPECT_EQ(3, result.locations->size());
    ASSERT_TRUE(result.locations->find(local));
    EXPECT_EQ(0, result.locations->find(local)->id);
    EXPECT_TRUE(result.locations->find(local)->server.empty());
    ASSERT_TRUE(result.locations->find(first_remote));
    EXPECT_EQ(7, result.locations->find(first_remote)->id);
    EXPECT_EQ("worker-a", result.locations->find(first_remote)->server);
    ASSERT_TRUE(result.locations->find(second_remote));
    EXPECT_EQ(8, result.locations->find(second_remote)->id);
    EXPECT_EQ("worker-b", result.locations->find(second_remote)->server);
    EXPECT_EQ(4, graph.size());
    EXPECT_EQ(3, query.queried().size());
}

TEST(operation_location_test, rejects_invalid_compiler_result) {
    using id_set = distributed_query::operation_locations::location_id_set_type;
    auto error_for = [](id_set ids, dummy_operation_locations::names_type names) {
        takatori::plan::graph_type graph{};
        auto& process = graph.insert(takatori::plan::process{});
        dummy_operation_locations query{{{std::addressof(process), std::move(ids)}}, std::move(names)};
        return distributed_query::capture_process_locations(graph, query);
    };

    auto empty = error_for({}, {});
    EXPECT_EQ(error_code::compile_exception, empty.code);
    EXPECT_FALSE(empty.locations);

    auto multiple = error_for({7, 8}, {{7, "worker-a"}, {8, "worker-b"}});
    EXPECT_EQ(error_code::compile_exception, multiple.code);
    EXPECT_FALSE(multiple.locations);

    auto unknown = error_for({9}, {});
    EXPECT_EQ(error_code::compile_exception, unknown.code);
    EXPECT_FALSE(unknown.locations);

    auto unnamed = error_for({7}, {{7, {}}});
    EXPECT_EQ(error_code::compile_exception, unnamed.code);
    EXPECT_FALSE(unnamed.locations);
}

TEST(operation_location_test, captured_result_does_not_retain_query) {
    takatori::plan::graph_type graph{};
    auto& process = graph.insert(takatori::plan::process{});
    auto query = std::make_shared<dummy_operation_locations>(
        dummy_operation_locations::steps_type{{std::addressof(process), {7}}},
        dummy_operation_locations::names_type{{7, "worker"}});
    std::weak_ptr<dummy_operation_locations> observer{query};

    auto result = distributed_query::capture_process_locations(graph, *query);
    query.reset();

    EXPECT_TRUE(observer.expired());
    ASSERT_TRUE(result.locations);
    ASSERT_TRUE(result.locations->find(process));
    EXPECT_EQ("worker", result.locations->find(process)->server);
    takatori::plan::process foreign{};
    EXPECT_EQ(nullptr, result.locations->find(foreign));
}

}  // namespace

}  // namespace jogasaki::testing
