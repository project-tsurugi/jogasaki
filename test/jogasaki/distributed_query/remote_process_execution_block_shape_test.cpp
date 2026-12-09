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

#include <vector>

#include <takatori/plan/forward.h>
#include <takatori/relation/buffer.h>
#include <takatori/relation/filter.h>
#include <takatori/relation/find.h>
#include <takatori/relation/graph.h>
#include <takatori/relation/project.h>
#include <takatori/relation/scan.h>
#include <takatori/relation/step/offer.h>
#include <takatori/relation/values.h>
#include <takatori/scalar/immediate.h>
#include <takatori/type/primitive.h>
#include <takatori/value/primitive.h>
#include <yugawara/binding/factory.h>

#include <jogasaki/distributed_query/remote_process_execution_block_shape.h>

namespace jogasaki::distributed_query {

namespace {

namespace relation = takatori::relation;
namespace scalar = takatori::scalar;
namespace type = takatori::type;
namespace value = takatori::value;

class remote_process_execution_block_shape_test : public ::testing::Test {
protected:
    yugawara::binding::factory bindings_{};
    takatori::plan::forward relation_{bindings_.exchange_column()};

    [[nodiscard]] takatori::descriptor::relation descriptor() {
        return bindings_.exchange(relation_);
    }

    relation::scan& add_scan(relation::graph_type& graph) {
        return graph.insert(relation::scan{descriptor(), {}});
    }

    relation::find& add_find(relation::graph_type& graph) {
        return graph.insert(relation::find{descriptor(), {}, {}});
    }

    relation::step::offer& add_offer(relation::graph_type& graph) {
        return graph.insert(relation::step::offer{descriptor(), {}});
    }

    relation::filter& add_filter(relation::graph_type& graph) {
        return graph.insert(relation::filter{
            scalar::immediate{value::boolean{true}, type::boolean{}},
        });
    }

    relation::project& add_project(relation::graph_type& graph) {
        return graph.insert(relation::project{std::vector<relation::project::column>{}});
    }
};

TEST_F(remote_process_execution_block_shape_test, accepts_scan_or_find_followed_by_offer) {
    relation::graph_type scan_graph{};
    auto& scan = add_scan(scan_graph);
    auto& scan_offer = add_offer(scan_graph);
    scan.output() >> scan_offer.input();
    EXPECT_TRUE(is_remote_process_execution_block_shape(scan_graph));

    relation::graph_type find_graph{};
    auto& find = add_find(find_graph);
    auto& find_offer = add_offer(find_graph);
    find.output() >> find_offer.input();
    EXPECT_TRUE(is_remote_process_execution_block_shape(find_graph));
}

TEST_F(remote_process_execution_block_shape_test, accepts_linear_filter_and_project_chain) {
    relation::graph_type graph{};
    auto& scan = add_scan(graph);
    auto& first_filter = add_filter(graph);
    auto& project = add_project(graph);
    auto& second_filter = add_filter(graph);
    auto& offer = add_offer(graph);
    scan.output() >> first_filter.input();
    first_filter.output() >> project.input();
    project.output() >> second_filter.input();
    second_filter.output() >> offer.input();

    EXPECT_TRUE(is_remote_process_execution_block_shape(graph));
}

TEST_F(remote_process_execution_block_shape_test, rejects_missing_or_disconnected_nodes) {
    relation::graph_type empty{};
    EXPECT_FALSE(is_remote_process_execution_block_shape(empty));

    relation::graph_type source_only{};
    add_scan(source_only);
    EXPECT_FALSE(is_remote_process_execution_block_shape(source_only));

    relation::graph_type disconnected{};
    auto& scan = add_scan(disconnected);
    auto& offer = add_offer(disconnected);
    auto& extra = add_project(disconnected);
    scan.output() >> offer.input();
    static_cast<void>(extra);
    EXPECT_FALSE(is_remote_process_execution_block_shape(disconnected));
}

TEST_F(remote_process_execution_block_shape_test, rejects_multiple_sources_and_branches) {
    relation::graph_type multiple_sources{};
    auto& first_scan = add_scan(multiple_sources);
    auto& second_scan = add_scan(multiple_sources);
    auto& first_offer = add_offer(multiple_sources);
    auto& second_offer = add_offer(multiple_sources);
    first_scan.output() >> first_offer.input();
    second_scan.output() >> second_offer.input();
    EXPECT_FALSE(is_remote_process_execution_block_shape(multiple_sources));

    relation::graph_type branch{};
    auto& scan = add_scan(branch);
    auto& buffer = branch.insert(relation::buffer{2});
    auto& branch_offer1 = add_offer(branch);
    auto& branch_offer2 = add_offer(branch);
    scan.output() >> buffer.input();
    buffer.output_ports()[0] >> branch_offer1.input();
    buffer.output_ports()[1] >> branch_offer2.input();
    EXPECT_FALSE(is_remote_process_execution_block_shape(branch));
}

TEST_F(remote_process_execution_block_shape_test, rejects_cycles_and_unsupported_operators) {
    relation::graph_type cycle{};
    auto& first = add_filter(cycle);
    auto& second = add_project(cycle);
    first.output() >> second.input();
    second.output() >> first.input();
    EXPECT_FALSE(is_remote_process_execution_block_shape(cycle));

    relation::graph_type unsupported_source{};
    auto& values = unsupported_source.insert(relation::values{
        std::vector<relation::values::column>{},
        std::vector<relation::values::row>{},
    });
    auto& offer = add_offer(unsupported_source);
    values.output() >> offer.input();
    EXPECT_FALSE(is_remote_process_execution_block_shape(unsupported_source));
}

TEST_F(remote_process_execution_block_shape_test, rejects_connection_to_node_outside_graph) {
    relation::graph_type graph{};
    auto& scan = add_scan(graph);
    auto& project = add_project(graph); // balances the member count against the external node

    relation::graph_type other_graph{};
    auto& external_scan = add_scan(other_graph);
    auto& external_offer = add_offer(other_graph);
    scan.output() >> external_offer.input();
    external_scan.output() >> project.input();

    EXPECT_FALSE(is_remote_process_execution_block_shape(graph));
}

} // namespace

} // namespace jogasaki::distributed_query
