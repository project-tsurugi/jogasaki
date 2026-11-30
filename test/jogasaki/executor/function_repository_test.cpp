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
#include <stdexcept>
#include <string_view>

#include <gtest/gtest.h>

#include <jogasaki/executor/function/aggregate_function_info.h>
#include <jogasaki/executor/function/aggregate_function_repository.h>
#include <jogasaki/executor/function/incremental/aggregate_function_info.h>
#include <jogasaki/executor/function/incremental/aggregate_function_repository.h>
#include <jogasaki/executor/function/scalar_function_info.h>
#include <jogasaki/executor/function/scalar_function_repository.h>
#include <jogasaki/executor/function/table_valued_function_info.h>
#include <jogasaki/executor/function/table_valued_function_repository.h>

namespace jogasaki::executor::function {

template<class Repository, class Info>
void verify_registration_contract(
    Repository& repo,
    std::shared_ptr<Info> const& first,
    std::shared_ptr<Info> const& second,
    std::shared_ptr<Info> const& duplicate,
    std::string_view duplicate_message
) {
    constexpr std::size_t first_id = 42;
    constexpr std::size_t second_id = 43;
    repo.add(first_id, first);
    repo.add(second_id, second);

    try {
        repo.add(first_id, duplicate);
        FAIL() << "duplicate function id must be rejected";
    } catch(std::logic_error const& e) {
        EXPECT_NE(std::string_view::npos, std::string_view{e.what()}.find(duplicate_message));
    }

    EXPECT_EQ(2, repo.size());
    EXPECT_EQ(first.get(), repo.find(first_id));
    EXPECT_EQ(second.get(), repo.find(second_id));
}

TEST(function_repository_test, scalar) {
    scalar_function_repository repo{};
    verify_registration_contract(
        repo,
        std::make_shared<scalar_function_info>(),
        std::make_shared<scalar_function_info>(),
        std::make_shared<scalar_function_info>(),
        "duplicate scalar function id: 42"
    );
}

TEST(function_repository_test, aggregate) {
    aggregate_function_repository repo{};
    verify_registration_contract(
        repo,
        std::make_shared<aggregate_function_info>(),
        std::make_shared<aggregate_function_info>(),
        std::make_shared<aggregate_function_info>(),
        "duplicate aggregate function id: 42"
    );
}

TEST(function_repository_test, incremental_aggregate) {
    incremental::aggregate_function_repository repo{};
    using info = incremental::aggregate_function_info_impl<incremental::aggregate_function_kind::sum>;
    verify_registration_contract(
        repo,
        std::make_shared<info>(),
        std::make_shared<info>(),
        std::make_shared<info>(),
        "duplicate incremental aggregate function id: 42"
    );
}

TEST(function_repository_test, table_valued) {
    table_valued_function_repository repo{};
    verify_registration_contract(
        repo,
        std::make_shared<table_valued_function_info>(),
        std::make_shared<table_valued_function_info>(),
        std::make_shared<table_valued_function_info>(),
        "duplicate table-valued function id: 42"
    );
}

}  // namespace jogasaki::executor::function
