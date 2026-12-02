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
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

#include <gtest/gtest.h>

#include <takatori/type/primitive.h>
#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index_feature.h>
#include <yugawara/variable/nullity.h>

#include <jogasaki/proto/metadata/storage.pb.h>
#include <jogasaki/recovery/index.h>
#include <jogasaki/utils/storage_metadata_serializer.h>

namespace jogasaki::storage {

namespace type = takatori::type;
using yugawara::variable::nullity;

class definition_id_metadata_test : public ::testing::Test {};

TEST_F(definition_id_metadata_test, deserializer_assigns_definition_ids) {
    yugawara::storage::configurable_provider source{};
    auto table = source.add_table({
        std::optional<std::size_t>{101},
        "T",
        {{"K", type::int8(), nullity{false}}},
    });
    auto index = source.add_index({
        std::optional<std::size_t>{102},
        table,
        "T",
        {table->columns()[0]},
        {},
        {yugawara::storage::index_feature::primary},
    });

    utils::storage_metadata_serializer serializer{};
    proto::metadata::storage::IndexDefinition metadata{};
    ASSERT_NO_THROW(serializer.serialize(*index, metadata, utils::metadata_serializer_option{}));
    metadata.mutable_table_definition()->set_definition_id(101);
    metadata.set_definition_id(102);

    yugawara::storage::configurable_provider empty{};
    yugawara::storage::configurable_provider restored{};
    std::uint64_t next_id = 201;
    utils::metadata_deserializer_option option{};
    option.definition_id_assigner_ = [&next_id] {
        return std::optional<std::uint64_t>{next_id++};
    };
    ASSERT_NO_THROW(serializer.deserialize(metadata, empty, restored, false, option));
    auto restored_index = restored.find_index("T");
    ASSERT_TRUE(restored_index);
    EXPECT_EQ(201, restored_index->table().definition_id());
    EXPECT_EQ(202, restored_index->definition_id());
}

TEST_F(definition_id_metadata_test, recovery_deserializer_ignores_input_definition_ids) {
    constexpr std::uint64_t input_table_id = std::numeric_limits<std::uint64_t>::max() - 1;
    constexpr std::uint64_t input_index_id = std::numeric_limits<std::uint64_t>::max();
    yugawara::storage::configurable_provider source{};
    auto table = source.add_table({
        std::optional<std::size_t>{input_table_id},
        "T",
        {{"K", type::int8(), nullity{false}}},
    });
    auto index = source.add_index({
        std::optional<std::size_t>{input_index_id},
        table,
        "T",
        {table->columns()[0]},
        {},
        {yugawara::storage::index_feature::primary},
    });

    utils::storage_metadata_serializer serializer{};
    proto::metadata::storage::IndexDefinition metadata{};
    ASSERT_NO_THROW(serializer.serialize(*index, metadata));
    ASSERT_TRUE(metadata.has_table_definition());
    ASSERT_EQ(input_table_id, metadata.table_definition().definition_id());
    ASSERT_EQ(input_index_id, metadata.definition_id());

    yugawara::storage::configurable_provider empty{};
    yugawara::storage::configurable_provider restored{};
    ASSERT_FALSE(recovery::deserialize_into_provider(metadata, empty, restored));
    auto restored_index = restored.find_index("T");
    ASSERT_TRUE(restored_index);
    ASSERT_TRUE(restored_index->table().definition_id());
    ASSERT_TRUE(restored_index->definition_id());
    EXPECT_NE(input_table_id, *restored_index->table().definition_id());
    EXPECT_NE(input_index_id, *restored_index->definition_id());
    EXPECT_NE(restored_index->table().definition_id(), restored_index->definition_id());
}

TEST_F(definition_id_metadata_test, serializer_preserves_definition_ids_by_default) {
    yugawara::storage::configurable_provider source{};
    auto table = source.add_table({
        std::optional<std::size_t>{101},
        "T",
        {{"K", type::int8(), nullity{false}}},
    });
    auto index = source.add_index({
        std::optional<std::size_t>{102},
        table,
        "T",
        {table->columns()[0]},
        {},
        {yugawara::storage::index_feature::primary},
    });

    utils::storage_metadata_serializer serializer{};
    proto::metadata::storage::IndexDefinition metadata{};
    metadata.set_definition_id(201);
    metadata.mutable_table_definition()->set_definition_id(202);
    ASSERT_NO_THROW(serializer.serialize(*index, metadata));
    EXPECT_EQ(102, metadata.definition_id());
    ASSERT_TRUE(metadata.has_table_definition());
    EXPECT_EQ(101, metadata.table_definition().definition_id());
}

TEST_F(definition_id_metadata_test, recovery_omits_process_local_definition_ids_from_persistent_metadata) {
    yugawara::storage::configurable_provider source{};
    auto table = source.add_table({
        std::optional<std::size_t>{101},
        "T",
        {{"K", type::int8(), nullity{false}}},
    });
    auto index = source.add_index({
        std::optional<std::size_t>{102},
        table,
        "T",
        {table->columns()[0]},
        {},
        {yugawara::storage::index_feature::primary},
    });

    proto::metadata::storage::IndexDefinition metadata{};
    ASSERT_FALSE(recovery::serialize_index(*index, metadata, utils::metadata_serializer_option{}));
    EXPECT_EQ(
        proto::metadata::storage::IndexDefinition::DEFINITION_ID_OPTIONAL_NOT_SET,
        metadata.definition_id_optional_case());
    ASSERT_TRUE(metadata.has_table_definition());
    EXPECT_EQ(
        proto::metadata::storage::TableDefinition::DEFINITION_ID_OPTIONAL_NOT_SET,
        metadata.table_definition().definition_id_optional_case());

    auto secondary = source.add_index({
        std::optional<std::size_t>{103},
        table,
        "I",
        {table->columns()[0]},
    });
    metadata.Clear();
    metadata.set_definition_id(203);
    ASSERT_FALSE(recovery::serialize_index(*secondary, metadata, utils::metadata_serializer_option{}));
    EXPECT_EQ(
        proto::metadata::storage::IndexDefinition::DEFINITION_ID_OPTIONAL_NOT_SET,
        metadata.definition_id_optional_case());
}

}  // namespace jogasaki::storage
