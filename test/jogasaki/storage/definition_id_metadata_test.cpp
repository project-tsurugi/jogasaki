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

TEST_F(definition_id_metadata_test, omits_definition_ids_from_persistent_metadata) {
    yugawara::storage::configurable_provider provider{};
    auto table = provider.add_table({
        std::optional<std::size_t>{101},
        "T",
        {{"K", type::int8(), nullity{false}}},
    });
    auto index = provider.add_index({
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
}

TEST_F(definition_id_metadata_test, replaces_definition_ids_from_persistent_metadata) {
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
    metadata.set_definition_id(101);

    yugawara::storage::configurable_provider empty{};
    yugawara::storage::configurable_provider restored{};
    ASSERT_FALSE(recovery::deserialize_into_provider(metadata, empty, restored));
    auto restored_index = restored.find_index("T");
    ASSERT_TRUE(restored_index);
    ASSERT_TRUE(restored_index->definition_id());
    ASSERT_TRUE(restored_index->table().definition_id());
    EXPECT_NE(restored_index->table().definition_id(), restored_index->definition_id());
}

}  // namespace jogasaki::storage
