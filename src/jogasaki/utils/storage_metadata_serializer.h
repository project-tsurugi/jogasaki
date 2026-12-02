/*
 * Copyright 2018-2024 Project Tsurugi.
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
#pragma once

#include <cstdint>
#include <functional>
#include <initializer_list>
#include <optional>
#include <string>
#include <string_view>

#include <yugawara/storage/configurable_provider.h>
#include <yugawara/storage/index.h>
#include <yugawara/storage/table.h>

#include <jogasaki/auth/authorized_users_action_set.h>
#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/data/any.h>
#include <jogasaki/kvs/coder.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/proto/metadata/storage.pb.h>

namespace jogasaki::utils {

/**
 * @brief serializer option
 */
struct metadata_serializer_option {

    /**
     * @brief create a new option
     * @param synthesized whether the index is synthesized
     * @param authorized_actions authorized users' actions for the index or table
     * @param public_actions publicly allowed actions for the index or table
     * @param storage_key optional storage key for the index
     * @param delete_reserved optional override for the delete-reserved flag
     * @param omit_definition_ids whether to omit table/index definition IDs
     */
    explicit metadata_serializer_option(
        bool synthesized = false,
        auth::authorized_users_action_set const* authorized_actions = nullptr,
        auth::action_set const* public_actions = nullptr,
        std::optional<std::string_view> storage_key = std::nullopt,
        std::optional<bool> delete_reserved = std::nullopt,
        bool omit_definition_ids = false
    ) :
        synthesized_(synthesized),
        authorized_actions_(authorized_actions),
        public_actions_(public_actions),
        storage_key_(storage_key),
        delete_reserved_(delete_reserved),
        omit_definition_ids_(omit_definition_ids)
    {}

    // whether the object is synthesized or not
    bool synthesized_{};  //NOLINT

    // authorized users action for the index or table
    auth::authorized_users_action_set const* authorized_actions_{};  //NOLINT

    // publicly allowed action for the index or table
    auth::action_set const* public_actions_{};  //NOLINT

    // optional storage key for the index
    std::optional<std::string_view> storage_key_{};  //NOLINT

    // optional override for the delete_reserved flag
    std::optional<bool> delete_reserved_{};  //NOLINT

    // whether table/index definition IDs are omitted from serialized metadata
    bool omit_definition_ids_{};  //NOLINT
};

/**
 * @brief deserializer option
 */
struct metadata_deserializer_option {

    /**
     * @brief optional source of process-local table/index definition IDs
     * @details if this is empty, definition IDs in the serialized metadata are retained. If this is set,
     * the supplied IDs replace serialized values. Returning std::nullopt reports ID space exhaustion.
     */
    std::function<std::optional<std::uint64_t>()> definition_id_assigner_{};  //NOLINT
};

/**
 * @brief serializer for storage metadata
 */
class storage_metadata_serializer {

public:
    /**
     * @brief create new object
     */
    storage_metadata_serializer() noexcept;

    /**
     * @brief destruct the object
     */
    ~storage_metadata_serializer() = default;

    storage_metadata_serializer(storage_metadata_serializer const& other) = default;
    storage_metadata_serializer& operator=(storage_metadata_serializer const& other) = default;
    storage_metadata_serializer(storage_metadata_serializer&& other) noexcept = default;
    storage_metadata_serializer& operator=(storage_metadata_serializer&& other) noexcept = default;

    /**
     * @brief serialize an index into a string containing jogasaki::proto::metadata::storage::IndexDefinition
     * @param idx the index to serialize
     * @param out [out] to be filled with the serialized result
     * @param option options that customize serialization
     * @details the index, base table, and dependent sequences (if any) are serialized into the output string
     * @throws storage_metadata_exception to report errors
     * Known errors:
     * error_code::unsupported_runtime_feature_exception if the default value data type is not supported
     */
    void serialize(
        yugawara::storage::index const& idx,
        std::string& out,
        metadata_serializer_option const& option = metadata_serializer_option{}
    );

    /**
     * @brief serialize an index into jogasaki::proto::metadata::storage::IndexDefinition
     * @param idx the index to serialize
     * @param idef [out] to be filled with result serialized object
     * @param option options that customize serialization
     * @details the index, base table, and dependent sequences (if any) are serialized and stored in the output
     * index definition
     * @throws storage_metadata_exception to report errors
     * Known errors:
     * error_code::unsupported_runtime_feature_exception if the default value data type is not supported
     */
    void serialize(
        yugawara::storage::index const& idx,
        proto::metadata::storage::IndexDefinition& idef,
        metadata_serializer_option const& option = metadata_serializer_option{}
    );

    /**
     * @brief deserialize protobuf msg for index
     * @param src the target string to deserialize as jogasaki::proto::metadata::storage::IndexDefinition
     * @param in configurable provider used to search for the base table when @p out does not contain it
     * @param out [out] to be filled with result objects (index, table, sequence, etc.)
     * @param overwrite whether overwrite existing entries in `out`
     * @param option options that customize deserialization
     * @throws storage_metadata_exception to report errors
     * Known errors:
     * error_code::target_already_exists_exception, if the deserialized object already exists (and `overwrite` is false)
     * error_code::sql_limit_reached_exception, if the definition ID assigner exhausts the ID space
     */
    void deserialize(
        std::string_view src,
        yugawara::storage::configurable_provider const& in,
        yugawara::storage::configurable_provider& out,
        bool overwrite = false,
        metadata_deserializer_option const& option = metadata_deserializer_option{}
    );

    /**
     * @brief deserialize protobuf msg for index
     * @param idef the target object to deserialize
     * @param in configurable provider used to search for the base table when @p out does not contain it
     * @param out [out] to be filled with result objects (index, table, sequence, etc.)
     * @param overwrite whether overwrite existing entries in `out`
     * @param option options that customize deserialization
     * @throws storage_metadata_exception to report errors
     * Known errors:
     * error_code::target_already_exists_exception, if the deserialized object already exists (and `overwrite` is false)
     * error_code::sql_limit_reached_exception, if the definition ID assigner exhausts the ID space
     */
    void deserialize(
        proto::metadata::storage::IndexDefinition const& idef,
        yugawara::storage::configurable_provider const& in,
        yugawara::storage::configurable_provider& out,
        bool overwrite = false,
        metadata_deserializer_option const& option = metadata_deserializer_option{}
    );
};

}
