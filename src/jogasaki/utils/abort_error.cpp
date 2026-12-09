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
#include "abort_error.h"

#include <algorithm>
#include <exception>
#include <optional>
#include <ostream>
#include <type_traits>
#include <utility>

#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/string_builder.h>
#include <sharksfin/CallResult.h>
#include <sharksfin/ErrorCode.h>
#include <sharksfin/ErrorLocator.h>

#include <jogasaki/accessor/record_printer.h>
#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/constants.h>
#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/index/field_factory.h>
#include <jogasaki/index/index_accessor.h>
#include <jogasaki/index/utils.h>
#include <jogasaki/kvs/readable_stream.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/meta/record_meta.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/adapter.h>
#include <jogasaki/storage/storage_manager.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/assert.h>
#include <jogasaki/utils/binary_printer.h>

namespace jogasaki::utils {

using takatori::util::string_builder;

static std::pair <maybe_shared_ptr<meta::record_meta>, accessor::record_ref>
read_key_as_record_ref(const yugawara::storage::configurable_provider &tables, data::aligned_buffer &buf,
    std::optional<std::string> const& index_name, std::string_view data, memory::lifo_paged_memory_resource *resource) {
    if (! index_name) {
        return {};
    }
    auto idx = find_storage(tables, *index_name);
    if(! idx) {
        // Index name is not available somehow. Return empty metadata and let caller handle this case.
        return {};
    }
    auto meta = index::create_meta(*idx, true);
    auto key_fields = index::index_fields(*idx, true);
    if(resource == nullptr && std::any_of(key_fields.begin(), key_fields.end(), [](auto const& field) {
        auto kind = field.type_.kind();
        return kind == jogasaki::meta::field_type_kind::character || kind == jogasaki::meta::field_type_kind::octet;
    })) {
        return {};
    }
    auto mapper = std::make_shared<index::mapper>(
        std::move(key_fields),
        index::index_fields(*idx, false)
    );
    kvs::readable_stream stream{data.data(), data.size()};
    auto sz = meta->record_size();
    buf.resize(sz);
    accessor::record_ref rec{buf.data(), sz};
    try {
        if(! mapper->read(true, stream, rec, resource) ||
            (idx->features().contains(yugawara::storage::index_feature::primary) && stream.size() != stream.capacity())) {
            // key is corrupted or not available
            return {};
        }
    } catch(std::exception const&) {
        // Abort-message creation must not fail even if the locator and the current index definition disagree.
        return {};
    }
    return {std::move(meta), rec};
}

static void handle_code_and_locator(sharksfin::ErrorCode code, sharksfin::ErrorLocator *locator,
    const yugawara::storage::configurable_provider &tables, memory::lifo_paged_memory_resource *resource,
    std::ostream &ss) {
    if(locator == nullptr) return;
    using ErrorCode = sharksfin::ErrorCode;
    switch(code) {
        case ErrorCode::KVS_KEY_ALREADY_EXISTS: // fall-thru
        case ErrorCode::KVS_KEY_NOT_FOUND: // fall-thru
        case ErrorCode::CC_LTX_WRITE_ERROR: // fall-thru
        case ErrorCode::CC_OCC_READ_ERROR: {
            assert_with_exception(locator->kind() == sharksfin::ErrorLocatorKind::storage_key, locator->kind());
            auto loc = static_cast<sharksfin::StorageKeyErrorLocator*>(locator);  //NOLINT
            data::aligned_buffer buf{default_record_buffer_size};
            // For partitioned tables, the locator points to the management table or a child storage.
            auto partitioned = loc->storage().has_value() ?
                sos::adapter::find_partitioned_table(*loc->storage()) : std::nullopt;
            // The locator carries the physical storage key, not the logical index name.
            auto name = loc->storage().has_value() ?
                global::storage_manager()->get_index_name(partitioned ? *partitioned : *loc->storage()) : std::nullopt;
            ss << "location={key:";
            if (partitioned) {
                // TODO show the key of partitioned tables - the locator key is a part of the index key (blockid or
                // subkey), which cannot be decoded as the index key
                ss << "<not available>";
            } else if (loc->key().has_value()) {
                auto [meta, ref] = read_key_as_record_ref(tables, buf, name, loc->key().value(), resource);
                if (meta) {
                    ss << ref << *meta;
                } else {
                    auto d = loc->key().value();
                    utils::binary_printer p{d.data(), d.size()};
                    ss << p;
                }
            } else {
                ss << "<not available>";
            }
            ss << " index:";
            if (loc->storage().has_value()) {
                auto stg_key = loc->storage().value();
                if (name.has_value()) {
                    ss << *name;
                } else {
                    utils::binary_printer p{stg_key.data(), stg_key.size()};
                    ss << p;
                }
            } else {
                ss << "<not available>";
            }
            ss << "}";
        }
        default: break;
    }
}

std::string transaction_id_str(transaction_context& tx) {
    if(auto txid = tx.transaction_id(); ! txid.empty()) {
        return "transaction:" + std::string{txid} + " ";
    }
    return {};
}

std::string create_abort_message(
    request_context const& rctx
) {
    auto& tx = *rctx.transaction();
    auto& tables = rctx.storage_provider();
    auto result = tx.recent_call_result();
    std::string_view desc{};
    std::stringstream ss{};
    if(result) {
        desc = result->description();
        if(tables) {
            handle_code_and_locator(result->code(), result->location().get(), *tables, rctx.request_resource(), ss);
        }
    }
    auto idstr = transaction_id_str(tx);
    return string_builder{} << "serialization failed " << idstr << desc << " " << ss.str() << string_builder::to_string;
}

std::shared_ptr<yugawara::storage::index const>
find_storage(const yugawara::storage::configurable_provider &tables, std::string_view index_name) {
    std::shared_ptr<yugawara::storage::index const> found{};
    tables.each_index([&](std::string_view id, std::shared_ptr<yugawara::storage::index const> const& entry) {
        (void) id;
        if (entry->simple_name() == index_name) {
            found = entry;
        }
    });
    return found;
}

}
