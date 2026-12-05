/*
 * Copyright 2018-2025 Project Tsurugi.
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
#include "secondary_index.h"

#include <ostream>
#include <stdexcept>
#include <string>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <takatori/util/exception.h>
#include <takatori/util/maybe_shared_ptr.h>
#include <takatori/util/reference_list_view.h>
#include <takatori/util/string_builder.h>
#include <yugawara/storage/basic_configurable_provider.h>
#include <yugawara/storage/index_feature.h>

#include <jogasaki/accessor/record_ref.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/data/aligned_buffer.h>
#include <jogasaki/data/small_record_store.h>
#include <jogasaki/index/field_factory.h>
#include <jogasaki/index/field_info.h>
#include <jogasaki/index/index_accessor.h>
#include <jogasaki/index/utils.h>
#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/iterator.h>
#include <jogasaki/kvs/readable_stream.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/logging.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/memory/page_pool.h>
#include <jogasaki/memory/paged_memory_resource.h>
#include <jogasaki/meta/field_type.h>
#include <jogasaki/meta/record_meta.h>
#include <jogasaki/mock/basic_record.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/status.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/binary_printer.h>
#include <jogasaki/data/field_operations.h>
#include <jogasaki/utils/get_storage_by_index_name.h>
#include <jogasaki/utils/fail.h>

namespace jogasaki::utils {

using takatori::util::string_builder;
using takatori::util::throw_exception;

std::string index_source_fragment(
    api::impl::database const& db,
    std::string_view table_name,
    std::string_view index_name
) {
    auto index = db.tables()->find_index(index_name);
    if (!index) {
        throw_exception(std::invalid_argument{
            string_builder{} << "index not found: " << index_name << string_builder::to_string
        });
    }
    if (!index->definition_id()) {
        throw_exception(std::invalid_argument{
            string_builder{} << "index has no definition ID: " << index_name << string_builder::to_string
        });
    }
    return R"("source":{"kind":"relation","binding":{"kind":"index","definition_id":)" +
           std::to_string(*index->definition_id()) + R"(,"table":")" + std::string{table_name} +
           R"(","simple_name":")" + std::string{index_name} + R"(")";
}

std::string index_operator_fragment(
    api::impl::database const& db,
    index_operator_kind kind,
    std::string_view operator_id,
    std::string_view table_name,
    std::string_view index_name
) {
    std::string result{};
    switch (kind) {
        case index_operator_kind::find:
            result = R"({"kind":"find","this":")" + std::string{operator_id} + R"(",)";
            break;
        case index_operator_kind::scan:
            result = R"({"kind":"scan","this":")" + std::string{operator_id} + R"(",)";
            break;
        case index_operator_kind::join_find_inner:
            result = R"({"kind":"join_find","this":")" + std::string{operator_id} +
                     R"(","operator_kind":"inner",)";
            break;
    }
    return result + index_source_fragment(db, table_name, index_name);
}

std::vector<yugawara::storage::index::key> keys(
    std::shared_ptr<yugawara::storage::table const> t,
    std::initializer_list<std::size_t> key_indices
) {
    std::vector<yugawara::storage::index::key> ret{};
    for (auto i : key_indices) {
        ret.emplace_back(t->columns()[i]);
    }
    return ret;
}
std::vector<yugawara::storage::index::column_ref> values(
    std::shared_ptr<yugawara::storage::table const> t,
    std::initializer_list<std::size_t> value_indices
) {
    std::vector<yugawara::storage::index::column_ref> ret{};
    for (auto i : value_indices) {
        ret.emplace_back(t->columns()[i]);
    }
    return ret;
}

// use this to create secondary directly without using DDL
std::unique_ptr<kvs::storage> create_secondary_index(
    api::impl::database& db,
    std::string_view name,
    std::string_view base_table,
    std::initializer_list<std::size_t> key_indices,
    std::initializer_list<std::size_t> value_indices
) {
    auto provider = db.tables();
    auto t = provider->find_table(base_table);
    auto k = keys(t, std::move(key_indices));
    auto v = values(t, value_indices);
    {
        auto res = db.create_index(
            std::make_shared<yugawara::storage::index>(
                t,
                std::string{name},
                std::move(k),
                std::move(v),
                yugawara::storage::index_feature_set{
                    ::yugawara::storage::index_feature::find,
                    ::yugawara::storage::index_feature::scan,
                }
            )
        );
        [&]() { ASSERT_EQ(status::ok, res); }();
    }
    {
        auto s0 = provider->find_index(name);
        [&]() { ASSERT_TRUE(s0); }();
    }
    return db.kvs_db()->get_storage(name);
}

void copy_record(
    meta::record_meta const& src_meta,
    meta::record_meta const& dest_meta,
    accessor::record_ref src,
    accessor::record_ref dest,
    memory::paged_memory_resource* resource = nullptr
    ) {
    for(std::size_t i=0, n=src_meta.field_count(); i < n; ++i) {
        auto src_field = src_meta.at(i);
        auto dest_field = dest_meta.at(i);
        if(src_field != dest_field) {
            continue;
        }
        if(src_meta.nullable(i)) {
            ::jogasaki::data::field_operations::for_type(src_field).copy_nullable( dest, dest_meta.value_offset(i), dest_meta.nullity_offset(i),
                                       src, src_meta.value_offset(i), src_meta.nullity_offset(i), resource);
        } else {
            ::jogasaki::data::field_operations::for_type(src_field).copy( dest, dest_meta.value_offset(i), src, src_meta.value_offset(i), resource);
        }
    }
}

void validate_meta(
    meta::record_meta const& src_meta,
    meta::record_meta const& dest_meta
) {
    if(src_meta.field_count() != dest_meta.field_count()) {
        throw_exception(std::runtime_error{
            string_builder{} << "field count differs " << src_meta.field_count() << " != " << dest_meta.field_count()
                             << string_builder::to_string
        });
    }
    for(std::size_t i=0, n=src_meta.field_count(); i < n; ++i) {
        auto src_field = src_meta.at(i);
        auto dest_field = dest_meta.at(i);
        if(src_field != dest_field) {
            throw_exception(std::runtime_error{
                string_builder{} << "type mismatch at field " << i << ": " << src_field << " != " << dest_field
                               << string_builder::to_string
            });
        }
        if(src_meta.nullable(i) != dest_meta.nullable(i)) {
            throw_exception(std::runtime_error{
                string_builder{} << "nullity mismatch at field " << i << ": " << src_meta.nullable(i) << " != " << dest_meta.nullable(i)
                               << string_builder::to_string
            });
        }
    }
}
std::vector<std::pair<mock::basic_record, mock::basic_record>> get_secondary_entries(
    kvs::database& db,
    yugawara::storage::index const& primary,
    yugawara::storage::index const& secondary,
    mock::basic_record const& secondary_key_template,
    mock::basic_record const& primary_key_template
) {
    memory::page_pool pool{};
    memory::lifo_paged_memory_resource resource{&pool};
    {
        std::vector<std::pair<mock::basic_record, mock::basic_record>> ret{};
        {
            data::aligned_buffer buf{};
            auto tx = wrap(db.create_transaction());

            std::unique_ptr<sos::adapter::iterator> it{};
            auto stg = utils::get_storage_by_index_name(secondary.simple_name());
            request_context rctx{};
            if(status::ok != stg->content_scan(rctx, *tx->object(), buf, kvs::end_point_kind::unbound, buf, kvs::end_point_kind::unbound, it)) {
                fail_with_exception();
            };

            auto secondary_key_meta = jogasaki::index::create_meta(secondary, true);
            auto primary_key_meta = jogasaki::index::create_meta(primary, true);
            validate_meta(*secondary_key_template.record_meta(), *secondary_key_meta);
            validate_meta(*primary_key_template.record_meta(), *primary_key_meta);

            auto secondary_key_fields = jogasaki::index::index_fields(secondary, true);
            auto primary_key_fields = jogasaki::index::index_fields(primary, true);
            jogasaki::index::mapper secondary_mapper{secondary_key_fields, {}};
            jogasaki::index::mapper primary_mapper{primary_key_fields, {}};

            data::small_record_store secondary_key_store{secondary_key_meta, &resource};
            data::small_record_store primary_key_store{primary_key_meta, &resource};
            while (status::ok == it->next()) {
                // the records are moved into `ret` below, so they must be created for each entry
                mock::basic_record secondary_key{secondary_key_template};
                mock::basic_record primary_key{primary_key_template};
                std::string_view key{};
                if(status::ok != it->read_key(key)) {
                    fail_with_exception();
                };
                DVLOG(log_trace) << "key: " << binary_printer{key};
                kvs::readable_stream in{key.data(), key.size()};
                secondary_mapper.read(true, in, secondary_key_store.ref(), &resource);
                copy_record(*secondary_key_meta, *secondary_key.record_meta(), secondary_key_store.ref(), secondary_key.ref(), &resource);
                primary_mapper.read(true, in, primary_key_store.ref(), &resource);
                copy_record(*primary_key_meta, *primary_key.record_meta(), primary_key_store.ref(), primary_key.ref(), &resource);
                ret.emplace_back(std::move(secondary_key), std::move(primary_key));
            }
            it.reset();
            if(status::ok != tx->commit()) {
                fail_with_exception();
            }
        }
        return ret;
    }
}
}
