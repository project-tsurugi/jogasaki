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
#include <string>
#include <string_view>
#include <gtest/gtest.h>

#include <sharksfin/StorageOptions.h>

#include <jogasaki/kvs/database.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/kvs/transaction.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/adapter.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/status.h>

#include "../../kvs/kvs_test_base.h"

namespace jogasaki::sos::adapter {

using kvs::end_point_kind;

// tests for the storage handle of non-partitioned tables, which delegates to kvs::storage
class sos_adapter_kvs_storage_test :
    public ::testing::Test,
    public kvs::kvs_test_base {

public:
    void SetUp() override {
        db_setup();
    }

    void TearDown() override {
        db_teardown();
    }

    request_context rctx_{};  //NOLINT
};

TEST_F(sos_adapter_kvs_storage_test, create_and_get) {
    sharksfin::StorageOptions opts{};
    opts.payload("payload");
    auto created = create_storage("T1", opts);
    ASSERT_TRUE(created);
    ASSERT_FALSE(create_storage("T1", opts));  // already exists

    auto stg = get_storage("T1");
    ASSERT_TRUE(stg);
    sharksfin::StorageOptions out{};
    ASSERT_EQ(status::ok, stg->get_options(out));
    EXPECT_EQ("payload", out.payload());

    ASSERT_FALSE(get_storage("T2"));
}

TEST_F(sos_adapter_kvs_storage_test, set_options) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    sharksfin::StorageOptions opts{};
    opts.payload("updated");
    ASSERT_EQ(status::ok, stg->set_options(opts));

    sharksfin::StorageOptions out{};
    ASSERT_EQ(status::ok, get_storage("T1")->get_options(out));
    EXPECT_EQ("updated", out.payload());
}

TEST_F(sos_adapter_kvs_storage_test, put_get_delete) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    {
        auto tx = db_->create_transaction();
        ASSERT_EQ(status::ok, stg->content_put(rctx_, *tx, "k1", "v1"));
        ASSERT_EQ(status::already_exists, stg->content_put(rctx_, *tx, "k1", "v1", kvs::put_option::create));
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        auto tx = db_->create_transaction();
        std::string_view v{};
        ASSERT_EQ(status::ok, stg->content_get(rctx_, *tx, "k1", v));
        EXPECT_EQ("v1", v);
        ASSERT_EQ(status::ok, stg->content_delete(rctx_, *tx, "k1"));
        ASSERT_EQ(status::ok, tx->commit());
    }
    wait_epochs();
    {
        auto tx = db_->create_transaction();
        std::string_view v{};
        ASSERT_EQ(status::not_found, stg->content_get(rctx_, *tx, "k1", v));
        ASSERT_EQ(status::ok, tx->commit());
    }
}

TEST_F(sos_adapter_kvs_storage_test, scan) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    {
        auto tx = db_->create_transaction();
        for(auto&& k : {"k0", "k1", "k2", "k3"}) {
            ASSERT_EQ(status::ok, stg->content_put(rctx_, *tx, k, std::string{"v"} + (k + 1)));
        }
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        auto tx = db_->create_transaction();
        std::unique_ptr<iterator> it{};
        ASSERT_EQ(status::ok, stg->content_scan(
            rctx_, *tx, "k1", end_point_kind::inclusive, "k3", end_point_kind::exclusive, it
        ));
        ASSERT_TRUE(it);
        std::string_view k{};
        std::string_view v{};
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        ASSERT_EQ(status::ok, it->read_value(v));
        EXPECT_EQ("k1", k);
        EXPECT_EQ("v1", v);
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        EXPECT_EQ("k2", k);
        ASSERT_EQ(status::not_found, it->next());
        it.reset();
        ASSERT_EQ(status::ok, tx->commit());
    }
}

TEST_F(sos_adapter_kvs_storage_test, scan_with_limit) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    {
        auto tx = db_->create_transaction();
        for(auto&& k : {"k0", "k1", "k2"}) {
            ASSERT_EQ(status::ok, stg->content_put(rctx_, *tx, k, "v"));
        }
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        auto tx = db_->create_transaction();
        std::unique_ptr<iterator> it{};
        ASSERT_EQ(status::ok, stg->content_scan(
            rctx_, *tx, {}, end_point_kind::unbound, {}, end_point_kind::unbound, it, 2
        ));
        std::string_view k{};
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        EXPECT_EQ("k0", k);
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        EXPECT_EQ("k1", k);
        ASSERT_EQ(status::not_found, it->next());
        it.reset();
        ASSERT_EQ(status::ok, tx->commit());
    }
}

TEST_F(sos_adapter_kvs_storage_test, scan_with_options_reverse) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    {
        auto tx = db_->create_transaction();
        for(auto&& k : {"k0", "k1", "k2"}) {
            ASSERT_EQ(status::ok, stg->content_put(rctx_, *tx, k, "v"));
        }
        ASSERT_EQ(status::ok, tx->commit());
    }
    {
        auto tx = db_->create_transaction();
        std::unique_ptr<iterator> it{};
        kvs::scan_options options{};
        options.reverse_ = true;
        options.legacy_scan_ = false;
        ASSERT_EQ(status::ok, stg->content_scan(
            rctx_, *tx, "k1", end_point_kind::inclusive, {}, end_point_kind::unbound, options, it
        ));
        std::string_view k{};
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        EXPECT_EQ("k2", k);
        ASSERT_EQ(status::ok, it->next());
        ASSERT_EQ(status::ok, it->read_key(k));
        EXPECT_EQ("k1", k);
        ASSERT_EQ(status::not_found, it->next());
        it.reset();
        ASSERT_EQ(status::ok, tx->commit());
    }
}

TEST_F(sos_adapter_kvs_storage_test, delete_storage) {
    auto stg = create_storage("T1", {});
    ASSERT_TRUE(stg);
    ASSERT_EQ(status::ok, stg->delete_storage());
    wait_epochs();
    ASSERT_FALSE(get_storage("T1"));
}

TEST_F(sos_adapter_kvs_storage_test, begin_statement_does_nothing) {
    EXPECT_EQ(status::ok, begin_statement(rctx_, {}));
}

}  // namespace jogasaki::sos::adapter
