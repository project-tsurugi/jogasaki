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

// verify the scan range conversion of the partitioned table by scanning it with raw index key ranges and
// comparing the keys returned with those filtered from the whole keys by the definition of the end point kinds.
// The normal table having the same rows is also scanned for reference.

#include <algorithm>
#include <cstdio>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/impl/request_context_factory.h>
#include <jogasaki/api/transaction_handle_internal.h>
#include <jogasaki/configuration.h>
#include <jogasaki/executor/global.h>
#include <jogasaki/kvs/storage.h>
#include <jogasaki/memory/lifo_paged_memory_resource.h>
#include <jogasaki/request_context.h>
#include <jogasaki/sos/adapter/iterator.h>
#include <jogasaki/sos/adapter/storage.h>
#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/status.h>
#include <jogasaki/transaction_context.h>
#include <jogasaki/utils/create_tx.h>
#include <jogasaki/utils/get_storage_by_index_name.h>

#include "api_test_base.h"

namespace jogasaki::testing {

using namespace std::literals::string_literals;
using kind = kvs::end_point_kind;

namespace {

std::string hex(std::string_view s) {
    std::string ret{};
    char buf[4];
    for(unsigned char c : s) {
        std::snprintf(buf, sizeof(buf), "%02x", c);
        ret += buf;
    }
    return ret.empty() ? "<empty>" : ret;
}

std::string str(kind k) {
    std::stringstream ss{};
    ss << k;
    return ss.str();
}

struct scan_result {
    status st_{};
    std::vector<std::string> keys_{};
};

bool operator==(scan_result const& a, scan_result const& b) {
    return a.st_ == b.st_ && a.keys_ == b.keys_;
}

std::string to_string(scan_result const& r) {
    std::stringstream ss{};
    ss << r.st_ << " [";
    for(auto&& k : r.keys_) {
        ss << " " << hex(k);
    }
    ss << " ]";
    return ss.str();
}

}  // namespace

class sql_partitioned_scan_range_test :
    public ::testing::Test,
    public api_test_base {

public:
    bool to_explain() override {
        return false;
    }

    void SetUp() override {
        cfg_ = std::make_shared<configuration>();
        cfg_->enable_partitioned_table(true);
        utils::set_global_tx_option(utils::create_tx_option{false, true});
        db_setup(cfg_);
    }

    void TearDown() override {
        db_teardown();
        utils::set_global_tx_option(utils::create_tx_option{});
    }

    // n: normal table, p: partitioned table having the same rows as n,
    // x: normal table having the rows of n and more, whose keys are used to make the endpoints
    void create_tables(std::string_view columns, std::string_view partition) {
        execute_statement("CREATE TABLE n (" + std::string{columns} + ")");
        execute_statement("CREATE TABLE p (" + std::string{columns} + ") PARTITION BY RANGE (" + std::string{partition} + ")");
        execute_statement("CREATE TABLE x (" + std::string{columns} + ")");
    }

    void insert(std::vector<std::string> const& rows, std::vector<std::string> const& extra) {
        for(auto&& r : rows) {
            for(auto t : {"n", "p", "x"}) {
                execute_statement("INSERT INTO "s + t + " VALUES " + r);
            }
        }
        for(auto&& r : extra) {
            execute_statement("INSERT INTO x VALUES " + r);
        }
    }

    struct scan_context {
        std::shared_ptr<api::transaction_handle> tx_{};
        std::shared_ptr<transaction_context> tctx_{};
        std::shared_ptr<request_context> rctx_{};
    };

    scan_context begin() {
        scan_context ret{};
        ret.tx_ = utils::create_transaction(*db_, true, false);
        ret.tctx_ = get_transaction_context(*ret.tx_);
        ret.rctx_ = api::impl::create_request_context(
            api::impl::get_impl(*db_),
            ret.tctx_,
            nullptr,
            std::make_shared<memory::lifo_paged_memory_resource>(&global::page_pool()),
            {},
            false,
            nullptr
        );
        ret.rctx_->sos_request_scope(ret.tctx_->sos_tx_scope().create_request_scope());
        return ret;
    }

    void end(scan_context& c) {
        c.rctx_.reset();
        EXPECT_EQ(status::ok, c.tx_->commit());
    }


    std::shared_ptr<configuration> cfg_{};  //NOLINT
};

}  // namespace jogasaki::testing
