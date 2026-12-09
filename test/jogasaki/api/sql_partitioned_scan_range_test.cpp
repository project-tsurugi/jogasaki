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

    static scan_result scan(
        scan_context& c,
        sos::adapter::storage& stg,
        std::string_view bk,
        kind bkind,
        std::string_view ek,
        kind ekind,
        std::size_t limit,
        bool reverse
    ) {
        scan_result ret{};
        std::unique_ptr<sos::adapter::iterator> it{};
        ret.st_ = stg.content_scan(*c.rctx_, *c.tctx_->object(), bk, bkind, ek, ekind, it, limit, reverse);
        if(ret.st_ != status::ok) {
            if(ret.st_ == status::not_found) {
                ret.st_ = status::ok;  // treat as empty
            }
            return ret;
        }
        while(true) {
            auto res = it->next();
            if(res == status::not_found) {
                break;
            }
            if(res != status::ok) {
                ret.st_ = res;
                return ret;
            }
            std::string_view k{};
            if(auto r = it->read_key(k); r != status::ok) {
                if(r == status::not_found) {
                    continue;
                }
                ret.st_ = r;
                return ret;
            }
            ret.keys_.emplace_back(k);
        }
        return ret;
    }

    // endpoints: all prefixes of the keys of x, those with the last byte incremented/decremented,
    // and those followed by 0x00/0xff
    std::vector<std::string> endpoints(scan_context& c) {
        auto x = utils::get_existing_storage_by_index_name("x");
        auto r = scan(c, *x, "", kind::unbound, "", kind::unbound, 0, false);
        EXPECT_EQ(status::ok, r.st_);
        std::set<std::string> ret{};
        for(auto&& k : r.keys_) {
            for(std::size_t len = 0; len <= k.size(); ++len) {
                std::string p = k.substr(0, len);
                ret.emplace(p);
                ret.emplace(p + '\0');
                ret.emplace(p + '\xff');
                if(! p.empty()) {
                    auto q = p;
                    if(static_cast<unsigned char>(q.back()) != 0xffU) {
                        q.back() = static_cast<char>(static_cast<unsigned char>(q.back()) + 1);
                        ret.emplace(q);
                    }
                    q = p;
                    if(static_cast<unsigned char>(q.back()) != 0U) {
                        q.back() = static_cast<char>(static_cast<unsigned char>(q.back()) - 1);
                        ret.emplace(q);
                    }
                }
            }
        }
        return {ret.begin(), ret.end()};
    }

    struct stats {
        std::size_t total_{};
        std::size_t mismatches_{};  // partitioned table vs the oracle
        std::size_t kvs_mismatches_{};  // normal table vs the oracle (for reference)
        std::size_t nonempty_{};
    };

    // the oracle - filters the whole keys by the definition of end_point_kind in sharksfin/api.h
    static bool satisfies_begin(std::string_view x, std::string_view k, kind kd) {
        switch(kd) {
            case kind::unbound: return true;
            case kind::inclusive: return x >= k;
            case kind::exclusive: return x > k;
            case kind::prefixed_inclusive: return x >= k || x.substr(0, k.size()) == k;
            case kind::prefixed_exclusive: return x > k && x.substr(0, k.size()) != k;
        }
        return false;
    }

    static bool satisfies_end(std::string_view x, std::string_view k, kind kd) {
        switch(kd) {
            case kind::unbound: return true;
            case kind::inclusive: return x <= k;
            case kind::exclusive: return x < k;
            case kind::prefixed_inclusive: return x <= k || x.substr(0, k.size()) == k;
            case kind::prefixed_exclusive: return x < k && x.substr(0, k.size()) != k;
        }
        return false;
    }

    std::vector<std::string> all_keys_{};  //NOLINT

    void check(
        scan_context& c,
        sos::adapter::storage& n,
        sos::adapter::storage& p,
        std::string_view bk,
        kind bkind,
        std::string_view ek,
        kind ekind,
        std::size_t limit,
        bool reverse,
        stats& st
    ) {
        scan_result expected{};
        for(auto&& x : all_keys_) {
            if(satisfies_begin(x, bk, bkind) && satisfies_end(x, ek, ekind)) {
                expected.keys_.emplace_back(x);
            }
        }
        if(reverse) {
            std::reverse(expected.keys_.begin(), expected.keys_.end());
        }
        if(limit != 0 && expected.keys_.size() > limit) {
            expected.keys_.resize(limit);
        }
        auto actual = scan(c, p, bk, bkind, ek, ekind, limit, reverse);
        auto kvs = scan(c, n, bk, bkind, ek, ekind, limit, reverse);
        if(! (expected == kvs)) {
            ++st.kvs_mismatches_;
        }
        ++st.total_;
        if(! expected.keys_.empty()) {
            ++st.nonempty_;
        }
        if(! (expected == actual)) {
            ++st.mismatches_;
            if(st.mismatches_ <= 20) {
                ADD_FAILURE() << "begin:" << hex(bk) << " " << str(bkind) << " end:" << hex(ek) << " " << str(ekind)
                              << " limit:" << limit << " reverse:" << reverse << "\n expected:" << to_string(expected)
                              << "\n actual:  " << to_string(actual) << "\n kvs:     " << to_string(kvs);
            }
        }
    }

    void run(std::size_t random_pairs = 20000) {
        auto c = begin();
        auto n = utils::get_existing_storage_by_index_name("n");
        auto p = utils::get_existing_storage_by_index_name("p");
        ASSERT_TRUE(n);
        ASSERT_TRUE(p);
        all_keys_ = scan(c, *n, "", kind::unbound, "", kind::unbound, 0, false).keys_;
        auto eps = endpoints(c);
        std::vector<kind> kinds{kind::inclusive, kind::exclusive, kind::prefixed_inclusive, kind::prefixed_exclusive};

        // the key converter logs errors with the stack trace for the keys not aligned to the field boundaries
        auto saved = FLAGS_minloglevel;
        FLAGS_minloglevel = google::GLOG_FATAL;

        stats st{};
        check(c, *n, *p, "", kind::unbound, "", kind::unbound, 0, false, st);
        check(c, *n, *p, "", kind::unbound, "", kind::unbound, 0, true, st);
        // one side bound
        for(auto&& e : eps) {
            for(auto k : kinds) {
                for(bool reverse : {false, true}) {
                    check(c, *n, *p, e, k, "", kind::unbound, 0, reverse, st);
                    check(c, *n, *p, "", kind::unbound, e, k, 0, reverse, st);
                }
            }
        }
        // both sides bound
        std::mt19937 gen{12345};  //NOLINT
        std::uniform_int_distribution<std::size_t> ep_dist{0, eps.size() - 1};
        std::uniform_int_distribution<std::size_t> kind_dist{0, kinds.size() - 1};
        std::uniform_int_distribution<std::size_t> limit_dist{0, 8};
        std::uniform_int_distribution<int> bool_dist{0, 1};
        for(std::size_t i = 0; i < random_pairs; ++i) {
            auto b = ep_dist(gen);
            auto e = ep_dist(gen);
            if(eps[e] < eps[b]) {
                std::swap(b, e);  // mostly non-empty ranges
            }
            auto limit = limit_dist(gen);
            limit = limit > 4 ? 0 : limit;
            check(c, *n, *p, eps[b], kinds[kind_dist(gen)], eps[e], kinds[kind_dist(gen)], limit, bool_dist(gen) != 0, st);
        }
        FLAGS_minloglevel = saved;
        std::cerr << "endpoints:" << eps.size() << " scans:" << st.total_ << " nonempty:" << st.nonempty_
                  << " mismatches:" << st.mismatches_ << " kvs_mismatches:" << st.kvs_mismatches_ << std::endl;
        EXPECT_EQ(0, st.mismatches_);
        end(c);
    }

    std::shared_ptr<configuration> cfg_{};  //NOLINT
};

TEST_F(sql_partitioned_scan_range_test, int_partition_key) {
    create_tables("d INT, s INT, v INT, PRIMARY KEY(d, s)", "d");
    std::vector<std::string> rows{};
    std::vector<std::string> extra{};
    for(int d = -10; d <= 50; d += 5) {
        for(int s = -1; s <= 4; ++s) {
            // n/p: d in {0, 10, 20, 40} (no partition for 30), s in 0..3
            bool in = (d == 0 || d == 10 || d == 20 || d == 40) && s >= 0 && s <= 3;
            (in ? rows : extra).emplace_back("(" + std::to_string(d) + ", " + std::to_string(s) + ", 0)");
        }
    }
    insert(rows, extra);
    run();
}

TEST_F(sql_partitioned_scan_range_test, multi_column_partition_key) {
    create_tables("d1 INT, d2 INT, s INT, v INT, PRIMARY KEY(d1, d2, s)", "d1, d2");
    std::vector<std::string> rows{};
    std::vector<std::string> extra{};
    for(int d1 = 0; d1 <= 3; ++d1) {
        for(int d2 = 0; d2 <= 3; ++d2) {
            for(int s = 0; s <= 2; ++s) {
                bool in = d1 != 2 && d2 != 1 && s != 1;
                (in ? rows : extra).emplace_back(
                    "(" + std::to_string(d1) + ", " + std::to_string(d2) + ", " + std::to_string(s) + ", 0)");
            }
        }
    }
    insert(rows, extra);
    run();
}

TEST_F(sql_partitioned_scan_range_test, desc_columns) {
    create_tables("d INT, s INT, v INT, PRIMARY KEY(d DESC, s DESC)", "d");
    std::vector<std::string> rows{};
    std::vector<std::string> extra{};
    for(int d = 0; d <= 5; ++d) {
        for(int s = 0; s <= 3; ++s) {
            bool in = d != 2 && d != 5 && s != 2;
            (in ? rows : extra).emplace_back("(" + std::to_string(d) + ", " + std::to_string(s) + ", 0)");
        }
    }
    insert(rows, extra);
    run();
}

TEST_F(sql_partitioned_scan_range_test, varchar_columns) {
    create_tables("d VARCHAR(10), s VARCHAR(10), v INT, PRIMARY KEY(d, s)", "d");
    std::vector<std::string> ds{"''", "'a'", "'aa'", "'ab'", "'b'", "'ba'", "'c'"};
    std::vector<std::string> ss{"''", "'x'", "'xy'", "'y'"};
    std::vector<std::string> rows{};
    std::vector<std::string> extra{};
    for(std::size_t i = 0; i < ds.size(); ++i) {
        for(std::size_t j = 0; j < ss.size(); ++j) {
            bool in = i != 2 && i != 5 && j != 2;
            (in ? rows : extra).emplace_back("(" + ds[i] + ", " + ss[j] + ", 0)");
        }
    }
    insert(rows, extra);
    run();
}

TEST_F(sql_partitioned_scan_range_test, empty_subkey) {
    create_tables("d INT, v INT, PRIMARY KEY(d)", "d");
    std::vector<std::string> rows{};
    std::vector<std::string> extra{};
    for(int d = 0; d <= 10; ++d) {
        bool in = d % 3 != 1;
        (in ? rows : extra).emplace_back("(" + std::to_string(d) + ", 0)");
    }
    insert(rows, extra);
    run();
}

}  // namespace jogasaki::testing
