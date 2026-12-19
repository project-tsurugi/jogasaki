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
#include "entity.h"

#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdlib>

#include <takatori/datetime/time_point.h>

namespace tateyama::nsbench {

namespace sql = jogasaki::proto::sql;
using ValueCase = sql::request::Parameter::ValueCase;

namespace {

// sbench fills c/pad with random digits and '-' at every 12th character, leaving the last character of the column unused
constexpr std::size_t c_value_size = 119;
constexpr std::size_t pad_value_size = 59;

// the ts value of the first tick. Fixed as sbench does, so the keys do not depend on when the rows are generated.
// 2026-01-01 00:00:00 in seconds since the epoch
constexpr takatori::datetime::time_point ts_base_time{std::chrono::seconds{1767225600}};

// ticks of one period of the sine wave of the value of the ts entity
constexpr std::int64_t ts_value_period_ticks = 240;

// same value as Math.PI of Java used by sbench
constexpr double pi = 3.14159265358979323846;

std::string random_string(std::size_t size, random_engine& rnd) {
    std::string ret(size, '0');
    for(std::size_t i = 1; i <= size; ++i) {
        ret[i-1] = (i % 12 == 0) ? '-' : static_cast<char>('0' + rnd() % 10);
    }
    return ret;
}

}  // namespace

std::int64_t random_between(std::int64_t origin, std::int64_t bound, random_engine& rnd) {
    if (bound <= origin) {
        return origin;
    }
    return origin + static_cast<std::int64_t>(rnd() % static_cast<std::uint64_t>(bound - origin));
}

std::string_view entity::prefix() const noexcept {
    switch(kind_) {
        case kind::lkv: return "lkv";
        case kind::sysbench: return "sbtest";
        case kind::ts: return "ts";
    }
    std::abort();
}

std::string_view entity::pk_column() const noexcept {
    return kind_ == kind::lkv ? "k" : "id";
}

std::int64_t entity::series_index_of(std::int64_t n) const noexcept {
    auto r = n % ts_.series_;
    return r < 0 ? r + ts_.series_ : r;
}

std::int64_t entity::tick_of(std::int64_t n) const noexcept {
    auto q = n / ts_.series_;
    return (n % ts_.series_ < 0) ? q - 1 : q;
}

std::string entity::series_id_of(std::int64_t series_index) {
    // shaped like the tag names of sensors, and differ in length as the names of real series do (same as sbench)
    return "site1.line" + std::to_string(series_index / 100) + ".sensor" + std::to_string(series_index) + ".value";
}

takatori::datetime::time_point entity::time_of(std::int64_t tick) const noexcept {
    return ts_base_time + std::chrono::milliseconds{tick * ts_.ts_step_ms_};
}

std::string entity::table_name(std::int64_t table_id) const {
    return std::string{prefix()} + std::to_string(table_id);
}

std::string entity::drop_table_sql(std::int64_t table_id) const {
    return "drop table if exists " + table_name(table_id);
}

std::string entity::create_table_sql(std::int64_t table_id, bool primary_key) const {
    if (kind_ == kind::ts) {
        // the primary key is made of two columns, so it cannot be written on a column
        return "create table " + table_name(table_id) + "(series_id varchar(64) not null, ts timestamp not null, v double" +
            (primary_key ? ", primary key(series_id, ts)" : "") + ")";
    }
    std::string pk = primary_key ? "PRIMARY KEY" : "";
    if (kind_ == kind::lkv) {
        return "create table " + table_name(table_id) + "(k bigint " + pk + ",v bigint not null)";
    }
    return "create table " + table_name(table_id) + "(id int " + pk + ", k int not null, c char(120) not null, pad char(60) not null)";
}

std::string entity::create_index_sql(std::int64_t table_id, std::string_view column) const {
    auto t = table_name(table_id);
    return "create index " + t + "_idx_" + std::string{column} + " on " + t + "(" + std::string{column} + ")";
}

std::string entity::insert_sql(std::int64_t table_id, bool upsert) const {
    std::string head = upsert ? "insert or replace into " : "insert into ";
    if (kind_ == kind::lkv) {
        return head + table_name(table_id) + "(k, v) values(:k, :v)";
    }
    if (kind_ == kind::ts) {
        return head + table_name(table_id) + "(series_id, ts, v) values(:series_id, :ts, :v)";
    }
    return head + table_name(table_id) + "(id, k, c, pad) values(:id, :k, :c, :pad)";
}

std::string entity::update_sql(std::int64_t table_id) const {
    if (kind_ == kind::lkv) {
        return "update " + table_name(table_id) + " set v = :v where k = :k";
    }
    if (kind_ == kind::ts) {
        return "update " + table_name(table_id) + " set v = :v where series_id = :series_id and ts = :ts";
    }
    return "update " + table_name(table_id) + " set k = :k, c = :c, pad = :pad where id = :id";
}

std::string entity::delete_all_sql(std::int64_t table_id) const {
    return "delete from " + table_name(table_id);
}

std::string entity::point_condition(std::string_view condition_column) const {
    if (kind_ == kind::ts) {
        return " where series_id = :series_id and ts = :ts";
    }
    auto c = std::string{condition_column.empty() ? pk_column() : condition_column};
    return " where " + c + " = :value";
}

std::string entity::range_condition(std::string_view condition_column) const {
    if (kind_ == kind::ts) {
        return " where series_id = :series_id and ts >= :from and ts < :to";
    }
    auto c = std::string{condition_column.empty() ? pk_column() : condition_column};
    return " where " + c + " >= :from and " + c + " < :to";
}

std::string entity::delete_point_sql(std::int64_t table_id) const {
    return delete_all_sql(table_id) + point_condition({});
}

std::string entity::delete_scan_sql(std::int64_t table_id) const {
    return delete_all_sql(table_id) + range_condition({});
}

std::string entity::select_full_scan_sql(std::int64_t table_id, std::string_view columns) const {
    return "select " + std::string{columns} + " from " + table_name(table_id);
}

std::string entity::select_point_sql(
    std::int64_t table_id,
    std::string_view columns,
    std::string_view condition_column
) const {
    return select_full_scan_sql(table_id, columns) + point_condition(condition_column);
}

std::string entity::select_range_sql(
    std::int64_t table_id,
    std::string_view columns,
    std::string_view condition_column
) const {
    return select_full_scan_sql(table_id, columns) + range_condition(condition_column);
}

placeholders entity::row_placeholders() const {
    if (kind_ == kind::lkv) {
        return {
            {"k", sql::common::AtomType::INT8},
            {"v", sql::common::AtomType::INT8},
        };
    }
    if (kind_ == kind::ts) {
        return {
            {"series_id", sql::common::AtomType::CHARACTER},
            {"ts", sql::common::AtomType::TIME_POINT},
            {"v", sql::common::AtomType::FLOAT8},
        };
    }
    return {
        {"id", sql::common::AtomType::INT4},
        {"k", sql::common::AtomType::INT4},
        {"c", sql::common::AtomType::CHARACTER},
        {"pad", sql::common::AtomType::CHARACTER},
    };
}

placeholders entity::point_placeholders() const {
    if (kind_ == kind::ts) {
        return {
            {"series_id", sql::common::AtomType::CHARACTER},
            {"ts", sql::common::AtomType::TIME_POINT},
        };
    }
    auto t = kind_ == kind::lkv ? sql::common::AtomType::INT8 : sql::common::AtomType::INT4;
    return {{"value", t}};
}

placeholders entity::range_placeholders() const {
    if (kind_ == kind::ts) {
        return {
            {"series_id", sql::common::AtomType::CHARACTER},
            {"from", sql::common::AtomType::TIME_POINT},
            {"to", sql::common::AtomType::TIME_POINT},
        };
    }
    auto t = kind_ == kind::lkv ? sql::common::AtomType::INT8 : sql::common::AtomType::INT4;
    return {{"from", t}, {"to", t}};
}

jogasaki::utils::parameter entity::key_parameter(std::string name, std::int64_t value) const {
    if (kind_ == kind::lkv) {
        return {std::move(name), ValueCase::kInt8Value, value};
    }
    return {std::move(name), ValueCase::kInt4Value, static_cast<std::int32_t>(value)};
}

parameters entity::row(std::int64_t n, std::int64_t origin, std::int64_t bound, random_engine& rnd) const {
    if (kind_ == kind::ts) {
        auto series = series_index_of(n);
        auto tick = tick_of(n);
        // a sine wave around the index of the series, computed from the key so that the value of a row can be told
        // from its key (same as sbench)
        double v = static_cast<double>(series) +
            std::sin(2 * pi * static_cast<double>(tick) / static_cast<double>(ts_value_period_ticks));
        return {
            {"series_id", ValueCase::kCharacterValue, series_id_of(series)},
            {"ts", ValueCase::kTimePointValue, time_of(tick)},
            {"v", ValueCase::kFloat8Value, v},
        };
    }
    auto id = n;
    if (kind_ == kind::lkv) {
        return {
            {"k", ValueCase::kInt8Value, id},
            {"v", ValueCase::kInt8Value, random_between(origin, bound, rnd)},
        };
    }
    return {
        {"id", ValueCase::kInt4Value, static_cast<std::int32_t>(id)},
        {"k", ValueCase::kInt4Value, static_cast<std::int32_t>(random_between(origin, bound, rnd))},
        {"c", ValueCase::kCharacterValue, random_string(c_value_size, rnd)},
        {"pad", ValueCase::kCharacterValue, random_string(pad_value_size, rnd)},
    };
}

parameters entity::point(std::int64_t n) const {
    if (kind_ == kind::ts) {
        return {
            {"series_id", ValueCase::kCharacterValue, series_id_of(series_index_of(n))},
            {"ts", ValueCase::kTimePointValue, time_of(tick_of(n))},
        };
    }
    return {key_parameter("value", n)};
}

parameters entity::range(std::int64_t n, std::int64_t scan_range) const {
    if (kind_ == kind::ts) {
        auto tick = tick_of(n);
        return {
            {"series_id", ValueCase::kCharacterValue, series_id_of(series_index_of(n))},
            {"from", ValueCase::kTimePointValue, time_of(tick)},
            {"to", ValueCase::kTimePointValue, time_of(tick + scan_range)},
        };
    }
    return {key_parameter("from", n), key_parameter("to", n + scan_range)};
}

}  // namespace tateyama::nsbench
