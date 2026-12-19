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
#pragma once

#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <takatori/datetime/time_point.h>

#include <jogasaki/proto/sql/common.pb.h>
#include <jogasaki/utils/command_utils.h>

namespace tateyama::nsbench {

using placeholders = std::unordered_map<std::string, jogasaki::proto::sql::common::AtomType>;
using parameters = std::vector<jogasaki::utils::parameter>;
using random_engine = std::mt19937_64;

/**
 * @brief random value in [origin, bound), or origin if the range is empty
 */
std::int64_t random_between(std::int64_t origin, std::int64_t bound, random_engine& rnd);

/**
 * @brief options of the ts entity (`--entity_option series=<n> ts_step_ms=<ms>` of sbench)
 */
struct ts_option {
    /// @brief number of the series
    std::int64_t series_{1000};

    /// @brief step of the ts column value between two consecutive rows of a series, in milliseconds
    std::int64_t ts_step_ms_{250};
};

/**
 * @brief table definition and statements, same as simple-benchmark (sbench) entity factories
 * @details lkv: `lkv<N>(k bigint, v bigint)`, sysbench: `sbtest<N>(id int, k int, c char(120), pad char(60))`,
 * ts: `ts<N>(series_id varchar(64), ts timestamp, v double)` with the primary key (series_id, ts).
 *
 * Rows are identified by row numbers given by the scenarios. For lkv and sysbench, the row number is the primary
 * key value. For ts, the row number n is the position of the row in the order the points arrive: the series is
 * `n % series` and the ts value is the base time plus `(n / series) * ts_step_ms` milliseconds. The non-key value is
 * computed from the key, so the rows do not depend on when they are generated.
 */
class entity {
public:
    enum class kind {
        lkv,
        sysbench,
        ts,
    };

    entity() = default;

    explicit entity(kind k, ts_option ts = {}) noexcept :
        kind_(k),
        ts_(ts)
    {}

    [[nodiscard]] kind get_kind() const noexcept {
        return kind_;
    }

    [[nodiscard]] std::string table_name(std::int64_t table_id) const;

    [[nodiscard]] std::string drop_table_sql(std::int64_t table_id) const;

    [[nodiscard]] std::string create_table_sql(std::int64_t table_id, bool primary_key) const;

    [[nodiscard]] std::string create_index_sql(std::int64_t table_id, std::string_view column) const;

    [[nodiscard]] std::string insert_sql(std::int64_t table_id, bool upsert) const;

    [[nodiscard]] std::string update_sql(std::int64_t table_id) const;

    [[nodiscard]] std::string delete_all_sql(std::int64_t table_id) const;

    [[nodiscard]] std::string delete_point_sql(std::int64_t table_id) const;

    [[nodiscard]] std::string delete_scan_sql(std::int64_t table_id) const;

    /**
     * @brief select statements
     * @param condition_column the column for the condition, or empty to use the primary key column.
     * The ts entity always uses the primary key.
     */
    [[nodiscard]] std::string select_full_scan_sql(std::int64_t table_id, std::string_view columns) const;

    [[nodiscard]] std::string select_point_sql(
        std::int64_t table_id,
        std::string_view columns,
        std::string_view condition_column
    ) const;

    [[nodiscard]] std::string select_range_sql(
        std::int64_t table_id,
        std::string_view columns,
        std::string_view condition_column
    ) const;

    /**
     * @brief placeholders for the row values (used by insert/update)
     */
    [[nodiscard]] placeholders row_placeholders() const;

    /**
     * @brief placeholders for the key used by point read/delete and range scan/delete
     */
    [[nodiscard]] placeholders point_placeholders() const;

    [[nodiscard]] placeholders range_placeholders() const;

    /**
     * @brief create the row values of the row number `n`
     * @details for lkv and sysbench, non-key values are generated randomly as sbench does. Integer values are taken
     * from [origin, bound). For ts, the value is computed from the key and the arguments other than `n` are not used.
     */
    [[nodiscard]] parameters row(std::int64_t n, std::int64_t origin, std::int64_t bound, random_engine& rnd) const;

    /**
     * @brief the primary key of the row number `n`
     */
    [[nodiscard]] parameters point(std::int64_t n) const;

    /**
     * @brief the range that starts at the row number `n` and covers `scan_range` rows
     * @details for lkv and sysbench, the keys [n, n + scan_range). For ts, `scan_range` values of the ts column of
     * the series of the row `n`, starting at the ts value of the row `n`.
     */
    [[nodiscard]] parameters range(std::int64_t n, std::int64_t scan_range) const;

private:
    kind kind_{kind::lkv};
    ts_option ts_{};

    [[nodiscard]] std::string_view prefix() const noexcept;

    [[nodiscard]] std::string_view pk_column() const noexcept;

    [[nodiscard]] jogasaki::utils::parameter key_parameter(std::string name, std::int64_t value) const;

    [[nodiscard]] std::string point_condition(std::string_view condition_column) const;

    [[nodiscard]] std::string range_condition(std::string_view condition_column) const;

    // ts entity: the series and the tick of a row number, and the key values of them
    [[nodiscard]] std::int64_t series_index_of(std::int64_t n) const noexcept;

    [[nodiscard]] std::int64_t tick_of(std::int64_t n) const noexcept;

    [[nodiscard]] static std::string series_id_of(std::int64_t series_index);

    [[nodiscard]] takatori::datetime::time_point time_of(std::int64_t tick) const noexcept;
};

}  // namespace tateyama::nsbench
