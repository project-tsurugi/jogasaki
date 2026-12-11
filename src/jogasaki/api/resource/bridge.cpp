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
#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <vector>
#include <boost/lexical_cast/bad_lexical_cast.hpp>
#include <boost/thread.hpp>
#include <glog/logging.h>

#include <takatori/datetime/conversion.h>

#include <tateyama/framework/boot_mode.h>
#include <tateyama/framework/environment.h>
#include <tateyama/framework/repository.h>
#include <tateyama/framework/transactional_kvs_resource.h>

#include <jogasaki/api/database.h>
#include <jogasaki/api/resource/bridge.h>
#include <jogasaki/commit_response.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/relay/blob_relay_support.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/convert_offset_string.h>

#ifdef JOGASAKI_ENABLE_GRPC
#include <jogasaki/dispatch/grpc/dds_registration.h>
#endif

namespace jogasaki::api::resource {

namespace framework = tateyama::framework;

class data_dispatch_holder {
public:
#ifdef JOGASAKI_ENABLE_GRPC
    std::shared_ptr<jogasaki::dispatch::grpc_adapter::dds_registration> registration{};  //NOLINT(misc-non-private-member-variables-in-classes)
#endif
};

bridge::bridge() = default;

framework::component::id_type bridge::id() const noexcept {
    return tag;
}

bool bridge::setup(framework::environment& env) {
    // on maintenance/quiescent mode, sql resource exists, but does nothing.
    if(env.mode() == framework::boot_mode::maintenance_standalone ||
        env.mode() == framework::boot_mode::maintenance_server ||
        env.mode() == framework::boot_mode::quiescent_server) {
        return true;
    }
    cfg_ = convert_config(*env.configuration());
    if (! cfg_) {
        return false;
    }
#ifdef JOGASAKI_ENABLE_GRPC
    try {
        if (! data_dispatch_) {
            data_dispatch_ = std::make_shared<data_dispatch_holder>();
        }
        data_dispatch_->registration =
            jogasaki::dispatch::grpc_adapter::dds_registration::setup(env, data_dispatch_->registration);
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "failed to set up the data dispatch service: " << e.what();
        return false;
    }
#endif
    return true;
}

bool bridge::start(framework::environment& env) {
    // on maintenance/quiescent mode, sql resource exists, but does nothing.
    if(env.mode() == framework::boot_mode::maintenance_standalone ||
        env.mode() == framework::boot_mode::maintenance_server ||
        env.mode() == framework::boot_mode::quiescent_server) {
        return true;
    }

    relay::setup_blob_relay(env);

    if (! db_) {
        auto kvs = env.resource_repository().find<framework::transactional_kvs_resource>();
        if(! kvs) {
            LOG_LP(ERROR) << "failed to find transactional kvs";
            return false;
        }
        db_ = jogasaki::api::create_database(cfg_, kvs->core_object());
    }

    auto ret = db_->start() == status::ok;
    started_ = ret;
#ifdef JOGASAKI_ENABLE_GRPC
    if (ret && data_dispatch_ && data_dispatch_->registration) {
        data_dispatch_->registration->database(db_);
    }
#endif
    return ret;
}

bool bridge::shutdown(framework::environment&) {
#ifdef JOGASAKI_ENABLE_GRPC
    if (data_dispatch_ && data_dispatch_->registration) {
        data_dispatch_->registration->database(nullptr);
    }
#endif
    if(started_) {
        if(db_->stop() == status::ok) {
            started_ = false;
        }
    }
    relay::shutdown_blob_relay();
    return true;
}

bridge::~bridge() {
    if(db_ && started_) {
        db_->stop();
    }
    VLOG(log_info) << "/:tateyama:lifecycle:component:<dtor> " << component_label;
}

jogasaki::api::database* bridge::database() const noexcept {
    return db_.get();
}

std::string_view bridge::label() const noexcept {
    return component_label;
}

static std::string toupper(std::string_view src) {
    std::string ret(src.size(), '\0');
    std::transform(src.cbegin(), src.cend(), ret.begin(), ::toupper);
    return ret;
}

template <class ...Args>
static bool validate_enum_strings(std::string_view name, std::string_view value, std::int32_t& out, Args...args) {
    std::vector<std::string> allowed{args...};
    std::int32_t idx = 0;
    auto v = toupper(value);
    for(auto&& e : allowed) {
        if(toupper(e) == v) {
            out = idx;
            return true;
        }
        ++idx;
    }
    std::stringstream ss{};
    for(auto&& e : allowed) {
        ss << e << " ";
    }
    LOG_LP(ERROR) << "invalid configuration - enum value \"" << value << "\" specified for parameter \"" <<
            name << "\". Acceptable values are " << ss.str();
    return false;
}

/**
 * @brief reads the double value of the parameter and verifies it is finite and in the range
 * @param section the configuration section
 * @param name the parameter name
 * @param min the minimum value
 * @param min_inclusive whether the minimum value is allowed
 * @param max the maximum value (inclusive), or nullopt if no maximum
 * @param out the value read, or unchanged if the parameter is not specified
 * @return false if the value is out of the range, true otherwise
 */
static bool read_double_in_range(
    tateyama::api::configuration::section const& section,
    std::string_view name,
    double min,
    bool min_inclusive,
    std::optional<double> max,
    double& out
) {
    auto v = section.get<double>(name);
    if (! v) {
        return true;
    }
    auto value = v.value();
    // written as the negation of "in range" so that NaN is rejected, and infinity is rejected explicitly
    bool const in_range =
        std::isfinite(value) && (min_inclusive ? value >= min : value > min) && (! max || value <= *max);
    if (! in_range) {
        LOG_LP(ERROR) << "invalid configuration - value " << value << " specified for parameter \"" << name
                      << "\" is out of the range";
        return false;
    }
    out = value;
    return true;
}

/**
 * @brief reads the parameters for the index selection of the compiler from the sql section
 * @details see yugawara::analyzer::parametric_index_estimator and yugawara::analyzer::index_selection_parameters for
 * the meaning of the values
 */
static bool process_index_selection_config(
    std::shared_ptr<jogasaki::configuration>& ret,
    tateyama::api::configuration::section const& section
) {
    double equivalent = ret->index_equivalent_selectivity();
    double full_bound = ret->index_full_bound_selectivity();
    double half_bound = ret->index_half_bound_selectivity();
    double decay = ret->index_selectivity_decay();
    double indirect_access_weight = ret->index_indirect_access_weight();
    double sort_cost = ret->index_sort_cost();
    if (! read_double_in_range(section, "dev_index_equivalent_selectivity", 0.0, false, 1.0, equivalent) ||
        ! read_double_in_range(section, "dev_index_full_bound_selectivity", 0.0, false, 1.0, full_bound) ||
        ! read_double_in_range(section, "dev_index_half_bound_selectivity", 0.0, false, 1.0, half_bound) ||
        ! read_double_in_range(section, "dev_index_selectivity_decay", 0.0, true, 1.0, decay) ||
        ! read_double_in_range(section, "dev_index_indirect_access_weight", 0.0, false, std::nullopt,
            indirect_access_weight) ||
        ! read_double_in_range(section, "dev_index_sort_cost", 0.0, true, std::nullopt, sort_cost)) {
        return false;
    }
    ret->index_equivalent_selectivity(equivalent);
    ret->index_full_bound_selectivity(full_bound);
    ret->index_half_bound_selectivity(half_bound);
    ret->index_selectivity_decay(decay);
    ret->index_indirect_access_weight(indirect_access_weight);
    ret->index_sort_cost(sort_cost);
    // read as signed integer, because negative value is wrapped around when read as std::size_t
    if (auto v = section.get<std::int64_t>("dev_index_max_early_stop_limit_count")) {
        if (v.value() < 0) {
            LOG_LP(ERROR) << "invalid configuration - value " << v.value()
                          << " specified for parameter \"dev_index_max_early_stop_limit_count\" is out of the range";
            return false;
        }
        ret->index_max_early_stop_limit_count(static_cast<std::size_t>(v.value()));
    }
    return true;
}

/**
 * @brief reads the number of shards of the lock of the table metadata provider from the sql section
 * @details if the value is omitted or empty, the configuration is left as is (0, the default of the compiler)
 * @return false if the value is out of the range (it must be positive)
 */
static bool process_table_metadata_config(
    std::shared_ptr<jogasaki::configuration>& ret,
    tateyama::api::configuration::section const& section
) {
    // read as signed integer, because negative value is wrapped around when read as std::size_t
    if (auto v = section.get<std::int64_t>("dev_table_metadata_lock_shards")) {
        if (v.value() <= 0) {
            LOG_LP(ERROR) << "invalid configuration - value " << v.value()
                          << " specified for parameter \"dev_table_metadata_lock_shards\" is out of the range";
            return false;
        }
        ret->table_metadata_lock_shards(static_cast<std::size_t>(v.value()));
    }
    return true;
}

/**
 * @brief reads the parameters of the SQL compiler (dev_compiler_*) from the sql section
 * @details if the value is omitted or empty, the configuration is left as is.
 *    The ranges of the stack guard region follow takatori::util::run_with_stack_guard(): the margin must be at least
 *    64 KiB, and the size must be greater than the margin and at most 2 GiB, unless it is 0 (without the stack guard).
 *    The limit of the syntax tree depth must not be negative.
 * @return false if the value is out of the range
 */
static bool process_compiler_config(
    std::shared_ptr<jogasaki::configuration>& ret,
    tateyama::api::configuration::section const& section
) {
    constexpr std::int64_t min_margin_kb = 64;
    constexpr std::int64_t max_size_kb = 2L * 1024L * 1024L;
    // read as signed integer, because negative value is wrapped around when read as std::size_t
    if (auto v = section.get<std::int64_t>("dev_compiler_stack_guard_size_kb")) {
        if (v.value() < 0 || v.value() > max_size_kb) {
            LOG_LP(ERROR) << "invalid configuration - value " << v.value()
                          << " specified for parameter \"dev_compiler_stack_guard_size_kb\" is out of the range";
            return false;
        }
        ret->compiler_stack_guard_size_kb(static_cast<std::size_t>(v.value()));
    }
    if (auto v = section.get<std::int64_t>("dev_compiler_stack_guard_margin_kb")) {
        if (v.value() < min_margin_kb || v.value() > max_size_kb) {
            LOG_LP(ERROR) << "invalid configuration - value " << v.value()
                          << " specified for parameter \"dev_compiler_stack_guard_margin_kb\" is out of the range";
            return false;
        }
        ret->compiler_stack_guard_margin_kb(static_cast<std::size_t>(v.value()));
    }
    if (auto size = ret->compiler_stack_guard_size_kb(); size != 0 && size <= ret->compiler_stack_guard_margin_kb()) {
        LOG_LP(ERROR) << "invalid configuration - value " << size
                      << " specified for parameter \"dev_compiler_stack_guard_size_kb\" must be greater than"
                      << " \"dev_compiler_stack_guard_margin_kb\" (" << ret->compiler_stack_guard_margin_kb() << ")";
        return false;
    }
    if (auto v = section.get<std::int64_t>("dev_compiler_tree_depth_limit")) {
        if (v.value() < 0) {
            LOG_LP(ERROR) << "invalid configuration - value " << v.value()
                          << " specified for parameter \"dev_compiler_tree_depth_limit\" is out of the range";
            return false;
        }
        ret->compiler_tree_depth_limit(static_cast<std::size_t>(v.value()));
    }
    return true;
}

static bool process_sql_config(std::shared_ptr<jogasaki::configuration>& ret, tateyama::api::configuration::whole& cfg) {  //NOLINT(readability-function-cognitive-complexity)
    // sql section
    auto jogasaki_config = cfg.get_section("sql");
    if (jogasaki_config == nullptr) {
        return true;
    }

    if (auto v = jogasaki_config->get<std::size_t>("thread_pool_size")) {
        ret->thread_pool_size(v.value());
    } else {
        constexpr double default_worker_coefficient = 0.8;
        auto physical_cores = boost::thread::physical_concurrency();
        constexpr std::size_t max_default_worker = 32;
        auto workers = std::min(static_cast<std::size_t>(default_worker_coefficient * physical_cores), max_default_worker);
        if(workers == 0) {
            workers = 1;
        }
        ret->thread_pool_size(workers);
    }
    if (auto v = jogasaki_config->get<bool>("prepare_analytics_benchmark_tables")) {
        ret->prepare_analytics_benchmark_tables(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("max_result_set_writers")) {
        const std::size_t writers = v.value();
        if (writers > 256 || writers == 0) {
            LOG_LP(ERROR) << "Invalid max_result_set_writers (" << writers
                          << ") It must be greater than zero and less than or equal to 256.";
            return false;
        }
        ret->max_result_set_writers(writers);
    }
    if (auto v = jogasaki_config->get<std::size_t>("default_partitions")) {
        ret->default_partitions(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("stealing_enabled")) {
        ret->stealing_enabled(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("enable_index_join")) {
        ret->enable_index_join(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("use_preferred_worker_for_current_thread")) {
        ret->use_preferred_worker_for_current_thread(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("stealing_wait")) {
        ret->stealing_wait(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("task_polling_wait")) {
        ret->task_polling_wait(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("enable_hybrid_scheduler")) {
        ret->enable_hybrid_scheduler(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("lightweight_job_level")) {
        ret->lightweight_job_level(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("busy_worker")) {
        ret->busy_worker(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("watcher_interval")) {
        ret->watcher_interval(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("worker_try_count")) {
        ret->worker_try_count(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("worker_suspend_timeout")) {
        ret->worker_suspend_timeout(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("lowercase_regular_identifiers")) {
        ret->lowercase_regular_identifiers(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_blob_cast")) {
        ret->enable_blob_cast(v.value());
    }

    constexpr std::string_view KEY_COMMIT_RESPONSE{"commit_response"};
    if (auto v = jogasaki_config->get<std::string>(KEY_COMMIT_RESPONSE)) {
        std::int32_t idx{};
        if(! validate_enum_strings(KEY_COMMIT_RESPONSE, v.value(), idx, "ACCEPTED", "AVAILABLE", "STORED", "PROPAGATED")) {
            ret = {};
            return false;
        }
        ret->default_commit_response(static_cast<commit_response_kind>(idx));
    }

    if (auto v = jogasaki_config->get<bool>("dev_profile_commits")) {
        ret->profile_commits(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_return_os_pages")) {
        ret->return_os_pages(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_omit_task_when_idle")) {
        ret->omit_task_when_idle(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("plan_recording")) {
        ret->plan_recording(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_try_insert_on_upserting_secondary")) {
        ret->try_insert_on_upserting_secondary(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_support_boolean")) {
        ret->support_boolean(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_support_smallint")) {
        ret->support_smallint(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_scan_concurrent_operation_as_not_found")) {
        ret->scan_concurrent_operation_as_not_found(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_point_read_concurrent_operation_as_not_found")) {
        ret->point_read_concurrent_operation_as_not_found(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("scan_block_size")) {
        ret->scan_block_size(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("scan_yield_interval")) {
        ret->scan_yield_interval(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("dev_thousandths_ratio_check_local_first")) {
        ret->thousandths_ratio_check_local_first(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_direct_commit_callback")) {
        ret->direct_commit_callback(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("scan_default_parallel")) {
        ret->scan_default_parallel(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_inplace_teardown")) {
        ret->inplace_teardown(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_inplace_dag_schedule")) {
        ret->inplace_dag_schedule(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("enable_join_scan")) {
        ret->enable_join_scan(v.value());
    }
    constexpr std::string_view KEY_RTX_KEY_DISTRIBUTION{"dev_rtx_key_distribution"};
    if (auto v = jogasaki_config->get<std::string>(KEY_RTX_KEY_DISTRIBUTION)) {
        std::int32_t idx{};
        if(! validate_enum_strings(KEY_RTX_KEY_DISTRIBUTION, v.value(), idx, "simple", "uniform", "sampling")) {
            ret = {};
            return false;
        }
        ret->key_distribution(static_cast<key_distribution_kind>(idx));
    }
    if (auto v = jogasaki_config->get<std::size_t>("dev_initial_core")) {
        ret->initial_core(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_core_affinity")) {
        ret->core_affinity(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_assign_numa_nodes_uniformly")) {
        ret->assign_numa_nodes_uniformly(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("dev_force_numa_node")) {
        ret->force_numa_node(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_session_store")) {
        ret->enable_session_store(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_log_msg_user_data")) {
        ret->log_msg_user_data(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_disjunction_range_hinting")) {
        ret->enable_disjunction_range_hinting(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("dev_apply_max_polls")) {
        ret->apply_max_polls(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_maintenance_thread")) {
        ret->enable_maintenance_thread(v.value());
    }
    if (auto v = jogasaki_config->get<std::size_t>("dev_maintenance_interval_ms")) {
        ret->maintenance_interval_ms(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_truncate")) {
        ret->enable_truncate(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_partitioned_table")) {
        ret->enable_partitioned_table(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_scan_limit")) {
        ret->enable_scan_limit(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_early_stop")) {
        ret->enable_early_stop(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_ordered_scan")) {
        ret->enable_ordered_scan(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_ordered_forward")) {
        ret->enable_ordered_forward(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_backward_scan")) {
        ret->enable_backward_scan(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_ties_ordered_by_primary_key")) {
        ret->enable_ties_ordered_by_primary_key(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("dev_enable_apply_preserves_order")) {
        ret->enable_apply_preserves_order(v.value());
    }
    constexpr std::string_view KEY_SCAN_IMPL{"dev_scan_impl"};
    if (auto v = jogasaki_config->get<std::string>(KEY_SCAN_IMPL)) {
        std::int32_t idx{};
        if(! validate_enum_strings(KEY_SCAN_IMPL, v.value(), idx, "auto", "legacy", "iscan")) {
            ret = {};
            return false;
        }
        ret->scan_impl(static_cast<scan_impl_kind>(idx));
    }
    if (! process_index_selection_config(ret, *jogasaki_config)) {
        ret = {};
        return false;
    }
    if (! process_table_metadata_config(ret, *jogasaki_config)) {
        ret = {};
        return false;
    }
    if (! process_compiler_config(ret, *jogasaki_config)) {
        ret = {};
        return false;
    }
    return true;
}

static bool process_session_config(std::shared_ptr<jogasaki::configuration>& ret, tateyama::api::configuration::whole& cfg) {  //NOLINT(readability-function-cognitive-complexity)
    // session section
    auto session_config = cfg.get_section("session");
    if (session_config == nullptr) {
        return true;
    }

    if (auto v = session_config->get<std::string>("zone_offset")) {
        std::int32_t offset_ms{};
        if(! utils::convert_offset_string(v.value(), offset_ms)) {
            ret = {};
            return false;
        }
        ret->zone_offset(offset_ms);
    }
    return true;
}

static bool process_udf_config(std::shared_ptr<jogasaki::configuration>& ret, tateyama::api::configuration::whole& cfg) {  //NOLINT(readability-function-cognitive-complexity)
    // udf section
    auto jogasaki_config = cfg.get_section("udf");
    if (jogasaki_config == nullptr) {
        return true;
    }
    if (auto v = jogasaki_config->get<std::filesystem::path>("plugin_directory")) {
        if(v->empty()) {
            LOG_LP(ERROR) << "plugin_directory` in the UDF section must not be empty";
            return false;
        }
        ret->plugin_directory(v->string());
    }
    if (auto v = jogasaki_config->get<std::string>("endpoint")) {
        ret->endpoint(v.value());
    }
    if (auto v = jogasaki_config->get_vector<bool>("secure", "|")) {
        ret->secure_values(v.value());
    }
    if (auto v = jogasaki_config->get<size_t>("timeout")) {
        ret->udf_client_timeout(v.value());
    }
    return true;
}

static bool process_grpc_server_config(std::shared_ptr<jogasaki::configuration>& ret, tateyama::api::configuration::whole& cfg) {
    // grpc_server section
    auto jogasaki_config = cfg.get_section("grpc_server");
    if (jogasaki_config == nullptr) {
        return true;
    }
    if (auto v = jogasaki_config->get<std::string>("endpoint")) {
        ret->grpc_server_endpoint(v.value());
    }
    if (auto v = jogasaki_config->get<bool>("secure")) {
        ret->grpc_server_secure(v.value());
    }
    return true;
}

static std::shared_ptr<jogasaki::configuration> convert_config_internal(tateyama::api::configuration::whole& cfg) {  //NOLINT(readability-function-cognitive-complexity)
    auto ret = std::make_shared<jogasaki::configuration>();
    if(! process_sql_config(ret, cfg)) {
        return {};
    };
    if(! process_session_config(ret, cfg)) {
        return {};
    }
    if(! process_udf_config(ret, cfg)) {
        return {};
    }
    if(! process_grpc_server_config(ret, cfg)) {
        return {};
    }
    return ret;
}

std::shared_ptr<jogasaki::configuration> convert_config(tateyama::api::configuration::whole& cfg) {  //NOLINT(readability-function-cognitive-complexity)
    try {
        return convert_config_internal(cfg);
    } catch (std::exception const& e) {
        // error should have been logged already
        return {};
    }
}

} // namespace  jogasaki::api::resource
