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
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <vector>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/lexical_cast/bad_lexical_cast.hpp>
#include <boost/thread.hpp>
#include <glog/logging.h>

#include <takatori/datetime/conversion.h>

#include <tateyama/framework/boot_mode.h>
#include <tateyama/framework/environment.h>
#include <tateyama/framework/repository.h>
#include <tateyama/framework/transactional_kvs_resource.h>
#ifdef JOGASAKI_ENABLE_GRPC
#include <tateyama/grpc/distributed_query/service_adapter.h>
#include <tateyama/metrics/metrics_store.h>
#endif

#include <jogasaki/api/database.h>
#include <jogasaki/api/impl/database.h>
#include <jogasaki/api/resource/bridge.h>
#include <jogasaki/commit_response.h>
#ifdef JOGASAKI_ENABLE_GRPC
#include <jogasaki/distributed_query/local_catalog_handler.h>
#include <jogasaki/distributed_query/remote_catalog_manager.h>
#include <jogasaki/distributed_query/remote_server_configuration_validation.h>
#include <jogasaki/distributed_query/remote_process_handler.h>
#endif
#include <jogasaki/executor/global.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/relay/blob_relay_support.h>
#include <jogasaki/status.h>
#include <jogasaki/utils/convert_offset_string.h>

namespace jogasaki::api::resource {

namespace framework = tateyama::framework;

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
    if (!cfg_) {
        return false;
    }
    remote_enabled_ = false;
    try {
        auto remote = env.configuration()->get_section("distributed_query_remote");
        remote_enabled_ = remote != nullptr && remote->get<bool>("enabled").value_or(false);
    } catch (std::exception const& e) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_remote.enabled: " << e.what();
        return false;
    }
    LOG_LP(INFO) << "distributed_query_remote.enabled=" << remote_enabled_;
#ifndef JOGASAKI_ENABLE_GRPC
    if (remote_enabled_) {
        LOG_LP(ERROR) << "distributed query requires ENABLE_GRPC=ON";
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

    if (started_) {
        LOG_LP(ERROR) << "database is already started; complete shutdown before restarting";
        return false;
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
    if (ret && cfg_->distributed_query_coordinator_enabled()) {
        if (auto* store = tateyama::metrics::find_metrics_store(env)) {
            api::impl::get_impl(*db_).remote_server_channels().register_metrics(*store);
        }
    }
    if (ret && remote_enabled_) {
        auto adapter = env.resource_repository().find<tateyama::grpc::distributed_query::service_adapter>();
        if (!adapter) {
            LOG_LP(ERROR) << "distributed query remote service adapter is unavailable";
            if (db_->stop() == status::ok) {
                started_ = false;
            }
            return false;
        }
        remote_service_adapter_ = adapter;
        catalog_handler_ = std::make_shared<distributed_query::local_catalog_handler>(*db_);
        adapter->set_remote_catalog_handler(catalog_handler_);
        remote_process_handler_ = std::make_shared<distributed_query::remote_process_handler>(*db_);
        adapter->set_remote_process_handler(remote_process_handler_);
    }
#endif
    return ret;
}

bool bridge::shutdown(framework::environment&) {
#ifdef JOGASAKI_ENABLE_GRPC
    unregister_remote_handlers();
#endif
    if(started_) {
        if(db_->stop() == status::ok) {
            started_ = false;
        }
    }
    relay::shutdown_blob_relay();
    return true;
}

#ifdef JOGASAKI_ENABLE_GRPC
void bridge::unregister_remote_handlers() {
    if (remote_process_handler_ || catalog_handler_) {
        auto adapter = remote_service_adapter_.lock();
        if (adapter && remote_process_handler_) adapter->set_remote_process_handler({});
        if (adapter && catalog_handler_) adapter->set_remote_catalog_handler({});
        remote_process_handler_.reset();
        catalog_handler_.reset();
    }
    remote_service_adapter_.reset();
}
#endif

bridge::~bridge() {
#ifdef JOGASAKI_ENABLE_GRPC
    unregister_remote_handlers();
#endif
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

#ifdef JOGASAKI_ENABLE_GRPC
[[nodiscard]] static std::optional<std::filesystem::path> resolve_root_certificate_path(
    tateyama::api::configuration::whole& cfg,
    std::string_view value)
{
    std::filesystem::path path{std::string{value}};
    if (path.is_absolute()) {
        return path;
    }
    if (auto base = cfg.base_path(); base) {
        return *base / path;
    }
    LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert contains relative path \""
                  << value << "\" but the configuration base path is empty";
    return std::nullopt;
}

[[nodiscard]] static std::optional<std::string> read_root_certificate(
    tateyama::api::configuration::whole& cfg,
    std::string_view value)
{
    auto path = resolve_root_certificate_path(cfg, value);
    if (! path) {
        return std::nullopt;
    }
    std::ifstream input{*path, std::ios::binary};
    if (! input) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert file is not readable: "
                      << path->string();
        return std::nullopt;
    }
    std::string contents{
        std::istreambuf_iterator<char>{input},
        std::istreambuf_iterator<char>{}
    };
    if (contents.empty()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert file is empty: "
                      << path->string();
        return std::nullopt;
    }
    // Certificate parsing and verification are delegated to gRPC when the channel connects.
    return contents;
}

// A scalar default applies to every server; an explicitly supplied list must match its count.
template <class T, class Client>
static void expand_scalar_default(
    std::vector<T>& values,
    Client const& configured_client,
    char const* key,
    std::size_t count) {
    if (configured_client && !configured_client->template get_optional<std::string>(key) && values.size() == 1) {
        T const default_value = values.front();
        values.assign(count, default_value);
    }
}

static bool process_distributed_query_client_config(
    std::shared_ptr<jogasaki::configuration>& ret,
    tateyama::api::configuration::whole& cfg)
{
    auto section = cfg.get_section("distributed_query_client");
    if (section == nullptr) {
        return true;
    }

    auto names = section->get_vector<std::string>("name", "|");
    auto uris = section->get_vector<std::string>("uri", "|");
    if (! names && ! uris) {
        return true;
    }
    if (! names || ! uris) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name and uri must be specified together";
        return false;
    }
    if (names->size() == 1 && uris->size() == 1 && names->front().empty() && uris->front().empty()) {
        return true;
    }
    if (names->size() != uris->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name and uri count mismatch";
        return false;
    }

    auto const configured_client = cfg.get_ptree().get_child_optional("distributed_query_client");
    auto secure_values = section->get_vector<bool>("secure", "|").value_or(std::vector<bool>(names->size(), false));
    expand_scalar_default(secure_values, configured_client, "secure", names->size());
    if (secure_values.size() != names->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.secure count mismatch";
        return false;
    }

    auto root_cert_values = section->get_vector<std::string>("root_cert", "|")
        .value_or(std::vector<std::string>(names->size(), "grpc_default"));
    expand_scalar_default(root_cert_values, configured_client, "root_cert", names->size());
    if (root_cert_values.size() != names->size()) {
        LOG_LP(ERROR) << "invalid configuration - distributed_query_client.root_cert count mismatch";
        return false;
    }

    std::vector<distributed_query::remote_server_configuration> remote_servers{};
    remote_servers.reserve(names->size());
    for (std::size_t i = 0; i < names->size(); ++i) {
        if (!distributed_query::valid_remote_catalog_identifier((*names)[i])) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.name contains an invalid identifier";
            return false;
        }
        if ((*uris)[i].empty() || ! distributed_query::valid_remote_server_uri((*uris)[i], secure_values[i])) {
            LOG_LP(ERROR) << "invalid configuration - distributed_query_client.uri contains unsupported value: "
                          << "scheme=" << distributed_query::remote_server_uri_scheme((*uris)[i]);
            return false;
        }

        distributed_query::remote_server_configuration remote_server{
            (*names)[i],
            (*uris)[i],
            secure_values[i],
            distributed_query::root_certificate_source::none,
            {},
        };
        if (remote_server.secure) {
            if (boost::algorithm::iequals(root_cert_values[i], "grpc_default")) {
                remote_server.root_certificate = distributed_query::root_certificate_source::grpc_default_roots;
            } else if (auto pem = read_root_certificate(cfg, root_cert_values[i]); pem) {
                remote_server.root_certificate = distributed_query::root_certificate_source::pem;
                remote_server.pem_root_certs = std::move(*pem);
            } else {
                return false;
            }
        }
        remote_servers.emplace_back(std::move(remote_server));
    }
    ret->distributed_query_remote_servers(std::move(remote_servers));
    return true;
}
#endif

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
    auto coordinator = cfg.get_section("distributed_query_coordinator");
    bool coordinator_enabled = coordinator != nullptr && coordinator->get<bool>("enabled").value_or(false);
    ret->distributed_query_coordinator_enabled(coordinator_enabled);
    LOG_LP(INFO) << "distributed_query_coordinator.enabled=" << coordinator_enabled;
#ifdef JOGASAKI_ENABLE_GRPC
    if (coordinator_enabled) {
        if (! process_distributed_query_client_config(ret, cfg)) {
            return {};
        }
        if (ret->distributed_query_remote_servers().empty()) {
            LOG_LP(ERROR) << "distributed_query_coordinator.enabled=true requires at least one remote server";
            return {};
        }
    }

    if (coordinator_enabled) {
        auto const& servers = ret->distributed_query_remote_servers();
        LOG_LP(INFO) << "distributed query configuration event:validated server_count:" << servers.size();
        for (auto const& server : servers) {
            auto scheme = distributed_query::remote_server_uri_scheme(server.uri);
            LOG_LP(INFO) << "distributed query configuration event:server name:" << server.name
                         << " uri_scheme:" << scheme << " secure:" << std::boolalpha << server.secure;
        }
    }
#else
    if (coordinator_enabled) {
        LOG_LP(ERROR) << "distributed query requires ENABLE_GRPC=ON";
        return {};
    }
#endif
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
