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
#pragma once

#include <iomanip>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <vector>

#include <jogasaki/distributed_query/remote_server_configuration.h>
#include <jogasaki/request_cancel_config.h>

#include "commit_response.h"
#include "key_distribution_kind.h"
#include "scan_impl_kind.h"

namespace jogasaki {

/**
 * @brief database environment global configuration
 * @details getters specified with const are thread safe
 */
class configuration {
public:
    static constexpr std::size_t numa_node_unspecified = static_cast<std::size_t>(-1);

    [[nodiscard]] bool single_thread() const noexcept {
        return single_thread_task_scheduler_;
    }

    void single_thread(bool arg) noexcept {
        single_thread_task_scheduler_ = arg;
    }

    [[nodiscard]] std::size_t thread_pool_size() const noexcept {
        return thread_pool_size_;
    }

    void thread_pool_size(std::size_t arg) noexcept {
        thread_pool_size_ = arg;
    }

    [[nodiscard]] std::size_t default_partitions() const noexcept {
        return default_process_partitions_;
    }

    void default_partitions(std::size_t arg) noexcept {
        default_process_partitions_ = arg;
    }
    [[nodiscard]] bool core_affinity() const noexcept {
        return set_core_affinity_;
    }

    void core_affinity(bool arg) noexcept {
        set_core_affinity_ = arg;
    }

    [[nodiscard]] std::size_t initial_core() const noexcept {
        return initial_core_;
    }

    void initial_core(std::size_t arg) noexcept {
        initial_core_ = arg;
    }

    [[nodiscard]] bool use_sorted_vector() const noexcept {
        return use_sorted_vector_reader_;
    }

    void use_sorted_vector(bool arg) noexcept {
        use_sorted_vector_reader_ = arg;
    }

    [[nodiscard]] bool noop_pregroup() const {
        return noop_pregroup_;
    }

    void noop_pregroup(bool arg) noexcept {
        noop_pregroup_ = arg;
    }

    [[nodiscard]] bool assign_numa_nodes_uniformly() const noexcept {
        return assign_numa_nodes_uniformly_;
    }

    void assign_numa_nodes_uniformly(bool arg) noexcept {
        assign_numa_nodes_uniformly_ = arg;
    }

    [[nodiscard]] std::size_t randomize_memory_usage() const noexcept {
        return randomize_memory_usage_;
    }

    void randomize_memory_usage(std::size_t arg) noexcept {
        randomize_memory_usage_ = arg;
    }

    [[nodiscard]] std::size_t force_numa_node() const noexcept {
        return force_numa_node_;
    }

    void force_numa_node(std::size_t arg) noexcept {
        force_numa_node_ = arg;
    }

    [[nodiscard]] bool prepare_analytics_benchmark_tables() const noexcept {
        return prepare_analytics_benchmark_tables_;
    }

    void prepare_analytics_benchmark_tables(bool arg) noexcept {
        prepare_analytics_benchmark_tables_ = arg;
    }

    [[nodiscard]] bool stealing_enabled() const noexcept {
        return stealing_enabled_;
    }

    void stealing_enabled(bool arg) noexcept {
        stealing_enabled_ = arg;
    }

    [[nodiscard]] std::string_view db_location() const noexcept {
        return db_location_;
    }

    void db_location(std::string_view arg) noexcept {
        db_location_ = arg;
    }

    [[nodiscard]] bool scheduler_rr_workers() const noexcept {
        return scheduler_rr_workers_;
    }

    void scheduler_rr_workers(bool arg) noexcept {
        scheduler_rr_workers_ = arg;
    }

    /**
     * @brief setter for activate scheduler flag
     */
    void activate_scheduler(bool arg) noexcept {
        activate_scheduler_ = arg;
    }

    /**
     * @brief accessor for activate scheduler flag
     * @return whether task scheduler should be started together with sql engine
     */
    [[nodiscard]] bool activate_scheduler() const noexcept {
        return activate_scheduler_;
    }

    /**
     * @brief setter for enable index join flag
     */
    void enable_index_join(bool arg) noexcept {
        enable_index_join_ = arg;
    }

    /**
     * @brief accessor for enable index join flag
     * @return whether index join is enabled or not
     */
    [[nodiscard]] bool enable_index_join() const noexcept {
        return enable_index_join_;
    }

    /**
     * @brief setter for use_preferred_worker_for_current_thread flag
     */
    void use_preferred_worker_for_current_thread(bool arg) noexcept {
        use_preferred_worker_for_current_thread_ = arg;
    }

    /**
     * @brief accessor for use_preferred_worker_for_current_thread flag
     * @return whether selecting preferred worker for current thread
     */
    [[nodiscard]] bool use_preferred_worker_for_current_thread() const noexcept {
        return use_preferred_worker_for_current_thread_;
    }

    /**
     * @brief accessor for stealing_wait parameter
     * @return stealing_wait parameter (coefficient for local queue check before stealing)
     */
    [[nodiscard]] std::size_t stealing_wait() const noexcept {
        return stealing_wait_;
    }

    /**
     * @brief setter for stealing_wait parameter
     */
    void stealing_wait(std::size_t arg) noexcept {
        stealing_wait_ = arg;
    }

    /**
     * @brief accessor for task_polling_wait parameter
     * @return task_polling_wait parameter (duration in micro-second before polling task queue again)
     */
    [[nodiscard]] std::size_t task_polling_wait() const noexcept {
        return task_polling_wait_;
    }

    /**
     * @brief setter for task_polling_wait parameter
     */
    void task_polling_wait(std::size_t arg) noexcept {
        task_polling_wait_ = arg;
    }

    /**
     * @brief accessor for lightweight_job_level parameter
     * @return lightweight_job_level parameter
     */
    [[nodiscard]] std::size_t lightweight_job_level() const noexcept {
        return lightweight_job_level_;
    }

    /**
     * @brief setter for lightweight_job_level parameter
     */
    void lightweight_job_level(std::size_t arg) noexcept {
        lightweight_job_level_ = arg;
    }

    /**
     * @brief setter for enable_hybrid_scheduler flag
     */
    void enable_hybrid_scheduler(bool arg) noexcept {
        enable_hybrid_scheduler_ = arg;
    }

    /**
     * @brief accessor for enable_hybrid_scheduler flag
     * @return whether serial-stealing hybrid scheduler is enabled or not
     */
    [[nodiscard]] bool enable_hybrid_scheduler() const noexcept {
        return enable_hybrid_scheduler_;
    }

    /**
     * @brief accessor for busy worker flag
     * @return whether busy worker is enabled to frequently check task queues
     * @note this is experimental feature and will be dropped soon
     */
    [[nodiscard]] bool busy_worker() const noexcept {
        return busy_worker_;
    }

    /**
     * @brief setter for busy worker flag
     * @note this is experimental feature and will be dropped soon
     */
    void busy_worker(bool arg) noexcept {
        busy_worker_ = arg;
    }

    [[nodiscard]] std::size_t watcher_interval() const noexcept {
        return watcher_interval_;
    }

    void watcher_interval(std::size_t arg) noexcept {
        watcher_interval_ = arg;
    }

    [[nodiscard]] std::size_t worker_try_count() const noexcept {
        return worker_try_count_;
    }

    void worker_try_count(std::size_t arg) noexcept {
        worker_try_count_ = arg;
    }

    [[nodiscard]] std::size_t worker_suspend_timeout() const noexcept {
        return worker_suspend_timeout_;
    }

    void worker_suspend_timeout(std::size_t arg) noexcept {
        worker_suspend_timeout_ = arg;
    }

    [[nodiscard]] commit_response_kind default_commit_response() const noexcept {
        return default_commit_response_;
    }

    void default_commit_response(commit_response_kind arg) noexcept {
        default_commit_response_ = arg;
    }

    void profile_commits(bool arg) noexcept {
        profile_commits_ = arg;
    }

    [[nodiscard]] bool profile_commits() const noexcept {
        return profile_commits_;
    }
    void skip_smv_check(bool arg) noexcept {
        skip_smv_check_ = arg;
    }

    [[nodiscard]] bool skip_smv_check() const noexcept {
        return skip_smv_check_;
    }

    void return_os_pages(bool arg) noexcept {
        return_os_pages_ = arg;
    }

    [[nodiscard]] bool return_os_pages() const noexcept {
        return return_os_pages_;
    }

    void omit_task_when_idle(bool arg) noexcept {
        omit_task_when_idle_ = arg;
    }

    [[nodiscard]] bool omit_task_when_idle() const noexcept {
        return omit_task_when_idle_;
    }

    void trace_external_log(bool arg) noexcept {
        trace_external_log_ = arg;
    }

    [[nodiscard]] bool trace_external_log() const noexcept {
        return trace_external_log_;
    }

    void plan_recording(bool arg) noexcept {
        plan_recording_ = arg;
    }

    [[nodiscard]] bool plan_recording() const noexcept {
        return plan_recording_;
    }

    void try_insert_on_upserting_secondary(bool arg) noexcept {
        try_insert_on_upserting_secondary_ = arg;
    }

    [[nodiscard]] bool try_insert_on_upserting_secondary() const noexcept {
        return try_insert_on_upserting_secondary_;
    }

    void support_boolean(bool arg) noexcept {
        support_boolean_ = arg;
    }

    [[nodiscard]] bool support_boolean() const noexcept {
        return support_boolean_;
    }

    void support_smallint(bool arg) noexcept {
        support_smallint_ = arg;
    }

    [[nodiscard]] bool support_smallint() const noexcept {
        return support_smallint_;
    }

    void scan_concurrent_operation_as_not_found(bool arg) noexcept {
        scan_concurrent_operation_as_not_found_ = arg;
    }

    [[nodiscard]] bool scan_concurrent_operation_as_not_found() const noexcept {
        return scan_concurrent_operation_as_not_found_;
    }

    void point_read_concurrent_operation_as_not_found(bool arg) noexcept {
        point_read_concurrent_operation_as_not_found_ = arg;
    }

    [[nodiscard]] bool point_read_concurrent_operation_as_not_found() const noexcept {
        return point_read_concurrent_operation_as_not_found_;
    }

    void normalize_float(bool arg) noexcept {
        normalize_float_ = arg;
    }

    [[nodiscard]] bool normalize_float() const noexcept {
        return normalize_float_;
    }

    void log_msg_user_data(bool arg) noexcept {
        log_msg_user_data_ = arg;
    }

    [[nodiscard]] bool log_msg_user_data() const noexcept {
        return log_msg_user_data_;
    }

    void req_cancel_config(std::shared_ptr<request_cancel_config> arg) noexcept {
        request_cancel_config_ = std::move(arg);
    }

    [[nodiscard]] std::shared_ptr<request_cancel_config> const& req_cancel_config() const noexcept {
        return request_cancel_config_;
    }

    void lowercase_regular_identifiers(bool arg) noexcept {
        lowercase_regular_identifiers_ = arg;
    }

    [[nodiscard]] bool lowercase_regular_identifiers() const noexcept {
        return lowercase_regular_identifiers_;
    }

    [[nodiscard]] std::size_t scan_block_size() const noexcept {
        return scan_block_size_;
    }

    void scan_block_size(std::size_t arg) noexcept {
        scan_block_size_ = arg;
    }

    [[nodiscard]] std::size_t scan_yield_interval() const noexcept {
        return scan_yield_interval_;
    }

    void scan_yield_interval(std::size_t arg) noexcept {
        scan_yield_interval_ = arg;
    }

    [[nodiscard]] std::int32_t zone_offset() const noexcept {
        return zone_offset_;
    }

    void zone_offset(std::int32_t arg) noexcept {
        zone_offset_ = arg;
    }

    [[nodiscard]] std::size_t thousandths_ratio_check_local_first() const noexcept {
        return thousandths_ratio_check_local_first_;
    }

    void thousandths_ratio_check_local_first(std::size_t arg) noexcept {
        thousandths_ratio_check_local_first_ = arg;
    }

    [[nodiscard]] bool direct_commit_callback() const noexcept {
        return direct_commit_callback_;
    }

    void direct_commit_callback(bool arg) noexcept {
        direct_commit_callback_ = arg;
    }

    [[nodiscard]] std::size_t scan_default_parallel() const noexcept {
        return scan_default_parallel_;
    }

    void scan_default_parallel(std::size_t arg) noexcept {
        scan_default_parallel_ = arg;
    }

    [[nodiscard]] bool inplace_teardown() const noexcept {
        return inplace_teardown_;
    }

    void inplace_teardown(bool arg) noexcept {
        inplace_teardown_ = arg;
    }

    [[nodiscard]] bool inplace_dag_schedule() const noexcept {
        return inplace_dag_schedule_;
    }

    void inplace_dag_schedule(bool arg) noexcept {
        inplace_dag_schedule_ = arg;
    }

    [[nodiscard]] bool enable_join_scan() const noexcept {
        return enable_join_scan_;
    }

    void enable_join_scan(bool arg) noexcept {
        enable_join_scan_ = arg;
    }

    [[nodiscard]] key_distribution_kind key_distribution() const noexcept {
        return key_distribution_;
    }

    void key_distribution(key_distribution_kind arg) noexcept {
        key_distribution_ = arg;
    }

    [[nodiscard]] bool mock_datastore() const noexcept {
        return mock_datastore_;
    }

    void mock_datastore(bool arg) noexcept {
        mock_datastore_ = arg;
    }

    [[nodiscard]] bool enable_blob_cast() const noexcept {
        return enable_blob_cast_;
    }

    void enable_blob_cast(bool arg) noexcept {
        enable_blob_cast_ = arg;
    }

    [[nodiscard]] std::size_t max_result_set_writers() const noexcept {
        return max_result_set_writers_;
    }

    void max_result_set_writers(std::size_t arg) noexcept {
        max_result_set_writers_ = arg;
    }

    [[nodiscard]] bool enable_session_store() const noexcept {
        return enable_session_store_;
    }

    void enable_session_store(bool arg) noexcept {
        enable_session_store_ = arg;
    }

    [[nodiscard]] bool enable_storage_key() const noexcept {
        return enable_storage_key_;
    }

    void enable_storage_key(bool arg) noexcept {
        enable_storage_key_ = arg;
    }

    [[nodiscard]] bool enable_maintenance_thread() const noexcept {
        return enable_maintenance_thread_;
    }

    void enable_maintenance_thread(bool arg) noexcept {
        enable_maintenance_thread_ = arg;
    }

    [[nodiscard]] std::size_t maintenance_interval_ms() const noexcept {
        return maintenance_interval_ms_;
    }

    void maintenance_interval_ms(std::size_t arg) noexcept {
        maintenance_interval_ms_ = arg;
    }

    [[nodiscard]] std::string_view plugin_directory() const noexcept {
        return plugin_directory_;
    }

    void plugin_directory(std::string_view arg) noexcept {
        plugin_directory_ = arg;
    }

    [[nodiscard]] std::string_view endpoint() const noexcept {
        return endpoint_;
    }

    void endpoint(std::string_view arg) noexcept {
        endpoint_ = arg;
    }

    [[nodiscard]] bool secure() const noexcept {
        return secure_values_.empty() ? false : secure_values_.front();
    }

    void secure(bool arg) {
        secure_values_ = {arg};
    }

    [[nodiscard]] std::vector<bool> const& secure_values() const noexcept {
        return secure_values_;
    }

    void secure_values(std::vector<bool> const& arg) {
        secure_values_ = arg;
    }

    [[nodiscard]] bool enable_disjunction_range_hinting() const noexcept {
        return enable_disjunction_range_hinting_;
    }

    void enable_disjunction_range_hinting(bool arg) noexcept {
        enable_disjunction_range_hinting_ = arg;
    }

    [[nodiscard]] bool enable_truncate() const noexcept {
        return enable_truncate_;
    }

    void enable_truncate(bool arg) noexcept {
        enable_truncate_ = arg;
    }

    /**
     * @brief whether to accept the partitioned table statements (CREATE TABLE ... PARTITION BY, DROP PARTITION)
     */
    [[nodiscard]] bool enable_partitioned_table() const noexcept {
        return enable_partitioned_table_;
    }

    void enable_partitioned_table(bool arg) noexcept {
        enable_partitioned_table_ = arg;
    }

    /**
     * @brief whether the scan operator honors the row count of the scan (runtime_feature::scan_limit)
     */
    [[nodiscard]] bool enable_scan_limit() const noexcept {
        return enable_scan_limit_;
    }

    void enable_scan_limit(bool arg) noexcept {
        enable_scan_limit_ = arg;
    }

    /**
     * @brief whether the scan operator outputs records in the order of its direction (runtime_feature::ordered_scan)
     */
    [[nodiscard]] bool enable_ordered_scan() const noexcept {
        return enable_ordered_scan_;
    }

    void enable_ordered_scan(bool arg) noexcept {
        enable_ordered_scan_ = arg;
    }

    /**
     * @brief whether the forward exchange respects the order of its input and output (runtime_feature::ordered_forward)
     * @details this is effective only if enable_ordered_scan() is true
     */
    [[nodiscard]] bool enable_ordered_forward() const noexcept {
        return enable_ordered_forward_;
    }

    void enable_ordered_forward(bool arg) noexcept {
        enable_ordered_forward_ = arg;
    }

    /**
     * @brief whether the scan operator reads the index in reverse order (runtime_feature::backward_scan)
     * @details this is effective only if enable_scan_limit() or enable_ordered_scan() is true
     */
    [[nodiscard]] bool enable_backward_scan() const noexcept {
        return enable_backward_scan_;
    }

    void enable_backward_scan(bool arg) noexcept {
        enable_backward_scan_ = arg;
    }

    /**
     * @brief whether the secondary indices tell the compiler that the entries with the same key are ordered by the
     * primary key (index_feature::ties_ordered_by_primary_key)
     */
    [[nodiscard]] bool enable_ties_ordered_by_primary_key() const noexcept {
        return enable_ties_ordered_by_primary_key_;
    }

    void enable_ties_ordered_by_primary_key(bool arg) noexcept {
        enable_ties_ordered_by_primary_key_ = arg;
    }

    /**
     * @brief whether the apply operator outputs records in the order of its input records
     * (runtime_feature::apply_preserves_order)
     */
    [[nodiscard]] bool enable_apply_preserves_order() const noexcept {
        return enable_apply_preserves_order_;
    }

    void enable_apply_preserves_order(bool arg) noexcept {
        enable_apply_preserves_order_ = arg;
    }

    /**
     * @brief whether the forward exchange with row count stops its upstream early when it receives the records of the count
     */
    [[nodiscard]] bool enable_early_stop() const noexcept {
        return enable_early_stop_;
    }

    void enable_early_stop(bool arg) noexcept {
        enable_early_stop_ = arg;
    }

    /**
     * @brief the implementation of the transaction engine scan used by the scan operator
     */
    [[nodiscard]] scan_impl_kind scan_impl() const noexcept {
        return scan_impl_;
    }

    void scan_impl(scan_impl_kind arg) noexcept {
        scan_impl_ = arg;
    }

    [[nodiscard]] std::string_view grpc_server_endpoint() const noexcept {
        return grpc_server_endpoint_;
    }

    void grpc_server_endpoint(std::string_view arg) noexcept {
        grpc_server_endpoint_ = arg;
    }

    [[nodiscard]] bool grpc_server_secure() const noexcept {
        return grpc_server_secure_;
    }

    void grpc_server_secure(bool arg) noexcept {
        grpc_server_secure_ = arg;
    }

    [[nodiscard]] bool udf_pass_mock_tag() const noexcept {
        return udf_pass_mock_tag_;
    }

    void udf_pass_mock_tag(bool arg) noexcept {
        udf_pass_mock_tag_ = arg;
    }

    [[nodiscard]] std::size_t apply_max_polls() const noexcept {
        return apply_max_polls_;
    }

    void apply_max_polls(std::size_t arg) noexcept {
        apply_max_polls_ = arg;
    }

    /**
     * @brief the selectivity factor for each equivalent condition of the index key (parametric_index_estimator)
     */
    [[nodiscard]] double index_equivalent_selectivity() const noexcept {
        return index_equivalent_selectivity_;
    }

    void index_equivalent_selectivity(double arg) noexcept {
        index_equivalent_selectivity_ = arg;
    }

    /**
     * @brief the selectivity factor for the range condition with both bounds of the index key
     * (parametric_index_estimator)
     */
    [[nodiscard]] double index_full_bound_selectivity() const noexcept {
        return index_full_bound_selectivity_;
    }

    void index_full_bound_selectivity(double arg) noexcept {
        index_full_bound_selectivity_ = arg;
    }

    /**
     * @brief the selectivity factor for the range condition with only one bound of the index key
     * (parametric_index_estimator)
     */
    [[nodiscard]] double index_half_bound_selectivity() const noexcept {
        return index_half_bound_selectivity_;
    }

    void index_half_bound_selectivity(double arg) noexcept {
        index_half_bound_selectivity_ = arg;
    }

    /**
     * @brief the decay of the selectivity factors for the subsequent index key conditions (parametric_index_estimator)
     */
    [[nodiscard]] double index_selectivity_decay() const noexcept {
        return index_selectivity_decay_;
    }

    void index_selectivity_decay(double arg) noexcept {
        index_selectivity_decay_ = arg;
    }

    /**
     * @brief the weight of the index access which looks up the primary index again (index_selection_parameters)
     */
    [[nodiscard]] double index_indirect_access_weight() const noexcept {
        return index_indirect_access_weight_;
    }

    void index_indirect_access_weight(double arg) noexcept {
        index_indirect_access_weight_ = arg;
    }

    /**
     * @brief the cost factor of sorting the candidate without the order required by the downstream
     * (index_selection_parameters)
     */
    [[nodiscard]] double index_sort_cost() const noexcept {
        return index_sort_cost_;
    }

    void index_sort_cost(double arg) noexcept {
        index_sort_cost_ = arg;
    }

    /**
     * @brief the maximum row count of LIMIT to choose the index in the order without comparing the estimation
     * (index_selection_parameters)
     */
    [[nodiscard]] std::size_t index_max_early_stop_limit_count() const noexcept {
        return index_max_early_stop_limit_count_;
    }

    void index_max_early_stop_limit_count(std::size_t arg) noexcept {
        index_max_early_stop_limit_count_ = arg;
    }

    /**
     * @brief the number of shards of the lock of the table metadata provider (storage::configurable_provider)
     * @details 0 means the default of yugawara (yugawara::util::sharded_shared_mutex::default_shard_count)
     */
    [[nodiscard]] std::size_t table_metadata_lock_shards() const noexcept {
        return table_metadata_lock_shards_;
    }

    void table_metadata_lock_shards(std::size_t arg) noexcept {
        table_metadata_lock_shards_ = arg;
    }

    /**
     * @brief the size in KiB of the stack guard region where the SQL compiler runs (takatori::util::run_with_stack_guard())
     * @details 0 means that the SQL compiler runs on the current stack without the stack guard.
     *    The default value is the same as takatori::util::stack_guard_default_size.
     */
    [[nodiscard]] std::size_t compiler_stack_guard_size_kb() const noexcept {
        return compiler_stack_guard_size_kb_;
    }

    void compiler_stack_guard_size_kb(std::size_t arg) noexcept {
        compiler_stack_guard_size_kb_ = arg;
    }

    /**
     * @brief the margin in KiB at the end of the stack guard region where the SQL compiler runs
     * @details The default value is the same as takatori::util::stack_guard_default_margin.
     */
    [[nodiscard]] std::size_t compiler_stack_guard_margin_kb() const noexcept {
        return compiler_stack_guard_margin_kb_;
    }

    void compiler_stack_guard_margin_kb(std::size_t arg) noexcept {
        compiler_stack_guard_margin_kb_ = arg;
    }

    /**
     * @brief the limit of the depth of the syntax tree that the SQL compiler accepts
     * @details 0 means no limit.
     */
    [[nodiscard]] std::size_t compiler_tree_depth_limit() const noexcept {
        return compiler_tree_depth_limit_;
    }

    void compiler_tree_depth_limit(std::size_t arg) noexcept {
        compiler_tree_depth_limit_ = arg;
    }

    [[nodiscard]] std::size_t udf_client_timeout() const noexcept {
        return udf_client_timeout_;
    }

    void udf_client_timeout(std::size_t arg) noexcept {
        udf_client_timeout_ = arg;
    }

    [[nodiscard]] bool distributed_query_coordinator_enabled() const noexcept {
        return distributed_query_coordinator_enabled_;
    }

    void distributed_query_coordinator_enabled(bool arg) noexcept {
        distributed_query_coordinator_enabled_ = arg;
    }

    [[nodiscard]] std::vector<distributed_query::remote_server_configuration> const&
    distributed_query_remote_servers() const noexcept {
        return distributed_query_remote_servers_;
    }

    void distributed_query_remote_servers(std::vector<distributed_query::remote_server_configuration> arg) {
        distributed_query_remote_servers_ = std::move(arg);
    }

    friend inline std::ostream& operator<<(std::ostream& out, configuration const& cfg) {

        //NOLINTBEGIN
        #define print_non_default(prop)  \
            if(def.prop() != cfg.prop()) { \
                out << #prop ":" << cfg.prop() << " "; \
            }
        //NOLINTEND

        static const configuration def{};
        out << std::boolalpha;
        print_non_default(single_thread);
        print_non_default(thread_pool_size);
        print_non_default(default_partitions);
        print_non_default(core_affinity);
        print_non_default(initial_core);
        print_non_default(assign_numa_nodes_uniformly);
        print_non_default(force_numa_node);
        print_non_default(prepare_analytics_benchmark_tables);
        print_non_default(stealing_enabled);
        print_non_default(db_location);
        print_non_default(activate_scheduler);
        print_non_default(enable_index_join);
        print_non_default(use_preferred_worker_for_current_thread);
        print_non_default(stealing_wait);
        print_non_default(task_polling_wait);
        print_non_default(lightweight_job_level);
        print_non_default(enable_hybrid_scheduler);
        print_non_default(busy_worker);
        print_non_default(watcher_interval);
        print_non_default(worker_try_count);
        print_non_default(worker_suspend_timeout);
        print_non_default(default_commit_response);
        print_non_default(profile_commits);
        print_non_default(skip_smv_check);
        print_non_default(return_os_pages);
        print_non_default(omit_task_when_idle);
        print_non_default(trace_external_log);
        print_non_default(plan_recording);
        print_non_default(try_insert_on_upserting_secondary);
        print_non_default(support_boolean);
        print_non_default(support_smallint);
        print_non_default(scan_concurrent_operation_as_not_found);
        print_non_default(point_read_concurrent_operation_as_not_found);
        print_non_default(normalize_float);
        print_non_default(log_msg_user_data);
        print_non_default(lowercase_regular_identifiers);
        print_non_default(zone_offset);
        print_non_default(scan_block_size);
        print_non_default(scan_yield_interval);
        print_non_default(thousandths_ratio_check_local_first);
        print_non_default(direct_commit_callback);
        print_non_default(scan_default_parallel);
        print_non_default(inplace_teardown);
        print_non_default(inplace_dag_schedule);
        print_non_default(enable_join_scan);
        print_non_default(key_distribution);
        print_non_default(mock_datastore);
        print_non_default(enable_blob_cast);
        print_non_default(max_result_set_writers);
        print_non_default(enable_session_store);
        print_non_default(enable_storage_key);
        print_non_default(enable_maintenance_thread);
        print_non_default(maintenance_interval_ms);
        print_non_default(plugin_directory);
        print_non_default(endpoint);
        print_non_default(secure);
        print_non_default(enable_disjunction_range_hinting);
        print_non_default(enable_truncate);
        print_non_default(enable_partitioned_table);
        print_non_default(enable_scan_limit);
        print_non_default(enable_early_stop);
        print_non_default(enable_ordered_scan);
        print_non_default(enable_ordered_forward);
        print_non_default(enable_backward_scan);
        print_non_default(enable_ties_ordered_by_primary_key);
        print_non_default(enable_apply_preserves_order);
        print_non_default(scan_impl);
        print_non_default(grpc_server_endpoint);
        print_non_default(grpc_server_secure);
        print_non_default(udf_pass_mock_tag);
        print_non_default(apply_max_polls);
        print_non_default(index_equivalent_selectivity);
        print_non_default(index_full_bound_selectivity);
        print_non_default(index_half_bound_selectivity);
        print_non_default(index_selectivity_decay);
        print_non_default(index_indirect_access_weight);
        print_non_default(index_sort_cost);
        print_non_default(index_max_early_stop_limit_count);
        print_non_default(table_metadata_lock_shards);
        print_non_default(compiler_stack_guard_size_kb);
        print_non_default(compiler_stack_guard_margin_kb);
        print_non_default(compiler_tree_depth_limit);
        print_non_default(udf_client_timeout);
        print_non_default(distributed_query_coordinator_enabled);

        if(cfg.req_cancel_config()) {
            out << "req_cancel_config:" << *cfg.req_cancel_config() << " "; \
        }
        return out;

        #undef print_non_default
    }

private:
    bool single_thread_task_scheduler_ = false;
    std::size_t thread_pool_size_ = 5;
    std::size_t default_process_partitions_ = 5;
    bool set_core_affinity_ = false;
    std::size_t initial_core_ = 1;
    bool use_sorted_vector_reader_ = false;
    bool noop_pregroup_ = false;
    bool assign_numa_nodes_uniformly_ = false;
    std::size_t randomize_memory_usage_ = 0;
    std::size_t force_numa_node_ = numa_node_unspecified;
    bool prepare_analytics_benchmark_tables_ = false;
    bool stealing_enabled_ = true;
    std::string db_location_{};
    bool scheduler_rr_workers_ = false;
    bool activate_scheduler_ = true;
    bool enable_index_join_ = true;
    bool use_preferred_worker_for_current_thread_ = true;
    std::size_t stealing_wait_ = 1;
    std::size_t task_polling_wait_ = 0;
    std::size_t lightweight_job_level_ = 0;
    bool enable_hybrid_scheduler_ = true;
    bool busy_worker_ = false;
    std::size_t watcher_interval_ = 1000;
    std::size_t worker_try_count_ = 1000;
    std::size_t worker_suspend_timeout_ = 1000000;
    commit_response_kind default_commit_response_{commit_response_kind::stored};
    bool profile_commits_ = false;
    bool skip_smv_check_ = false;
    bool return_os_pages_ = false;
    bool omit_task_when_idle_ = true;
    bool trace_external_log_ = false;
    bool plan_recording_ = true;
    bool try_insert_on_upserting_secondary_ = true;
    bool support_boolean_ = false;
    bool support_smallint_ = false;
    bool scan_concurrent_operation_as_not_found_ = true;
    bool point_read_concurrent_operation_as_not_found_ = true;
    bool normalize_float_ = true;
    bool log_msg_user_data_ = false;
    std::shared_ptr<request_cancel_config> request_cancel_config_{};
    bool lowercase_regular_identifiers_ = false;
    std::int32_t zone_offset_ = 0;
    std::size_t scan_block_size_ = 100;
    std::size_t scan_yield_interval_ = 1;
    std::size_t thousandths_ratio_check_local_first_ = 100;
    bool direct_commit_callback_ = false;
    std::size_t scan_default_parallel_ = 4;
    bool inplace_teardown_ = true;
    bool inplace_dag_schedule_ = true;
    bool enable_join_scan_ = true;
    key_distribution_kind key_distribution_{key_distribution_kind::uniform};
    bool mock_datastore_ = false;
    bool enable_blob_cast_ = true;
    std::size_t max_result_set_writers_ = 64;
    bool enable_session_store_ = true;
    bool enable_storage_key_ = true;
    bool enable_maintenance_thread_ = true;
    std::size_t maintenance_interval_ms_ = 100;
    std::string plugin_directory_{"var/plugins/"};
    std::string endpoint_{"dns:///localhost:50051"};
    std::vector<bool> secure_values_{false};
    bool enable_disjunction_range_hinting_ = true;
    bool enable_truncate_ = true;
    bool enable_partitioned_table_ = false;
    bool enable_scan_limit_ = true;
    bool enable_early_stop_ = true;
    bool enable_ordered_scan_ = true;
    bool enable_ordered_forward_ = true;
    bool enable_backward_scan_ = true;
    bool enable_ties_ordered_by_primary_key_ = true;
    bool enable_apply_preserves_order_ = true;
    scan_impl_kind scan_impl_{scan_impl_kind::automatic};
    std::string grpc_server_endpoint_{"dns:///localhost:52345"};
    bool grpc_server_secure_ = false;
    bool udf_pass_mock_tag_ = false;
    std::size_t apply_max_polls_ = 0;
    double index_equivalent_selectivity_ = 0.1;
    double index_full_bound_selectivity_ = 0.3;
    double index_half_bound_selectivity_ = 0.6;
    double index_selectivity_decay_ = 1.0;
    double index_indirect_access_weight_ = 2.0;
    double index_sort_cost_ = 0.1;
    std::size_t index_max_early_stop_limit_count_ = 10000;
    std::size_t table_metadata_lock_shards_ = 0;
    std::size_t compiler_stack_guard_size_kb_ = 8192;
    std::size_t compiler_stack_guard_margin_kb_ = 256;
    std::size_t compiler_tree_depth_limit_ = 3000;
    std::size_t udf_client_timeout_ = 0;
    bool distributed_query_coordinator_enabled_{};
    std::vector<distributed_query::remote_server_configuration> distributed_query_remote_servers_{};
};

}  // namespace jogasaki
