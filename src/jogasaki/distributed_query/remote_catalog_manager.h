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

#include <chrono>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <tbb/concurrent_hash_map.h>

#include <yugawara/schema/catalog.h>

#include <jogasaki/distributed_query/remote_catalog_information.h>
#include <jogasaki/distributed_query/remote_catalog_provider.h>
#include <jogasaki/distributed_query/remote_function_id_generator.h>
#include <jogasaki/distributed_query/remote_server_channel_manager.h>
#include <jogasaki/error_code.h>
#include <jogasaki/error/error_info.h>

namespace grpc {
class ChannelInterface;
} // namespace grpc

namespace jogasaki::distributed_query {

/**
 * @brief coordinator-side catalog name and the remote server configuration name it is fetched from.
 */
struct remote_catalog_reference {
    std::string catalog_name{};
    std::string remote_server_name{};
};

/**
 * @brief a published remote catalog.
 */
struct remote_catalog_entry {
    remote_catalog_reference reference{};
    std::shared_ptr<::yugawara::schema::catalog const> catalog{};
};

/**
 * @brief obtains one complete remote catalog from a remote server.
 * @details The GetRemoteCatalog client (L3-07 stream, fragment reassembly and wire validation) is supplied
 * through rpc_remote_catalog_fetcher. Called only from remote_catalog_manager::create(), never retried automatically.
 */
class remote_catalog_fetcher {
public:
    remote_catalog_fetcher() = default;
    remote_catalog_fetcher(remote_catalog_fetcher const&) = default;
    remote_catalog_fetcher& operator=(remote_catalog_fetcher const&) = default;
    remote_catalog_fetcher(remote_catalog_fetcher&&) = default;
    remote_catalog_fetcher& operator=(remote_catalog_fetcher&&) = default;
    virtual ~remote_catalog_fetcher() = default;

    /**
     * @param reference the catalog being created
     * @param channel the channel of reference.remote_server_name, valid only during this call
     * @param deadline the finite deadline of the catalog RPC
     * @param result receives the complete catalog on success
     * @param diagnostic receives the reason on failure
     * @param failure receives the error information of the failure if not null
     * @return error_code::none on success, or the error code of the failure
     */
    [[nodiscard]] virtual error_code fetch(
        remote_catalog_reference const& reference,
        std::shared_ptr<grpc::ChannelInterface> const& channel,
        std::chrono::system_clock::time_point deadline,
        remote_catalog_information& result,
        std::string& diagnostic,
        std::shared_ptr<error::error_info>* failure) = 0;
};

/**
 * @brief runtime registry of remote catalogs (L3-02).
 * @details Facade over fetch, resolve and apply. Only create() starts a catalog fetch, and an entry is published
 * only after all stages succeed. Each publication replaces an immutable snapshot, so a snapshot or compiled
 * artifact obtained earlier keeps its catalog, declarations and placements after drop() or stop().
 * Nothing is persisted: start() always begins with no entries.
 * create(), drop() and the accessors may be called concurrently. Publication swaps the snapshot atomically and
 * catalog names are reserved in a concurrent hash map, as storage names are in storage_manager, so no lock is used.
 * start() and stop() must not run concurrently with each other, and start() must not run concurrently with the
 * other member functions. stop() may run while create() is in progress: the catalog being created is then not
 * published and its name is released.
 */
class remote_catalog_manager {
public:
    using entry_list_type = std::vector<remote_catalog_entry>;

    static constexpr std::chrono::milliseconds default_fetch_timeout{30000};

    /**
     * @param fetcher the GetRemoteCatalog client; create() fails if absent
     * @param fetch_timeout the deadline given to each fetch
     * @param function_ids the generator of coordinator-side definition IDs, owned by the caller (the database)
     * so that the IDs stay unique while the database runs, even after a catalog is dropped and created again.
     * create() of a catalog with function declarations fails if it is absent.
     */
    explicit remote_catalog_manager(
        std::shared_ptr<remote_catalog_fetcher> fetcher = {},
        std::chrono::milliseconds fetch_timeout = default_fetch_timeout,
        std::shared_ptr<remote_function_id_generator> function_ids = {});

    ~remote_catalog_manager() = default;
    remote_catalog_manager(remote_catalog_manager const&) = delete;
    remote_catalog_manager& operator=(remote_catalog_manager const&) = delete;
    remote_catalog_manager(remote_catalog_manager&&) = delete;
    remote_catalog_manager& operator=(remote_catalog_manager&&) = delete;

    error_code start();

    error_code create(remote_catalog_reference const& reference, remote_server_channel_manager const& channel_manager);

    /**
     * @brief create() that also reports the reason of a failure.
     * @param diagnostic receives the reason on failure
     * @param failure if not null, receives the error information for the client when the remote catalog cannot be
     * fetched or is invalid. It stays empty for the other failures, such as an invalid or reserved name, a name
     * already in use or an unavailable manager; the caller reports them from the returned code and diagnostic.
     * @return error_code::none, error_code::target_already_exists_exception if the catalog is published or being
     * created, the error code of the fetch failure, or the code of another failure
     */
    error_code create(
        remote_catalog_reference const& reference,
        remote_server_channel_manager const& channel_manager,
        std::string& diagnostic,
        std::shared_ptr<error::error_info>* failure = nullptr);

    /**
     * @return error_code::none, or error_code::target_not_found_exception if the catalog is not published
     */
    error_code drop(std::string_view catalog_name);

    [[nodiscard]] std::shared_ptr<entry_list_type const> entries() const noexcept;

    [[nodiscard]] std::shared_ptr<::yugawara::schema::catalog const> find_catalog(
        std::string_view catalog_name) const noexcept;

    /**
     * @brief the catalogs and placements used for SQL compilation.
     * @return the current snapshot while available, or empty otherwise
     */
    [[nodiscard]] std::shared_ptr<remote_catalog_snapshot const> snapshot() const noexcept;

    error_code stop() noexcept;

private:
    struct published {
        std::shared_ptr<entry_list_type const> entries{};
        // one single-catalog snapshot per entry, in the same order
        std::vector<std::shared_ptr<remote_catalog_snapshot const>> parts{};
        std::shared_ptr<remote_catalog_snapshot const> snapshot{};
    };

    std::shared_ptr<remote_catalog_fetcher> fetcher_{};
    std::chrono::milliseconds fetch_timeout_{};
    std::shared_ptr<remote_function_id_generator> function_ids_{};
    bool started_{};
    bool stopped_{};
    // empty unless started and not stopped; accessed only through std::atomic_load and friends
    std::shared_ptr<published const> published_{};
    // names of the catalogs being created or published
    tbb::concurrent_hash_map<std::string, bool> names_{};

    [[nodiscard]] std::shared_ptr<published const> current() const noexcept;

    [[nodiscard]] static std::shared_ptr<published const> make_published(
        std::vector<remote_catalog_entry> entries,
        std::vector<std::shared_ptr<remote_catalog_snapshot const>> parts);

    /**
     * @brief checks the reference and the state, and reserves the catalog name for create().
     * @return error_code::none if the name is reserved
     */
    [[nodiscard]] error_code reserve_name(remote_catalog_reference const& reference, std::string& diagnostic);

    /**
     * @brief fetches the catalog from the remote server.
     */
    [[nodiscard]] error_code fetch(
        remote_catalog_reference const& reference,
        remote_server_channel_manager const& channel_manager,
        remote_catalog_information& info,
        std::string& diagnostic,
        std::shared_ptr<error::error_info>* failure) const;

    /**
     * @brief checks the fetched catalog and builds its unpublished snapshot.
     */
    [[nodiscard]] error_code resolve(
        remote_catalog_reference const& reference,
        remote_catalog_information const& info,
        std::shared_ptr<remote_catalog_snapshot const>& part,
        std::string& diagnostic,
        std::shared_ptr<error::error_info>* failure) const;

    /**
     * @brief adds the built catalog to the published ones.
     * @details Builds the next publication from the current one and swaps it with compare-and-swap,
     * retrying while another create() or drop() publishes in between.
     */
    [[nodiscard]] error_code publish(
        remote_catalog_reference const& reference,
        std::shared_ptr<remote_catalog_snapshot const> const& part,
        std::string& diagnostic);

    [[nodiscard]] error_code take_function_ids(
        remote_catalog_information const& info,
        remote_function_id_generator::definition_id_type& first,
        std::string& diagnostic) const;
};

/**
 * @brief whether a catalog or server name follows the common identifier rules used throughout Tsurugi.
 * @details Non-empty and not starting with the reserved prefix "__".
 */
[[nodiscard]] bool valid_remote_catalog_identifier(std::string_view name) noexcept;

}  // namespace jogasaki::distributed_query
