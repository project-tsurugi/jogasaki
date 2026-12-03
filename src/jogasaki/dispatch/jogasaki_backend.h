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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>
#include <jogasaki/dispatch/service.h>

namespace jogasaki::api { class database; }

namespace jogasaki::dispatch {
// Boundary to the DISPATCH compiler owner. No DDS-local SQL parser.
// The provider must return the SELECT portion, destination, and output-column keys.
struct distribution {
    std::string query;
    std::string destination;
    std::vector<std::uint32_t> partition_columns;
    std::vector<shared::Metadata::SortKey> sort_keys;
};
using distribution_analyzer = std::function<distribution(std::string const&)>;

// Receives an Arrow IPC stream, not Jogasaki's public binary result encoding.
class transfer {
public:
    virtual ~transfer() = default;
    virtual void write(void const*, std::size_t) = 0;
    virtual void finish() = 0; // waits for the receiver's successful acknowledgement
};
using transfer_factory = std::function<std::unique_ptr<transfer>(shared::Ticket const&, cancellation&)>;

class jogasaki_backend final : public backend {
public:
    using database_provider = std::function<std::shared_ptr<api::database>()>;
    jogasaki_backend(database_provider, distribution_analyzer, transfer_factory);
    void analyze(std::string, cancellation const&, analysis_done) override;
    void execute(plan&, wire::Execute, cancellation&, execution_done) override;
private:
    std::unique_ptr<plan> compile(std::string const&, cancellation const&, std::shared_ptr<api::database>);
    database_provider database_;
    distribution_analyzer analyze_distribution_;
    transfer_factory transfer_;
};
} // namespace jogasaki::dispatch
