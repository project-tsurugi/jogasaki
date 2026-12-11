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

#include <atomic>
#include <cstddef>
#include <memory>
#include <optional>
#include <string>

#include <jogasaki/api/record_meta.h>
#include <jogasaki/executor/io/record_channel.h>

#include "dds_options.h"
#include "dds_transfer.h"

namespace arrow {
class Schema;
}

namespace jogasaki::dispatch {

/**
 * @brief creates the Arrow schema corresponding to Jogasaki result metadata
 * @param metadata the Jogasaki result metadata
 * @param conversion the type conversion options
 * @throws std::invalid_argument if a column type or a conversion is not supported
 * @return the corresponding Arrow schema
 */
std::shared_ptr<arrow::Schema> create_dds_arrow_schema(
    api::record_meta const& metadata,
    dds_type_conversion const& conversion = {});

/**
 * @brief serializes an Arrow schema for the DDS analysis response
 * @param schema the Arrow schema
 * @return the serialized schema
 */
std::string serialize_dds_arrow_schema(arrow::Schema const& schema);

/** @brief supplies Jogasaki result records to a scratchpad transfer as an Arrow IPC stream */
class dds_arrow_channel final : public executor::io::record_channel {
public:
    dds_arrow_channel(
        std::shared_ptr<arrow::Schema> schema,
        dds_unrepresentable unrepresentable,
        std::shared_ptr<dds_transfer> transfer,
        std::atomic_bool const& cancelled);
    ~dds_arrow_channel() override;

    dds_arrow_channel(dds_arrow_channel const&) = delete;
    dds_arrow_channel& operator=(dds_arrow_channel const&) = delete;
    dds_arrow_channel(dds_arrow_channel&&) = delete;
    dds_arrow_channel& operator=(dds_arrow_channel&&) = delete;

    status acquire(std::shared_ptr<executor::io::record_writer>& writer) override;
    status meta(takatori::util::maybe_shared_ptr<meta::external_record_meta> metadata) override;
    executor::io::record_channel_stats& statistics() override;
    [[nodiscard]] executor::io::record_channel_kind kind() const noexcept override;
    std::optional<std::size_t> max_writer_count() override;

    void finish();

private:
    class impl;
    std::shared_ptr<impl> impl_{};
};

}  // namespace jogasaki::dispatch
