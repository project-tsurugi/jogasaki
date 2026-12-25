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
#include <functional>
#include <memory>
#include <string_view>

namespace jogasaki::dispatch {

/** @brief receives an Arrow IPC stream for one DDS execution */
class dds_transfer {
public:
    dds_transfer() = default;
    virtual ~dds_transfer() = default;
    dds_transfer(dds_transfer const&) = delete;
    dds_transfer& operator=(dds_transfer const&) = delete;
    dds_transfer(dds_transfer&&) = delete;
    dds_transfer& operator=(dds_transfer&&) = delete;

    /**
     * @brief writes part of an Arrow IPC stream
     * @param data the byte sequence
     * @param size the byte count
     */
    virtual void write(void const* data, std::size_t size) = 0;

    /**
     * @brief finishes the stream and confirms that the receiver accepted it
     * @details This has no deadline (L2: stalls are out of scope, and a time limit is applied outside the job
     * scheduler by cancelling the job). A blocked call returns when the job is cancelled.
     */
    virtual void finish() = 0;

    /** @brief releases or cancels the transfer */
    virtual void close() noexcept = 0;
};

using dds_transfer_factory = std::function<std::unique_ptr<dds_transfer>(std::string_view)>;

}  // namespace jogasaki::dispatch
