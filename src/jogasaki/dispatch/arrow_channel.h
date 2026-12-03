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
#include <memory>
#include <optional>
#include <string>
#include <jogasaki/executor/io/record_channel.h>
#include <jogasaki/api/record_meta.h>
#include "jogasaki_backend.h"

namespace arrow { class Schema; }

namespace jogasaki::dispatch {
std::shared_ptr<arrow::Schema> arrow_schema(api::record_meta const&);
std::string serialize_schema(arrow::Schema const&);
// Serialized access to one IPC stream; a bounded batch, no whole-result buffer.
class arrow_channel final : public executor::io::record_channel {
public:
    arrow_channel(std::shared_ptr<arrow::Schema>, transfer&, cancellation const&);
    ~arrow_channel() override;
    status acquire(std::shared_ptr<executor::io::record_writer>&) override;
    status meta(takatori::util::maybe_shared_ptr<jogasaki::meta::external_record_meta>) override;
    executor::io::record_channel_stats& statistics() override;
    executor::io::record_channel_kind kind() const noexcept override;
    std::optional<std::size_t> max_writer_count() override;
    void finish();
private:
    class impl;
    std::shared_ptr<impl> impl_;
};
}
