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

#include <string>

#include <jogasaki/error_code.h>
#include <jogasaki/proto/sql/response.pb.h>
#include <jogasaki/utils/sanitize_utf8.h>

#include "map_error_code.h"

namespace jogasaki::api::impl {

/**
 * @brief fills the SQL error message with the error information.
 * @details The message and the supplemental text are sanitized so that the message is valid UTF-8.
 * @tparam ErrorInfo the error information type, which provides code(), message() and supplemental_text()
 * @param out the error message to fill
 * @param info the error information, or nullptr to fill with no error code and empty texts
 */
template <class ErrorInfo>
void fill_error(sql::response::Error& out, ErrorInfo const* info) {
    if (info == nullptr) {
        out.set_code(map_error(error_code::none));
        out.set_detail(std::string{});
        out.set_supplemental_text(std::string{});
        return;
    }
    out.set_code(map_error(info->code()));
    out.set_detail(utils::sanitize_utf8(info->message()));
    out.set_supplemental_text(utils::sanitize_utf8(info->supplemental_text()));
}

}  // namespace jogasaki::api::impl
