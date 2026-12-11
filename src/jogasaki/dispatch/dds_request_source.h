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
#include <memory>

#include <tateyama/api/server/request.h>
#include <tateyama/api/server/response.h>

#include "dds_user.h"

namespace jogasaki::dispatch {

/**
 * @brief creates the request source of a DDS job's SQL execution
 * @details The executor authorizes table access with the user of the request source,
 *     as it does for SQL requests through the endpoints.
 * @param user the authenticated user of the job
 * @return the request source
 */
std::shared_ptr<tateyama::api::server::request> create_dds_request_source(dds_user const& user);

/**
 * @brief creates the response source of a DDS job's SQL execution
 * @details The executor checks the cancellation of the request through the response source, as it does for SQL
 *     requests through the endpoints. The DDS job reports its results by itself, so the response source sends nothing.
 * @param cancelled the cancellation flag of the job, which the response source keeps alive
 * @return the response source
 */
std::shared_ptr<tateyama::api::server::response> create_dds_response_source(
    std::shared_ptr<std::atomic_bool const> cancelled);

}  // namespace jogasaki::dispatch
