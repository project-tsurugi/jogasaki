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

#include <tateyama/api/server/request.h>

#include "dds_options.h"

namespace jogasaki::dispatch {

/**
 * @brief creates the request source of a DDS job's SQL execution
 * @details The executor authorizes table access with the user of the request source,
 *     as it does for SQL requests through the endpoints.
 * @param user the authenticated user of the job
 * @return the request source
 */
std::shared_ptr<tateyama::api::server::request> create_dds_request_source(dds_user const& user);

}  // namespace jogasaki::dispatch
