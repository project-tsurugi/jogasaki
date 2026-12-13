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

#include <functional>
#include <memory>

#include "jogasaki_dds_runtime.h"

namespace jogasaki::api {
class database;
}

namespace jogasaki::dispatch {

/**
 * @brief creates a DUMMY of the DISPATCH SQL compiler extension
 * @details The SQL compiler extension is owned by another component. Until it is integrated, this dummy accepts the
 * following suffix for internal verification only:
 * @code
 * <query> DISPATCH [PARTITION BY <column>, ... [ORDER BY <column> [ASC|DESC], ...]] TO '<destination symbol>'
 * <query> DISPATCH [PARTITION BY <column>, ... [ORDER BY <column> [ASC|DESC], ...]] TO ('<destination symbol>')
 * @endcode
 * This follows the DISPATCH clause of the L1/L2 documents for the 1:1 configuration. The columns are names of the
 * query output columns and may be qualified by a correlation name, which is not checked.
 * @param database provides the running database used to resolve the output column names
 * @return the analyzer
 */
dds_distribution_analyzer create_dds_dummy_analyzer(std::function<std::shared_ptr<api::database>()> database);

}  // namespace jogasaki::dispatch
