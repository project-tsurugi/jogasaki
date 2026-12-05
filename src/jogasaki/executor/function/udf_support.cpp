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
#include "udf_support.h"

#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include <jogasaki/configuration.h>
#include <jogasaki/executor/function/udf_functions.h>
#include <jogasaki/logging.h>
#include <jogasaki/logging_helper.h>
#include <jogasaki/udf/log/logging_prefix.h>
#include <jogasaki/udf/udf_loader.h>

namespace jogasaki::executor::function {

namespace {

class enabled_udf_support final : public udf_support {
public:
    void initialize(
        configuration const& cfg,
        yugawara::function::configurable_provider& provider,
        scalar_function_repository& scalar_functions,
        table_valued_function_repository& table_functions
    ) override {
        // Reuse UDF plugin objects across database stop/start; avoid reloading generated descriptors.
        if (! loader_) {
            loader_ = std::make_unique<plugin::udf::udf_loader>();
            auto results = loader_->load(std::string(cfg.plugin_directory()));
            for (auto const& result : results) {
                auto const status = result.status();
                auto const outcome = plugin::udf::classify(status);

                std::ostringstream oss;
                oss << jogasaki::udf::log::prefix << plugin::udf::to_string_view(outcome)
                    << " status=" << plugin::udf::to_string_view(status) << " file=" << result.file()
                    << " detail=" << result.detail();
                auto const message = oss.str();

                switch (outcome) {
                    case plugin::udf::load_outcome::ok: LOG_LP(INFO) << message; break;
                    case plugin::udf::load_outcome::skipped: LOG_LP(WARNING) << message; break;
                    case plugin::udf::load_outcome::fail: LOG_LP(ERROR) << message; break;
                    default: LOG_LP(ERROR) << message; break;
                }
            }
            for (auto& plugin : loader_->get_plugins()) {
                plugins_.emplace_back(
                    std::move(std::get<0>(plugin)),
                    std::move(std::get<1>(plugin)),
                    std::move(std::get<2>(plugin))
                );
            }
        }
        add_udf_functions(provider, scalar_functions, table_functions, plugins_);
    }

    void clear() noexcept override {
        plugins_.clear();
        loader_.reset();
    }

private:
    std::unique_ptr<plugin::udf::plugin_loader> loader_{};
    std::vector<plugin::udf::plugin_entry> plugins_{};
};

}  // namespace

std::unique_ptr<udf_support> create_udf_support() {
    return std::make_unique<enabled_udf_support>();
}

}  // namespace jogasaki::executor::function
