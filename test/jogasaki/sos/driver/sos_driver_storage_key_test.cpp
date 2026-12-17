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
#include <memory>
#include <string>
#include <gtest/gtest.h>

#include <jogasaki/sos/driver/driver.h>
#include <jogasaki/utils/surrogate_id_utils.h>

namespace jogasaki::sos::driver {

TEST(sos_driver_storage_key_test, child_storage_key) {
    // the surrogate id of the management table followed by the partition id
    EXPECT_TRUE(is_child_storage_key(utils::to_big_endian(1) + utils::to_big_endian(2)));
    EXPECT_FALSE(is_child_storage_key(utils::to_big_endian(1)));
    EXPECT_FALSE(is_child_storage_key(utils::to_big_endian(1) + utils::to_big_endian(2) + "x"));
    EXPECT_FALSE(is_child_storage_key("0123456789abcdef"));
    EXPECT_FALSE(is_child_storage_key(""));
}

TEST(sos_driver_storage_key_test, reject_non_surrogate_storage_key) {
    // the storage key is checked before accessing the database
    std::shared_ptr<instance> inst{};
    EXPECT_EQ(status::err_invalid_argument, create_instance("T", {}, inst));
    EXPECT_EQ(status::err_invalid_argument, open_instance("T", inst));
    EXPECT_EQ(status::err_invalid_argument, open_instance(utils::to_big_endian(1) + "x", inst));
    EXPECT_FALSE(inst);
}

}  // namespace jogasaki::sos::driver
