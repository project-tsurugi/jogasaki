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
#include "kvs_iterator.h"

#include <utility>

namespace jogasaki::sos::adapter {

kvs_iterator::kvs_iterator(std::unique_ptr<kvs::iterator> it) noexcept :
    it_(std::move(it))
{}

status kvs_iterator::next() {
    return it_->next();
}

status kvs_iterator::read_key(std::string_view& k) const {
    return it_->read_key(k);
}

status kvs_iterator::read_value(std::string_view& v) const {
    return it_->read_value(v);
}

}  // namespace jogasaki::sos::adapter
