/*
 * Copyright 2026 Project Tsurugi.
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
#include <jogasaki/data/field_operations.h>
namespace jogasaki::executor::conv {
/** Offsets of a field in a record. */
struct field_position { std::size_t value; std::size_t nullity; };
/** A field in a record with the physical operations prepared for its type. */
struct prepared_field { data::field_operations operations; field_position position; };
}
