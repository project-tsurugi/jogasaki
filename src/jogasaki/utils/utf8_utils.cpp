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
#include "utf8_utils.h"

namespace jogasaki::utils {

namespace {

struct lead_byte {
    std::size_t length;
    std::uint32_t initial_bits;
    std::uint32_t minimum;
};

} // namespace

[[nodiscard]] static constexpr lead_byte inspect_lead_byte(unsigned char c) noexcept {
    if ((c & 0x80U) == 0x00U) { return {1, c, 0x00U}; }
    if ((c & 0xE0U) == 0xC0U) { return {2, c & 0x1FU, 0x80U}; }
    if ((c & 0xF0U) == 0xE0U) { return {3, c & 0x0FU, 0x800U}; }
    if ((c & 0xF8U) == 0xF0U) { return {4, c & 0x07U, 0x10000U}; }
    return {0, 0, 0};
}

[[nodiscard]] static constexpr bool is_scalar_value(std::uint32_t code_point) noexcept {
    return code_point <= 0x10FFFFU && (code_point < 0xD800U || code_point > 0xDFFFU);
}

std::size_t decode_utf8_character(std::string_view view, std::size_t offset, std::uint32_t& code_point) noexcept {
    if (offset >= view.size()) { return 0; }
    auto lead = inspect_lead_byte(static_cast<unsigned char>(view[offset]));
    if (lead.length == 0 || view.size() - offset < lead.length) { return 0; }
    std::uint32_t code = lead.initial_bits;
    for (std::size_t i = 1; i < lead.length; ++i) {
        auto next = static_cast<unsigned char>(view[offset + i]);
        if (! is_continuation_byte(next)) { return 0; }
        code = (code << 6U) | (next & 0x3FU);
    }
    // overlong forms, surrogates, and values above U+10FFFF
    if (code < lead.minimum || ! is_scalar_value(code)) { return 0; }
    code_point = code;
    return lead.length;
}

encoding_type detect_next_encoding(std::string_view view, std::size_t offset) noexcept {
    std::uint32_t code_point{};
    switch (decode_utf8_character(view, offset, code_point)) {
        case 1: return encoding_type::ASCII_1BYTE;
        case 2: return encoding_type::UTF8_2BYTE;
        case 3: return encoding_type::UTF8_3BYTE;
        case 4: return encoding_type::UTF8_4BYTE;
        default: return encoding_type::INVALID;
    }
}

bool is_valid_utf8(std::string_view view) noexcept {
    std::size_t offset = 0;
    while (offset < view.size()) {
        std::uint32_t code_point{};
        auto size = decode_utf8_character(view, offset, code_point);
        if (size == 0) { return false; }
        offset += size;
    }
    return true;
}

} // namespace jogasaki::utils
