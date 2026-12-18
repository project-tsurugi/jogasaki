/*
 * Copyright 2018-2024 Project Tsurugi.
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
#include "sanitize_utf8.h"

#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <sstream>

#include <jogasaki/utils/utf8_utils.h>

namespace jogasaki::utils {

namespace {

/**
 * @brief Check if a Unicode code point is a printable character.
 * @param code_point Unicode code point
 * @return true if the code point is printable, false otherwise
 */
bool is_printable_unicode(std::uint32_t code_point) {
    // ASCII printable range (0x20-0x7E, excluding control characters)
    if (code_point >= 0x20 && code_point <= 0x7E) {
        return true;
    }
    // Extended Unicode printable range (excluding control characters)
    // C0 controls: 0x00-0x1F
    // DEL: 0x7F
    // C1 controls: 0x80-0x9F
    if (code_point < 0x20 || code_point == 0x7F || (code_point >= 0x80 && code_point <= 0x9F)) {
        return false;
    }
    // All other valid Unicode code points are considered printable
    return true;
}

/**
 * @brief Escape a single byte in \x{HH} format.
 * @param out Output stream
 * @param b Byte to escape
 */
void escape_byte(std::stringstream& out, std::uint8_t b) {
    out << std::string_view("\\x{");
    out << std::hex << std::setw(2) << std::setfill('0') << static_cast<std::uint32_t>(b);
    out << std::string_view("}");
}

} // namespace

std::string sanitize_utf8(std::string_view str) {
    std::stringstream out{};
    std::size_t n = str.size();

    for (std::size_t idx = 0; idx < n; ) {
        std::uint32_t code_point = 0;
        std::size_t seq_len = decode_utf8_character(str, idx, code_point);

        if (seq_len != 0) {
            // Valid UTF-8 sequence
            if (is_printable_unicode(code_point)) {
                // Output the valid UTF-8 sequence as-is
                for (std::size_t i = 0; i < seq_len; ++i) {
                    out << str[idx + i];
                }
            } else {
                // Escape each byte of the non-printable sequence
                for (std::size_t i = 0; i < seq_len; ++i) {
                    escape_byte(out, static_cast<std::uint8_t>(str[idx + i]));
                }
            }
            idx += seq_len;
        } else {
            // Invalid UTF-8 byte - escape it
            escape_byte(out, static_cast<std::uint8_t>(str[idx]));
            ++idx;
        }
    }

    return out.str();
}

}

