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

#include <cstdint>
#include <string>
#include <string_view>
#include <gtest/gtest.h>

#include <jogasaki/utils/utf8_utils.h>

namespace jogasaki::utils {

using namespace std::string_view_literals;

TEST(utf8_utils_test, truncated_sequence_at_nonzero_offset) {
    constexpr auto prefix = "abc"sv;
    for (auto character : {"\xC2\xA2"sv, "\xE3\x81\x82"sv, "\xF0\x9F\x98\x80"sv}) {
        auto input = std::string{prefix} + std::string{character};
        EXPECT_EQ(character.size(), get_byte(detect_next_encoding(input, prefix.size())));
        EXPECT_TRUE(is_valid_utf8(input));
        for (std::size_t remaining = 1; remaining < character.size(); ++remaining) {
            SCOPED_TRACE(character.size());
            SCOPED_TRACE(remaining);
            auto truncated = std::string_view{input}.substr(0, prefix.size() + remaining);
            EXPECT_EQ(encoding_type::INVALID, detect_next_encoding(truncated, prefix.size()));
            EXPECT_FALSE(is_valid_utf8(truncated));
        }
    }
}

TEST(utf8_utils_test, ill_formed_sequences) {
    for (auto input : {
             "\x80"sv,             // continuation byte without lead byte
             "\xC0\x80"sv,         // overlong 2-byte form
             "\xC1\xBF"sv,         // overlong 2-byte form
             "\xE0\x80\x80"sv,     // overlong 3-byte form
             "\xE0\x9F\xBF"sv,     // overlong 3-byte form
             "\xED\xA0\x80"sv,     // surrogate U+D800
             "\xED\xBF\xBF"sv,     // surrogate U+DFFF
             "\xF0\x80\x80\x80"sv, // overlong 4-byte form
             "\xF0\x8F\xBF\xBF"sv, // overlong 4-byte form
             "\xF4\x90\x80\x80"sv, // above U+10FFFF
             "\xF8\x88\x80\x80\x80"sv, // 5-byte form
             "\xFF"sv,
         }) {
        SCOPED_TRACE(::testing::PrintToString(std::string{input}));
        std::uint32_t code_point = 0xFFFFFFFFU;
        EXPECT_EQ(0, decode_utf8_character(input, 0, code_point));
        EXPECT_EQ(0xFFFFFFFFU, code_point);
        EXPECT_EQ(encoding_type::INVALID, detect_next_encoding(input, 0));
        EXPECT_FALSE(is_valid_utf8(input));
    }
}

TEST(utf8_utils_test, boundary_code_points) {
    struct entry {
        std::string_view input;
        std::uint32_t code_point;
    };
    for (auto [input, expected] : {
             entry{"\x00"sv, 0x0U},
             entry{"\x7F"sv, 0x7FU},
             entry{"\xC2\x80"sv, 0x80U},
             entry{"\xDF\xBF"sv, 0x7FFU},
             entry{"\xE0\xA0\x80"sv, 0x800U},
             entry{"\xED\x9F\xBF"sv, 0xD7FFU},
             entry{"\xEE\x80\x80"sv, 0xE000U},
             entry{"\xEF\xBF\xBF"sv, 0xFFFFU},
             entry{"\xF0\x90\x80\x80"sv, 0x10000U},
             entry{"\xF4\x8F\xBF\xBF"sv, 0x10FFFFU},
         }) {
        SCOPED_TRACE(::testing::PrintToString(std::string{input}));
        std::uint32_t code_point{};
        EXPECT_EQ(input.size(), decode_utf8_character(input, 0, code_point));
        EXPECT_EQ(expected, code_point);
        EXPECT_EQ(input.size(), get_byte(detect_next_encoding(input, 0)));
        EXPECT_TRUE(is_valid_utf8(input));
    }
}

TEST(utf8_utils_test, offset_out_of_range) {
    std::uint32_t code_point{};
    EXPECT_EQ(0, decode_utf8_character("a"sv, 1, code_point));
    EXPECT_EQ(encoding_type::INVALID, detect_next_encoding(""sv, 0));
    EXPECT_TRUE(is_valid_utf8(""sv));
}

} // namespace jogasaki::utils
