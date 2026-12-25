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
#include "dds_dummy_analyzer.h"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <takatori/util/maybe_shared_ptr.h>

#include <jogasaki/api/database.h>
#include <jogasaki/api/executable_statement.h>
#include <jogasaki/api/parameter_set.h>
#include <jogasaki/api/record_meta.h>
#include <jogasaki/api/statement_handle.h>
#include <jogasaki/status.h>

namespace jogasaki::dispatch {
namespace {

constexpr std::string_view dispatch_keyword = "DISPATCH";

char upper(char c) noexcept {
    return static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
}

bool is_identifier_char(char c) noexcept {
    return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_';
}

bool equals_ignore_case(std::string_view left, std::string_view right) noexcept {
    return left.size() == right.size()
        && std::equal(left.begin(), left.end(), right.begin(), [](char l, char r) { return upper(l) == upper(r); });
}

/**
 * @brief finds the last DISPATCH keyword that is outside of quotes
 */
std::optional<std::size_t> find_dispatch_keyword(std::string_view sql) {
    std::optional<std::size_t> found{};
    char quote = '\0';
    for (std::size_t i = 0; i < sql.size(); ++i) {
        char c = sql[i];
        if (quote != '\0') {
            if (c == quote) {
                quote = '\0';
            }
            continue;
        }
        if (c == '\'' || c == '"') {
            quote = c;
            continue;
        }
        if (i + dispatch_keyword.size() <= sql.size()
            && equals_ignore_case(sql.substr(i, dispatch_keyword.size()), dispatch_keyword)
            && (i == 0 || !is_identifier_char(sql[i - 1]))
            && (i + dispatch_keyword.size() == sql.size() || !is_identifier_char(sql[i + dispatch_keyword.size()]))) {
            found = i;
        }
    }
    return found;
}

enum class token_kind {
    word,
    quoted_identifier,
    string_literal,
    comma,
    period,
    left_paren,
    right_paren,
};

struct token {
    token_kind kind{};
    std::string text{};
};

std::optional<token_kind> punctuation(char c) noexcept {
    switch (c) {
        case ',': return token_kind::comma;
        case '.': return token_kind::period;
        case '(': return token_kind::left_paren;
        case ')': return token_kind::right_paren;
        default: return std::nullopt;
    }
}

std::vector<token> tokenize(std::string_view text) {
    std::vector<token> result{};
    std::size_t i = 0;
    while (i < text.size()) {
        char c = text[i];
        if (std::isspace(static_cast<unsigned char>(c)) != 0) {
            ++i;
            continue;
        }
        if (auto kind = punctuation(c)) {
            result.push_back(token{*kind, std::string(1, c)});
            ++i;
            continue;
        }
        if (c == '\'' || c == '"') {
            auto end = text.find(c, i + 1);
            if (end == std::string_view::npos) {
                throw std::invalid_argument("unterminated quote in DISPATCH clause");
            }
            result.push_back(token{
                c == '\'' ? token_kind::string_literal : token_kind::quoted_identifier,
                std::string{text.substr(i + 1, end - i - 1)},
            });
            i = end + 1;
            continue;
        }
        if (is_identifier_char(c)) {
            auto begin = i;
            while (i < text.size() && is_identifier_char(text[i])) {
                ++i;
            }
            result.push_back(token{token_kind::word, std::string{text.substr(begin, i - begin)}});
            continue;
        }
        throw std::invalid_argument(std::string{"unexpected character in DISPATCH clause: "} + c);
    }
    return result;
}

struct column_reference {
    std::string name{};
    bool quoted{};
    bool ascending{true};
};

struct dispatch_clause {
    std::vector<column_reference> partition{};
    std::vector<column_reference> sort{};
    std::string destination{};
};

class clause_parser {
public:
    explicit clause_parser(std::vector<token> tokens) noexcept : tokens_(std::move(tokens)) {}

    dispatch_clause parse() {
        dispatch_clause result{};
        if (accept_keyword("PARTITION")) {
            expect_keyword("BY");
            result.partition = parse_columns(false);
        }
        if (accept_keyword("ORDER")) {
            if (result.partition.empty()) {
                throw std::invalid_argument("DISPATCH ORDER BY requires PARTITION BY");
            }
            expect_keyword("BY");
            result.sort = parse_columns(true);
        }
        expect_keyword("TO");
        bool parenthesized = accept(token_kind::left_paren);
        if (position_ >= tokens_.size() || tokens_[position_].kind != token_kind::string_literal
            || tokens_[position_].text.empty()) {
            throw std::invalid_argument("DISPATCH clause requires TO '<destination symbol>'");
        }
        result.destination = tokens_[position_].text;
        ++position_;
        if (parenthesized) {
            if (position_ < tokens_.size() && tokens_[position_].kind == token_kind::comma) {
                throw std::invalid_argument("DISPATCH accepts only one destination in the 1:1 configuration");
            }
            if (!accept(token_kind::right_paren)) {
                throw std::invalid_argument("DISPATCH destination list expects )");
            }
        }
        if (position_ != tokens_.size()) {
            throw std::invalid_argument("unexpected tokens after DISPATCH destination");
        }
        return result;
    }

private:
    std::vector<token> tokens_;
    std::size_t position_{};

    bool accept(token_kind kind) {
        if (position_ < tokens_.size() && tokens_[position_].kind == kind) {
            ++position_;
            return true;
        }
        return false;
    }

    bool accept_keyword(std::string_view keyword) {
        if (position_ < tokens_.size() && tokens_[position_].kind == token_kind::word
            && equals_ignore_case(tokens_[position_].text, keyword)) {
            ++position_;
            return true;
        }
        return false;
    }

    void expect_keyword(std::string_view keyword) {
        if (!accept_keyword(keyword)) {
            throw std::invalid_argument("DISPATCH clause expects " + std::string{keyword});
        }
    }

    std::vector<column_reference> parse_columns(bool with_direction) {
        std::vector<column_reference> result{};
        while (true) {
            if (position_ >= tokens_.size()
                || (tokens_[position_].kind != token_kind::word && tokens_[position_].kind != token_kind::quoted_identifier)) {
                throw std::invalid_argument("DISPATCH clause expects a column name");
            }
            ++position_;
            if (accept(token_kind::period)) {
                // the correlation name only qualifies the column; the output column is matched by its name
                if (position_ >= tokens_.size()
                    || (tokens_[position_].kind != token_kind::word && tokens_[position_].kind != token_kind::quoted_identifier)) {
                    throw std::invalid_argument("DISPATCH clause expects a column name");
                }
                ++position_;
            }
            auto const& name = tokens_[position_ - 1];
            column_reference column{
                name.text,
                name.kind == token_kind::quoted_identifier,
                true,
            };
            if (with_direction) {
                if (accept_keyword("DESC")) {
                    column.ascending = false;
                } else {
                    (void) accept_keyword("ASC");
                }
            }
            result.push_back(std::move(column));
            if (position_ < tokens_.size() && tokens_[position_].kind == token_kind::comma) {
                ++position_;
                continue;
            }
            return result;
        }
    }
};

std::vector<std::string> output_column_names(api::database& database, std::string const& query) {
    api::statement_handle prepared{};
    if (auto result = database.prepare(query, prepared); result != status::ok) {
        throw std::invalid_argument("DISPATCH query cannot be compiled");
    }
    std::unique_ptr<api::executable_statement> statement{};
    auto parameters = std::shared_ptr<api::parameter_set>{api::create_parameter_set()};
    auto resolved = database.resolve(
        prepared,
        takatori::util::maybe_shared_ptr<api::parameter_set const>{parameters},
        statement);
    (void) database.destroy_statement(prepared);
    if (resolved != status::ok || !statement || statement->meta() == nullptr) {
        throw std::invalid_argument("DISPATCH query must return records");
    }
    auto const& meta = *statement->meta();
    std::vector<std::string> names{};
    names.reserve(meta.field_count());
    for (std::size_t i = 0; i < meta.field_count(); ++i) {
        auto name = meta.field_name(i);
        names.emplace_back(name ? std::string{*name} : std::string{});
    }
    return names;
}

std::size_t resolve_column(std::vector<std::string> const& names, column_reference const& column) {
    std::optional<std::size_t> found{};
    for (std::size_t i = 0; i < names.size(); ++i) {
        bool matched = column.quoted ? names[i] == column.name : equals_ignore_case(names[i], column.name);
        if (!matched) {
            continue;
        }
        if (found) {
            throw std::invalid_argument("DISPATCH column is ambiguous: " + column.name);
        }
        found = i;
    }
    if (!found) {
        throw std::invalid_argument("DISPATCH column is not in the query output: " + column.name);
    }
    return *found;
}

}  // namespace

dds_distribution_analyzer create_dds_dummy_analyzer(std::function<std::shared_ptr<api::database>()> database) {
    if (!database) {
        throw std::invalid_argument("dummy DISPATCH analyzer requires a database provider");
    }
    return [database = std::move(database)](dds_analysis_request const& request) {
        auto position = find_dispatch_keyword(request.sql);
        if (!position) {
            throw std::invalid_argument("SQL has no DISPATCH clause");
        }
        auto clause = clause_parser{tokenize(std::string_view{request.sql}.substr(*position + dispatch_keyword.size()))}.parse();
        std::string query = request.sql.substr(0, *position);
        auto db = database();
        if (!db) {
            throw std::runtime_error("database is not available");
        }
        auto names = output_column_names(*db, query);
        dds_compiled_query result{};
        result.query = std::move(query);
        result.distribution.destination = std::move(clause.destination);
        for (auto const& column : clause.partition) {
            result.distribution.partition_columns.push_back(resolve_column(names, column));
        }
        for (auto const& column : clause.sort) {
            result.distribution.sort_keys.push_back(dds_sort_key{resolve_column(names, column), column.ascending, false});
        }
        return result;
    };
}

}  // namespace jogasaki::dispatch
