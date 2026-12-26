/*
Copyright 2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! Lightweight SQL syntax highlighting for the interactive REPL.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Write as _;

use ansi_colors::Color;

use crate::completer::SQL_KEYWORDS;

const KEYWORD_COLOR: Color = Color::Cyan;
const STRING_COLOR: Color = Color::Green;
const COMMENT_COLOR: Color = Color::Fixed(8);
const MATCHED_BRACKET_COLOR: Color = Color::Yellow;
const UNMATCHED_BRACKET_COLOR: Color = Color::Red;

#[derive(Clone, Copy)]
enum SpanKind {
    Plain,
    Keyword,
    String,
    Comment,
    Bracket(usize),
}

fn is_keyword(word: &str) -> bool {
    SQL_KEYWORDS.iter().any(|kw| kw.eq_ignore_ascii_case(word))
}

fn is_ident_start(ch: char) -> bool {
    ch.is_ascii_alphabetic() || ch == '_'
}

fn is_ident_continue(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

fn matching_opener(closer: char) -> Option<char> {
    match closer {
        ')' => Some('('),
        ']' => Some('['),
        '}' => Some('{'),
        _ => None,
    }
}

fn is_opener(ch: char) -> bool {
    matches!(ch, '(' | '[' | '{')
}

/// Highlight SQL keywords, string literals, comments, and the active bracket pair.
pub(crate) fn highlight_sql(line: &str, cursor_pos: usize) -> Cow<'_, str> {
    if !ansi_colors::colors_enabled() {
        return Cow::Borrowed(line);
    }
    let spans = colored_spans(line, cursor_pos);
    if spans.iter().all(|(_, color)| color.is_none()) {
        return Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len() + 32);
    for (text, color) in spans {
        if let Some(color) = color {
            let _ = write!(out, "{}", color.paint(text));
        } else {
            out.push_str(text);
        }
    }
    Cow::Owned(out)
}

/// Split `line` into consecutive spans and the color of each, whether or not the terminal shows color.
/// Empty for meta-commands, which are not SQL.
fn colored_spans(line: &str, cursor_pos: usize) -> Vec<(&str, Option<Color>)> {
    let trimmed = line.trim_start();
    if trimmed.starts_with('.')
        || trimmed
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("nql "))
    {
        return Vec::new();
    }

    let bytes = line.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut spans: Vec<(usize, usize, SpanKind)> = Vec::new();
    let mut stack: Vec<(usize, char)> = Vec::new();
    let mut pairs: HashMap<usize, usize> = HashMap::new();
    let mut unmatched: Vec<usize> = Vec::new();

    while i < len {
        // Line comment: -- ... \n
        if bytes[i] == b'-' && bytes.get(i + 1) == Some(&b'-') {
            let start = i;
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            spans.push((start, i, SpanKind::Comment));
            continue;
        }
        // Block comment: /* ... */
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start = i;
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = if i + 1 < len { i + 2 } else { len };
            spans.push((start, i, SpanKind::Comment));
            continue;
        }
        // Single-quoted SQL string literal with '' escape.
        if bytes[i] == b'\'' {
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            spans.push((start, i, SpanKind::String));
            continue;
        }
        // Quoted identifiers ("..." / `...`) must not trigger keyword or bracket coloring.
        if bytes[i] == b'"' || bytes[i] == b'`' {
            let quote = bytes[i];
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            spans.push((start, i, SpanKind::Plain));
            continue;
        }

        let Some(ch) = line[i..].chars().next() else {
            break;
        };
        let char_len = ch.len_utf8();

        if is_opener(ch) {
            stack.push((i, ch));
            spans.push((i, i + char_len, SpanKind::Bracket(i)));
            i += char_len;
            continue;
        }
        if let Some(expected) = matching_opener(ch) {
            if let Some(&(open_idx, open_ch)) = stack.last()
                && open_ch == expected
            {
                stack.pop();
                pairs.insert(open_idx, i);
                pairs.insert(i, open_idx);
            } else {
                unmatched.push(i);
            }
            spans.push((i, i + char_len, SpanKind::Bracket(i)));
            i += char_len;
            continue;
        }
        if is_ident_start(ch) {
            let start = i;
            i += char_len;
            while i < len {
                let Some(next_ch) = line[i..].chars().next() else {
                    break;
                };
                if is_ident_continue(next_ch) {
                    i += next_ch.len_utf8();
                } else {
                    break;
                }
            }
            let preceded_by_dot = start > 0 && bytes[start - 1] == b'.';
            let kind = if !preceded_by_dot && is_keyword(&line[start..i]) {
                SpanKind::Keyword
            } else {
                SpanKind::Plain
            };
            spans.push((start, i, kind));
            continue;
        }

        spans.push((i, i + char_len, SpanKind::Plain));
        i += char_len;
    }

    for (open_idx, _) in stack {
        unmatched.push(open_idx);
    }

    let active_bracket = active_bracket_index(line, cursor_pos, &pairs, &unmatched);
    let (matched_pair, unmatched_idx) = match active_bracket {
        Some(idx) if pairs.contains_key(&idx) => (Some((idx, pairs[&idx])), None),
        Some(idx) => (None, Some(idx)),
        None => (None, None),
    };

    spans
        .into_iter()
        .map(|(start, end, kind)| {
            let color = match kind {
                SpanKind::Plain => None,
                SpanKind::Keyword => Some(KEYWORD_COLOR),
                SpanKind::String => Some(STRING_COLOR),
                SpanKind::Comment => Some(COMMENT_COLOR),
                SpanKind::Bracket(idx) => {
                    if matched_pair.is_some_and(|(a, b)| idx == a || idx == b) {
                        Some(MATCHED_BRACKET_COLOR)
                    } else if unmatched_idx == Some(idx) {
                        Some(UNMATCHED_BRACKET_COLOR)
                    } else {
                        None
                    }
                }
            };
            (&line[start..end], color)
        })
        .collect()
}

fn active_bracket_index(
    line: &str,
    cursor_pos: usize,
    pairs: &HashMap<usize, usize>,
    unmatched: &[usize],
) -> Option<usize> {
    let clamped = cursor_pos.min(line.len());
    let is_bracket = |idx: usize| pairs.contains_key(&idx) || unmatched.contains(&idx);
    if line.is_char_boundary(clamped) && is_bracket(clamped) {
        return Some(clamped);
    }
    let before = line.get(..clamped)?;
    let (prev_idx, _) = before.char_indices().next_back()?;
    is_bracket(prev_idx).then_some(prev_idx)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Asserts on spans, not escape codes: those depend on whether the test's stdout is a terminal.
    fn colored(line: &str, cursor_pos: usize) -> Vec<(&str, Color)> {
        let spans = colored_spans(line, cursor_pos);
        assert_eq!(
            spans.iter().map(|(text, _)| *text).collect::<String>(),
            line,
            "highlighting must not change the text"
        );
        spans
            .into_iter()
            .filter_map(|(text, color)| color.map(|color| (text, color)))
            .collect()
    }

    #[test]
    fn highlights_keywords_and_strings_but_not_identifiers_or_substrings() {
        let line =
            r#"SELECT foo, selected, t.from, "where", `order` FROM bar WHERE baz='it''s SELECT'"#;
        assert_eq!(
            colored(line, 0),
            [
                ("SELECT", KEYWORD_COLOR),
                ("FROM", KEYWORD_COLOR),
                ("WHERE", KEYWORD_COLOR),
                ("'it''s SELECT'", STRING_COLOR),
            ]
        );
    }

    #[test]
    fn highlights_matching_and_unmatched_brackets() {
        let line = "SELECT (1 + (2))";

        // Cursor on the outer opening paren at byte 7 highlights both outer parens.
        let brackets: Vec<_> = colored_spans(line, 7)
            .into_iter()
            .filter(|(text, _)| matches!(*text, "(" | ")"))
            .map(|(_, color)| color)
            .collect();
        assert_eq!(
            brackets,
            [
                Some(MATCHED_BRACKET_COLOR),
                None,
                None,
                Some(MATCHED_BRACKET_COLOR)
            ]
        );

        // Cursor away from brackets highlights no brackets.
        assert_eq!(colored(line, 2), [("SELECT", KEYWORD_COLOR)]);

        // Unmatched closing bracket highlights red.
        let bad = "SELECT (1))";
        assert_eq!(
            colored(bad, bad.len()),
            [("SELECT", KEYWORD_COLOR), (")", UNMATCHED_BRACKET_COLOR)]
        );
    }

    #[test]
    fn ignores_comments_utf8_and_meta_commands() {
        assert_eq!(
            colored("SELECT (1 -- )\n)", 7),
            [
                ("SELECT", KEYWORD_COLOR),
                ("(", MATCHED_BRACKET_COLOR),
                ("-- )", COMMENT_COLOR),
                (")", MATCHED_BRACKET_COLOR),
            ]
        );
        assert_eq!(
            colored("SELECT /* WHERE 'x' ( */ 'café'", 2),
            [
                ("SELECT", KEYWORD_COLOR),
                ("/* WHERE 'x' ( */", COMMENT_COLOR),
                ("'café'", STRING_COLOR),
            ]
        );
        assert_eq!(colored_spans(".exit", 0), Vec::new());
        assert_eq!(colored_spans("nql SELECT foo", 0), Vec::new());
    }
}
