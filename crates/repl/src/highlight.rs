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
    if !ansi_colors::colors_enabled() || line.is_empty() {
        return Cow::Borrowed(line);
    }
    let trimmed = line.trim_start();
    if trimmed.starts_with('.')
        || trimmed
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("nql "))
    {
        return Cow::Borrowed(line);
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

    let mut any_painted = false;
    let mut out = String::with_capacity(line.len() + 32);
    for (start, end, kind) in spans {
        let slice = &line[start..end];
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
        if let Some(color) = color {
            any_painted = true;
            let _ = write!(out, "{}", color.paint(slice));
        } else {
            out.push_str(slice);
        }
    }

    if any_painted {
        Cow::Owned(out)
    } else {
        Cow::Borrowed(line)
    }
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

    #[test]
    fn highlights_keywords_and_strings_but_not_identifiers_or_substrings() {
        let line =
            r#"SELECT foo, selected, t.from, "where", `order` FROM bar WHERE baz='it''s SELECT'"#;
        let out = highlight_sql(line, 0);
        let cyan = "\x1b[36m";
        let green = "\x1b[32m";
        let reset = "\x1b[0m";

        assert!(out.contains(&format!("{cyan}SELECT{reset}")));
        assert!(out.contains(&format!("{cyan}FROM{reset}")));
        assert!(out.contains(&format!("{cyan}WHERE{reset}")));
        assert!(out.contains(&format!("{green}'it''s SELECT'{reset}")));
        assert!(out.contains("selected,"));
        assert!(out.contains("t.from,"));
        assert!(out.contains(r#""where","#));
        assert!(out.contains("`order`"));
    }

    #[test]
    fn highlights_matching_and_unmatched_brackets() {
        let line = "SELECT (1 + (2))";
        let yellow = "\x1b[33m";
        let reset = "\x1b[0m";

        // Cursor on the outer opening paren at byte 7 highlights both outer parens.
        let out = highlight_sql(line, 7);
        assert_eq!(out.matches(&format!("{yellow}({reset}")).count(), 1);
        assert_eq!(out.matches(&format!("{yellow}){reset}")).count(), 1);
        assert!(out.ends_with(&format!("{yellow}){reset}")));

        // Cursor away from brackets highlights no brackets.
        let plain = highlight_sql(line, 2);
        assert!(!plain.contains(yellow));

        // Unmatched closing bracket highlights red.
        let bad = "SELECT (1))";
        let red = "\x1b[31m";
        let bad_out = highlight_sql(bad, bad.len());
        assert!(bad_out.ends_with(&format!("{red}){reset}")));
    }

    #[test]
    fn ignores_comments_utf8_and_meta_commands() {
        let commented = "SELECT (1 -- )\n)";
        let yellow = "\x1b[33m";
        let dim = "\x1b[38;5;8m";
        let reset = "\x1b[0m";
        let out = highlight_sql(commented, 7);
        assert!(out.contains(&format!("{dim}-- ){reset}")));
        assert!(out.contains(&format!("{yellow}({reset}")));
        assert!(out.ends_with(&format!("{yellow}){reset}")));

        let block = "SELECT /* WHERE 'x' ( */ 'café'";
        let block_out = highlight_sql(block, 2);
        assert!(block_out.contains(&format!("{dim}/* WHERE 'x' ( */{reset}")));
        assert!(block_out.contains("\x1b[32m'café'\x1b[0m"));
        assert!(!block_out.contains("\x1b[36mWHERE\x1b[0m"));

        assert_eq!(highlight_sql(".exit", 0), ".exit");
        assert_eq!(highlight_sql("nql SELECT foo", 0), "nql SELECT foo");
    }
}
