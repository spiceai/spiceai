/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use logos::Logos;

pub struct ReplacementMatch {
    pub store_name: String,
    pub key: String,
    pub span: std::ops::Range<usize>,
}

#[derive(Logos, Debug, Clone, PartialEq)]
#[logos(skip r"[ \t\n\f]+")] // Ignore whitespace between tokens
enum SecretReplacementToken {
    #[token("${")]
    Start,

    /// A store name or key. A key can hold `.` (Kubernetes data keys such as
    /// `tls.crt`) and start with `_` (environment variables such as
    /// `_PG_PASS`); a store name cannot (see [`is_store_name`]).
    #[regex(r"[a-zA-Z_][a-zA-Z0-9_.-]*", |lex| lex.slice().to_owned())]
    Identifier(String),

    #[token(":")]
    Colon,

    #[token("}")]
    End,
}

pub struct SecretReplacementMatcher<'a> {
    lexer: logos::Lexer<'a, SecretReplacementToken>,
}

impl<'a> SecretReplacementMatcher<'a> {
    pub fn new(input: &'a str) -> Self {
        Self {
            lexer: SecretReplacementToken::lexer(input),
        }
    }
}

impl Iterator for SecretReplacementMatcher<'_> {
    type Item = ReplacementMatch;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(token_result) = self.lexer.next() {
            // If this couldn't be parsed as an expected token, skip it.
            let Ok(token) = token_result else {
                continue;
            };

            let SecretReplacementToken::Start = token else {
                continue;
            };

            let start_span = self.lexer.span().start;

            // The reference is parsed on a copy, so one that does not parse
            // consumes nothing past its `${`, and the search goes on from
            // there.
            let mut reference = self.lexer.clone();
            let Some((store_name, key)) = parse_reference(&mut reference) else {
                continue;
            };
            let end_span = reference.span().end;
            self.lexer = reference;
            return Some(ReplacementMatch {
                store_name,
                key,
                span: start_span..end_span,
            });
        }

        None
    }
}

/// Parses `store:key }`, the rest of a reference after its `${`.
fn parse_reference(
    lexer: &mut logos::Lexer<'_, SecretReplacementToken>,
) -> Option<(String, String)> {
    let Some(Ok(SecretReplacementToken::Identifier(store_name))) = lexer.next() else {
        return None;
    };
    if !is_store_name(&store_name) {
        return None;
    }
    let Some(Ok(SecretReplacementToken::Colon)) = lexer.next() else {
        return None;
    };
    let Some(Ok(SecretReplacementToken::Identifier(key))) = lexer.next() else {
        return None;
    };
    let Some(Ok(SecretReplacementToken::End)) = lexer.next() else {
        return None;
    };
    Some((store_name, key))
}

/// A store name starts with a letter and holds letters, digits, `_` and `-`,
/// so text such as `${db.host:localhost}` is not a reference.
fn is_store_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic()) && !name.contains('.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reference_that_does_not_parse_leaves_later_references_found() {
        for (input, reference) in [
            (
                "postgres://${ secrets:pg@user }:${ secrets:PG_PASS }@db/app",
                "${ secrets:PG_PASS }",
            ),
            (
                "postgres://${ secrets:PG_USER ${ secrets:PG_PASS }@db/app",
                "${ secrets:PG_PASS }",
            ),
        ] {
            let found: Vec<(String, String, &str)> = SecretReplacementMatcher::new(input)
                .map(|m| (m.store_name, m.key, &input[m.span]))
                .collect();
            assert_eq!(
                found,
                vec![("secrets".to_string(), "PG_PASS".to_string(), reference)],
                "{input}"
            );
        }
    }

    #[test]
    fn test_secret_lexer_basic() {
        let input = "Hello ${ secret:my_secret } world";
        let lexer = SecretReplacementMatcher::new(input);

        let matches: Vec<ReplacementMatch> = lexer.collect();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].store_name, "secret");
        assert_eq!(matches[0].key, "my_secret");
        assert_eq!(matches[0].span, 6..27);
    }

    #[test]
    fn test_secret_lexer_whitespace_variations() {
        let inputs = vec![
            ("Hello ${secret:my_secret} world", 25),
            ("Hello ${ secret: my_secret } world", 28),
            ("Hello ${  secret:my_secret  } world", 29),
            ("Hello ${secret :my_secret} world", 26),
        ];

        for (input, expected_end) in inputs {
            let lexer = SecretReplacementMatcher::new(input);

            let matches: Vec<ReplacementMatch> = lexer.collect();
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].store_name, "secret");
            assert_eq!(matches[0].key, "my_secret");
            assert!(matches[0].span.start == 6 && matches[0].span.end == expected_end);
        }
    }

    #[test]
    fn test_secret_lexer_multiple_matches() {
        let input = "Start ${ secret:my_secret1 } middle ${ secret:my_secret2 } end";
        let lexer = SecretReplacementMatcher::new(input);

        let matches: Vec<ReplacementMatch> = lexer.collect();
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].store_name, "secret");
        assert_eq!(matches[0].key, "my_secret1");
        assert_eq!(matches[0].span, 6..28);

        assert_eq!(matches[1].store_name, "secret");
        assert_eq!(matches[1].key, "my_secret2");
        assert_eq!(matches[1].span, 36..58);
    }

    #[test]
    fn keys_with_a_dot_or_a_leading_underscore_parse() {
        for (input, key) in [
            ("${ k8s:db.password }", "db.password"),
            ("${ k8s:tls.crt }", "tls.crt"),
            ("${ env:_PG_PASS }", "_PG_PASS"),
        ] {
            let matches: Vec<ReplacementMatch> = SecretReplacementMatcher::new(input).collect();
            assert_eq!(matches.len(), 1, "{input}");
            assert_eq!(matches[0].key, key, "{input}");
            assert_eq!(matches[0].span, 0..input.len(), "{input}");
        }
    }

    #[test]
    fn text_that_is_not_a_reference_does_not_parse() {
        for input in [
            "${db.host:localhost}",
            "${127.0.0.1:8080}",
            "${VAR:0}",
            "${_store:key}",
            "${ aws:prod/db/password }",
        ] {
            assert_eq!(SecretReplacementMatcher::new(input).count(), 0, "{input}");
        }
    }

    #[test]
    fn test_secret_lexer_invalid_formats() {
        let inputs = vec![
            "Hello ${secret:} world",              // Missing key
            "Hello ${:my_secret} world",           // Missing store name
            "Hello ${ secret my_secret } world",   // Missing colon
            "Hello ${ secret: my secret } world",  // Invalid key format
            "Hello ${secret} world",               // Missing colon and key
            "Hello ${{ secret:my_secret }} world", // Invalid style
        ];

        for input in inputs {
            let lexer = SecretReplacementMatcher::new(input);
            assert_eq!(lexer.count(), 0);
        }
    }

    #[test]
    fn test_secret_lexer_no_matches() {
        let input = "Hello world";
        let lexer = SecretReplacementMatcher::new(input);
        assert_eq!(lexer.count(), 0);
    }

    #[test]
    fn test_mysql_connection_string() {
        let input = "mysql://${env:USER}:${env:PASSWORD}@localhost:3306/mysql_db";
        let lexer = SecretReplacementMatcher::new(input);

        let matches: Vec<ReplacementMatch> = lexer.collect();
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].store_name, "env");
        assert_eq!(matches[0].key, "USER");
        assert_eq!(matches[0].span, 8..19);

        assert_eq!(matches[1].store_name, "env");
        assert_eq!(matches[1].key, "PASSWORD");
        assert_eq!(matches[1].span, 20..35);
    }
}
