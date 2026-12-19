/*
Copyright 2024-2026 The Spice.ai OSS Authors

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

//! Credential redaction for URLs, for component sources that hold one, and for
//! messages that embed them — including resolved secret values and S3 error bodies.
//!
//! A URL can carry a credential in three places: its userinfo
//! (`https://user:password@host/...`), the values of secret-looking query keys
//! (`?token=...`, `?api_key=...`, `?sig=...`), and the values of secret-looking
//! `key=value` pairs in its fragment (`#key=...&secret=...`), where object-store
//! connectors put their parameters. Whatever reports such a URL to a reader wider
//! than whoever configured it — an API response, a plan, a log line, an error — reports it
//! through this crate, so there is one definition of what a credential in a URL is.
//! The redacted URL keeps everything else as written.

/// Schemes whose URLs WHATWG parsers accept with any number of `/` or `\`
/// (including none) before the authority, e.g. `https:user:pass@host`.
const SPECIAL_URL_SCHEMES: &[&str] = &["http", "https", "ws", "wss", "ftp"];

/// Schemes where the part before `@` is not a credential: a storage
/// container (`abfss://container@account.dfs.core.windows.net/path`), or a
/// file name (`file://alice@report.csv`).
const NON_CREDENTIAL_USERINFO_SCHEMES: &[&str] = &["abfs", "abfss", "wasb", "wasbs", "file"];

/// Query keys whose values are credentials, or a URL that can hold one (`proxy_url`
/// with a login), compared with case and punctuation removed (`api_key` and
/// `apiKey` are both `apikey`).
const SECRET_QUERY_KEYS: &[&str] = &["key", "sig", "auth", "pwd", "pass", "proxyurl"];

/// Endings of query keys whose values are credentials (`password`,
/// `client_secret`, `access_token`, `X-Amz-Signature`, `x-goog-credential`),
/// compared the same way. `sort_key` and `monkey` do not match.
const SECRET_QUERY_KEY_ENDINGS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "accesskey",
    "secretkey",
    "privatekey",
    "accountkey",
    "sharedkey",
    "signature",
    "credential",
    "credentials",
    "authorization",
    "sasstring",
];

const REDACTED: &str = "***";

/// Secrets shorter than this are only replaced where they stand alone (not
/// inside a longer alphanumeric word), so a short password does not mangle the
/// message. Values of this length or more are replaced wherever they appear.
pub const MIN_UNBOUNDED_SECRET_LEN: usize = 4;

/// Parameter names (punctuation stripped, lowercased) that hold credentials.
/// `auth` is not in this list: its values name a method (`key`, `iam_role`),
/// not a secret.
const CREDENTIAL_PARAM_NAMES: &[&str] = &[
    "key",
    "secret",
    "password",
    "passwd",
    "pwd",
    "pass",
    "token",
    "sessiontoken",
    "accesskey",
    "secretkey",
    "accesstoken",
    "clientsecret",
    "accountkey",
    "sharedkey",
    "sasstring",
    "bearertoken",
    "privatekey",
    "connectionstring",
    "serviceaccountkey",
    "apikey",
    "authorization",
];

/// Endings of parameter names that hold credentials (`mysql_password`,
/// `odbc_connection_string`), compared the same way. `sort_key` does not match.
const CREDENTIAL_PARAM_ENDINGS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "token",
    "apikey",
    "accesskey",
    "secretkey",
    "privatekey",
    "accountkey",
    "sharedkey",
    "sasstring",
    "connectionstring",
    "credential",
    "credentials",
    "authorization",
    "bearertoken",
];

/// AWS S3 error-body elements that echo credentials or the request they signed.
/// Tag match is case-insensitive. `SignatureDoesNotMatch` includes
/// `SignatureProvided` and the access key id; both are stripped.
const S3_ERROR_BODY_TAGS: &[&str] = &[
    "AWSAccessKeyId",
    "StringToSign",
    "StringToSignBytes",
    "CanonicalRequest",
    "CanonicalRequestBytes",
    "SignatureProvided",
];

fn is_scheme_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')
}

/// Characters that end a URL embedded in free text.
fn ends_embedded_url(c: char) -> bool {
    c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '<' | '>')
}

fn is_secret_query_key(key: &str) -> bool {
    let key: String = percent_encoding::percent_decode_str(key)
        .decode_utf8_lossy()
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    SECRET_QUERY_KEYS.contains(&key.as_str())
        || SECRET_QUERY_KEY_ENDINGS.iter().any(|e| key.ends_with(e))
}

/// Whether `authority` (no userinfo) is a plausible `host[:port]`, i.e. its
/// port, if any, is numeric.
fn is_host_and_port(authority: &str) -> bool {
    let after_host = match authority.rfind(']') {
        Some(bracket) => &authority[bracket + 1..],
        None => authority,
    };
    match after_host.rfind(':') {
        Some(colon) => after_host[colon + 1..].chars().all(|c| c.is_ascii_digit()),
        None => true,
    }
}

/// Where the authority of the URL that `s` starts with begins, or `None` when `s` does not
/// start with a URL that has one. A special scheme (`https`, `ftp`, ...) takes any run of
/// `/` and `\\` after its `:`, or none (`https:host`), as URL parsers read it; any other
/// scheme needs `//`.
fn authority_start(s: &str) -> Option<usize> {
    // The scheme ends at the first character that cannot be in a scheme, so a long message
    // is not searched for a `:` at every word.
    let colon = s.find(|c: char| !is_scheme_char(c))?;
    let scheme = &s[..colon];
    if !s[colon..].starts_with(':') || !scheme.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return None;
    }
    let after_colon = &s[colon + 1..];
    if SPECIAL_URL_SCHEMES.contains(&scheme.to_ascii_lowercase().as_str()) {
        Some(colon + 1 + (after_colon.len() - after_colon.trim_start_matches(['/', '\\']).len()))
    } else if after_colon.starts_with("//") {
        Some(colon + 1 + "//".len())
    } else {
        None
    }
}

/// If `text` starts with a URL that has an authority, `text`'s URL prefix with the
/// userinfo removed and secret query values replaced, plus how many bytes of
/// `text` that prefix covers. `None` when `text` does not start with such a URL.
///
/// `embedded` is set when `text` is free text (an error message), where
/// whitespace and quotes end the URL; otherwise `text` is a whole source.
///
/// This is a string scan, not a URL parse, so it also fails closed for URLs a
/// parser would reject (a bad port, an unknown scheme, a raw `?`, `#` or quote
/// inside the password).
fn redact_url_at(text: &str, embedded: bool) -> Option<(String, usize)> {
    // A connector prefix written with `://` (`iceberg://https://u:p@h/...`):
    // redact the innermost URL and keep the prefixes before it as written.
    let mut prefix_len = 0;
    let mut authority = authority_start(text)?;
    while let Some(inner) = authority_start(&text[prefix_len + authority..]) {
        prefix_len += authority;
        authority = inner;
    }
    let (prefix, s) = text.split_at(prefix_len);
    let authority_start = authority;
    let scheme = s[..s.find(':')?].to_ascii_lowercase();
    let ends_url = |c: char| embedded && ends_embedded_url(c);

    // The authority as a URL parser would read it ends at the path, query or
    // fragment. A password can hold a raw `?`, `#`, quote or tab, though
    // (`user:pa?ss@host`), and some drivers read it that way. So when the
    // region up to the path holds an `@` past that point, and the parsed
    // authority is userinfo-like, fail closed: remove everything up to the
    // last `@` before the path. The parsed authority is userinfo-like when it
    // has an `@`, is not a valid `host[:port]`, or has a `:` and the text up
    // to that `@` is not a `key=value` query (`u:123?SECRET@h` is, but
    // `h:8443?email=a@b.example` is a host, port and query). Only a space
    // ends that region in free text, since URL parsers strip tabs and
    // newlines.
    let after_start = &s[authority_start..];
    let strict_len = after_start
        .find(|c: char| matches!(c, '/' | '\\' | '?' | '#') || ends_url(c))
        .unwrap_or(after_start.len());
    let strict = &after_start[..strict_len];
    let extended_len = after_start
        .find(|c: char| matches!(c, '/' | '\\') || (embedded && c == ' '))
        .unwrap_or(after_start.len());
    let last_at = after_start[..extended_len].rfind('@');
    let authority_len = match last_at {
        Some(at)
            if at >= strict_len
                && (strict.contains('@')
                    || !is_host_and_port(strict)
                    || (strict.contains(':') && !after_start[strict_len..at].contains('='))) =>
        {
            let host_len = after_start[at + 1..extended_len]
                .find(|c: char| matches!(c, '?' | '#') || ends_url(c))
                .unwrap_or(extended_len - at - 1);
            at + 1 + host_len
        }
        _ => strict_len,
    };
    let authority_end = authority_start + authority_len;
    let authority = &s[authority_start..authority_end];

    let mut out = String::with_capacity(text.len());
    out.push_str(prefix);
    out.push_str(&s[..authority_start]);
    match authority.rfind('@') {
        Some(at) if !NON_CREDENTIAL_USERINFO_SCHEMES.contains(&scheme.as_str()) => {
            out.push_str(&authority[at + 1..]);
        }
        _ => out.push_str(authority),
    }

    let rest = &s[authority_end..];
    let mut url_len = rest.find(ends_url).unwrap_or(rest.len());
    if embedded {
        url_len = extend_over_quoted_secret(rest, url_len);
    }
    let rest = &rest[..url_len];
    let (before_fragment, fragment) = rest.split_at(rest.find('#').unwrap_or(rest.len()));
    match before_fragment.split_once('?') {
        Some((path, query)) => {
            out.push_str(path);
            out.push('?');
            push_redacted_pairs(&mut out, query);
        }
        None => out.push_str(before_fragment),
    }
    // Object-store connectors carry their parameters, credentials included, as
    // `key=value` pairs in the fragment (`s3://bucket/path#region=...&secret=...`).
    match fragment.strip_prefix('#') {
        Some(pairs) if pairs.contains('=') => {
            out.push('#');
            push_redacted_pairs(&mut out, pairs);
        }
        _ => out.push_str(fragment),
    }
    Some((out, prefix_len + authority_end + url_len))
}

/// Appends `&`-separated `key=value` pairs to `out`, with the values of
/// secret-looking keys replaced.
fn push_redacted_pairs(out: &mut String, pairs: &str) {
    for (i, pair) in pairs.split('&').enumerate() {
        if i > 0 {
            out.push('&');
        }
        match pair.split_once('=') {
            Some((key, _)) if is_secret_query_key(key) => {
                out.push_str(key);
                out.push('=');
                out.push_str(REDACTED);
            }
            _ => out.push_str(pair),
        }
    }
}

/// In free text a quote ends a URL, but a secret query value can contain one
/// (`?token=abc'def`). If the query pair that the quote cuts off is a secret,
/// the URL is taken to run past that pair (to the next quote or whitespace),
/// and the scan goes on so later secret pairs are replaced too. A quote that
/// is the last character of a pair is taken as the closing quote.
fn extend_over_quoted_secret(rest: &str, mut url_len: usize) -> usize {
    let Some(query_start) = rest[..url_len].find('?') else {
        return url_len;
    };
    let region = &rest[..rest.find(char::is_whitespace).unwrap_or(rest.len())];
    let mut pos = query_start + 1;
    while pos < url_len {
        let pair_end = region[pos..]
            .find(['&', '#'])
            .map_or(region.len(), |i| pos + i);
        if pair_end > url_len {
            match region[pos..pair_end].split_once('=') {
                Some((key, _)) if is_secret_query_key(key) && url_len + 1 < pair_end => {
                    url_len = region[pair_end..]
                        .find(ends_embedded_url)
                        .map_or(region.len(), |i| pair_end + i);
                }
                _ => return url_len,
            }
        }
        if region[pair_end..].starts_with('#') {
            break;
        }
        pos = pair_end + 1;
    }
    url_len
}

/// `url` without credentials: its `user[:password]@` removed and the values of
/// secret-looking query and fragment keys (`token`, `api_key`, `sig`,
/// `X-Amz-Signature`, `secret`, ...) replaced with `***`, everything else as written.
///
/// Only a URL at the start of `url` is redacted; text that does not start with a
/// URL that has an authority is returned unchanged.
#[must_use]
pub fn redact_url_credentials(url: &str) -> String {
    match redact_url_at(url, false) {
        Some((redacted, len)) => format!("{redacted}{}", &url[len..]),
        None => url.to_string(),
    }
}

/// `from`, a component's whole source, without credentials: the URL at its start,
/// or right after its connector prefix, redacted as [`redact_url_credentials`] would.
///
/// A source can carry credentials in its URL, either directly
/// (`https://user:password@host/file.csv`) or after a connector prefix with any
/// delimiter a source accepts (`iceberg:https://...`, `iceberg/https://...`,
/// `iceberg://https://...`, `openai:https://...`). The URL runs to the end of
/// `from`, so a password or query value with a space in it is removed whole, which
/// [`redact_message_credentials`] cannot do for a URL in free text: use this for a
/// source, including where a message quotes one. Only the URL at the start of
/// `from`, or right after its connector prefix, is redacted; a `://` later in a
/// path is left alone. Whitespace and control characters before the URL, at the start
/// of `from` or after its connector prefix (`' https://...'`, `custom: https://...`),
/// are skipped, as a URL parser skips them. A source without credentials is returned
/// unchanged.
#[must_use]
pub fn redact_source_credentials(from: &str) -> String {
    let (lead, source) = split_leading_filler(from);
    // A URL right after the connector prefix is the source's URL, even when the whole source
    // also reads as one: taken whole, `iceberg:// https://u:p@h/x?sig=S` is an `iceberg` URL,
    // and only its query would be redacted.
    if let Some(len) = connector_prefix_len(source) {
        let (prefix, rest) = source.split_at(len);
        let (gap, url) = split_leading_filler(rest);
        if authority_start(url).is_some() {
            return format!("{lead}{prefix}{gap}{}", redact_url_credentials(url));
        }
    }
    format!("{lead}{}", redact_url_credentials(source))
}

/// `text` split after its leading whitespace and control characters, the characters a
/// URL parser strips from the start of its input.
fn split_leading_filler(text: &str) -> (&str, &str) {
    let rest = text.trim_start_matches(|c: char| c.is_whitespace() || c.is_control());
    text.split_at(text.len() - rest.len())
}

/// How many bytes of `from` its connector prefix and delimiter take: up to the first
/// `:` or `/`, and the `//` after a `:` (`iceberg://`). These are the delimiters
/// dataset and catalog sources are split at (`find_first_delimiter` in
/// `runtime-component`), and cover the `:` model and embedding sources use.
fn connector_prefix_len(from: &str) -> Option<usize> {
    let pos = from.find([':', '/'])?;
    Some(if from[pos..].starts_with("://") {
        pos + "://".len()
    } else {
        pos + 1
    })
}

/// `message` with every URL in it redacted as [`redact_url_credentials`]
/// would, and S3 error-body fields that echo credentials stripped. For error
/// messages, which connectors often build from a source URL. A URL in free
/// text ends at whitespace or a quote, so a message that quotes a whole source
/// redacts it with [`redact_source_credentials`] instead.
#[must_use]
pub fn redact_message_credentials(message: &str) -> String {
    redact_s3_error_body(&redact_embedded_urls(message))
}

fn redact_embedded_urls(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    let mut prev: Option<char> = None;
    while let Some(c) = rest.chars().next() {
        if prev.is_none_or(|p| !is_scheme_char(p))
            && let Some((redacted, len)) = redact_url_at(rest, true)
        {
            let (redacted, len) = without_closing_parentheses(rest, redacted, len);
            out.push_str(&redacted);
            prev = redacted.chars().last();
            rest = &rest[len..];
            continue;
        }
        out.push(c);
        prev = Some(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// Whether `name` is a component parameter that holds a credential (`key`,
/// `secret`, `password`, `connection_string`, `session_token`, …). Compared
/// with case and punctuation removed. `auth` is not a credential: it names
/// the method (`key`, `iam_role`). `region` and `endpoint` are not either.
#[must_use]
pub fn is_credential_param_name(name: &str) -> bool {
    let key: String = name
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    CREDENTIAL_PARAM_NAMES.contains(&key.as_str())
        || CREDENTIAL_PARAM_ENDINGS
            .iter()
            .any(|ending| key.ends_with(ending))
}

fn percent_decoded(value: &str) -> String {
    percent_encoding::percent_decode_str(value)
        .decode_utf8_lossy()
        .into_owned()
}

/// The distinct secret strings in `values`, each as written and percent-decoded,
/// longest first so a secret that contains another is replaced whole. Empty
/// strings are dropped. Callers decide which values are secrets; this only
/// prepares them for [`scrub_secret_values`].
#[must_use]
pub fn collect_secret_values<'a, I>(values: I) -> Vec<String>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut secrets = Vec::new();
    for value in values {
        push_secret_form(&mut secrets, value);
        let decoded = percent_decoded(value);
        if decoded != value {
            push_secret_form(&mut secrets, &decoded);
        }
    }
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets
}

fn push_secret_form(secrets: &mut Vec<String>, value: &str) {
    if value.is_empty() || secrets.iter().any(|existing| existing == value) {
        return;
    }
    secrets.push(value.to_string());
}

/// `message` with every value from `secrets` replaced by `***`.
///
/// A secret of [`MIN_UNBOUNDED_SECRET_LEN`] bytes or more is replaced wherever
/// it appears. A shorter secret is replaced only where it is not part of a
/// longer alphanumeric word, so a two-character password does not mangle the
/// message. Pass values collected by [`collect_secret_values`] or an ADBC
/// connection's own secret list; longest-first order is required when one
/// secret contains another.
#[must_use]
pub fn scrub_secret_values(message: &str, secrets: &[String]) -> String {
    secrets.iter().fold(message.to_string(), |message, secret| {
        if secret.len() >= MIN_UNBOUNDED_SECRET_LEN {
            return message.replace(secret.as_str(), REDACTED);
        }
        let is_word = |c: Option<char>| c.is_some_and(char::is_alphanumeric);
        let mut out = String::with_capacity(message.len());
        let mut last = 0;
        for (start, _) in message.match_indices(secret.as_str()) {
            if start < last {
                continue;
            }
            let end = start + secret.len();
            if is_word(message[..start].chars().next_back())
                || is_word(message[end..].chars().next())
            {
                continue;
            }
            out.push_str(&message[last..start]);
            out.push_str(REDACTED);
            last = end;
        }
        out.push_str(&message[last..]);
        out
    })
}

/// `message` with URL credentials, S3 error-body credential fields, and every
/// configured secret value removed. This is the function dataset and catalog
/// errors go through before they reach the status API, logs, or task history.
#[must_use]
pub fn redact_error_message(message: &str, secrets: &[String]) -> String {
    scrub_secret_values(&redact_message_credentials(message), secrets)
}

fn find_ignore_ascii_case(haystack: &str, needle: &str) -> Option<usize> {
    haystack
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn replace_xml_element(message: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    loop {
        let Some(start) = find_ignore_ascii_case(rest, &open) else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..start]);
        out.push_str(&rest[start..start + open.len()]);
        out.push_str(REDACTED);
        let after_open = start + open.len();
        match find_ignore_ascii_case(&rest[after_open..], &close) {
            Some(relative) => {
                let close_at = after_open + relative;
                out.push_str(&rest[close_at..close_at + close.len()]);
                rest = &rest[close_at + close.len()..];
            }
            None => break,
        }
    }
    out
}

/// `message` with the contents of AWS S3 error-body elements that echo an
/// access key or the signed request (`AWSAccessKeyId`, `StringToSign`,
/// `CanonicalRequest`, their `Bytes` variants, and `SignatureProvided`)
/// replaced with `***`. Tag names are matched case-insensitively. The rest of
/// the body, including `<Code>` and `<Message>`, is kept so the error can
/// still be classified.
#[must_use]
pub fn redact_s3_error_body(message: &str) -> String {
    S3_ERROR_BODY_TAGS
        .iter()
        .fold(message.to_string(), |message, tag| {
            replace_xml_element(&message, tag)
        })
}

/// The URL [`redact_url_at`] found at the start of `rest`, `len` bytes long, without the
/// `)`s at its end that close a parenthesis opened before it: `for url (https://h/x)`, as
/// errors from HTTP clients put it. A `)` is the URL's own while the URL opens as many as
/// it closes (`https://h/wiki/Foo_(bar)`), the rule autolinkers use. Without this, a
/// secret query value at the end of the URL would take the `)` with it when it is replaced.
fn without_closing_parentheses(rest: &str, redacted: String, len: usize) -> (String, usize) {
    let opened = rest[..len].matches('(').count();
    let mut closed = rest[..len].matches(')').count();
    let mut end = len;
    while rest[..end].ends_with(')') && closed > opened {
        end -= 1;
        closed -= 1;
    }
    if end == len {
        return (redacted, len);
    }
    redact_url_at(&rest[..end], true).unwrap_or((redacted, len))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_credentials_removes_userinfo_and_secret_query_values() {
        for (url, expected) in [
            (
                "https://user:secret@files.example.com/data.csv",
                "https://files.example.com/data.csv",
            ),
            (
                "http://token@files.example.com:8080/data.csv",
                "http://files.example.com:8080/data.csv",
            ),
            (
                "https://files.example.com/data.csv?api_key=secret&format=csv",
                "https://files.example.com/data.csv?api_key=***&format=csv",
            ),
            (
                "https://acct.blob.example.com/c/data.csv?sv=2024&sig=abc%2Fdef#frag",
                "https://acct.blob.example.com/c/data.csv?sv=2024&sig=***#frag",
            ),
        ] {
            assert_eq!(redact_url_credentials(url), expected, "url: {url}");
        }
        for url in [
            "https://httpbin.org/get?param1=value1&param2=value2",
            "http://127.0.0.1:8080/api",
            "postgres:public.orders",
            "",
        ] {
            assert_eq!(redact_url_credentials(url), url);
        }
    }

    #[test]
    fn redact_url_credentials_redacts_secret_fragment_params() {
        for (url, expected) in [
            (
                "s3://bucket/data/#region=us-east-1&key=AKIAFAKE&secret=fake%2Fsecret&session_token=fake-token",
                "s3://bucket/data/#region=us-east-1&key=***&secret=***&session_token=***",
            ),
            (
                "abfss://container@acct.dfs.core.windows.net/p/#account=acct&access_key=K&sas_string=sv%3D1%26sig%3DS&client_secret=C",
                "abfss://container@acct.dfs.core.windows.net/p/#account=acct&access_key=***&sas_string=***&client_secret=***",
            ),
            (
                "gs://bucket/p/#service_account_key=K&client_timeout=30s",
                "gs://bucket/p/#service_account_key=***&client_timeout=30s",
            ),
            (
                "abfs://container/p/#account=acct&proxy_url=http%3A%2F%2Fuser%3Apass%40proxy%3A3128",
                "abfs://container/p/#account=acct&proxy_url=***",
            ),
        ] {
            assert_eq!(redact_url_credentials(url), expected, "url: {url}");
        }
        assert_eq!(
            redact_message_credentials(
                "Failed to list files at the specified path `s3://bucket/x/#key=AKIAFAKE&secret=S`. Verify the path."
            ),
            "Failed to list files at the specified path `s3://bucket/x/#key=***&secret=***`. Verify the path."
        );
        // A fragment that is not `key=value` pairs is not a connector's parameters.
        assert_eq!(
            redact_url_credentials("https://example.com/docs#section-2"),
            "https://example.com/docs#section-2"
        );
    }

    #[test]
    fn redact_message_credentials_redacts_embedded_urls() {
        assert_eq!(
            redact_message_credentials(
                "Cannot setup the dataset d (https). https://alice:SECRET@example.com:bad/data.csv is not a valid URL."
            ),
            "Cannot setup the dataset d (https). https://example.com:bad/data.csv is not a valid URL."
        );
        assert_eq!(
            redact_message_credentials(
                "Error performing HEAD https://u:SECRET@h/x.csv?token=T0K in 4s; retry 'postgresql://a:B@db/app'"
            ),
            "Error performing HEAD https://h/x.csv?token=*** in 4s; retry 'postgresql://db/app'"
        );
        let plain = "Unable to authenticate with datasource credentials: user@example.com";
        assert_eq!(redact_message_credentials(plain), plain);
    }

    /// Passwords and query values holding characters free text would end a URL at.
    #[test]
    fn redact_message_credentials_handles_delimiters_in_secrets() {
        assert_eq!(
            redact_message_credentials("bad url 'https://u:pa?ss@h/f.csv': invalid port"),
            "bad url 'https://h/f.csv': invalid port"
        );
        assert_eq!(
            redact_message_credentials(
                "bad url https://u:pa\tss@h/x and iceberg://https://u:S@h/y"
            ),
            "bad url https://h/x and iceberg://https://h/y"
        );
        // Apostrophes inside a password or a secret query value.
        assert_eq!(
            redact_message_credentials("GET 'https://alice:p'ass@h/x?token=abc'def&a=1' failed"),
            "GET 'https://h/x?token=***&a=1' failed"
        );
        // Secret pairs after a quoted secret value.
        assert_eq!(
            redact_message_credentials("GET 'https://h/x?token=abc'def&api_key=SECOND' failed"),
            "GET 'https://h/x?token=***&api_key=***' failed"
        );
        assert_eq!(
            redact_message_credentials("GET https://h/x?token=abc'def&a=1&api_key=SECOND failed"),
            "GET https://h/x?token=***&a=1&api_key=*** failed"
        );
        // A host, port and query holding an `@` keeps its origin.
        assert_eq!(
            redact_message_credentials("GET https://h:8443?email=a@b.example failed"),
            "GET https://h:8443?email=a@b.example failed"
        );
    }

    /// The `)` that closes a parenthesis around a URL stays in the message, and one the URL
    /// opened itself stays in the URL.
    #[test]
    fn redact_message_credentials_keeps_closing_parentheses() {
        for (message, expected) in [
            (
                "error sending request for url (http://h:1/v1?api_key=K/chat/completions) Verify",
                "error sending request for url (http://h:1/v1?api_key=***) Verify",
            ),
            (
                "Error performing GET http://alice:pw@h:1/c?comp=list (after 3 retries)",
                "Error performing GET http://h:1/c?comp=list (after 3 retries)",
            ),
            (
                "(see https://u:p@h/x?token=abc)",
                "(see https://h/x?token=***)",
            ),
            (
                "docs at https://en.example.org/wiki/Foo_(bar) and (https://h/wiki/Foo_(bar))",
                "docs at https://en.example.org/wiki/Foo_(bar) and (https://h/wiki/Foo_(bar))",
            ),
        ] {
            assert_eq!(redact_message_credentials(message), expected, "{message}");
        }
    }

    #[test]
    fn redact_message_credentials_handles_a_long_chain_of_connector_prefixes() {
        let chain = "a://".repeat(200_000);
        assert_eq!(
            redact_url_credentials(&format!("{chain}u:p@h/x")),
            format!("{chain}h/x")
        );
        assert_eq!(
            redact_message_credentials(&format!("Utf8(\"{chain}u:p@h/x\")")),
            format!("Utf8(\"{chain}h/x\")")
        );
    }

    #[test]
    fn redact_source_credentials_removes_userinfo() {
        for (from, expected) in [
            (
                "https://user:secret@files.example.com/data.csv",
                "https://files.example.com/data.csv",
            ),
            (
                "http://token@files.example.com:8080/data.csv",
                "http://files.example.com:8080/data.csv",
            ),
            (
                "https://:secret@files.example.com",
                "https://files.example.com",
            ),
            (
                "postgres://user:secret@db.example.com:5432/app?sslmode=require",
                "postgres://db.example.com:5432/app?sslmode=require",
            ),
            // `@` inside the password: everything up to the last `@` goes.
            (
                "https://user:p@ss@files.example.com/data.csv",
                "https://files.example.com/data.csv",
            ),
            // Forms WHATWG parsers accept for special schemes.
            (
                "https:///user:secret@files.example.com/data.csv",
                "https:///files.example.com/data.csv",
            ),
            (
                "https:user:secret@files.example.com/data.csv",
                "https:files.example.com/data.csv",
            ),
            (
                "HTTPS:\\\\user:secret@files.example.com/data.csv",
                "HTTPS:\\\\files.example.com/data.csv",
            ),
            // Every delimiter `DatasetSpec::path` / `CatalogSpec::catalog_id` accept.
            (
                "iceberg:https://user:secret@catalog.example.com/v1/ns",
                "iceberg:https://catalog.example.com/v1/ns",
            ),
            (
                "iceberg/https://user:secret@catalog.example.com/v1/ns",
                "iceberg/https://catalog.example.com/v1/ns",
            ),
            (
                "iceberg://https://user:secret@catalog.example.com/v1/ns",
                "iceberg://https://catalog.example.com/v1/ns",
            ),
            // Malformed authorities fail closed.
            (
                "https://user:secret@files.example.com:invalid/data.csv",
                "https://files.example.com:invalid/data.csv",
            ),
            (
                "iceberg:https://user:secret@catalog.example.com:bad/v1",
                "iceberg:https://catalog.example.com:bad/v1",
            ),
            ("https://user:secret@", "https://"),
            // Secret query values.
            (
                "https://files.example.com/data.csv?api_key=secret&format=csv",
                "https://files.example.com/data.csv?api_key=***&format=csv",
            ),
            (
                "https://acct.blob.example.com/c/data.csv?sv=2024&sig=abc%2Fdef#frag",
                "https://acct.blob.example.com/c/data.csv?sv=2024&sig=***#frag",
            ),
            (
                "iceberg:https://user:pw@catalog.example.com/v1?Token=abc",
                "iceberg:https://catalog.example.com/v1?Token=***",
            ),
        ] {
            assert_eq!(redact_source_credentials(from), expected, "from: {from}");
        }
    }

    #[test]
    fn redact_source_credentials_keeps_sources_without_credentials() {
        for from in [
            "postgres:public.orders",
            "s3://bucket/path/trips.parquet",
            "s3://bucket/reports/https://alice@example.csv",
            "abfs://container/path/",
            "abfss://container@account.dfs.core.windows.net/data.csv",
            "https://files.example.com/data.csv",
            "https://files.example.com/users/@me/data.csv",
            "https://files.example.com/data.csv?owner=a@example.com",
            "https://files.example.com/data.csv#a@b",
            "HTTPS://Files.Example.com:8443/Data.csv",
            "file:../data/orders.csv",
            "file:///home/me/a@b/orders.csv",
            "memory:store",
            "spice.ai:spiceai/quickstart/datasets/taxi_trips",
            "",
        ] {
            assert_eq!(redact_source_credentials(from), from);
        }
    }

    /// Passwords with characters a URL parser would treat as delimiters,
    /// percent-encoded secret keys, and keys that only look like secrets.
    #[test]
    fn redact_source_credentials_handles_delimiters_in_secrets() {
        for (from, want) in [
            ("https://u:pa?ss@h/f.csv", "https://h/f.csv"),
            ("https://u:pa#ss@h/f.csv", "https://h/f.csv"),
            ("https://u:pa\"ss@h/f.csv", "https://h/f.csv"),
            ("https://u:pa\tss@h/f.csv", "https://h/f.csv"),
            ("https://h/f.csv?%74oken=T0K", "https://h/f.csv?%74oken=***"),
            (
                "https://[::1]:8443/f.csv?a=1",
                "https://[::1]:8443/f.csv?a=1",
            ),
            (
                "https://h/f.csv?author=alice",
                "https://h/f.csv?author=alice",
            ),
            (
                "https://h/f.csv?monkey=banana&sort_key=date",
                "https://h/f.csv?monkey=banana&sort_key=date",
            ),
            (
                "https://h/f.csv?api_key=K&X-Amz-Signature=S",
                "https://h/f.csv?api_key=***&X-Amz-Signature=***",
            ),
            (
                "iceberg://https://u:S@h/x?token=T",
                "iceberg://https://h/x?token=***",
            ),
            ("https://u:123?SECRET@h/x", "https://h/x"),
            ("https://u:p@ss?SECRET@h/x", "https://h/x"),
            ("file://alice@report.csv", "file://alice@report.csv"),
            (
                "https://alice:p'ass@h/x?token=abc'def",
                "https://h/x?token=***",
            ),
            (
                "https://h/f.csv?email=a@b.example",
                "https://h/f.csv?email=a@b.example",
            ),
            (
                "https://h:8443?email=a@b.example",
                "https://h:8443?email=a@b.example",
            ),
            ("https://u:123#SECRET@h/x", "https://h/x"),
        ] {
            assert_eq!(redact_source_credentials(from), want, "{from}");
        }
    }

    /// The URL in a source runs to its end, so a password, token or query value with a
    /// space in it is removed whole, after a connector prefix too.
    #[test]
    fn redact_source_credentials_removes_secrets_with_spaces() {
        for (from, want) in [
            (
                "https://alice:MY PASSWORD@models.example.invalid/v1",
                "https://models.example.invalid/v1",
            ),
            (
                "openai:https://alice:MY PASSWORD@models.example.invalid/v1",
                "openai:https://models.example.invalid/v1",
            ),
            (
                "https://MY TOKEN@models.example.invalid/v1",
                "https://models.example.invalid/v1",
            ),
            (
                "custom:https://h/v1?api_key=MY KEY&region=us",
                "custom:https://h/v1?api_key=***&region=us",
            ),
            (
                "iceberg/https://u:pa ss@h/x?token=a b#frag",
                "iceberg/https://h/x?token=***#frag",
            ),
            ("iceberg://https://u:pa ss@h/x", "iceberg://https://h/x"),
        ] {
            assert_eq!(redact_source_credentials(from), want, "{from}");
        }
    }

    /// Whitespace or control characters before the URL, at the start of the source or
    /// after its connector prefix, do not hide the URL; they are kept as written.
    #[test]
    fn redact_source_credentials_skips_whitespace_before_the_url() {
        for (from, want) in [
            (
                " https://alice:PASSWORD@models.example.invalid/v1?api_key=KEY",
                " https://models.example.invalid/v1?api_key=***",
            ),
            ("\t\n https://alice:MY PASSWORD@h/v1", "\t\n https://h/v1"),
            ("\u{1}https://alice:PASSWORD@h/v1", "\u{1}https://h/v1"),
            (
                "custom: https://alice:PASSWORD@models.example.invalid/v1?api_key=KEY",
                "custom: https://models.example.invalid/v1?api_key=***",
            ),
            (
                " openai:\thttps://alice:PASSWORD@h/v1?token=T",
                " openai:\thttps://h/v1?token=***",
            ),
            (
                "iceberg:// https://u:pa ss@h/x?sig=S",
                "iceberg:// https://h/x?sig=***",
            ),
            // A special scheme needs no `//` after its `:`, after a prefix too.
            (
                "custom:https:alice:PASSWORD@host/v1?token=KEY",
                "custom:https:host/v1?token=***",
            ),
            (
                "custom: https:\\\\alice:PASSWORD@host/v1?token=KEY",
                "custom: https:\\\\host/v1?token=***",
            ),
            // Without credentials, whitespace and all, the source is unchanged.
            (" https://h/v1?region=us", " https://h/v1?region=us"),
            ("custom: openai", "custom: openai"),
            ("   ", "   "),
        ] {
            assert_eq!(redact_source_credentials(from), want, "{from:?}");
        }
    }

    #[test]
    fn is_credential_param_name_covers_keys_and_not_auth_or_region() {
        for name in [
            "key",
            "secret",
            "password",
            "session_token",
            "connection_string",
            "sas_string",
            "service_account_key",
            "api_key",
        ] {
            assert!(is_credential_param_name(name), "{name}");
        }
        for name in ["auth", "region", "endpoint", "file_format", "sort_key"] {
            assert!(!is_credential_param_name(name), "{name}");
        }
    }

    #[test]
    fn scrub_secret_values_replaces_four_or_more_and_short_standalone() {
        let secrets = collect_secret_values(["AKIAMINREPRO0000TEST", "abc"]);
        assert_eq!(
            scrub_secret_values(
                "InvalidAccessKeyId AKIAMINREPRO0000TEST and password abc inside abcd",
                &secrets
            ),
            "InvalidAccessKeyId *** and password *** inside abcd"
        );
    }

    /// Real-shaped `InvalidAccessKeyId` body from S3 (`object_store` wraps this
    /// after `Server returned non-2xx status code: 403 Forbidden:`).
    fn s3_invalid_access_key_id_xml(key: &str) -> String {
        format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error>\
             <Code>InvalidAccessKeyId</Code>\
             <Message>The AWS Access Key Id you provided does not exist in our records.</Message>\
             <AWSAccessKeyId>{key}</AWSAccessKeyId>\
             <RequestId>EXAMPLEREQUESTID</RequestId>\
             <HostId>ePyh1examplehostid</HostId>\
             </Error>"
        )
    }

    /// Real-shaped `SignatureDoesNotMatch` body. S3 echoes the access key id
    /// and the signature that was sent.
    fn s3_signature_does_not_match_xml(key: &str, signature: &str) -> String {
        format!(
            "Server returned non-2xx status code: 403 Forbidden: \
             <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error>\
             <Code>SignatureDoesNotMatch</Code>\
             <Message>The request signature we calculated does not match the signature you provided. Check your key and signing method.</Message>\
             <AWSAccessKeyId>{key}</AWSAccessKeyId>\
             <StringToSign>AWS4-HMAC-SHA256\n20261130T031900Z\n20261130/us-east-1/s3/aws4_request\ncanonical-hash</StringToSign>\
             <StringToSignBytes>41 57 53 34 2d 48 4d 41 43 2d 53 48 41 32 35 36</StringToSignBytes>\
             <CanonicalRequest>GET\n/tpch/nation/\n\nhost:spice-datasets-gjezag77s0hu.s3.amazonaws.com\nx-amz-content-sha256:UNSIGNED-PAYLOAD\nx-amz-date:20261130T031900Z\n\nhost;x-amz-content-sha256;x-amz-date\nUNSIGNED-PAYLOAD</CanonicalRequest>\
             <CanonicalRequestBytes>47 45 54 0a 2f 74 70 63 68</CanonicalRequestBytes>\
             <SignatureProvided>{signature}</SignatureProvided>\
             <RequestId>EXAMPLEREQUESTID</RequestId>\
             <HostId>ePyh1examplehostid</HostId>\
             </Error>"
        )
    }

    #[test]
    fn redact_s3_error_body_strips_invalid_access_key_id_xml() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        let redacted = redact_s3_error_body(&s3_invalid_access_key_id_xml(KEY));
        assert!(!redacted.contains(KEY), "{redacted}");
        assert!(
            redacted.contains("<AWSAccessKeyId>***</AWSAccessKeyId>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<Code>InvalidAccessKeyId</Code>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("does not exist in our records"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<HostId>ePyh1examplehostid</HostId>"),
            "{redacted}"
        );
    }

    #[test]
    fn redact_s3_error_body_strips_signature_does_not_match_xml() {
        const KEY: &str = "AKIAMINREPRO0000TEST";
        const SIGNATURE: &str = "7a9c3e1f0b2d4e6a8c0e1f3b5d7a9c1e2f4b6d8a";
        let redacted = redact_s3_error_body(&s3_signature_does_not_match_xml(KEY, SIGNATURE));
        assert!(!redacted.contains(KEY), "{redacted}");
        assert!(!redacted.contains(SIGNATURE), "{redacted}");
        assert!(!redacted.contains("AWS4-HMAC-SHA256"), "{redacted}");
        assert!(!redacted.contains("GET\n/tpch/nation/"), "{redacted}");
        assert!(
            redacted.contains("<AWSAccessKeyId>***</AWSAccessKeyId>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<SignatureProvided>***</SignatureProvided>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<StringToSign>***</StringToSign>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<CanonicalRequest>***</CanonicalRequest>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("<Code>SignatureDoesNotMatch</Code>"),
            "{redacted}"
        );
        assert!(
            redacted.contains("does not match the signature you provided"),
            "{redacted}"
        );
    }

    #[test]
    fn redact_error_message_scrubs_urls_xml_and_secret_values() {
        let secrets = collect_secret_values(["AKIAMINREPRO0000TEST", "tok-secret-1"]);
        let message = concat!(
            "Cannot connect (https). GET https://alice:tok-secret-1@files.example.com/x ",
            "Server returned non-2xx status code: 403 Forbidden: ",
            "<Error><Code>InvalidAccessKeyId</Code>",
            "<AWSAccessKeyId>AKIAMINREPRO0000TEST</AWSAccessKeyId></Error> ",
            "echoed token tok-secret-1"
        );
        let redacted = redact_error_message(message, &secrets);
        assert!(!redacted.contains("tok-secret-1"), "{redacted}");
        assert!(!redacted.contains("AKIAMINREPRO0000TEST"), "{redacted}");
        assert!(!redacted.contains("alice"), "{redacted}");
        assert!(
            redacted.contains("<AWSAccessKeyId>***</AWSAccessKeyId>"),
            "{redacted}"
        );
    }
}
