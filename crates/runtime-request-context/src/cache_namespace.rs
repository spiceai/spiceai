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

//! Cache namespace for per-user (and per-system) cache scoping.
//!
//! Every cache surface in the runtime — SQL results, search, plan cache,
//! HTTP-connector caching accelerator — mixes the request's [`CacheNamespace`]
//! into its hash input. Two requests with different namespaces hash to
//! different cache keys for otherwise-identical inputs, which is what makes
//! cached results safe to serve under user-to-machine authentication.
//!
//! Scope is automatic and not user-configurable:
//! - No authenticated principal (or an anonymous principal) → [`CacheNamespace::Public`].
//! - Internal/system traffic (refresh tasks, cluster RPCs, SWR revalidation,
//!   health checks) → [`CacheNamespace::System`].
//! - Authenticated principal → [`CacheNamespace::Principal`] keyed on the
//!   principal's stable opaque id.
//! - A request whose extensions carry the caller's own credentials for a
//!   source (Databricks user tokens) → a [`CacheNamespace::Principal`] keyed on
//!   the scope above and a fingerprint of those credentials.
//!
//! See `plans/per-user-cache-option-1-namespace.md` and issue #10680 for the
//! full design.

use std::hash::Hash;
use std::sync::Arc;

/// The cache scope a request is executing under.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CacheNamespace {
    /// No authenticated principal; cached entries may be shared across all
    /// unauthenticated callers. This is the default for unauthenticated
    /// deployments and matches today's pre-isolation behavior.
    Public,
    /// Cached entries are scoped to a single authenticated principal.
    /// The inner string is a stable opaque identifier produced by the
    /// principal's `stable_id()`. It is **not** the bearer token or API
    /// key value; rotating the credential without changing the underlying
    /// identity must not invalidate the cache.
    Principal(Arc<str>),
    /// Internal / system traffic: refresh tasks, cluster RPCs, SWR
    /// background revalidation, health probes. Entries written under
    /// `System` are not visible to user requests.
    System,
}

impl CacheNamespace {
    /// A short, low-cardinality string suitable for telemetry dimensions.
    /// **Must never** include the principal id, which is high-cardinality
    /// and (depending on auth method) sensitive.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            CacheNamespace::Public => "public",
            CacheNamespace::Principal(_) => "principal",
            CacheNamespace::System => "system",
        }
    }

    /// A short, lower-case label suitable for the `Results-Cache-Scope` /
    /// `Search-Results-Cache-Scope` HTTP response headers. Uses HTTP/CDN
    /// vocabulary (`shared` / `user` / `system`) rather than the internal
    /// enum names so it matches operator expectations from `Cache-Control:
    /// private` and similar.
    #[must_use]
    pub fn as_header_value(&self) -> &'static str {
        match self {
            CacheNamespace::Public => "shared",
            CacheNamespace::Principal(_) => "user",
            CacheNamespace::System => "system",
        }
    }

    /// Inputs to be folded into a cache key hash so two distinct namespaces
    /// produce distinct cache keys for otherwise-identical payloads.
    ///
    /// Returns `(tag, id_bytes)` where `tag` is the namespace discriminant
    /// (kept stable across releases so cached entries survive upgrades):
    /// - `0` → [`CacheNamespace::Public`] (no id)
    /// - `1` → [`CacheNamespace::Principal`] (`id_bytes` is the principal's
    ///   stable opaque id)
    /// - `2` → [`CacheNamespace::System`] (no id)
    ///
    /// Pair with `cache::key::CacheKey::as_raw_key_in_namespace`.
    #[must_use]
    pub fn hash_inputs(&self) -> (u8, &[u8]) {
        match self {
            CacheNamespace::Public => (0, &[]),
            CacheNamespace::Principal(id) => (1, id.as_bytes()),
            CacheNamespace::System => (2, &[]),
        }
    }

    /// Stable string identifier suitable for storage inside the caching
    /// accelerator's `__spice_cache_namespace` column. Comparing rows by
    /// this value is what enforces cross-principal isolation in the
    /// accelerator.
    ///
    /// Format:
    /// - [`CacheNamespace::Public`] → `"public"`
    /// - [`CacheNamespace::System`] → `"system"`
    /// - [`CacheNamespace::Principal`] → the principal's opaque id
    ///   verbatim (e.g. `"apikey:0123456789abcdef"`)
    ///
    /// The values are stable across releases; persisted cache rows must
    /// continue to compare equal after upgrades.
    #[must_use]
    pub fn storage_id(&self) -> &str {
        match self {
            CacheNamespace::Public => "public",
            CacheNamespace::Principal(id) => id.as_ref(),
            CacheNamespace::System => "system",
        }
    }

    /// Encodes this namespace for [`CLUSTER_CACHE_NAMESPACE_HEADER`]: `public`,
    /// `system`, or `principal:` followed by the principal's opaque id as lower-case
    /// hex, so any id fits in a header value. Decoded by
    /// [`Self::from_forwarded_header_value`].
    #[must_use]
    pub fn to_forwarded_header_value(&self) -> String {
        match self {
            CacheNamespace::Public => FORWARDED_PUBLIC.to_string(),
            CacheNamespace::System => FORWARDED_SYSTEM.to_string(),
            CacheNamespace::Principal(id) => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let mut value =
                    String::with_capacity(FORWARDED_PRINCIPAL_PREFIX.len() + id.len() * 2);
                value.push_str(FORWARDED_PRINCIPAL_PREFIX);
                for byte in id.as_bytes() {
                    value.push(char::from(HEX[usize::from(byte >> 4)]));
                    value.push(char::from(HEX[usize::from(byte & 0x0f)]));
                }
                value
            }
        }
    }

    /// Decodes a value written by [`Self::to_forwarded_header_value`]. `None` for
    /// anything else, including a principal with an empty id, odd-length or non-hex
    /// digits, or an id that is not UTF-8.
    #[must_use]
    pub fn from_forwarded_header_value(value: &str) -> Option<Self> {
        match value {
            FORWARDED_PUBLIC => return Some(CacheNamespace::Public),
            FORWARDED_SYSTEM => return Some(CacheNamespace::System),
            _ => {}
        }
        let hex = value.strip_prefix(FORWARDED_PRINCIPAL_PREFIX)?;
        if hex.is_empty() || !hex.len().is_multiple_of(2) {
            return None;
        }
        let digit = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        let bytes = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&[high, low]| Some((digit(high)? << 4) | digit(low)?))
            .collect::<Option<Vec<u8>>>()?;
        let id = String::from_utf8(bytes).ok()?;
        Some(CacheNamespace::Principal(Arc::from(id)))
    }
}

/// The gRPC metadata header a cluster scheduler sends with each scan it runs on an
/// executor, carrying the [`CacheNamespace`] of the request the scan is for. The
/// scheduler forwards no caller credentials, so without it the executor would scope
/// every scheduler scan to one namespace and callers would share caching-mode
/// acceleration entries. Encoded by [`CacheNamespace::to_forwarded_header_value`].
///
/// An executor honors it only from the scheduler on its cluster Flight server (see
/// [`ForwardedCacheNamespace`]); every other listener ignores it.
pub const CLUSTER_CACHE_NAMESPACE_HEADER: &str = "spice-cluster-cache-namespace";

const FORWARDED_PUBLIC: &str = "public";
const FORWARDED_SYSTEM: &str = "system";
const FORWARDED_PRINCIPAL_PREFIX: &str = "principal:";

/// The [`CacheNamespace`] of the request a cluster scheduler ran a scan for, set on
/// the executor's [`crate::RequestContext`] by its cluster Flight server from
/// [`CLUSTER_CACHE_NAMESPACE_HEADER`] once the sender is identified as the scheduler.
/// [`crate::RequestContext::cache_namespace`] returns it in place of the namespace
/// the executor would derive from the scheduler's connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForwardedCacheNamespace(pub CacheNamespace);

impl crate::Extension for ForwardedCacheNamespace {
    /// The forwarded namespace already carries the scheduler request's credential scope, and
    /// [`crate::RequestContext::cache_namespace`] returns it before folding in any other
    /// extension's scope, so it adds none of its own.
    fn results_cache_scope(&self) -> Option<&str> {
        None
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Set on a request an executor's cluster Flight server accepted without a
/// [`ForwardedCacheNamespace`]: from a peer executor, whose header is not trusted, or from
/// a node that sent none. The request's own connection names no caller, so the namespace
/// [`crate::RequestContext::cache_namespace`] derives from it is shared by every caller
/// that reaches the executor this way, and data cached per caller must not serve it (see
/// [`crate::RequestContext::cache_namespace_names_no_caller`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownClusterCaller;

impl crate::Extension for UnknownClusterCaller {
    fn results_cache_scope(&self) -> Option<&str> {
        None
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_is_low_cardinality_and_excludes_id() {
        assert_eq!(CacheNamespace::Public.kind(), "public");
        assert_eq!(CacheNamespace::System.kind(), "system");
        let with_id = CacheNamespace::Principal(Arc::from("apikey:0123456789abcdef"));
        assert_eq!(with_id.kind(), "principal");
        // The id must not appear anywhere in the dimension value.
        assert!(!with_id.kind().contains("0123456789abcdef"));
    }

    #[test]
    fn header_value_uses_http_vocabulary() {
        assert_eq!(CacheNamespace::Public.as_header_value(), "shared");
        assert_eq!(
            CacheNamespace::Principal(Arc::from("apikey:abc")).as_header_value(),
            "user"
        );
        assert_eq!(CacheNamespace::System.as_header_value(), "system");
    }

    #[test]
    fn equal_principal_ids_are_equal_namespaces() {
        let a = CacheNamespace::Principal(Arc::from("u2m:sub:42"));
        let b = CacheNamespace::Principal(Arc::from("u2m:sub:42"));
        assert_eq!(a, b);
    }

    #[test]
    fn different_principal_ids_are_distinct() {
        let a = CacheNamespace::Principal(Arc::from("u2m:sub:42"));
        let b = CacheNamespace::Principal(Arc::from("u2m:sub:43"));
        assert_ne!(a, b);
    }

    #[test]
    fn hash_inputs_distinct_per_variant() {
        let pub_ns = CacheNamespace::Public;
        let sys_ns = CacheNamespace::System;
        let principal_ns = CacheNamespace::Principal(Arc::from("apikey:abc"));
        let pub_inputs = pub_ns.hash_inputs();
        let sys_inputs = sys_ns.hash_inputs();
        let p_inputs = principal_ns.hash_inputs();

        assert_eq!(pub_inputs, (0, &[][..]));
        assert_eq!(sys_inputs, (2, &[][..]));
        assert_eq!(p_inputs.0, 1);
        assert_eq!(p_inputs.1, b"apikey:abc");
        // Tags must be distinct so empty-id Public and System never collide.
        assert_ne!(pub_inputs.0, sys_inputs.0);
    }

    #[test]
    fn storage_id_is_stable_per_variant() {
        assert_eq!(CacheNamespace::Public.storage_id(), "public");
        assert_eq!(CacheNamespace::System.storage_id(), "system");
        assert_eq!(
            CacheNamespace::Principal(Arc::from("apikey:abc")).storage_id(),
            "apikey:abc",
        );
        // public and system are distinct so an unauthenticated user and a
        // background system task cannot collide on cached rows.
        assert_ne!(
            CacheNamespace::Public.storage_id(),
            CacheNamespace::System.storage_id(),
        );
    }

    #[test]
    fn forwarded_header_value_round_trips_every_variant() {
        for namespace in [
            CacheNamespace::Public,
            CacheNamespace::System,
            CacheNamespace::Principal(Arc::from("apikey:0123456789abcdef")),
            CacheNamespace::Principal(Arc::from("oidc:issuer/sub with spaces \u{e9}")),
        ] {
            let value = namespace.to_forwarded_header_value();
            assert!(
                http::HeaderValue::from_str(&value).is_ok(),
                "{value} must be a valid header value"
            );
            assert_eq!(
                CacheNamespace::from_forwarded_header_value(&value),
                Some(namespace),
            );
        }
        assert_eq!(
            CacheNamespace::Principal(Arc::from("ab")).to_forwarded_header_value(),
            "principal:6162",
        );
    }

    #[test]
    fn forwarded_header_value_rejects_malformed_values() {
        for value in [
            "",
            "shared",
            "Public",
            "principal:",
            "principal:6",
            "principal:zz",
            "principal:6G",
            "principal:ff",
            "apikey:abc",
        ] {
            assert_eq!(
                CacheNamespace::from_forwarded_header_value(value),
                None,
                "{value:?} must not decode"
            );
        }
        // A principal id that spells another variant's encoding stays a principal.
        assert_eq!(
            CacheNamespace::from_forwarded_header_value("principal:7075626c6963"),
            Some(CacheNamespace::Principal(Arc::from("public"))),
        );
    }
}
