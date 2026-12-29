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

use async_trait::async_trait;
use http::HeaderMap;
use runtime_request_context::Extension;
use secrecy::{ExposeSecret, SecretString};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use crate::datafusion::DataFusion;

const SPICE_DATABRICKS_HEADER: &str = "spice-databricks-auth";

/// Keys the per-process fingerprints of Databricks user tokens in
/// [`DatabricksAuthExtension::results_cache_scope`], so a fingerprint stored in a cache entry or
/// a caching accelerator row cannot be checked against a guessed token.
static USER_TOKEN_FINGERPRINT_KEY: LazyLock<[u8; blake3::KEY_LEN]> = LazyLock::new(rand::random);

/// Identifies one Databricks user token without holding it: see
/// [`DatabricksAuthExtension::user_token_key`].
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct UserTokenKey([u8; blake3::OUT_LEN]);

#[derive(Clone)]
pub struct DatabricksAuthExtension {
    df: Option<Arc<DataFusion>>,
    tokens: Arc<HashMap<String, SecretString>>,
    /// A keyed fingerprint of `tokens`, or `None` when there are none.
    results_cache_scope: Option<Arc<str>>,
}

impl Default for DatabricksAuthExtension {
    fn default() -> Self {
        Self::new(None, Arc::new(HashMap::new()))
    }
}

#[async_trait]
impl Extension for DatabricksAuthExtension {
    async fn load(&self) {
        self.load_u2m_components().await;
    }

    /// A Databricks dataset or catalog that authenticates with user tokens reads with the token of
    /// the request, so Databricks decides per token which rows the request reads. The results a
    /// request caches are scoped to its tokens: another user's request, or one without tokens,
    /// never receives them, even under the same Spice principal.
    fn results_cache_scope(&self) -> Option<&str> {
        self.results_cache_scope.as_deref()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl DatabricksAuthExtension {
    #[must_use]
    pub fn new(df: Option<Arc<DataFusion>>, tokens: Arc<HashMap<String, SecretString>>) -> Self {
        let results_cache_scope = user_tokens_fingerprint(&tokens);
        Self {
            df,
            tokens,
            results_cache_scope,
        }
    }

    /// Whether `headers` carry Databricks user tokens, which
    /// [`Self::from_headers`] reads.
    #[must_use]
    pub fn in_headers(headers: &HeaderMap) -> bool {
        headers.contains_key(SPICE_DATABRICKS_HEADER)
    }

    #[must_use]
    pub fn from_headers(df: &Option<Arc<DataFusion>>, headers: &HeaderMap) -> Option<Self> {
        let databricks_headers = headers.get_all(SPICE_DATABRICKS_HEADER);
        let values = databricks_headers.iter();

        let mut auth_map = HashMap::new();
        for value in values {
            if let Ok(s) = value.to_str() {
                // Split each header value by comma for multiple values in a single header
                s.split(',')
                    .map(str::trim)
                    .filter_map(|part| part.split_once(':'))
                    .for_each(|(client_id, access_token)| {
                        auth_map.insert(
                            client_id.trim().to_string(),
                            SecretString::from(access_token.trim()),
                        );
                    });
            }
        }

        if auth_map.is_empty() {
            None
        } else {
            Some(Self::new(df.as_ref().map(Arc::clone), Arc::new(auth_map)))
        }
    }

    #[must_use]
    pub fn get_token(&self, client_id: &str) -> Option<SecretString> {
        self.tokens.get(client_id).cloned()
    }

    /// A keyed fingerprint of the request's user token for `client_id`, or `None` when the
    /// request carries no token for it. Requests with the same token get the same key and
    /// no other token gets it, so a catalog keeps the view one token loaded under it.
    #[must_use]
    pub fn user_token_key(&self, client_id: &str) -> Option<UserTokenKey> {
        let token = self.tokens.get(client_id)?;
        let token = token.expose_secret();
        let mut hasher = blake3::Hasher::new_keyed(&USER_TOKEN_FINGERPRINT_KEY);
        // Domain-separates these keys from the results cache scope, which hashes the same
        // pairs with the same key.
        hasher.update(b"databricks_user_catalog_view\0");
        hasher.update(&client_id.len().to_le_bytes());
        hasher.update(client_id.as_bytes());
        hasher.update(&token.len().to_le_bytes());
        hasher.update(token.as_bytes());
        Some(UserTokenKey(*hasher.finalize().as_bytes()))
    }

    /// Loads the deferred datasets and catalogs that the request's user tokens
    /// authenticate. Each is matched on the client ID it resolved, which a Spicepod may
    /// give as a secret reference.
    pub async fn load_u2m_components(&self) {
        let Some(df) = self.df.clone() else {
            return;
        };
        let client_ids = self.tokens.keys().cloned().collect::<Vec<_>>();

        let mut loads: Vec<Pin<Box<dyn Future<Output = ()> + Send>>> = Vec::new();
        for table in df.deferred_datasets_for(&client_ids).await {
            if df.table_exists(&table) {
                continue;
            }
            let df = Arc::clone(&df);
            loads.push(Box::pin(async move {
                if let Err(err) = df.load_deferred_dataset(table.clone()).await {
                    tracing::warn!("Failed to load dataset {table}: {err}");
                }
            }));
        }
        for name in df.deferred_catalogs_for(&client_ids).await {
            let df = Arc::clone(&df);
            loads.push(Box::pin(async move {
                match df.load_deferred_catalog(name.as_str()).await {
                    Ok(()) => {}
                    Err(err @ crate::datafusion::Error::InvalidDeferredCatalog { .. }) => {
                        tracing::error!("Failed to load catalog {name}: {err}");
                        runtime_metrics::catalogs::LOAD_ERROR.add(1, &[]);
                    }
                    Err(err) => tracing::warn!("Failed to load catalog {name}: {err}"),
                }
            }));
        }
        futures::future::join_all(loads).await;
    }
}

/// A keyed fingerprint of every client ID and user token in `tokens`, or `None` when there are
/// none.
///
/// The pairs are hashed in client ID order, each part length-prefixed, so the same tokens always
/// give the same fingerprint and no other set of tokens gives it.
fn user_tokens_fingerprint(tokens: &HashMap<String, SecretString>) -> Option<Arc<str>> {
    if tokens.is_empty() {
        return None;
    }
    let mut pairs: Vec<_> = tokens.iter().collect();
    pairs.sort_unstable_by_key(|(client_id, _)| *client_id);

    let mut hasher = blake3::Hasher::new_keyed(&USER_TOKEN_FINGERPRINT_KEY);
    for (client_id, token) in pairs {
        let token = token.expose_secret();
        hasher.update(&client_id.len().to_le_bytes());
        hasher.update(client_id.as_bytes());
        hasher.update(&token.len().to_le_bytes());
        hasher.update(token.as_bytes());
    }
    Some(Arc::from(format!(
        "databricks_user_tokens:{}",
        hasher.finalize().to_hex()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(pairs: &[(&str, &str)]) -> HashMap<String, SecretString> {
        pairs
            .iter()
            .map(|(client_id, token)| ((*client_id).to_string(), SecretString::from(*token)))
            .collect()
    }

    /// Only the same client IDs with the same tokens share a results cache scope: another user's
    /// token for the client ID, a token for another client ID, and a token moved from one client
    /// ID to another each get a scope of their own.
    #[test]
    fn results_cache_scope_is_per_set_of_user_tokens() {
        let scope = |pairs: &[(&str, &str)]| user_tokens_fingerprint(&tokens(pairs));

        let user_a = scope(&[("client", "token-a")]);
        assert!(user_a.is_some(), "user tokens have a scope");
        assert_eq!(user_a, scope(&[("client", "token-a")]));
        assert_ne!(user_a, scope(&[("client", "token-b")]));
        assert_ne!(user_a, scope(&[("other-client", "token-a")]));
        assert_ne!(
            scope(&[("client", "token-a"), ("other-client", "token-b")]),
            scope(&[("client", "token-b"), ("other-client", "token-a")]),
        );
        // A boundary moved between client ID and token is another set of tokens.
        assert_ne!(scope(&[("ab", "c")]), scope(&[("a", "bc")]));
        assert_eq!(scope(&[]), None, "no tokens, no scope");
    }
}
