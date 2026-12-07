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

pub use crate::stores::scheduler_rpc::ClusterSecretExpander;
use crate::stores::scheduler_rpc::SchedulerRPCSecretStore;
use async_trait::async_trait;
use indexmap::IndexMap;
use lexer::SecretReplacementMatcher;
use runtime_parameters_typed::{NoSecretResolver, SecretAutoload, TypedParams};
pub use secrecy::ExposeSecret;
use secrecy::SecretString;
use snafu::prelude::*;
use spicepod::component::secret::Secret as SpicepodSecret;
use std::{
    collections::{HashMap, HashSet},
    pin::Pin,
    sync::Arc,
};
use stores::env::EnvSecretStoreBuilder;
use tokio::sync::RwLock;

mod lexer;
mod params;
pub mod preflight;
pub mod stores;

pub use params::{ParamError as SecretStoreParamError, expand_bootstrap_refs};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to load secrets: {source}"))]
    UnableToLoadSecrets { source: Box<dyn std::error::Error> },

    #[cfg(feature = "aws-secrets-manager")]
    #[snafu(display("Unable to initialize AWS Secrets Manager: {source}"))]
    UnableToInitializeAwsSecretsManager {
        source: Box<stores::aws_secrets_manager::Error>,
    },

    #[cfg(feature = "azure-keyvault")]
    #[snafu(display("Unable to initialize Azure Key Vault: {source}"))]
    UnableToInitializeAzureKeyVault {
        source: Box<stores::azure_keyvault::Error>,
    },

    #[cfg(feature = "hashicorp_vault")]
    #[snafu(display("Unable to initialize HashiCorp Vault: {source}"))]
    UnableToInitializeHashicorpVault {
        source: Box<stores::hashicorp_vault::Error>,
    },

    #[snafu(display("Unable to parse secret value"))]
    UnableToParseSecretValue,

    #[snafu(display(
        "Unknown secret store '{store}'. Available stores: {}. Docs: https://spiceai.org/docs/components/secret-stores",
        known_secret_stores().join(", ")
    ))]
    UnknownSecretStore { store: String },

    #[snafu(display(
        "The secret store {store} requires a secret selector. i.e. `from: {store}:my_secret_name`"
    ))]
    SecretStoreRequiresSecretSelector { store: String },

    #[snafu(display(
        "The secret store {store} should not specify a secret selector. i.e. `from: {store}`"
    ))]
    SecretStoreInvalidSecretSelector { store: String },

    #[snafu(display("Invalid secret store params: {source}"))]
    InvalidSecretStoreParams { source: Box<params::ParamError> },

    #[snafu(display("Invalid secret store params: {source}"))]
    InvalidTypedStoreParams {
        source: Box<runtime_parameters_typed::ParamsError>,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
pub type AnyErrorResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Secret store types this binary was compiled with, derived from
/// `store_registry` — the single source of truth for per-store metadata —
/// so unknown-store errors can't drift from what's actually available in the
/// current build (e.g. `keyring` is only present with the
/// `keyring-secret-store` feature).
#[must_use]
pub fn known_secret_stores() -> Vec<&'static str> {
    store_registry().iter().map(|r| r.name).collect()
}

pub const SECRETS: &str = "secrets";

#[async_trait]
pub trait SecretStore: Send + Sync {
    /// `get_secret` will load a secret from the secret store with the given key.
    async fn get_secret(&self, key: &str) -> AnyErrorResult<Option<SecretString>>;
}

/// Stands in for a configured secret store that failed to initialize.
///
/// Keeping the name registered (instead of dropping the store) means a later
/// `${ <name>:KEY }` lookup surfaces the original initialization error at the
/// point of use, rather than a misleading "undefined store" error. In the
/// `${ secrets:KEY }` precedence walk the placeholder behaves like any other
/// erroring store: it is skipped with a warning and only surfaces when no
/// healthy store can answer.
struct FailedSecretStore {
    store_name: String,
    /// Display-formatted initialization error, captured at load time.
    init_error: String,
}

#[async_trait]
impl SecretStore for FailedSecretStore {
    async fn get_secret(&self, _key: &str) -> AnyErrorResult<Option<SecretString>> {
        Err(format!(
            "Secret store `{}` failed to initialize: {}",
            self.store_name, self.init_error
        )
        .into())
    }
}

/// Resolution status of a single `${ store:key }` reference, as reported by
/// [`Secrets::check_reference`].
///
/// Carries store names, key names, and error text only — never secret values
/// — so it is safe to log or serialize.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefStatus {
    /// The reference resolves. `store` is the configured store that answered
    /// (for `${ secrets:KEY }`, the first store in precedence order holding
    /// the key).
    Found { store: String },
    /// No healthy store holds the key. `searched` lists the stores consulted.
    NotFound { searched: Vec<String> },
    /// The lookup could not be answered: the named store — or, for the
    /// `secrets:` sentinel, every consulted store — failed. `error` is the
    /// store's failure text (the captured init root cause for stores that
    /// failed to load).
    StoreError { store: String, error: String },
    /// The reference names a store that isn't configured. `configured` lists
    /// the stores that are.
    UnknownStore { configured: Vec<String> },
}

/// The configured secret stores, in precedence order.
///
/// Cloning copies the store handles (`Arc`s), not the stores themselves, so a
/// clone is cheap and resolves against exactly the stores that were configured
/// when it was taken — see [`Secrets::snapshot`].
#[derive(Clone)]
pub struct Secrets {
    // Use an IndexMap to maintain the order of the secret stores.
    // This order is the reverse of the order in which the secret stores are defined in the SpicePod.
    // This maintains the precedence order we want, since we will search through the secret stores in their order here.
    stores: IndexMap<String, Arc<dyn SecretStore>>,
    /// Stores the runtime owns rather than the spicepod: they are not declared
    /// in a `secrets:` section, and [`Secrets::load_from`] re-appends them after
    /// clearing the registry.
    ///
    /// This exists because `load_from` clears `stores`, so anything registered
    /// through [`Secrets::register_store`] before a reload was silently dropped
    /// — and a control-plane-delivered store disappearing on the next spicepod
    /// load fails every component that referenced it. Holding built-ins
    /// separately makes surviving a reload a property of the type rather than
    /// something each caller has to remember to redo.
    builtin_stores: Vec<(String, Arc<dyn SecretStore>)>,
    /// On a cluster executor, the scheduler's `${ secrets:KEY }` search, asked
    /// for in one request instead of one per registered store.
    scheduler_search: Option<Arc<dyn SecretStore>>,
}

pub struct ParamStr<'a>(pub &'a str);

impl Secrets {
    /// Takes a point-in-time copy of the registry under a brief read lock, so
    /// the caller can run secret lookups without holding the guard.
    ///
    /// A lookup is `async` and can take as long as a network round trip — the
    /// `aws_secrets_manager`, `azure_keyvault`, `hashicorp_vault` and
    /// cluster-executor `scheduler_rpc` stores all call out. Awaiting one under
    /// a read guard stalls any writer that swaps the registry (the executor
    /// bind path installs the `scheduler_rpc` stores that way), and, because
    /// tokio's `RwLock` is write-preferring, a caller that holds a read guard
    /// and then takes a second one **deadlocks** as soon as a writer queues
    /// between the two. Resolving against a snapshot has neither hazard and
    /// sees the same stores the guard would have pinned.
    pub async fn snapshot(secrets: &RwLock<Self>) -> Self {
        secrets.read().await.clone()
    }

    #[must_use]
    pub fn new() -> Self {
        Self {
            stores: IndexMap::new(),
            builtin_stores: Vec::new(),
            scheduler_search: None,
        }
    }

    /// A registry whose stores all resolve through the scheduler: `env` and
    /// each of `store_names` (the app's `secrets:` names), so a
    /// `${ store:KEY }` reference to any of them is answered by that store on
    /// the scheduler.
    #[must_use]
    pub fn new_for_cluster_executor(
        expander: Box<dyn crate::stores::scheduler_rpc::ClusterSecretExpander>,
        executor_id: String,
        store_names: impl IntoIterator<Item = String>,
    ) -> Self {
        let expander: Arc<dyn crate::stores::scheduler_rpc::ClusterSecretExpander> =
            Arc::from(expander);
        let scheduler_store = move |store: String| -> Arc<dyn SecretStore> {
            Arc::new(SchedulerRPCSecretStore::new(
                Arc::clone(&expander),
                executor_id.clone(),
                store,
            ))
        };
        let mut stores = IndexMap::new();
        for name in std::iter::once("env".to_string()).chain(store_names) {
            if !stores.contains_key(&name) {
                let store = scheduler_store(name.clone());
                stores.insert(name, store);
            }
        }

        Self {
            stores,
            builtin_stores: Vec::new(),
            scheduler_search: Some(scheduler_store(SECRETS.to_string())),
        }
    }

    /// Registers a single secret store under the given name, appended at the
    /// end of the precedence order — i.e. consulted **last** by the
    /// `${ secrets:KEY }` walk, after every spicepod-declared store.
    ///
    /// Does **not** survive [`Self::load_from`], which replaces the registry.
    /// A store that must outlive a spicepod reload belongs in
    /// [`Self::register_builtin_store`].
    pub fn register_store(&mut self, name: impl Into<String>, store: Arc<dyn SecretStore>) {
        self.stores.insert(name.into(), store);
    }

    /// Registers a store the runtime owns: appended at the lowest precedence
    /// like [`Self::register_store`], but **re-applied after every
    /// [`Self::load_from`]** instead of being replaced with the
    /// spicepod-declared stores.
    ///
    /// This is how control-plane-delivered secrets participate in the default
    /// `${ secrets:KEY }` walk without a spicepod declaring anything, and
    /// without a later reload silently removing them. Re-registering the same
    /// name replaces the previous store rather than adding a second entry.
    pub fn register_builtin_store(&mut self, name: impl Into<String>, store: Arc<dyn SecretStore>) {
        let name = name.into();
        self.builtin_stores
            .retain(|(existing, _)| existing != &name);
        self.builtin_stores.push((name.clone(), Arc::clone(&store)));
        self.stores.insert(name, store);
    }

    /// Append noncolliding built-in stores at the end of `stores`.
    ///
    /// Called on the replacement map at the end of [`Self::load_from`], after
    /// the `reverse()` that establishes spicepod precedence, so a built-in is
    /// consulted last — a user-declared store holding the same key wins.
    /// `entry` keeps a spicepod store of the same name authoritative over the
    /// built-in.
    fn append_builtin_stores_into(&self, stores: &mut IndexMap<String, Arc<dyn SecretStore>>) {
        for (name, store) in &self.builtin_stores {
            stores
                .entry(name.clone())
                .or_insert_with(|| Arc::clone(store));
        }
    }

    /// Initializes the runtime secrets based on the provided secret store configuration.
    ///
    /// If no secret stores are provided — or none of the configured stores
    /// initializes successfully — the default `env` store is (also) loaded, so
    /// `${ env:KEY }` and `${ secrets:KEY }` keep resolving from the
    /// environment.
    ///
    /// A configured store that fails to initialize stays registered as a
    /// placeholder (`FailedSecretStore`): lookups against it return the
    /// original initialization error instead of reporting the store as
    /// undefined.
    ///
    /// On error or cancellation before this method returns `Ok`, the previously
    /// published store map is left intact (including any built-ins registered
    /// through [`Self::register_builtin_store`]).
    ///
    /// # Errors
    ///
    /// Returns an error when the `from` field references an unknown store or when a store
    /// requires (or disallows) a selector and the config is invalid.
    pub async fn load_from(&mut self, secrets: &[SpicepodSecret]) -> Result<()> {
        // Build the replacement registry off to the side. The live
        // `self.stores` map (and `scheduler_search`) stay untouched until
        // every configured provider validates, so a failed or cancelled
        // reload cannot drop a retained built-in or leave the active map
        // empty mid-flight.

        // Restore trunk's non-overwriting export of the default `.env` /
        // `.env.local` before any store initializes. AWS Secrets Manager
        // (STS), Kubernetes, and other `std::env` readers need those values
        // even when `env` is not first — or is absent. `file_path` stores
        // stay private (they never export their own file).
        stores::env::export_default_dotenv_without_overwrite();

        // Bootstrap env store used only to resolve `${ env:KEY }` /
        // `${ secrets:KEY }` references inside other stores' `params:`
        // blocks. Constructed once so `.env` files are loaded a single time
        // for the whole secrets section. Does not export: the prelude above
        // already did.
        let bootstrap_env: Arc<dyn SecretStore> = load_default_store();

        let mut next_stores: IndexMap<String, Arc<dyn SecretStore>> = IndexMap::new();
        let mut any_healthy_store_loaded = false;
        for secret in secrets {
            let store_type = spicepod_secret_store_type(secret, bootstrap_env.as_ref()).await?;

            let secret_store = match load_secret_store(store_type).await {
                Ok(secret_store) => {
                    any_healthy_store_loaded = true;
                    secret_store
                }
                Err(e) => {
                    // Log a big actionable error and keep going so other stores
                    // can still be loaded. The store stays registered as a
                    // placeholder so a later `${ <name>:KEY }` lookup reports
                    // this initialization error (the root cause) instead of a
                    // misleading "undefined store".
                    tracing::error!(
                        "Failed to initialize secret store `{name}`: {e}. Secret references `${{ {name}:KEY }}` in spicepod.yaml will fail to resolve. Check the store's `params:` block (e.g. region/credentials for aws_secrets_manager) and retry. Docs: https://spiceai.org/docs/components/secret-stores",
                        name = secret.name
                    );
                    Arc::new(FailedSecretStore {
                        store_name: secret.name.clone(),
                        init_error: e.to_string(),
                    }) as Arc<dyn SecretStore>
                }
            };

            next_stores.insert(secret.name.clone(), secret_store);
        }

        if !any_healthy_store_loaded {
            // Long-standing fallback, now keyed on *healthy* stores rather
            // than registry emptiness (placeholders occupy the registry but
            // can't serve lookups): with no secrets section, or with every
            // configured store failing to initialize, `env` remains available
            // so `${ env:KEY }` / `${ secrets:KEY }` resolve as before.
            // `or_insert_with` keeps a user-configured store named `env` (or
            // its placeholder) authoritative over the implicit default.
            next_stores
                .entry("env".to_string())
                .or_insert_with(load_default_store_exporting);
        }

        // Reverse the order of the secret stores to maintain the expected precedence order.
        next_stores.reverse();

        // After the reverse, so built-ins land at the lowest precedence — a
        // user-declared store holding the same key still wins.
        self.append_builtin_stores_into(&mut next_stores);

        // Publish transactionally: swap the live map only after validation
        // and built-in re-attachment succeeded. Mirror the prior success-path
        // reset of `scheduler_search` here so a failed reload cannot clear it.
        self.stores = next_stores;
        self.scheduler_search = None;

        Ok(())
    }

    pub async fn inject_secrets(&self, key: &str, param_str: ParamStr<'_>) -> SecretString {
        tracing::trace!("Injecting secrets for: {}", key);
        let input = param_str.0;
        // Preallocate so the builder rarely re-allocates. Any reallocation
        // would free the old buffer (containing partial secret bytes) without
        // zeroizing it — defense in depth, though the final wrap below does
        // guarantee the last live buffer is scrubbed when the `SecretString`
        // drops.
        let mut result = String::with_capacity(input.len().saturating_add(256));
        let mut last_end = 0;
        for secret_replacement in SecretReplacementMatcher::new(input) {
            // Log only the store name + key, never the resolved value.
            tracing::debug!(
                "Found secret replacement: Store name: {}, Key: {}, Span: {:?}",
                secret_replacement.store_name,
                secret_replacement.key,
                secret_replacement.span,
            );

            result.push_str(&input[last_end..secret_replacement.span.start]);

            // Keep the value inside `SecretString` until we splice its bytes
            // into `result`. Previously this path went through
            // `expose_secret().to_string()` which allocates a plain String
            // that is dropped without zeroizing — those bytes would linger
            // in freed heap slots.
            if let Some(secret) = self
                .lookup_for_injection(
                    input,
                    &secret_replacement.store_name,
                    &secret_replacement.key,
                )
                .await
            {
                result.push_str(secret.expose_secret());
            }

            last_end = secret_replacement.span.end;
        }

        result.push_str(&input[last_end..]);

        SecretString::from(result)
    }

    /// Gets a secret key from the connected secret stores in precedence order.
    ///
    /// A store that errors is logged and skipped so one unhealthy store (an
    /// expired Vault token, a network blip) cannot mask a key that a
    /// lower-precedence store can resolve:
    ///
    /// - A store returns the value → `Ok(Some(value))`, as before.
    /// - No value, but at least one store answered healthily (`Ok(None)`) →
    ///   `Ok(None)`; the key was not found in any healthy store. An erroring
    ///   store might still hold it — each skipped failure is logged so that
    ///   outcome stays diagnosable.
    /// - Every consulted store errored → the last error, so a total outage is
    ///   reported as an error rather than silently as "not found".
    ///
    /// # Errors
    ///
    /// Returns the last store error when every consulted store failed and none
    /// returned a healthy "not found".
    pub async fn get_secret(&self, key: &str) -> AnyErrorResult<Option<SecretString>> {
        if let Some(search) = &self.scheduler_search {
            return search.get_secret(key).await;
        }
        self.get_secret_from(key, |_| true).await
    }

    /// Gets a secret key, consulting only stores named in `allowed_stores`, in
    /// the registry's precedence order.
    ///
    /// A `${ store:key }` reference names a specific store, but a caller that
    /// only has the key — e.g. cluster `ExpandSecret` for a `secrets` or empty
    /// store — can't otherwise honor that scoping: an unscoped
    /// [`Self::get_secret`] would let a same-named key in an unrelated store
    /// answer in its place. Restricting the search to the referenced store(s)
    /// closes that gap.
    ///
    /// # Errors
    ///
    /// Returns the last store error when every consulted (allowed) store
    /// failed and none returned a healthy "not found".
    pub async fn get_secret_from_stores(
        &self,
        key: &str,
        allowed_stores: &HashSet<String>,
    ) -> AnyErrorResult<Option<SecretString>> {
        self.get_secret_from(key, |store_name| allowed_stores.contains(store_name))
            .await
    }

    /// Shared precedence-order walk behind [`Self::get_secret`] and
    /// [`Self::get_secret_from_stores`].
    ///
    /// A store that errors is logged and skipped so one unhealthy store (an
    /// expired Vault token, a network blip) cannot mask a key that a
    /// lower-precedence store can resolve:
    ///
    /// - A store returns the value → `Ok(Some(value))`, as before.
    /// - No value, but at least one store answered healthily (`Ok(None)`) →
    ///   `Ok(None)`; the key was not found in any healthy store. An erroring
    ///   store might still hold it — each skipped failure is logged so that
    ///   outcome stays diagnosable.
    /// - Every consulted store errored → the last error, so a total outage is
    ///   reported as an error rather than silently as "not found".
    async fn get_secret_from(
        &self,
        key: &str,
        allow: impl Fn(&str) -> bool,
    ) -> AnyErrorResult<Option<SecretString>> {
        let mut last_err: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        let mut any_healthy = false;
        for (store_name, store) in &self.stores {
            if !allow(store_name) {
                continue;
            }
            match store.get_secret(key).await {
                Ok(Some(secret)) => {
                    tracing::debug!("Resolved secret `{key}` from store `{store_name}`");
                    return Ok(Some(secret));
                }
                Ok(None) => any_healthy = true,
                Err(e) => {
                    // Include the failure cause: when a later store resolves
                    // the key, this warning is the only signal that a store is
                    // unhealthy (the returned-error path below never fires).
                    // Matches the `{e}` logging in `lookup_for_injection`'s
                    // error branches. Secret values are never logged.
                    tracing::warn!(
                        "Secret store `{store_name}` failed while looking up secret `{key}`: {e}. Trying the next store in precedence order."
                    );
                    last_err = Some(e);
                }
            }
        }

        match last_err {
            Some(e) if !any_healthy => Err(e),
            _ => Ok(None),
        }
    }

    /// Like [`Self::get_secret`], but a miss is an error when any consulted
    /// store failed: the failed store may hold the key, so the caller must not
    /// treat the miss as definitive.
    ///
    /// For the scheduler's `ExpandSecret`, so an executor's strict lookup sees
    /// a partial outage as a (retriable) store error rather than "not found".
    ///
    /// # Errors
    ///
    /// Returns an error when no store holds the key and at least one consulted
    /// store failed.
    pub async fn get_secret_or_outage(&self, key: &str) -> AnyErrorResult<Option<SecretString>> {
        if let Some(search) = &self.scheduler_search {
            return search.get_secret(key).await;
        }
        self.get_secret_from_or_outage(key, |_| true).await
    }

    /// [`Self::get_secret_from_stores`] with the partial-outage semantics of
    /// [`Self::get_secret_or_outage`].
    ///
    /// # Errors
    ///
    /// Returns an error when no allowed store holds the key and at least one
    /// consulted store failed.
    pub async fn get_secret_from_stores_or_outage(
        &self,
        key: &str,
        allowed_stores: &HashSet<String>,
    ) -> AnyErrorResult<Option<SecretString>> {
        self.get_secret_from_or_outage(key, |store_name| allowed_stores.contains(store_name))
            .await
    }

    async fn get_secret_from_or_outage(
        &self,
        key: &str,
        allow: impl Fn(&str) -> bool,
    ) -> AnyErrorResult<Option<SecretString>> {
        let mut failed: Vec<String> = Vec::new();
        for (store_name, store) in &self.stores {
            if !allow(store_name) {
                continue;
            }
            match store.get_secret(key).await {
                Ok(Some(secret)) => return Ok(Some(secret)),
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        "Secret store `{store_name}` failed while looking up secret `{key}`: {e}. Trying the next store in precedence order."
                    );
                    failed.push(format!("`{store_name}`: {e}"));
                }
            }
        }
        if failed.is_empty() {
            Ok(None)
        } else {
            Err(format!(
                "secret `{key}` was not found, and some secret stores failed while looking it up ({})",
                failed.join("; ")
            )
            .into())
        }
    }

    /// Reports whether a `${ store_name:key }` reference would resolve,
    /// without exposing the value.
    ///
    /// Mirrors the lookup semantics of [`Self::inject_secrets`] /
    /// [`Self::get_secret`]: the `secrets:` sentinel walks all stores in
    /// precedence order (skipping unhealthy stores), while any other name
    /// targets that configured store directly. Any value fetched to answer
    /// the question is dropped (and zeroized) before returning.
    ///
    /// Intended for preflight/status surfaces (e.g. validating every
    /// reference in a spicepod before components load) where the caller
    /// needs an explanation, not the secret.
    pub async fn check_reference(&self, store_name: &str, key: &str) -> RefStatus {
        let store_names = || self.stores.keys().cloned().collect::<Vec<_>>();

        if store_name == SECRETS
            && let Some(search) = &self.scheduler_search
        {
            return match search.get_secret(key).await {
                Ok(Some(_value)) => RefStatus::Found {
                    store: SECRETS.to_string(),
                },
                Ok(None) => RefStatus::NotFound {
                    searched: vec![SECRETS.to_string()],
                },
                Err(e) => RefStatus::StoreError {
                    store: SECRETS.to_string(),
                    error: e.to_string(),
                },
            };
        }

        if store_name == SECRETS {
            let mut last_error: Option<(String, String)> = None;
            let mut any_healthy = false;
            for (name, store) in &self.stores {
                match store.get_secret(key).await {
                    Ok(Some(_value)) => {
                        return RefStatus::Found {
                            store: name.clone(),
                        };
                    }
                    Ok(None) => any_healthy = true,
                    Err(e) => last_error = Some((name.clone(), e.to_string())),
                }
            }
            return match last_error {
                Some((store, error)) if !any_healthy => RefStatus::StoreError { store, error },
                _ => RefStatus::NotFound {
                    searched: store_names(),
                },
            };
        }

        let Some(store) = self.stores.get(store_name) else {
            return RefStatus::UnknownStore {
                configured: store_names(),
            };
        };

        match store.get_secret(key).await {
            Ok(Some(_value)) => RefStatus::Found {
                store: store_name.to_string(),
            },
            Ok(None) => RefStatus::NotFound {
                searched: vec![store_name.to_string()],
            },
            Err(e) => RefStatus::StoreError {
                store: store_name.to_string(),
                error: e.to_string(),
            },
        }
    }

    /// Internal helper for [`Self::inject_secrets`]. Returns the value
    /// wrapped in a [`SecretString`] (never a plain `String`) so the caller
    /// can splice the bytes without an intermediate non-zeroizing allocation.
    ///
    /// Logs the failure and returns `None` when the reference cannot be
    /// resolved; the caller substitutes the empty string (the lenient path).
    async fn lookup_for_injection(
        &self,
        param_str: &str,
        store_name: &str,
        key: &str,
    ) -> Option<SecretString> {
        // Substitution failures leave the parameter as the empty string, which the
        // component layer then reports as "missing required parameter" without any
        // back-reference to the failed secret lookup. Include enough context in the
        // error branches (store, key, source of reference) that users can tie cause
        // to effect.
        match self.resolve_reference(store_name, key).await {
            Ok(secret) => Some(secret),
            Err(failure) => {
                tracing::error!(
                    "{} (referenced by `{param_str}`). The parameter will be empty, which typically surfaces later as a missing/invalid parameter. Docs: https://spiceai.org/docs/components/secret-stores",
                    failure.cause
                );
                None
            }
        }
    }

    /// Resolves one `${ store_name:key }` reference.
    ///
    /// The `secrets:` sentinel walks the registry in precedence order (as
    /// [`Self::get_secret`] does); any other name targets that store directly.
    /// The failure describes the cause without any secret value. The store
    /// list is allocated lazily, only on the failure path, because
    /// `inject_secrets` calls this for every `${...}` substitution.
    async fn resolve_reference(
        &self,
        store_name: &str,
        key: &str,
    ) -> std::result::Result<SecretString, UnresolvedSecretReference> {
        let configured_stores = || self.stores.keys().cloned().collect::<Vec<_>>().join(", ");
        let failure = |kind: UnresolvedSecretKind, cause: String| UnresolvedSecretReference {
            reference: format!("${{ {store_name}:{key} }}"),
            kind,
            cause,
        };

        if store_name == SECRETS {
            // A cluster executor resolves through the scheduler, which owns
            // the precedence walk.
            if let Some(search) = &self.scheduler_search {
                return match search.get_secret(key).await {
                    Ok(Some(secret)) => Ok(secret),
                    Ok(None) => Err(failure(
                        UnresolvedSecretKind::NotFound,
                        format!("Secret `${{ secrets:{key} }}` not found by the scheduler"),
                    )),
                    Err(e) => Err(failure(
                        UnresolvedSecretKind::StoreError,
                        format!("Error looking up secret `${{ secrets:{key} }}`: {e}"),
                    )),
                };
            }

            // Same walk as `get_secret_from`, but remembers whether any store
            // failed: a miss in the healthy stores plus an outage in another
            // is not a definitive "not found", since the failed store may hold
            // the key once it recovers.
            let mut failed: Vec<String> = Vec::new();
            for (name, store) in &self.stores {
                match store.get_secret(key).await {
                    Ok(Some(secret)) => return Ok(secret),
                    Ok(None) => {}
                    Err(e) => {
                        tracing::warn!(
                            "Secret store `{name}` failed while looking up secret `{key}`: {e}. Trying the next store in precedence order."
                        );
                        failed.push(format!("`{name}`: {e}"));
                    }
                }
            }
            return Err(if failed.is_empty() {
                failure(
                    UnresolvedSecretKind::NotFound,
                    format!(
                        "Secret `${{ secrets:{key} }}` not found in any configured secret store (searched: [{}])",
                        configured_stores()
                    ),
                )
            } else {
                failure(
                    UnresolvedSecretKind::StoreError,
                    format!(
                        "Secret `${{ secrets:{key} }}` was not found, and some secret stores failed while looking it up ({}), so it may exist there (searched: [{}])",
                        failed.join("; "),
                        configured_stores()
                    ),
                )
            });
        }

        let Some(store) = self.stores.get(store_name) else {
            return Err(failure(
                UnresolvedSecretKind::UndefinedStore,
                format!(
                    "Secret reference `${{ {store_name}:{key} }}` uses an undefined store `{store_name}`. Configured stores: [{}]. Add a `secrets:` entry in spicepod.yaml with `from: {store_name}`, or use one of the configured stores",
                    configured_stores()
                ),
            ));
        };

        match store.get_secret(key).await {
            Ok(Some(secret)) => Ok(secret),
            Ok(None) => Err(failure(
                UnresolvedSecretKind::NotFound,
                format!(
                    "Secret `${{ {store_name}:{key} }}` not found in secret store `{store_name}`"
                ),
            )),
            Err(e) => Err(failure(
                UnresolvedSecretKind::StoreError,
                format!("Error looking up secret `${{ {store_name}:{key} }}`: {e}"),
            )),
        }
    }

    /// Like [`Self::inject_secrets`], but fails instead of substituting the
    /// empty string when any `${ store:key }` reference cannot be resolved.
    ///
    /// A secret that resolves to the empty string (for example an env var set
    /// to `""`) is resolved, so an intentionally optional secret can still be
    /// expressed by defining it as empty.
    ///
    /// # Errors
    ///
    /// Returns every reference in `param_str` that could not be resolved, in
    /// document order. No secret values are included.
    pub async fn try_inject_secrets(
        &self,
        key: &str,
        param_str: ParamStr<'_>,
    ) -> std::result::Result<SecretString, Vec<UnresolvedSecretReference>> {
        self.try_inject_secrets_with(key, param_str, EmptySecret::Accept)
            .await
    }

    /// Like [`Self::try_inject_secrets`], for a credential such as an API key:
    /// a reference that resolves to the empty string is also a failure.
    ///
    /// No part of a credential is optional. A template such as
    /// `prefix-${ env:SUFFIX }` with `SUFFIX` defined as `""` would otherwise
    /// produce `prefix-`, a shorter and more guessable credential than the one
    /// configured.
    ///
    /// # Errors
    ///
    /// Returns every reference in `param_str` that could not be resolved or
    /// resolved to the empty string, in document order. No secret values are
    /// included.
    pub async fn try_inject_credential(
        &self,
        key: &str,
        param_str: ParamStr<'_>,
    ) -> std::result::Result<SecretString, Vec<UnresolvedSecretReference>> {
        self.try_inject_secrets_with(key, param_str, EmptySecret::Reject)
            .await
    }

    async fn try_inject_secrets_with(
        &self,
        key: &str,
        param_str: ParamStr<'_>,
        empty: EmptySecret,
    ) -> std::result::Result<SecretString, Vec<UnresolvedSecretReference>> {
        tracing::trace!("Injecting secrets (strict) for: {}", key);
        let input = param_str.0;
        let mut result = String::with_capacity(input.len().saturating_add(256));
        let mut last_end = 0;
        let mut unresolved = Vec::new();
        for secret_replacement in SecretReplacementMatcher::new(input) {
            result.push_str(&input[last_end..secret_replacement.span.start]);
            match self
                .resolve_reference(&secret_replacement.store_name, &secret_replacement.key)
                .await
            {
                Ok(secret) if empty == EmptySecret::Reject && secret.expose_secret().is_empty() => {
                    let reference = format!(
                        "${{ {}:{} }}",
                        secret_replacement.store_name, secret_replacement.key
                    );
                    unresolved.push(UnresolvedSecretReference {
                        cause: format!("Secret `{reference}` resolved to an empty value"),
                        reference,
                        kind: UnresolvedSecretKind::Empty,
                    });
                }
                Ok(secret) => result.push_str(secret.expose_secret()),
                Err(failure) => unresolved.push(failure),
            }
            last_end = secret_replacement.span.end;
        }
        result.push_str(&input[last_end..]);
        // Wrap before returning either way, so the partial buffer is zeroized
        // on drop even on the error path.
        let result = SecretString::from(result);
        if unresolved.is_empty() {
            Ok(result)
        } else {
            Err(unresolved)
        }
    }
}

/// One `${ store:key }` reference that could not be resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedSecretReference {
    /// The reference as written, normalized to `${ store:key }`.
    pub reference: String,
    /// Why the reference did not resolve, for retry classification.
    pub kind: UnresolvedSecretKind,
    /// Why it did not resolve (not found, undefined store, store error, or
    /// an empty value where one is required). Never contains a secret value.
    pub cause: String,
}

/// Why a `${ store:key }` reference did not resolve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnresolvedSecretKind {
    /// Every consulted store answered, and none holds the key.
    NotFound,
    /// The reference names a store that is not configured.
    UndefinedStore,
    /// Every consulted store failed (for example an expired token or a
    /// network error), so the key may exist.
    StoreError,
    /// The reference resolved to the empty string where a value is required
    /// (see [`Secrets::try_inject_credential`]).
    Empty,
}

/// Whether a strict injection accepts a reference that resolves to the empty
/// string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmptySecret {
    /// An empty value is a deliberately optional secret.
    Accept,
    /// An empty value is a failure, as for a credential.
    Reject,
}

/// A component's `params:` referenced secrets that could not be resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnresolvedSecretsError {
    /// `(parameter name, failure)` pairs, sorted by parameter name.
    pub unresolved: Vec<(String, UnresolvedSecretReference)>,
}

impl std::fmt::Display for UnresolvedSecretsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let details = self
            .unresolved
            .iter()
            .map(|(param, failure)| format!("parameter `{param}`: {}", failure.cause))
            .collect::<Vec<_>>()
            .join("; ");
        write!(
            f,
            "Unable to resolve secret reference(s): {details}. The component was not loaded, instead of loading with an empty value. Define the secret in a configured secret store (an empty value is accepted for an intentionally optional secret), or remove the reference. Docs: https://spiceai.org/docs/components/secret-stores"
        )
    }
}

impl UnresolvedSecretsError {
    /// Whether retrying the load could clear this error: true when any
    /// reference failed because its store errored. A key that is not found,
    /// or a store that is not configured, is a function of the spicepod and
    /// the stores' contents, so retrying in a loop would not help.
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        self.unresolved
            .iter()
            .any(|(_, failure)| failure.kind == UnresolvedSecretKind::StoreError)
    }
}

impl std::error::Error for UnresolvedSecretsError {}

impl Default for Secrets {
    fn default() -> Self {
        Self::new()
    }
}

/// Bridges the [`Secrets`] registry to the typed-params autoload mechanism
/// (`#[param(autoload_secret)]`). Matching the historical autoload behavior,
/// store errors and misses both resolve to `None` — autoload is best-effort.
impl SecretAutoload for Secrets {
    async fn autoload_get(&self, key: &str) -> Option<SecretString> {
        self.get_secret(key).await.ok().flatten()
    }
}

/// Parses a secret store's typed `params:` struct from the bootstrap-resolved
/// (plain-string) param map. Secret stores never autoload (they must be
/// initialized *before* any secret resolution is possible — see
/// [`params::expand_bootstrap_refs`]), so a [`NoSecretResolver`] is used.
async fn parse_store_params<P: TypedParams>(
    store: &str,
    params: HashMap<String, String>,
) -> Result<P> {
    let component_name = format!("secret store {store}");
    let injected: HashMap<String, SecretString> = params
        .into_iter()
        .map(|(k, v)| (k, SecretString::from(v)))
        .collect();
    let no_resolver = Arc::new(RwLock::new(NoSecretResolver));
    P::try_from_params(&component_name, injected, &no_resolver)
        .await
        .map_err(|source| Error::InvalidTypedStoreParams {
            source: Box::new(source),
        })
}

/// A single `${ store:key }` reference found in a string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretReference {
    /// The store segment: `env`, the `secrets` sentinel, or a user-defined
    /// store name.
    pub store: String,
    /// The secret key segment.
    pub key: String,
}

/// Iterates over every `${ store:key }` reference in a string (e.g. spicepod
/// YAML content), in document order, including duplicates.
///
/// Unlike [`extract_secret_references`], no occurrences are lost: the same
/// key referenced through two stores (`${ env:K }` and `${ secrets:K }`)
/// yields two entries.
///
/// # Example
/// ```
/// use runtime_secrets::iter_secret_references;
///
/// let yaml = "user: ${ env:DB_CRED }\npassword: ${ secrets:DB_CRED }";
/// let refs: Vec<_> = iter_secret_references(yaml).collect();
/// assert_eq!(refs.len(), 2);
/// assert_eq!((refs[0].store.as_str(), refs[0].key.as_str()), ("env", "DB_CRED"));
/// assert_eq!((refs[1].store.as_str(), refs[1].key.as_str()), ("secrets", "DB_CRED"));
/// ```
pub fn iter_secret_references(content: &str) -> impl Iterator<Item = SecretReference> + '_ {
    SecretReplacementMatcher::new(content).map(|m| SecretReference {
        store: m.store_name,
        key: m.key,
    })
}

/// Extract all secret references from a string (e.g., spicepod YAML content).
///
/// Returns a map where keys are secret keys and values are the store names they reference.
/// For example, `${ env:MY_VAR }` returns `("MY_VAR", "env")` and
/// `${ secrets:API_KEY }` returns `("API_KEY", "secrets")`.
///
/// Note: the map is keyed by secret key, so when the same key is referenced
/// through multiple stores only the last occurrence's store survives. Use
/// [`iter_secret_references`] when every occurrence matters.
///
/// # Example
/// ```
/// use runtime_secrets::extract_secret_references;
///
/// let yaml = r#"
/// params:
///   api_key: ${ secrets:OPENAI_KEY }
///   user: ${ env:DB_USER }
/// "#;
///
/// let refs = extract_secret_references(yaml);
/// assert_eq!(refs.get("OPENAI_KEY"), Some(&"secrets".to_string()));
/// assert_eq!(refs.get("DB_USER"), Some(&"env".to_string()));
/// ```
#[must_use]
pub fn extract_secret_references(content: &str) -> std::collections::HashMap<String, String> {
    iter_secret_references(content)
        .map(|r| (r.key, r.store))
        .collect()
}

/// Typed hand-off between configuration validation
/// (`spicepod_secret_store_type`) and store construction
/// (`load_secret_store`). Internal: external callers interact with stores
/// only through [`Secrets`].
enum SecretStoreType {
    Env(stores::env::EnvConfig),
    #[cfg(feature = "keyring-secret-store")]
    Keyring,
    Kubernetes(stores::kubernetes::KubernetesConfig),
    #[cfg(feature = "aws-secrets-manager")]
    AwsSecretsManager(stores::aws_secrets_manager::AwsSecretsManagerConfig),
    #[cfg(feature = "azure-keyvault")]
    AzureKeyVault(stores::azure_keyvault::AzureKeyVaultConfig),
    #[cfg(feature = "hashicorp_vault")]
    HashicorpVault(stores::hashicorp_vault::HashicorpVaultConfig),
    SchedulerRPC,
}

/// Whether a store's `from: <name>[:<selector>]` requires or forbids the
/// selector segment.
enum SelectorPolicy {
    /// `from: <name>:<selector>` — the selector names the secret, vault, or
    /// path the store serves.
    Required,
    /// `from: <name>` — a selector is invalid.
    Forbidden,
}

/// The boxed future returned by a registration's `configure` callback.
type ConfigureFuture = Pin<Box<dyn std::future::Future<Output = Result<SecretStoreType>> + Send>>;

/// Everything the crate knows about one secret store type, in one place: the
/// spicepod-facing name, the selector shape, and how to turn the
/// bootstrap-resolved params (plus the policy-checked selector) into a
/// [`SecretStoreType`].
///
/// [`known_secret_stores`] and `spicepod_secret_store_type` are both derived
/// from this table. Adding a store means one registry entry, one
/// [`SecretStoreType`] variant, and one (compiler-enforced, exhaustively
/// matched) `load_secret_store` arm.
struct SecretStoreRegistration {
    name: &'static str,
    selector: SelectorPolicy,
    /// Parses the store's typed `params:` struct (which validates names,
    /// defaults, `one_of`, and rejects unknown keys via `deny_unknown`) and
    /// builds the [`SecretStoreType`] from it and the policy-checked selector.
    /// The selector is `Some` iff the policy is [`SelectorPolicy::Required`].
    configure: fn(Option<String>, HashMap<String, String>) -> ConfigureFuture,
}

/// The secret store registry: one entry per store type compiled into this
/// binary. Entry order defines the order reported by
/// [`known_secret_stores`].
fn store_registry() -> &'static [SecretStoreRegistration] {
    static REGISTRY: std::sync::OnceLock<Vec<SecretStoreRegistration>> = std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| {
        let mut registry = vec![SecretStoreRegistration {
            name: "env",
            selector: SelectorPolicy::Forbidden,
            configure: |_selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let typed: stores::env::EnvParams = parse_store_params("env", params).await?;
                    Ok(SecretStoreType::Env(typed.into_config()))
                })
            },
        }];
        #[cfg(feature = "keyring-secret-store")]
        registry.push(SecretStoreRegistration {
            name: "keyring",
            selector: SelectorPolicy::Forbidden,
            configure: |_selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let _typed: stores::keyring::KeyringParams =
                        parse_store_params("keyring", params).await?;
                    Ok(SecretStoreType::Keyring)
                })
            },
        });
        registry.push(SecretStoreRegistration {
            name: "kubernetes",
            selector: SelectorPolicy::Required,
            configure: |selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let secret_name = required_selector("kubernetes", selector)?;
                    let typed: stores::kubernetes::KubernetesParams =
                        parse_store_params("kubernetes", params).await?;
                    Ok(SecretStoreType::Kubernetes(typed.into_config(secret_name)))
                })
            },
        });
        #[cfg(feature = "aws-secrets-manager")]
        registry.push(SecretStoreRegistration {
            name: "aws_secrets_manager",
            selector: SelectorPolicy::Required,
            configure: |selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let secret_name = required_selector("aws_secrets_manager", selector)?;
                    let typed: stores::aws_secrets_manager::AwsSecretsManagerParams =
                        parse_store_params("aws_secrets_manager", params).await?;
                    Ok(SecretStoreType::AwsSecretsManager(
                        typed.into_config(secret_name),
                    ))
                })
            },
        });
        #[cfg(feature = "azure-keyvault")]
        registry.push(SecretStoreRegistration {
            name: "azure_keyvault",
            selector: SelectorPolicy::Required,
            configure: |selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let vault = required_selector("azure_keyvault", selector)?;
                    let typed: stores::azure_keyvault::AzureKeyVaultParams =
                        parse_store_params("azure_keyvault", params).await?;
                    Ok(SecretStoreType::AzureKeyVault(typed.into_config(vault)))
                })
            },
        });
        #[cfg(feature = "hashicorp_vault")]
        registry.push(SecretStoreRegistration {
            name: "hashicorp_vault",
            selector: SelectorPolicy::Required,
            configure: |selector, params| -> ConfigureFuture {
                Box::pin(async move {
                    let path = required_selector("hashicorp_vault", selector)?;
                    let typed: stores::hashicorp_vault::HashicorpVaultParams =
                        parse_store_params("hashicorp_vault", params).await?;
                    Ok(SecretStoreType::HashicorpVault(typed.into_config(path)))
                })
            },
        });
        registry.push(SecretStoreRegistration {
            name: "scheduler_rpc",
            selector: SelectorPolicy::Forbidden,
            configure: |_selector, _params| -> ConfigureFuture {
                Box::pin(async move { Ok(SecretStoreType::SchedulerRPC) })
            },
        });
        registry
    })
}

/// Unwraps the selector for a [`SelectorPolicy::Required`] store. The
/// pipeline guarantees `Some`; the error branch keeps `configure` callbacks
/// total without panicking.
fn required_selector(store: &str, selector: Option<String>) -> Result<String> {
    selector.map_or_else(
        || {
            SecretStoreRequiresSecretSelectorSnafu {
                store: store.to_string(),
            }
            .fail()
        },
        Ok,
    )
}

#[expect(clippy::implicit_hasher)]
pub async fn get_params_with_secrets(
    secrets: Arc<RwLock<Secrets>>,
    params: &HashMap<String, String>,
) -> HashMap<String, SecretString> {
    // Callers routinely pass an empty map (a component with no `params:`), and
    // there is nothing to resolve it against.
    if params.is_empty() {
        return HashMap::new();
    }

    let secrets = Secrets::snapshot(&secrets).await;

    let mut params_with_secrets: HashMap<String, SecretString> =
        HashMap::with_capacity(params.len());

    // Inject secrets from the user-supplied params.
    // This will replace any instances of `${ store:key }` with the actual secret value.
    for (k, v) in params {
        let secret = secrets.inject_secrets(k, ParamStr(v)).await;
        params_with_secrets.insert(k.clone(), secret);
    }

    params_with_secrets
}

/// Like [`get_params_with_secrets`], but fails when any `${ store:key }`
/// reference in `params` cannot be resolved instead of substituting the empty
/// string.
///
/// Used for dataset and catalog connector params, where an empty substitution
/// can change what the component reads (for example an empty `file_format`)
/// and serve wrong results as if the component were healthy.
///
/// # Errors
///
/// Returns [`UnresolvedSecretsError`] naming every parameter and reference
/// that did not resolve.
#[expect(clippy::implicit_hasher)]
pub async fn try_get_params_with_secrets(
    secrets: Arc<RwLock<Secrets>>,
    params: &HashMap<String, String>,
) -> std::result::Result<HashMap<String, SecretString>, UnresolvedSecretsError> {
    if params.is_empty() {
        return Ok(HashMap::new());
    }

    let secrets = Secrets::snapshot(&secrets).await;

    let mut params_with_secrets: HashMap<String, SecretString> =
        HashMap::with_capacity(params.len());
    let mut unresolved = Vec::new();

    for (k, v) in params {
        match secrets.try_inject_secrets(k, ParamStr(v)).await {
            Ok(secret) => {
                params_with_secrets.insert(k.clone(), secret);
            }
            Err(failures) => {
                unresolved.extend(failures.into_iter().map(|failure| (k.clone(), failure)));
            }
        }
    }

    if unresolved.is_empty() {
        Ok(params_with_secrets)
    } else {
        unresolved.sort_by(|a, b| a.0.cmp(&b.0));
        Err(UnresolvedSecretsError { unresolved })
    }
}

/// Injects secrets from spicepod `params` templates and deserializes them
/// into `P`, carrying `${ store:key }` provenance into parse errors.
///
/// When any part of a value is secret-derived — including a fragment such
/// as `1e${ env:SECRET }` — a parse failure returns
/// [`runtime_parameters_typed::ParamsError::InvalidSecretValue`] instead of
/// the parser's text, so a duration or enum parser cannot echo the secret.
///
/// # Errors
///
/// Returns [`runtime_parameters_typed::ParamsError`] when a required
/// parameter is missing or a value cannot be parsed.
#[expect(clippy::implicit_hasher)]
pub async fn typed_params_from_templates<P: TypedParams>(
    component_name: &str,
    secrets: &Arc<RwLock<Secrets>>,
    templates: &HashMap<String, String>,
) -> runtime_parameters_typed::Result<P> {
    let secret_sources = secret_sources_from_templates(templates);
    let injected = get_params_with_secrets(Arc::clone(secrets), templates).await;
    P::try_from_params_with_secret_sources(component_name, injected, secrets, &secret_sources).await
}

/// Secret-reference templates that appear in `params`, keyed by parameter name.
///
/// The map value is the original `${ store:key }` text (or a comma-separated
/// list when a parameter interpolates several references). A parameter is
/// recorded when **any** part of its value is secret-derived, including a
/// fragment such as `1e${ env:SECRET }`. Parameters whose values contain no
/// secret syntax are omitted.
#[must_use]
#[expect(clippy::implicit_hasher)]
pub fn secret_sources_from_templates(params: &HashMap<String, String>) -> HashMap<String, String> {
    let mut sources = HashMap::new();
    for (key, template) in params {
        let refs: Vec<String> = SecretReplacementMatcher::new(template)
            .map(|replacement| template[replacement.span.start..replacement.span.end].to_string())
            .collect();
        if !refs.is_empty() {
            sources.insert(key.clone(), refs.join(", "));
        }
    }
    sources
}

async fn spicepod_secret_store_type(
    store: &SpicepodSecret,
    bootstrap_env: &dyn SecretStore,
) -> Result<SecretStoreType> {
    let provider = secret_store_provider(&store.from);
    let selector = secret_selector(&store.from);
    let mut user_params = store
        .params
        .as_ref()
        .map(spicepod::param::Params::as_string_map)
        .unwrap_or_default();

    // Resolve `${ env:KEY }` / `${ secrets:KEY }` references in the
    // user-supplied params using the bootstrap env store *before* validating
    // against the spec. This lets users keep secrets like AWS regions /
    // endpoints out of the spicepod, while still failing fast on typos
    // (`regoin`, missing env vars, references to other stores) instead of
    // silently dropping them.
    expand_bootstrap_refs(provider, &mut user_params, bootstrap_env)
        .await
        .map_err(|source| Error::InvalidSecretStoreParams {
            source: Box::new(source),
        })?;

    // Shared pipeline driven by the store registry: lookup → selector policy
    // → param validation → typed config. Per-store knowledge lives in the
    // registry entries, not here.
    let Some(registration) = store_registry().iter().find(|r| r.name == provider) else {
        return UnknownSecretStoreSnafu {
            store: provider.to_string(),
        }
        .fail();
    };

    // Selector errors take precedence over param errors, matching the
    // per-store check order this pipeline replaced.
    let selector = match registration.selector {
        SelectorPolicy::Required => Some(require_selector(provider, selector)?),
        SelectorPolicy::Forbidden => {
            require_no_selector(provider, selector)?;
            None
        }
    };

    // The store's typed `params:` struct validates names, defaults, and
    // `one_of`, and rejects unknown keys (via `deny_unknown`) rather than
    // silently dropping them.
    (registration.configure)(selector, user_params).await
}

fn require_selector(provider: &str, selector: Option<&str>) -> Result<String> {
    let Some(selector) = selector else {
        return SecretStoreRequiresSecretSelectorSnafu {
            store: provider.to_string(),
        }
        .fail()?;
    };

    Ok(selector.to_string())
}

fn require_no_selector(provider: &str, selector: Option<&str>) -> Result<()> {
    if selector.is_some() {
        SecretStoreInvalidSecretSelectorSnafu {
            store: provider.to_string(),
        }
        .fail()?;
    }

    Ok(())
}

/// Returns the secret store provider - the first part of the `from` field before the first `:`.
#[must_use]
fn secret_store_provider(from: &str) -> &str {
    from.split(':').next().unwrap_or(from)
}

/// Returns the secret selector - the second part of the `from` field after the first `:`.
/// This is optional.
#[must_use]
fn secret_selector(from: &str) -> Option<&str> {
    match from.find(':') {
        Some(index) => Some(&from[index + 1..]),
        None => None,
    }
}

/// Bootstrap env store used to expand `${ env:KEY }` inside other stores'
/// `params:`. It reads `.env` / `.env.local` into a private map and does
/// **not** export them — [`Secrets::load_from`] already exported the default
/// dotenv files before the store loop.
fn load_default_store() -> Arc<dyn SecretStore> {
    Arc::new(EnvSecretStoreBuilder::new().build())
}

/// Registered default env store (no `file_path`): load `.env` / `.env.local`
/// and export them into the process environment without overwrite, so
/// libraries that read `std::env` directly keep working.
fn load_default_store_exporting() -> Arc<dyn SecretStore> {
    Arc::new(EnvSecretStoreBuilder::new().export_to_process_env().build())
}

/// Loads the secret store from the provided secret store type.
///
/// # Errors
///
/// Returns an error if the secrets cannot be loaded.
async fn load_secret_store(store_type: SecretStoreType) -> Result<Arc<dyn SecretStore>> {
    match store_type {
        SecretStoreType::Env(config) => {
            let mut builder = EnvSecretStoreBuilder::new();
            if let Some(path) = config.file_path {
                builder = builder.with_path(path);
            } else {
                builder = builder.export_to_process_env();
            }
            Ok(Arc::new(builder.build()) as Arc<dyn SecretStore>)
        }
        #[cfg(feature = "keyring-secret-store")]
        SecretStoreType::Keyring => {
            Ok(Arc::new(stores::keyring::KeyringSecretStore::new()) as Arc<dyn SecretStore>)
        }
        SecretStoreType::Kubernetes(config) => {
            let mut kubernetes_secret_store = stores::kubernetes::KubernetesSecretStore::new(
                config.secret_name,
                config.namespace,
            );

            kubernetes_secret_store
                .init()
                .await
                .context(UnableToLoadSecretsSnafu)?;

            Ok(Arc::new(kubernetes_secret_store) as Arc<dyn SecretStore>)
        }
        #[cfg(feature = "aws-secrets-manager")]
        SecretStoreType::AwsSecretsManager(config) => {
            let secret_store = stores::aws_secrets_manager::AwsSecretsManager::from_config(config)
                .map_err(|e| Error::UnableToInitializeAwsSecretsManager {
                    source: Box::new(e),
                })?;

            secret_store
                .init()
                .await
                .map_err(|e| Error::UnableToInitializeAwsSecretsManager {
                    source: Box::new(e),
                })?;

            Ok(Arc::new(secret_store) as Arc<dyn SecretStore>)
        },
        #[cfg(feature = "azure-keyvault")]
        SecretStoreType::AzureKeyVault(config) => {
            let secret_store = stores::azure_keyvault::AzureKeyVault::from_config(config)
                .map_err(|e| Error::UnableToInitializeAzureKeyVault {
                    source: Box::new(e),
                })?;

            secret_store
                .init()
                .await
                .map_err(|e| Error::UnableToInitializeAzureKeyVault {
                    source: Box::new(e),
                })?;

            Ok(Arc::new(secret_store) as Arc<dyn SecretStore>)
        },
        #[cfg(feature = "hashicorp_vault")]
        SecretStoreType::HashicorpVault(config) => {
            let secret_store = stores::hashicorp_vault::HashicorpVault::from_config(config)
                .map_err(|e| Error::UnableToInitializeHashicorpVault {
                    source: Box::new(e),
                })?;

            secret_store
                .init()
                .await
                .map_err(|e| Error::UnableToInitializeHashicorpVault {
                    source: Box::new(e),
                })?;

            Ok(Arc::new(secret_store) as Arc<dyn SecretStore>)
        },
        SecretStoreType::SchedulerRPC => {
            Err(Error::UnableToLoadSecrets {
                source: "The `scheduler_rpc` is automatically configured for cluster mode, and should not be specified in the Spicepod.".into()
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use secrecy::ExposeSecret;
    use tokio::sync::MutexGuard;

    /// Serializes tests that mutate the process environment. Shares the
    /// lock with `stores::env` tests so a lib test and an env-store test
    /// cannot race on `std::env`.
    pub(super) async fn lock_env() -> MutexGuard<'static, ()> {
        crate::stores::env::ENV_TEST_MUTEX.lock().await
    }

    struct MockClusterSecretExpander;

    #[async_trait]
    impl super::ClusterSecretExpander for MockClusterSecretExpander {
        async fn expand_secret(
            &self,
            executor_id: &str,
            store: &str,
            key: &str,
        ) -> Result<Option<secrecy::SecretString>, String> {
            Ok(Some(secrecy::SecretString::from(format!(
                "{executor_id}:{store}:{key}:expanded"
            ))))
        }
    }

    /// A store that fails every lookup with the given message — simulates an
    /// unhealthy backend (expired token, network failure).
    struct ErroringStore(&'static str);

    #[async_trait]
    impl super::SecretStore for ErroringStore {
        async fn get_secret(
            &self,
            _key: &str,
        ) -> super::AnyErrorResult<Option<secrecy::SecretString>> {
            Err(self.0.into())
        }
    }

    /// A healthy in-memory store backed by a fixed key/value map.
    struct MapStore(std::collections::HashMap<String, String>);

    impl MapStore {
        fn new(entries: &[(&str, &str)]) -> Self {
            Self(
                entries
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                    .collect(),
            )
        }
    }

    #[async_trait]
    impl super::SecretStore for MapStore {
        async fn get_secret(
            &self,
            key: &str,
        ) -> super::AnyErrorResult<Option<secrecy::SecretString>> {
            Ok(self
                .0
                .get(key)
                .map(|v| secrecy::SecretString::from(v.clone())))
        }
    }

    /// A single-store scope for `get_secret_from_stores`.
    fn only(store: &str) -> std::collections::HashSet<String> {
        std::iter::once(store.to_string()).collect()
    }

    /// A store whose lookup parks until it is released, standing in for the
    /// network round trip the remote stores (`aws_secrets_manager`,
    /// `azure_keyvault`, `hashicorp_vault`, `scheduler_rpc`) make on a miss.
    struct ParkedStore {
        entered: std::sync::Arc<tokio::sync::Notify>,
        release: std::sync::Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl super::SecretStore for ParkedStore {
        async fn get_secret(
            &self,
            _key: &str,
        ) -> super::AnyErrorResult<Option<secrecy::SecretString>> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(Some(secrecy::SecretString::from("resolved")))
        }
    }

    /// Builds a `Secrets` registry directly from named stores, already in
    /// precedence order (first entry is consulted first).
    fn secrets_with_stores(
        stores: Vec<(&str, std::sync::Arc<dyn super::SecretStore>)>,
    ) -> super::Secrets {
        super::Secrets {
            stores: stores
                .into_iter()
                .map(|(name, store)| (name.to_string(), store))
                .collect(),
            builtin_stores: Vec::new(),
            scheduler_search: None,
        }
    }

    /// A built-in store must survive `load_from`, which replaces the registry.
    /// This is the bug the built-in list exists to close: a delivered store
    /// registered through `register_store` was silently dropped by the next
    /// spicepod load, failing every component that referenced it.
    #[tokio::test]
    async fn builtin_store_survives_a_secrets_reload() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "cloud",
            std::sync::Arc::new(MapStore::new(&[("delivered_key", "from-cloud")])),
        );

        // A reload with no `secrets:` section replaces the registry and reloads
        // the default `env` store.
        secrets.load_from(&[]).await.expect("reload succeeds");

        let value = secrets
            .get_secret_from_stores("delivered_key", &only("cloud"))
            .await
            .expect("lookup")
            .expect("the built-in store must still be registered");
        assert_eq!(value.expose_secret(), "from-cloud");
    }

    /// A plain `register_store` deliberately does **not** survive a reload —
    /// asserted so the difference between the two registration paths stays a
    /// tested contract rather than a comment.
    #[tokio::test]
    async fn a_plain_registered_store_does_not_survive_a_reload() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_store("scratch", std::sync::Arc::new(MapStore::new(&[("k", "v")])));
        secrets.load_from(&[]).await.expect("reload succeeds");

        assert!(
            secrets
                .get_secret_from_stores("k", &only("scratch"))
                .await
                .expect("an unregistered store is not an error, just no answer")
                .is_none(),
            "a non-built-in store is replaced by load_from"
        );
    }

    /// The delivered store sits at the **lowest** precedence, so a
    /// user-declared store holding the same key wins. That preserves the local
    /// override, and it is precedence-by-position, so it is asserted rather
    /// than assumed.
    #[tokio::test]
    async fn builtin_store_loses_to_a_user_declared_store_for_the_same_key() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "cloud",
            std::sync::Arc::new(MapStore::new(&[("shared_key", "from-cloud")])),
        );
        // Stand in for a spicepod-declared store: registered after the reload
        // so it occupies the registry the way `load_from` would leave it.
        secrets.load_from(&[]).await.expect("reload succeeds");

        let ordered = secrets_with_stores(vec![
            (
                "vault",
                std::sync::Arc::new(MapStore::new(&[("shared_key", "from-vault")])),
            ),
            (
                "cloud",
                std::sync::Arc::new(MapStore::new(&[("shared_key", "from-cloud")])),
            ),
        ]);
        let resolved = ordered
            .get_secret("shared_key")
            .await
            .expect("lookup")
            .expect("resolves");
        assert_eq!(
            resolved.expose_secret(),
            "from-vault",
            "a user-declared store must win over the delivered one"
        );
    }

    /// Re-registering the same built-in name replaces it rather than stacking a
    /// second entry, so a redeploy that rebuilds the store does not leave a
    /// stale one shadowing it.
    #[tokio::test]
    async fn re_registering_a_builtin_replaces_it() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "cloud",
            std::sync::Arc::new(MapStore::new(&[("k", "first")])),
        );
        secrets.register_builtin_store(
            "cloud",
            std::sync::Arc::new(MapStore::new(&[("k", "second")])),
        );
        secrets.load_from(&[]).await.expect("reload succeeds");

        let value = secrets
            .get_secret_from_stores("k", &only("cloud"))
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(value.expose_secret(), "second");
    }

    /// An invalid configured provider must not wipe a retained built-in: the
    /// replacement registry is built off to the side and only published after
    /// every `from:` validates. (F1 / `BuiltinSurvivesReload`.)
    #[tokio::test]
    async fn builtin_store_survives_an_invalid_secrets_reload() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "runtime",
            std::sync::Arc::new(MapStore::new(&[("delivered_key", "synthetic-value")])),
        );

        let invalid = spicepod::component::secret::Secret {
            from: "does-not-exist".into(),
            name: "bad".into(),
            description: None,
            params: None,
        };
        assert!(
            secrets.load_from(&[invalid]).await.is_err(),
            "unknown provider must fail the reload"
        );

        let value = secrets
            .get_secret_from_stores("delivered_key", &only("runtime"))
            .await
            .expect("lookup")
            .expect("an invalid configured store must not drop a runtime-owned store");
        assert_eq!(value.expose_secret(), "synthetic-value");
    }

    /// A successful reload still installs the new configured stores and keeps
    /// noncolliding built-ins attached at lowest precedence.
    #[tokio::test]
    async fn successful_reload_keeps_noncolliding_builtins() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "runtime",
            std::sync::Arc::new(MapStore::new(&[("delivered_key", "synthetic-value")])),
        );

        secrets
            .load_from(&[env_spicepod_secret("myenv")])
            .await
            .expect("reload succeeds");

        assert!(
            secrets.stores.contains_key("myenv"),
            "configured store must be published"
        );
        let value = secrets
            .get_secret_from_stores("delivered_key", &only("runtime"))
            .await
            .expect("lookup")
            .expect("noncolliding built-in must survive a successful reload");
        assert_eq!(value.expose_secret(), "synthetic-value");
    }

    /// A spicepod-configured store whose name collides with a built-in keeps
    /// user-configured precedence (`entry` does not overwrite it).
    #[tokio::test]
    async fn configured_store_keeps_precedence_over_same_named_builtin() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets.register_builtin_store(
            "myenv",
            std::sync::Arc::new(MapStore::new(&[("delivered_key", "from-builtin")])),
        );

        secrets
            .load_from(&[env_spicepod_secret("myenv")])
            .await
            .expect("reload succeeds");

        // The configured `env` store occupies `myenv`; the built-in MapStore
        // was not inserted under that name, so its key is not reachable there.
        assert!(
            secrets
                .get_secret_from_stores("delivered_key", &only("myenv"))
                .await
                .expect("lookup")
                .is_none(),
            "user-configured store of the same name must win over the built-in"
        );
        assert!(
            secrets.stores.contains_key("myenv"),
            "configured store remains registered under the colliding name"
        );
    }

    // Cancellation mid-flight is safe by construction: `load_from` never
    // mutates `self.stores` until the replacement map is fully built, so
    // dropping the future before it returns `Ok` leaves built-ins intact.
    // A unit test that actually polls into a `Pending` provider init would
    // need a hangable store hook; the invalid-provider Err path above
    // exercises the same "exit before publish" contract.

    /// The registry swap on the executor bind path must not wait behind an
    /// in-flight expansion. Holding the read guard over the (network-bound)
    /// lookups stalls the writer for their full duration; a snapshot doesn't.
    #[tokio::test]
    async fn test_get_params_with_secrets_does_not_block_a_registry_swap() {
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let secrets = std::sync::Arc::new(super::RwLock::new(secrets_with_stores(vec![(
            "env",
            std::sync::Arc::new(ParkedStore {
                entered: std::sync::Arc::clone(&entered),
                release: std::sync::Arc::clone(&release),
            }),
        )])));

        let params = std::collections::HashMap::from([(
            "api_key".to_string(),
            "${ env:API_KEY }".to_string(),
        )]);
        let expansion = tokio::spawn({
            let secrets = std::sync::Arc::clone(&secrets);
            async move { super::get_params_with_secrets(secrets, &params).await }
        });

        entered.notified().await;

        drop(
            tokio::time::timeout(std::time::Duration::from_secs(5), secrets.write())
                .await
                .expect("a registry swap must not wait for an in-flight secret lookup"),
        );

        release.notify_one();
        let resolved = expansion.await.expect("expansion task should not panic");
        assert_eq!(
            "resolved",
            resolved["api_key"].expose_secret(),
            "the parked store should still have served the value"
        );
    }

    /// A snapshot resolves against the stores configured when it was taken —
    /// the same view the read guard used to pin — while the live registry
    /// serves whatever replaced them.
    #[tokio::test]
    async fn test_snapshot_resolves_against_the_stores_it_captured() {
        let secrets = std::sync::Arc::new(super::RwLock::new(secrets_with_stores(vec![(
            "env",
            std::sync::Arc::new(MapStore::new(&[("MY_KEY", "before")])),
        )])));

        let snapshot = super::Secrets::snapshot(&secrets).await;

        *secrets.write().await = secrets_with_stores(vec![(
            "env",
            std::sync::Arc::new(MapStore::new(&[("MY_KEY", "after")])),
        )]);

        let from_snapshot = snapshot
            .get_secret("MY_KEY")
            .await
            .expect("snapshot lookup should succeed")
            .expect("snapshot should still hold the captured store");
        assert_eq!("before", from_snapshot.expose_secret());

        let from_live = super::Secrets::snapshot(&secrets)
            .await
            .get_secret("MY_KEY")
            .await
            .expect("live lookup should succeed")
            .expect("the swapped-in store holds the key");
        assert_eq!("after", from_live.expose_secret());
    }

    #[tokio::test]
    async fn test_get_secret_skips_erroring_store_when_later_store_has_value() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            (
                "env",
                std::sync::Arc::new(MapStore::new(&[("MY_KEY", "value")])),
            ),
        ]);

        let secret = secrets
            .get_secret("MY_KEY")
            .await
            .expect("lookup should succeed via the healthy store")
            .expect("secret should be found");
        assert_eq!("value", secret.expose_secret());
    }

    #[tokio::test]
    async fn test_get_secret_returns_none_when_error_then_healthy_not_found() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            ("env", std::sync::Arc::new(MapStore::new(&[]))),
        ]);

        let result = secrets
            .get_secret("MISSING_KEY")
            .await
            .expect("a healthy 'not found' should not surface the store error");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_get_secret_returns_last_error_when_all_stores_error() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("first error"))),
            ("aws", std::sync::Arc::new(ErroringStore("second error"))),
        ]);

        let Err(err) = secrets.get_secret("MY_KEY").await else {
            panic!("a total outage must surface an error, not 'not found'");
        };
        assert_eq!("second error", err.to_string());
    }

    #[tokio::test]
    async fn test_get_secret_precedence_order_preserved() {
        let secrets = secrets_with_stores(vec![
            (
                "high",
                std::sync::Arc::new(MapStore::new(&[("MY_KEY", "high_value")])),
            ),
            (
                "low",
                std::sync::Arc::new(MapStore::new(&[("MY_KEY", "low_value")])),
            ),
        ]);

        let secret = secrets
            .get_secret("MY_KEY")
            .await
            .expect("lookup should succeed")
            .expect("secret should be found");
        assert_eq!("high_value", secret.expose_secret());
    }

    #[tokio::test]
    async fn test_get_secret_empty_registry_returns_none() {
        let secrets = secrets_with_stores(vec![]);

        let result = secrets
            .get_secret("MY_KEY")
            .await
            .expect("empty registry should not error");
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_try_get_params_with_secrets_store_outage_is_retriable() {
        let outage = secrets_with_stores(vec![(
            "vault",
            std::sync::Arc::new(ErroringStore("vault is down")),
        )]);
        let params = std::collections::HashMap::from([(
            "password".to_string(),
            "${ secrets:DB_PASSWORD }".to_string(),
        )]);
        let err = super::try_get_params_with_secrets(
            std::sync::Arc::new(tokio::sync::RwLock::new(outage)),
            &params,
        )
        .await
        .expect_err("a total store outage must not become an empty password");
        assert_eq!(
            err.unresolved[0].1.kind,
            super::UnresolvedSecretKind::StoreError
        );
        assert!(err.is_retriable(), "a store outage may clear on retry");

        // A miss in a healthy store plus an outage in another is retriable too:
        // the failed store may hold the key.
        let partial = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            ("env", std::sync::Arc::new(MapStore::new(&[("OTHER", "x")]))),
        ]);
        let err = super::try_get_params_with_secrets(
            std::sync::Arc::new(tokio::sync::RwLock::new(partial)),
            &params,
        )
        .await
        .expect_err("a partial outage must still fail the component");
        assert_eq!(
            err.unresolved[0].1.kind,
            super::UnresolvedSecretKind::StoreError
        );
        assert!(err.is_retriable(), "the failed store may hold the key");
        assert!(err.to_string().contains("vault is down"), "{err}");

        let missing = secrets_with_stores(vec![(
            "env",
            std::sync::Arc::new(MapStore::new(&[("OTHER", "x")])),
        )]);
        let err = super::try_get_params_with_secrets(
            std::sync::Arc::new(tokio::sync::RwLock::new(missing)),
            &params,
        )
        .await
        .expect_err("a missing key must fail");
        assert_eq!(
            err.unresolved[0].1.kind,
            super::UnresolvedSecretKind::NotFound
        );
        assert!(
            !err.is_retriable(),
            "a missing key will not appear on retry"
        );
    }

    #[tokio::test]
    async fn test_get_secret_or_outage_reports_partial_outage() {
        let partial = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            ("env", std::sync::Arc::new(MapStore::new(&[("FOUND", "v")]))),
        ]);
        // A hit still wins over an erroring store.
        let hit = partial.get_secret_or_outage("FOUND").await.expect("hit");
        assert_eq!(hit.expect("value").expose_secret(), "v");
        // A miss with a failed store is an error, not a definitive miss,
        // while the lenient lookup keeps returning `Ok(None)`.
        let err = partial
            .get_secret_or_outage("MISSING")
            .await
            .expect_err("a partial outage is not a definitive miss");
        assert!(err.to_string().contains("vault is down"), "{err}");
        assert!(
            partial
                .get_secret("MISSING")
                .await
                .expect("lenient")
                .is_none()
        );
        // Scoped to the healthy store only, the miss is definitive.
        let scoped = partial
            .get_secret_from_stores_or_outage(
                "MISSING",
                &std::collections::HashSet::from(["env".to_string()]),
            )
            .await
            .expect("only a healthy store was consulted");
        assert!(scoped.is_none());
    }

    #[tokio::test]
    async fn test_inject_secrets_sentinel_resolves_through_erroring_store() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            (
                "env",
                std::sync::Arc::new(MapStore::new(&[("API_KEY", "s3cret")])),
            ),
        ]);

        let result = secrets
            .inject_secrets("api_key", super::ParamStr("key=${ secrets:API_KEY }"))
            .await;
        assert_eq!("key=s3cret", result.expose_secret());
    }

    /// A spicepod store entry that passes config validation but
    /// deterministically fails `load_secret_store` (the `scheduler_rpc` store
    /// is cluster-internal and rejects spicepod configuration) — a no-network
    /// stand-in for any store whose `init()` fails.
    fn failing_spicepod_secret(name: &str) -> spicepod::component::secret::Secret {
        spicepod::component::secret::Secret {
            from: "scheduler_rpc".to_string(),
            name: name.to_string(),
            description: None,
            params: None,
        }
    }

    fn env_spicepod_secret(name: &str) -> spicepod::component::secret::Secret {
        spicepod::component::secret::Secret {
            from: "env".to_string(),
            name: name.to_string(),
            description: None,
            params: None,
        }
    }

    #[tokio::test]
    async fn test_failed_store_registers_placeholder_with_init_error() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[failing_spicepod_secret("rpc")])
            .await
            .expect("load_from should not abort on a store init failure");

        let store = secrets
            .stores
            .get("rpc")
            .expect("a failed store should stay registered as a placeholder");
        let Err(err) = store.get_secret("ANY_KEY").await else {
            panic!("placeholder lookups must return the initialization error");
        };
        let msg = err.to_string();
        assert!(msg.contains("`rpc` failed to initialize"), "got {msg}");
        assert!(
            msg.contains("scheduler_rpc"),
            "placeholder error must carry the init root cause; got {msg}"
        );
    }

    #[tokio::test]
    async fn test_all_stores_failed_keeps_env_fallback() {
        let _env_guard = lock_env().await;
        let var = format!("SPICE_TEST_FALLBACK_{}", rand::random::<u64>());
        unsafe { std::env::set_var(&var, "from_env") };

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[failing_spicepod_secret("rpc")])
            .await
            .expect("load_from should not abort on a store init failure");

        // With zero healthy stores the implicit `env` fallback still loads,
        // preserving the long-standing `${ secrets:KEY }` behavior...
        let injected = secrets
            .inject_secrets(&var, super::ParamStr(&format!("v=${{ secrets:{var} }}")))
            .await;
        assert_eq!("v=from_env", injected.expose_secret());

        // ...while `${ rpc:KEY }` substitutes empty (the init root cause is
        // logged by the lookup error branch).
        let injected = secrets
            .inject_secrets(&var, super::ParamStr(&format!("v=${{ rpc:{var} }}")))
            .await;
        assert_eq!("v=", injected.expose_secret());

        unsafe { std::env::remove_var(&var) };
    }

    #[tokio::test]
    async fn test_failed_store_does_not_break_healthy_stores_or_force_fallback() {
        let _env_guard = lock_env().await;
        let var = format!("SPICE_TEST_HEALTHY_{}", rand::random::<u64>());
        unsafe { std::env::set_var(&var, "healthy_value") };

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[env_spicepod_secret("myenv"), failing_spicepod_secret("rpc")])
            .await
            .expect("load_from should not abort on a store init failure");

        // A healthy store loaded, so no implicit `env` fallback is added.
        assert!(secrets.stores.get("env").is_none());

        // The placeholder sits earlier in the precedence walk (later spicepod
        // entries take precedence); its error is skipped and the healthy
        // store answers.
        let secret = secrets
            .get_secret(&var)
            .await
            .expect("the healthy store should answer despite the failed store")
            .expect("secret should be found");
        assert_eq!("healthy_value", secret.expose_secret());

        unsafe { std::env::remove_var(&var) };
    }

    #[test]
    fn test_iter_secret_references_keeps_duplicates_in_document_order() {
        let yaml = r"
params:
  user: ${ env:DB_CRED }
  password: ${ secrets:DB_CRED }
  again: ${ env:DB_CRED }
";
        let refs: Vec<super::SecretReference> = super::iter_secret_references(yaml).collect();
        assert_eq!(
            vec![
                super::SecretReference {
                    store: "env".to_string(),
                    key: "DB_CRED".to_string()
                },
                super::SecretReference {
                    store: "secrets".to_string(),
                    key: "DB_CRED".to_string()
                },
                super::SecretReference {
                    store: "env".to_string(),
                    key: "DB_CRED".to_string()
                },
            ],
            refs
        );
    }

    #[tokio::test]
    async fn test_check_reference_sentinel_names_answering_store() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            (
                "env",
                std::sync::Arc::new(MapStore::new(&[("API_KEY", "s3cret")])),
            ),
        ]);

        let status = secrets.check_reference(super::SECRETS, "API_KEY").await;
        assert_eq!(
            super::RefStatus::Found {
                store: "env".to_string()
            },
            status
        );
    }

    #[tokio::test]
    async fn test_check_reference_sentinel_not_found_lists_searched_stores() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            ("env", std::sync::Arc::new(MapStore::new(&[]))),
        ]);

        let status = secrets.check_reference(super::SECRETS, "MISSING").await;
        assert_eq!(
            super::RefStatus::NotFound {
                searched: vec!["vault".to_string(), "env".to_string()]
            },
            status
        );
    }

    #[tokio::test]
    async fn test_check_reference_sentinel_all_failed_reports_store_error() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("first error"))),
            ("aws", std::sync::Arc::new(ErroringStore("second error"))),
        ]);

        let status = secrets.check_reference(super::SECRETS, "ANY").await;
        assert_eq!(
            super::RefStatus::StoreError {
                store: "aws".to_string(),
                error: "second error".to_string()
            },
            status
        );
    }

    #[tokio::test]
    async fn test_check_reference_named_store_statuses() {
        let secrets = secrets_with_stores(vec![
            ("vault", std::sync::Arc::new(ErroringStore("vault is down"))),
            (
                "env",
                std::sync::Arc::new(MapStore::new(&[("API_KEY", "s3cret")])),
            ),
        ]);

        assert_eq!(
            super::RefStatus::Found {
                store: "env".to_string()
            },
            secrets.check_reference("env", "API_KEY").await
        );
        assert_eq!(
            super::RefStatus::NotFound {
                searched: vec!["env".to_string()]
            },
            secrets.check_reference("env", "MISSING").await
        );
        assert_eq!(
            super::RefStatus::StoreError {
                store: "vault".to_string(),
                error: "vault is down".to_string()
            },
            secrets.check_reference("vault", "API_KEY").await
        );
        assert_eq!(
            super::RefStatus::UnknownStore {
                configured: vec!["vault".to_string(), "env".to_string()]
            },
            secrets.check_reference("nope", "API_KEY").await
        );
    }

    #[tokio::test]
    async fn test_check_reference_surfaces_init_root_cause_for_failed_store() {
        // `load_from` exports the current directory's `.env` files; other tests change it.
        let _env_guard = crate::stores::env::ENV_TEST_MUTEX.lock().await;
        // Composes with the failed-store placeholders (#11181): checking a
        // reference against a store that failed to initialize reports the
        // captured init error, not "unknown store".
        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[failing_spicepod_secret("rpc")])
            .await
            .expect("load_from should not abort on a store init failure");

        let status = secrets.check_reference("rpc", "ANY_KEY").await;
        let super::RefStatus::StoreError { store, error } = status else {
            panic!("expected StoreError, got {status:?}");
        };
        assert_eq!("rpc", store);
        assert!(error.contains("failed to initialize"), "got {error}");
    }

    #[test]
    fn test_secret_store_provider() {
        assert_eq!("foo", super::secret_store_provider("foo:bar"));
        assert_eq!("foo", super::secret_store_provider("foo"));
    }

    #[test]
    fn test_secret_selector() {
        assert_eq!(Some("bar"), super::secret_selector("foo:bar"));
        assert_eq!(None, super::secret_selector("foo"));
    }

    fn bootstrap_env() -> std::sync::Arc<dyn super::SecretStore> {
        super::load_default_store()
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_params_threaded_through() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let mut p = HashMap::new();
        p.insert("region".to_string(), "eu-west-2".to_string());
        p.insert(
            "endpoint_url".to_string(),
            "https://localhost:4566".to_string(),
        );

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");
        match resolved {
            super::SecretStoreType::AwsSecretsManager(cfg) => {
                assert_eq!(cfg.secret_name, "my-secret");
                assert_eq!(cfg.region.as_deref(), Some("eu-west-2"));
                assert_eq!(
                    cfg.endpoint_url,
                    Some(url::Url::parse("https://localhost:4566/").expect("valid endpoint URL"))
                );
            }
            _ => panic!("expected AwsSecretsManager variant"),
        }
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_unknown_param_is_rejected() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // The classic typo path: a misspelled `regoin` parameter must be
        // rejected at load time rather than silently dropped (which is the
        // failure mode this whole feature exists to prevent).
        let mut p = HashMap::new();
        p.insert("regoin".to_string(), "us-east-1".to_string());

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("unknown param should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("regoin"), "got {msg}");
        assert!(
            msg.contains("region"),
            "error must list supported params; got {msg}"
        );
    }

    #[tokio::test]
    async fn test_env_file_path_param_routed_through_validation() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;
        use std::path::Path;

        let mut p = HashMap::new();
        p.insert("file_path".to_string(), "/tmp/spice.env".to_string());

        let store = SpicepodSecret {
            from: "env".to_string(),
            name: "env".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");
        match resolved {
            super::SecretStoreType::Env(cfg) => {
                assert_eq!(cfg.file_path.as_deref(), Some(Path::new("/tmp/spice.env")));
            }
            _ => panic!("expected Env variant"),
        }
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_env_bootstrap_resolves_region() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let _env_guard = lock_env().await;
        // Unique env-var name keeps tests isolated when run in parallel.
        let var = format!("SPICE_TEST_BOOTSTRAP_REGION_{}", rand::random::<u64>());
        unsafe { std::env::set_var(&var, "ap-south-1") };

        let mut p = HashMap::new();
        p.insert("region".to_string(), format!("${{ env:{var} }}"));
        // Also exercise `secrets:` syntax — at bootstrap it must resolve
        // against env (the only loaded store).
        let var2 = format!("SPICE_TEST_BOOTSTRAP_ENDPOINT_{}", rand::random::<u64>());
        unsafe { std::env::set_var(&var2, "https://localhost:4566") };
        p.insert("endpoint_url".to_string(), format!("${{ secrets:{var2} }}"));

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");

        unsafe {
            std::env::remove_var(&var);
            std::env::remove_var(&var2);
        }

        match resolved {
            super::SecretStoreType::AwsSecretsManager(cfg) => {
                assert_eq!(cfg.region.as_deref(), Some("ap-south-1"));
                assert_eq!(
                    cfg.endpoint_url,
                    Some(url::Url::parse("https://localhost:4566/").expect("valid endpoint URL"))
                );
            }
            _ => panic!("expected AwsSecretsManager variant"),
        }
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_missing_env_var_fails_fast() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let _env_guard = lock_env().await;
        let var = format!("SPICE_TEST_DEFINITELY_UNSET_{}", rand::random::<u64>());
        // Defensive: ensure it's not set in case of a prior leak.
        unsafe { std::env::remove_var(&var) };

        let mut p = HashMap::new();
        p.insert("region".to_string(), format!("${{ env:{var} }}"));

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("missing env var should have failed fast");
        };
        let msg = err.to_string();
        assert!(
            msg.contains(&var),
            "error must name the missing var; got {msg}"
        );
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_static_credentials_threaded_through() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // `key` / `secret` / `session_token` should land on the resolved
        // config so the store can hand them to the AWS SDK as static
        // credentials, instead of being silently dropped.
        let mut p = HashMap::new();
        p.insert("region".to_string(), "us-east-1".to_string());
        p.insert("key".to_string(), "AKIA_TEST".to_string());
        p.insert("secret".to_string(), "shh".to_string());
        p.insert("session_token".to_string(), "tok".to_string());

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");
        match resolved {
            super::SecretStoreType::AwsSecretsManager(cfg) => {
                assert_eq!(
                    cfg.access_key_id
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("AKIA_TEST".to_string())
                );
                assert_eq!(
                    cfg.secret_access_key
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("shh".to_string())
                );
                assert_eq!(
                    cfg.session_token
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("tok".to_string())
                );
            }
            _ => panic!("expected AwsSecretsManager variant"),
        }
    }

    #[cfg(feature = "azure-keyvault")]
    #[tokio::test]
    async fn test_azure_keyvault_params_threaded_through() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let mut p = HashMap::new();
        p.insert("auth_method".to_string(), "service_principal".to_string());
        p.insert(
            "tenant_id".to_string(),
            "00000000-0000-0000-0000-000000000001".to_string(),
        );
        p.insert(
            "client_id".to_string(),
            "00000000-0000-0000-0000-000000000002".to_string(),
        );
        p.insert("client_secret".to_string(), "shh".to_string());
        p.insert(
            "endpoint".to_string(),
            "vault.usgovcloudapi.net".to_string(),
        );

        let store = SpicepodSecret {
            from: "azure_keyvault:my-vault".to_string(),
            name: "azure".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");
        match resolved {
            super::SecretStoreType::AzureKeyVault(cfg) => {
                assert_eq!(cfg.vault, "my-vault");
                assert_eq!(
                    cfg.auth_method,
                    super::stores::azure_keyvault::AuthMethod::ServicePrincipal
                );
                assert_eq!(
                    cfg.tenant_id.as_deref(),
                    Some("00000000-0000-0000-0000-000000000001")
                );
                assert_eq!(
                    cfg.client_id.as_deref(),
                    Some("00000000-0000-0000-0000-000000000002")
                );
                assert_eq!(
                    cfg.client_secret
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("shh".to_string())
                );
                assert_eq!(cfg.endpoint.as_deref(), Some("vault.usgovcloudapi.net"));
            }
            _ => panic!("expected AzureKeyVault variant"),
        }
    }

    #[cfg(feature = "azure-keyvault")]
    #[tokio::test]
    async fn test_azure_keyvault_unknown_param_is_rejected() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // A misspelled `tennant_id` must be rejected at load time rather
        // than silently dropped — this is exactly the failure mode the
        // typed-params `deny_unknown` validation is meant to prevent.
        let mut p = HashMap::new();
        p.insert(
            "tennant_id".to_string(),
            "00000000-0000-0000-0000-000000000000".to_string(),
        );

        let store = SpicepodSecret {
            from: "azure_keyvault:my-vault".to_string(),
            name: "azure".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("unknown param should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("tennant_id"), "got {msg}");
        assert!(
            msg.contains("tenant_id"),
            "error must list supported params; got {msg}"
        );
    }

    #[cfg(feature = "azure-keyvault")]
    #[tokio::test]
    async fn test_azure_keyvault_env_bootstrap_resolves_client_secret() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let _env_guard = lock_env().await;
        // The canonical path: client_secret (and tenant/client ids) are
        // sourced from environment via `${ env:... }` references so they
        // are never committed to the spicepod.
        let tenant_var = format!("SPICE_TEST_AZURE_TENANT_{}", rand::random::<u64>());
        let client_var = format!("SPICE_TEST_AZURE_CLIENT_{}", rand::random::<u64>());
        let secret_var = format!("SPICE_TEST_AZURE_SECRET_{}", rand::random::<u64>());
        unsafe {
            std::env::set_var(&tenant_var, "tenant-xyz");
            std::env::set_var(&client_var, "client-xyz");
            std::env::set_var(&secret_var, "s3cret");
        }

        let mut p = HashMap::new();
        p.insert("auth_method".to_string(), "service_principal".to_string());
        p.insert("tenant_id".to_string(), format!("${{ env:{tenant_var} }}"));
        p.insert("client_id".to_string(), format!("${{ env:{client_var} }}"));
        p.insert(
            "client_secret".to_string(),
            format!("${{ secrets:{secret_var} }}"),
        );

        let store = SpicepodSecret {
            from: "azure_keyvault:my-vault".to_string(),
            name: "azure".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");

        unsafe {
            std::env::remove_var(&tenant_var);
            std::env::remove_var(&client_var);
            std::env::remove_var(&secret_var);
        }

        match resolved {
            super::SecretStoreType::AzureKeyVault(cfg) => {
                assert_eq!(cfg.tenant_id.as_deref(), Some("tenant-xyz"));
                assert_eq!(cfg.client_id.as_deref(), Some("client-xyz"));
                assert_eq!(
                    cfg.client_secret
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("s3cret".to_string())
                );
            }
            _ => panic!("expected AzureKeyVault variant"),
        }
    }

    #[cfg(feature = "azure-keyvault")]
    #[tokio::test]
    async fn test_azure_keyvault_rejects_invalid_auth_method() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // `one_of` enforcement: only the five documented values are allowed.
        let mut p = HashMap::new();
        p.insert("auth_method".to_string(), "oauth".to_string());

        let store = SpicepodSecret {
            from: "azure_keyvault:my-vault".to_string(),
            name: "azure".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("invalid auth_method should have been rejected");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("auth_method"),
            "error must name the parameter; got {msg}"
        );
        assert!(
            !msg.contains("oauth"),
            "rejected values must not be echoed; got {msg}"
        );
        assert!(
            msg.contains("service_principal") && msg.contains("managed_identity"),
            "error must list the allowed values; got {msg}"
        );
    }

    #[cfg(feature = "azure-keyvault")]
    #[tokio::test]
    async fn test_azure_keyvault_selector_is_required() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // `from: azure_keyvault` with no selector must fail — there is no
        // sensible default vault.
        let store = SpicepodSecret {
            from: "azure_keyvault".to_string(),
            name: "azure".to_string(),
            description: None,
            params: Some(Params::from_string_map(HashMap::new())),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("missing selector should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("azure_keyvault"), "got {msg}");
        assert!(
            msg.contains("secret selector"),
            "error should explain the selector requirement; got {msg}"
        );
    }

    #[cfg(feature = "hashicorp_vault")]
    #[tokio::test]
    async fn test_hashicorp_vault_params_threaded_through() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let mut p = HashMap::new();
        p.insert(
            "hashicorp_vault_address".to_string(),
            "https://vault.example.com:8200".to_string(),
        );
        p.insert(
            "hashicorp_vault_namespace".to_string(),
            "admin/team-a".to_string(),
        );
        p.insert("hashicorp_vault_mount".to_string(), "kv".to_string());
        p.insert("hashicorp_vault_kv_version".to_string(), "v2".to_string());
        p.insert(
            "hashicorp_vault_auth_method".to_string(),
            "approle".to_string(),
        );
        p.insert("hashicorp_vault_role_id".to_string(), "rid".to_string());
        p.insert("hashicorp_vault_secret_id".to_string(), "sid".to_string());

        let store = SpicepodSecret {
            from: "hashicorp_vault:myapp/config".to_string(),
            name: "hashicorp_vault".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");
        match resolved {
            super::SecretStoreType::HashicorpVault(cfg) => {
                assert_eq!(cfg.path, "myapp/config");
                assert_eq!(cfg.address, "https://vault.example.com:8200");
                assert_eq!(cfg.namespace.as_deref(), Some("admin/team-a"));
                assert_eq!(cfg.mount, "kv");
                assert_eq!(
                    cfg.kv_version,
                    super::stores::hashicorp_vault::KvVersion::V2
                );
                assert_eq!(
                    cfg.auth_method,
                    super::stores::hashicorp_vault::AuthMethod::AppRole
                );
                assert_eq!(cfg.role_id.as_deref(), Some("rid"));
                assert_eq!(
                    cfg.secret_id
                        .as_ref()
                        .map(|s| s.expose_secret().to_string()),
                    Some("sid".to_string())
                );
            }
            _ => panic!("expected Vault variant"),
        }
    }

    #[cfg(feature = "hashicorp_vault")]
    #[tokio::test]
    async fn test_hashicorp_vault_unknown_param_is_rejected() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let mut p = HashMap::new();
        p.insert(
            "hashicorp_vault_addres".to_string(),
            "https://vault.example.com:8200".to_string(),
        );

        let store = SpicepodSecret {
            from: "hashicorp_vault:myapp".to_string(),
            name: "hashicorp_vault".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("unknown param should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("hashicorp_vault_addres"), "got {msg}");
        assert!(
            msg.contains("hashicorp_vault_address"),
            "error must list supported params; got {msg}"
        );
    }

    #[cfg(feature = "hashicorp_vault")]
    #[tokio::test]
    async fn test_hashicorp_vault_env_bootstrap_resolves_token() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let _env_guard = lock_env().await;
        let token_var = format!("SPICE_TEST_VAULT_TOKEN_{}", rand::random::<u64>());
        unsafe {
            std::env::set_var(&token_var, "hvs.dev-root");
        }

        let mut p = HashMap::new();
        p.insert(
            "hashicorp_vault_address".to_string(),
            "https://vault.example.com:8200".to_string(),
        );
        p.insert(
            "hashicorp_vault_token".to_string(),
            format!("${{ env:{token_var} }}"),
        );

        let store = SpicepodSecret {
            from: "hashicorp_vault:myapp".to_string(),
            name: "hashicorp_vault".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let resolved = super::spicepod_secret_store_type(&store, env.as_ref())
            .await
            .map_err(|e| e.to_string())
            .expect("validates");

        unsafe {
            std::env::remove_var(&token_var);
        }

        match resolved {
            super::SecretStoreType::HashicorpVault(cfg) => {
                assert_eq!(
                    cfg.token.as_ref().map(|s| s.expose_secret().to_string()),
                    Some("hvs.dev-root".to_string())
                );
            }
            _ => panic!("expected Vault variant"),
        }
    }

    #[cfg(feature = "hashicorp_vault")]
    #[tokio::test]
    async fn test_hashicorp_vault_rejects_invalid_auth_method() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let mut p = HashMap::new();
        p.insert(
            "hashicorp_vault_address".to_string(),
            "https://vault.example.com:8200".to_string(),
        );
        p.insert(
            "hashicorp_vault_auth_method".to_string(),
            "oauth".to_string(),
        );

        let store = SpicepodSecret {
            from: "hashicorp_vault:myapp".to_string(),
            name: "hashicorp_vault".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("invalid hashicorp_vault_auth_method should have been rejected");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("hashicorp_vault_auth_method"),
            "error must name the parameter; got {msg}"
        );
        assert!(
            !msg.contains("oauth"),
            "rejected values must not be echoed; got {msg}"
        );
        assert!(
            msg.contains("approle") && msg.contains("kubernetes"),
            "error must list the allowed values; got {msg}"
        );
    }

    #[cfg(feature = "hashicorp_vault")]
    #[tokio::test]
    async fn test_hashicorp_vault_selector_is_required() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        let store = SpicepodSecret {
            from: "hashicorp_vault".to_string(),
            name: "hashicorp_vault".to_string(),
            description: None,
            params: Some(Params::from_string_map(HashMap::new())),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("missing selector should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("hashicorp_vault"), "got {msg}");
        assert!(
            msg.contains("secret selector"),
            "error should explain the selector requirement; got {msg}"
        );
    }

    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn test_aws_secrets_manager_rejects_non_env_store_ref() {
        use spicepod::component::secret::Secret as SpicepodSecret;
        use spicepod::param::Params;
        use std::collections::HashMap;

        // References to other stores are a bootstrap cycle and must be
        // rejected with a clear error.
        let mut p = HashMap::new();
        p.insert(
            "region".to_string(),
            "${ kubernetes:my-region }".to_string(),
        );

        let store = SpicepodSecret {
            from: "aws_secrets_manager:my-secret".to_string(),
            name: "aws".to_string(),
            description: None,
            params: Some(Params::from_string_map(p)),
        };

        let env = bootstrap_env();
        let Err(err) = super::spicepod_secret_store_type(&store, env.as_ref()).await else {
            panic!("non-env store ref should have been rejected");
        };
        let msg = err.to_string();
        assert!(msg.contains("kubernetes"), "got {msg}");
    }

    #[tokio::test]
    async fn test_inject_secrets_env() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully"); // Will automatically load `env` as the default

        let key = &format!("MY_SECRET_KEY_{}", rand::random::<u64>());
        unsafe { std::env::set_var(key, "super_secret") };

        let result = secrets
            .inject_secrets(
                key,
                super::ParamStr(&format!("This is a secret: ${{ env:{key} }}! 🫡")),
            )
            .await;
        assert_eq!("This is a secret: super_secret! 🫡", result.expose_secret());
    }

    #[tokio::test]
    async fn test_inject_secrets_case_sensitive() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully"); // Will automatically load `env` as the default

        let upper_key = &format!("MY_UPPERCASE_SECRET_KEY_{}", rand::random::<u64>());
        let lower_key = &format!("MY_LOWERCASE_SECRET_KEY_{}", rand::random::<u64>());

        unsafe {
            std::env::set_var(upper_key, "UPPER_SECRET");
            std::env::set_var(lower_key, "lower_secret");
        }

        let result_upper = secrets
            .inject_secrets(
                upper_key,
                super::ParamStr(&format!("Upper: ${{ env:{upper_key} }}")),
            )
            .await;
        assert_eq!("Upper: UPPER_SECRET", result_upper.expose_secret());

        let result_lower = secrets
            .inject_secrets(
                lower_key,
                super::ParamStr(&format!("Lower: ${{ env:{lower_key} }}")),
            )
            .await;
        assert_eq!("Lower: lower_secret", result_lower.expose_secret());

        unsafe {
            std::env::remove_var(upper_key);
            std::env::remove_var(lower_key);
        }
    }

    #[tokio::test]
    async fn test_inject_secrets_original_key_takes_precedence() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully"); // Will automatically load `env` as the default

        let lower_key = &format!("my_secret_key_{}", rand::random::<u64>());
        let upper_key = lower_key.to_uppercase();

        unsafe {
            std::env::set_var(&upper_key, "UPPER_SECRET");
            std::env::set_var(lower_key, "original_secret");
        }

        let result_upper = secrets
            .inject_secrets(
                &upper_key,
                super::ParamStr(&format!("Upper: ${{ env:{upper_key} }}")),
            )
            .await;
        assert_eq!("Upper: UPPER_SECRET", result_upper.expose_secret());

        let result_lower = secrets
            .inject_secrets(
                lower_key,
                super::ParamStr(&format!("Lower: ${{ env:{lower_key} }}")),
            )
            .await;
        assert_eq!("Lower: original_secret", result_lower.expose_secret());

        unsafe {
            std::env::remove_var(upper_key);
            std::env::remove_var(lower_key);
        }
    }

    #[tokio::test]
    async fn test_inject_secrets_no_env() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully"); // Will automatically load `env` as the default

        let key = &format!("MY_SECRET_KEY_{}", rand::random::<u64>());

        // Ensure `MY_SECRET_KEY` is not set from other tests.
        unsafe { std::env::remove_var(key) };

        let result = secrets
            .inject_secrets(
                key,
                super::ParamStr(&format!("This is a secret: ${{ env:{key} }}! 🫡")),
            )
            .await;
        assert_eq!("This is a secret: ! 🫡", result.expose_secret());
    }

    #[tokio::test]
    async fn test_try_inject_secrets_resolves_like_inject_secrets() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully");

        let key = &format!("STRICT_SECRET_KEY_{}", rand::random::<u64>());
        unsafe { std::env::set_var(key, "csv") };

        let template = format!("fmt=${{ secrets:{key} }}/${{ env:{key} }}");
        let strict = secrets
            .try_inject_secrets("file_format", super::ParamStr(&template))
            .await
            .expect("a defined secret resolves");
        let lenient = secrets
            .inject_secrets("file_format", super::ParamStr(&template))
            .await;
        assert_eq!("fmt=csv/csv", strict.expose_secret());
        assert_eq!(lenient.expose_secret(), strict.expose_secret());

        // No references at all is passed through unchanged.
        let literal = secrets
            .try_inject_secrets("file_format", super::ParamStr("parquet"))
            .await
            .expect("a literal has nothing to resolve");
        assert_eq!("parquet", literal.expose_secret());

        unsafe { std::env::remove_var(key) };
    }

    #[tokio::test]
    async fn test_try_inject_secrets_fails_on_missing_secret() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully");

        let missing = format!("STRICT_MISSING_{}", rand::random::<u64>());
        let present = format!("STRICT_PRESENT_{}", rand::random::<u64>());
        unsafe {
            std::env::remove_var(&missing);
            std::env::set_var(&present, "do-not-leak-this-value");
        }

        let template =
            format!("${{ env:{present} }}-${{ secrets:{missing} }}-${{ nostore:{missing} }}");
        let failures = secrets
            .try_inject_secrets("file_format", super::ParamStr(&template))
            .await
            .expect_err("an unresolved reference must fail, not become empty");

        assert_eq!(failures.len(), 2, "{failures:?}");
        assert_eq!(failures[0].reference, format!("${{ secrets:{missing} }}"));
        assert_eq!(failures[0].kind, super::UnresolvedSecretKind::NotFound);
        assert_eq!(
            failures[1].kind,
            super::UnresolvedSecretKind::UndefinedStore
        );
        assert!(
            failures[0]
                .cause
                .contains("not found in any configured secret store"),
            "{}",
            failures[0].cause
        );
        assert_eq!(failures[1].reference, format!("${{ nostore:{missing} }}"));
        assert!(
            failures[1].cause.contains("undefined store `nostore`"),
            "{}",
            failures[1].cause
        );
        for failure in &failures {
            assert!(!failure.cause.contains("do-not-leak-this-value"));
        }

        unsafe { std::env::remove_var(&present) };
    }

    #[tokio::test]
    async fn test_try_inject_secrets_accepts_secret_defined_as_empty() {
        // The opt-out for an intentionally optional secret: define it as "".
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully");

        let key = format!("STRICT_EMPTY_{}", rand::random::<u64>());
        unsafe { std::env::set_var(&key, "") };

        let result = secrets
            .try_inject_secrets("token", super::ParamStr(&format!("${{ secrets:{key} }}")))
            .await
            .expect("a secret defined as empty is resolved");
        assert_eq!("", result.expose_secret());

        unsafe { std::env::remove_var(&key) };
    }

    #[tokio::test]
    async fn test_try_get_params_with_secrets_names_every_unresolved_param() {
        let _env_guard = lock_env().await;
        let mut secrets = super::Secrets::new();
        secrets.load_from(&[]).await.expect("to load successfully");
        let secrets = std::sync::Arc::new(tokio::sync::RwLock::new(secrets));

        let fmt = format!("STRICT_FMT_{}", rand::random::<u64>());
        let token = format!("STRICT_TOKEN_{}", rand::random::<u64>());
        let defined = format!("STRICT_DEFINED_{}", rand::random::<u64>());
        unsafe {
            std::env::remove_var(&fmt);
            std::env::remove_var(&token);
            std::env::set_var(&defined, "do-not-leak-this-value");
        }

        let params = std::collections::HashMap::from([
            ("file_format".to_string(), format!("${{ secrets:{fmt} }}")),
            ("token".to_string(), format!("${{ env:{token} }}")),
            ("user".to_string(), format!("${{ secrets:{defined} }}")),
            ("literal".to_string(), "value".to_string()),
        ]);

        let err = super::try_get_params_with_secrets(std::sync::Arc::clone(&secrets), &params)
            .await
            .expect_err("unresolved references must fail the component");
        let params_named: Vec<&str> = err.unresolved.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(params_named, vec!["file_format", "token"]);

        let message = err.to_string();
        assert!(message.contains("parameter `file_format`"), "{message}");
        assert!(
            message.contains(&format!("${{ secrets:{fmt} }}")),
            "{message}"
        );
        assert!(
            message.contains(&format!("${{ env:{token} }}")),
            "{message}"
        );
        assert!(message.contains("empty value is accepted"), "{message}");
        assert!(!message.contains("do-not-leak-this-value"), "{message}");

        // Once every reference resolves, the strict and lenient paths agree.
        unsafe {
            std::env::set_var(&fmt, "csv");
            std::env::set_var(&token, "t");
        }
        let strict = super::try_get_params_with_secrets(std::sync::Arc::clone(&secrets), &params)
            .await
            .expect("all references resolve");
        let lenient =
            super::get_params_with_secrets(std::sync::Arc::clone(&secrets), &params).await;
        assert_eq!(strict.len(), lenient.len());
        for (k, v) in &strict {
            assert_eq!(v.expose_secret(), lenient[k].expose_secret(), "{k}");
        }
        assert_eq!(strict["file_format"].expose_secret(), "csv");

        unsafe {
            std::env::remove_var(&fmt);
            std::env::remove_var(&token);
            std::env::remove_var(&defined);
        }
    }

    #[tokio::test]
    async fn test_cluster_executor_env_references_expand_via_scheduler_rpc() {
        let secrets = super::Secrets::new_for_cluster_executor(
            Box::new(MockClusterSecretExpander),
            "executor-1".to_string(),
            Vec::new(),
        );

        let result = secrets
            .inject_secrets(
                "aws_access_key_id",
                super::ParamStr("key=${ env:AWS_ACCESS_KEY_ID }"),
            )
            .await;

        assert_eq!(
            "key=executor-1:env:AWS_ACCESS_KEY_ID:expanded",
            result.expose_secret()
        );
    }

    #[test]
    fn test_extract_secret_references() {
        let yaml = r"
version: v1
kind: Spicepod
name: test

models:
  - from: openai:gpt-4o-mini
    name: openai-gpt
    params:
      openai_api_key: ${ secrets:SPICE_OPENAI_API_KEY }

datasets:
  - from: file:///path/to/data.jsonl
    name: qs
    params:
      schema_source_path: ${ env:QS_SCHEMA_PATH }
      pg_user: ${env:PG_USER}
      api_key: ${ secrets:ANOTHER_SECRET }
";

        let refs = super::extract_secret_references(yaml);
        assert_eq!(refs.len(), 4);
        assert_eq!(
            refs.get("SPICE_OPENAI_API_KEY"),
            Some(&"secrets".to_string())
        );
        assert_eq!(refs.get("QS_SCHEMA_PATH"), Some(&"env".to_string()));
        assert_eq!(refs.get("PG_USER"), Some(&"env".to_string()));
        assert_eq!(refs.get("ANOTHER_SECRET"), Some(&"secrets".to_string()));
    }

    #[test]
    fn test_extract_secret_references_empty() {
        let yaml = r"
version: v1
kind: Spicepod
name: test
";

        let refs = super::extract_secret_references(yaml);
        assert_eq!(refs.len(), 0);
    }

    #[test]
    fn test_extract_secret_references_duplicates() {
        let yaml = r"
param1: ${ env:MY_VAR }
param2: ${ env:MY_VAR }
param3: ${ secrets:MY_VAR }
";

        let refs = super::extract_secret_references(yaml);
        // MY_VAR appears with different stores, but since we use a HashMap keyed by secret key,
        // only the last occurrence is kept
        assert_eq!(refs.len(), 1);
        assert_eq!(refs.get("MY_VAR"), Some(&"secrets".to_string()));
    }

    #[test]
    fn secret_sources_from_templates_keeps_original_reference_text() {
        let params = std::collections::HashMap::from([
            ("csv_has_header".to_string(), "${ env:PG_PW }".to_string()),
            ("file_format".to_string(), "csv".to_string()),
            (
                "mixed".to_string(),
                "user=${env:USER} host=${ secrets:HOST }".to_string(),
            ),
        ]);
        let sources = super::secret_sources_from_templates(&params);
        assert_eq!(
            sources.get("csv_has_header").map(String::as_str),
            Some("${ env:PG_PW }")
        );
        assert!(
            !sources.contains_key("file_format"),
            "literal values are not secret-derived"
        );
        assert_eq!(
            sources.get("mixed").map(String::as_str),
            Some("${env:USER}, ${ secrets:HOST }")
        );
    }

    #[test]
    fn secret_sources_from_templates_records_partial_interpolation() {
        let params = std::collections::HashMap::from([(
            "client_timeout".to_string(),
            "1e${ env:SECRET }".to_string(),
        )]);
        let sources = super::secret_sources_from_templates(&params);
        assert_eq!(
            sources.get("client_timeout").map(String::as_str),
            Some("${ env:SECRET }"),
            "a secret fragment still marks the whole parameter secret-derived"
        );
    }

    fn parse_echoing_timeout(raw: &str) -> Result<u64, String> {
        if let Some(tail) = raw.strip_prefix("1e")
            && tail.chars().all(|c| c.is_ascii_digit())
        {
            return Err(format!("Exponent magnitude {tail} exceeds maximum (20)"));
        }
        raw.parse::<u64>().map_err(|e| e.to_string())
    }

    /// Test fixture for partial secret interpolation through
    /// [`super::typed_params_from_templates`].
    #[derive(Debug, runtime_parameters_derive::TypedParams)]
    #[params(prefix = "test")]
    struct PartialSecretTimeoutParams {
        /// Total request timeout.
        #[expect(dead_code)]
        #[param(runtime, parse_with = parse_echoing_timeout)]
        client_timeout: Option<u64>,
    }

    #[tokio::test]
    async fn typed_params_from_templates_partial_interpolation_does_not_echo_secret() {
        let _env_guard = lock_env().await;
        // Fixed and digit-free: the expected message names the key, so a random
        // numeric suffix could itself contain the `1234` canary.
        let key = "SPICE_TEST_PARTIAL_SECRET_TIMEOUT";
        unsafe { std::env::set_var(key, "1234") };

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[])
            .await
            .expect("default env store should load");

        let templates = std::collections::HashMap::from([(
            "client_timeout".to_string(),
            format!("1e${{ env:{key} }}"),
        )]);
        let source = format!("${{ env:{key} }}");
        let err = super::typed_params_from_templates::<PartialSecretTimeoutParams>(
            "test component",
            &std::sync::Arc::new(tokio::sync::RwLock::new(secrets)),
            &templates,
        )
        .await
        .expect_err("1e1234 is not a valid timeout");
        let message = err.to_string();
        assert!(
            !message.contains("1234"),
            "secret-derived parse errors must not echo a secret substring: {message}"
        );
        assert!(
            !message.contains("Exponent"),
            "secret-derived parse errors must not surface parser text: {message}"
        );
        assert_eq!(
            message,
            format!("invalid value for `client_timeout` from {source}; expected a valid value")
        );

        unsafe { std::env::remove_var(key) };
    }

    fn write_env_file(path: &std::path::Path, contents: &str) {
        std::fs::write(path, contents).expect("write env file");
    }

    struct CwdGuard {
        prev: std::path::PathBuf,
    }

    impl CwdGuard {
        fn enter(path: &std::path::Path) -> Self {
            let prev = std::env::current_dir().expect("cwd");
            std::env::set_current_dir(path).expect("chdir");
            Self { prev }
        }
    }

    impl Drop for CwdGuard {
        fn drop(&mut self) {
            let _ = std::env::set_current_dir(&self.prev);
        }
    }

    fn spicepod_env_store(
        name: &str,
        file_path: Option<&std::path::Path>,
    ) -> spicepod::component::secret::Secret {
        let params = file_path.map(|path| {
            spicepod::param::Params::from_string_map(std::collections::HashMap::from([(
                "file_path".to_string(),
                path.display().to_string(),
            )]))
        });
        spicepod::component::secret::Secret {
            from: "env".to_string(),
            name: name.to_string(),
            description: None,
            params,
        }
    }

    /// Docs example: `[env, {from: env, name: custom, params: {file_path}}]`.
    /// Last store wins for `${ secrets:KEY }`.
    #[tokio::test]
    async fn load_from_last_env_store_wins_for_secrets_sentinel() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_env_file(
            &temp_dir.path().join(".env.local"),
            "C1_LOAD_KEY=from_dotenv_local\n",
        );
        write_env_file(&temp_dir.path().join(".env"), "C1_LOAD_KEY=from_dotenv\n");
        let custom = temp_dir.path().join("custom.env");
        write_env_file(&custom, "C1_LOAD_KEY=from_custom\n");

        unsafe {
            std::env::remove_var("C1_LOAD_KEY");
        }

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[
                spicepod_env_store("env", None),
                spicepod_env_store("custom", Some(&custom)),
            ])
            .await
            .expect("load_from");

        let value = secrets
            .get_secret("C1_LOAD_KEY")
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(
            value.expose_secret(),
            "from_custom",
            "the last-declared env store must win for `${{ secrets:KEY }}`"
        );

        let custom_value = secrets
            .get_secret_from_stores(
                "C1_LOAD_KEY",
                &std::collections::HashSet::from(["custom".to_string()]),
            )
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(
            custom_value.expose_secret(),
            "from_custom",
            "`${{ custom:KEY }}` must resolve from the file_path store"
        );

        unsafe {
            std::env::remove_var("C1_LOAD_KEY");
        }
    }

    /// A spicepod that only declares a `file_path` store must not inherit
    /// project `.env` / `.env.local` via the bootstrap store.
    #[tokio::test]
    async fn load_from_file_path_only_does_not_see_dotenv() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_env_file(
            &temp_dir.path().join(".env.local"),
            "C1_S8_KEY=from_dotenv_local\n",
        );
        let custom = temp_dir.path().join("custom.env");
        write_env_file(&custom, "C1_S8_KEY=from_custom\n");

        unsafe {
            std::env::remove_var("C1_S8_KEY");
        }

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[spicepod_env_store("custom", Some(&custom))])
            .await
            .expect("load_from");

        let value = secrets
            .get_secret_from_stores(
                "C1_S8_KEY",
                &std::collections::HashSet::from(["custom".to_string()]),
            )
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(
            value.expose_secret(),
            "from_custom",
            "file_path-only configuration must return the custom file, not .env.local"
        );

        unsafe {
            std::env::remove_var("C1_S8_KEY");
        }
    }

    /// A key missing from a `file_path` store's file is not answered by the
    /// project `.env.local` that `load_from` exported for the AWS SDK. A
    /// variable that was in the process environment before the export, or that
    /// was given another value after it, still is.
    #[tokio::test]
    async fn a_file_path_store_does_not_answer_from_the_exported_dotenv() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_env_file(
            &temp_dir.path().join(".env.local"),
            "C1_S9_DOTENV_ONLY=from_dotenv_local\nC1_S9_FROM_PROCESS=from_process\n",
        );
        let custom = temp_dir.path().join("custom.env");
        write_env_file(&custom, "C1_S9_OTHER=from_custom\n");

        unsafe {
            std::env::remove_var("C1_S9_DOTENV_ONLY");
            std::env::set_var("C1_S9_FROM_PROCESS", "from_process");
        }

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[spicepod_env_store("custom", Some(&custom))])
            .await
            .expect("load_from");
        let custom_only = std::collections::HashSet::from(["custom".to_string()]);

        assert_eq!(
            std::env::var("C1_S9_DOTENV_ONLY").as_deref(),
            Ok("from_dotenv_local"),
            "load_from still exports .env.local into the process environment"
        );
        let missing = secrets
            .get_secret_from_stores("C1_S9_DOTENV_ONLY", &custom_only)
            .await
            .expect("lookup");
        assert!(
            missing.is_none(),
            "a key only in .env.local must not resolve through a file_path store"
        );
        unsafe {
            std::env::set_var("C1_S9_DOTENV_ONLY", "set_after_load");
        }
        let changed = secrets
            .get_secret_from_stores("C1_S9_DOTENV_ONLY", &custom_only)
            .await
            .expect("lookup")
            .expect("a value set after the export is read");
        assert_eq!(changed.expose_secret(), "set_after_load");
        let from_process = secrets
            .get_secret_from_stores("C1_S9_FROM_PROCESS", &custom_only)
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(from_process.expose_secret(), "from_process");

        unsafe {
            std::env::remove_var("C1_S9_DOTENV_ONLY");
            std::env::remove_var("C1_S9_FROM_PROCESS");
        }
    }

    /// `${ custom:KEY }` with a process-env override still returns the file
    /// value: a `file_path` store is isolated from the process environment.
    #[tokio::test]
    async fn load_from_file_path_store_beats_process_env() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let custom = temp_dir.path().join("custom.env");
        write_env_file(&custom, "C1_S6_KEY=from_custom\n");

        unsafe {
            std::env::set_var("C1_S6_KEY", "from_process");
        }

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[
                spicepod_env_store("env", None),
                spicepod_env_store("custom", Some(&custom)),
            ])
            .await
            .expect("load_from");

        let value = secrets
            .get_secret_from_stores(
                "C1_S6_KEY",
                &std::collections::HashSet::from(["custom".to_string()]),
            )
            .await
            .expect("lookup")
            .expect("present");
        assert_eq!(
            value.expose_secret(),
            "from_custom",
            "`${{ custom:KEY }}` must return the file_path value even when the process env differs"
        );

        unsafe {
            std::env::remove_var("C1_S6_KEY");
        }
    }

    #[cfg(feature = "aws-secrets-manager")]
    fn spicepod_aws_store(name: &str, secret_name: &str) -> spicepod::component::secret::Secret {
        spicepod::component::secret::Secret {
            from: format!("aws_secrets_manager:{secret_name}"),
            name: name.to_string(),
            description: None,
            params: Some(spicepod::param::Params::from_string_map(
                std::collections::HashMap::from([("region".to_string(), "us-east-1".to_string())]),
            )),
        }
    }

    fn spicepod_kubernetes_store(
        name: &str,
        secret_name: &str,
    ) -> spicepod::component::secret::Secret {
        spicepod::component::secret::Secret {
            from: format!("kubernetes:{secret_name}"),
            name: name.to_string(),
            description: None,
            params: None,
        }
    }

    /// Keys written to `.env` for the dotenv-export tests. Dummy markers only.
    const DOTENV_EXPORT_KEY: &str = "SPICE_TEST_DOTENV_EXPORT_KEY";
    const DOTENV_EXPORT_VALUE: &str = "from_dotenv";
    const DOTENV_AWS_ACCESS_KEY_ID: &str = "SPICE_TEST_DOTENV_AWS_ACCESS_KEY_ID";
    const DOTENV_AWS_SECRET_ACCESS_KEY: &str = "SPICE_TEST_DOTENV_AWS_SECRET_ACCESS_KEY";
    const DOTENV_AWS_REGION: &str = "SPICE_TEST_DOTENV_AWS_REGION";

    fn write_dotenv_export_files(dir: &std::path::Path) {
        write_env_file(
            &dir.join(".env"),
            &format!(
                "{DOTENV_EXPORT_KEY}={DOTENV_EXPORT_VALUE}\n\
                 {DOTENV_AWS_ACCESS_KEY_ID}=from_dotenv_akid\n\
                 {DOTENV_AWS_SECRET_ACCESS_KEY}=from_dotenv_sak\n\
                 {DOTENV_AWS_REGION}=from_dotenv_region\n"
            ),
        );
    }

    fn clear_dotenv_export_vars() {
        unsafe {
            std::env::remove_var(DOTENV_EXPORT_KEY);
            std::env::remove_var(DOTENV_AWS_ACCESS_KEY_ID);
            std::env::remove_var(DOTENV_AWS_SECRET_ACCESS_KEY);
            std::env::remove_var(DOTENV_AWS_REGION);
        }
    }

    fn assert_dotenv_exported_to_process_env(context: &str) {
        assert_eq!(
            std::env::var(DOTENV_EXPORT_KEY).as_deref(),
            Ok(DOTENV_EXPORT_VALUE),
            "{context}: default `.env` must be exported to the process environment"
        );
        assert_eq!(
            std::env::var(DOTENV_AWS_ACCESS_KEY_ID).as_deref(),
            Ok("from_dotenv_akid"),
            "{context}: AWS access-key marker from `.env` must be in process env"
        );
        assert_eq!(
            std::env::var(DOTENV_AWS_SECRET_ACCESS_KEY).as_deref(),
            Ok("from_dotenv_sak"),
            "{context}: AWS secret-key marker from `.env` must be in process env"
        );
        assert_eq!(
            std::env::var(DOTENV_AWS_REGION).as_deref(),
            Ok("from_dotenv_region"),
            "{context}: AWS region marker from `.env` must be in process env"
        );
    }

    /// AWS listed before `env` must still see `.env` creds in process env
    /// (STS / the AWS SDK default chain read `std::env` during init).
    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn load_from_exports_dotenv_when_aws_is_listed_before_env() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_dotenv_export_files(temp_dir.path());
        clear_dotenv_export_vars();

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[
                spicepod_aws_store("aws", "test-secret"),
                spicepod_env_store("env", None),
            ])
            .await
            .expect("load_from must not abort when AWS init fails");

        assert_dotenv_exported_to_process_env("aws-before-env");
        clear_dotenv_export_vars();
    }

    /// A spicepod with only `aws_secrets_manager` still exports default `.env`.
    #[cfg(feature = "aws-secrets-manager")]
    #[tokio::test]
    async fn load_from_exports_dotenv_when_only_aws_store() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_dotenv_export_files(temp_dir.path());
        clear_dotenv_export_vars();

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[spicepod_aws_store("aws", "test-secret")])
            .await
            .expect("load_from must not abort when AWS init fails");

        assert_dotenv_exported_to_process_env("aws-only");
        clear_dotenv_export_vars();
    }

    /// A spicepod with only `kubernetes` still exports default `.env`.
    #[tokio::test]
    async fn load_from_exports_dotenv_when_only_kubernetes_store() {
        let _guard = lock_env().await;
        let temp_dir = tempfile::TempDir::new().expect("temp dir");
        let _cwd = CwdGuard::enter(temp_dir.path());
        write_dotenv_export_files(temp_dir.path());
        clear_dotenv_export_vars();

        let mut secrets = super::Secrets::new();
        secrets
            .load_from(&[spicepod_kubernetes_store("k8s", "test-secret")])
            .await
            .expect("load_from must not abort when Kubernetes init fails");

        assert_dotenv_exported_to_process_env("kubernetes-only");
        clear_dotenv_export_vars();
    }
}
