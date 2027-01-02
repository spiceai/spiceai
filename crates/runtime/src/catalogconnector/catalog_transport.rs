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

//! HTTP client for Iceberg REST catalog and `OAuth2` token requests.
//!
//! A REST catalog's `GET /v1/config` response can replace the configured
//! catalog or token endpoint. [`ConfigEndpointGuard`](super::ConfigEndpointGuard)
//! checks the replacement once, but a client resolves a host again for every
//! new connection, and a DNS server can answer with a public address for the
//! check and an internal one for the connection. This client applies the check
//! where it connects: a host that the catalog's configuration or a redirect
//! introduced is dialed only at the addresses its own resolution just found
//! public, and a redirect to an internal literal address or a well-known
//! internal name is not followed. The hosts the operator configured, and a
//! proxy, keep the system resolver unchanged, so a catalog on an internal host
//! keeps working.

use std::collections::HashSet;
use std::sync::Arc;

use http_egress::redirect_target_is_internal;
use parking_lot::RwLock;
use runtime_datafusion::url_table;
use url::Url;

use super::vended_transport::{Refused, normalized_host, public_addrs};

/// Redirects followed before a request fails, the depth of `reqwest`'s default
/// policy.
const MAX_REDIRECTS: usize = 10;

/// The hosts one catalog client reaches: the ones the operator configured, and
/// the ones introduced since, whose every resolution is checked. Clones share
/// the introduced hosts.
#[derive(Clone, Debug)]
pub(super) struct CatalogHosts {
    configured: Arc<[String]>,
    introduced: Arc<RwLock<HashSet<String>>>,
}

impl CatalogHosts {
    /// `configured` holds the catalog URL and, when set, the token endpoint.
    pub(super) fn new(configured: &[Url]) -> Self {
        Self {
            configured: configured
                .iter()
                .filter_map(Url::host_str)
                .map(normalized_host)
                .collect(),
            introduced: Arc::new(RwLock::new(HashSet::new())),
        }
    }

    fn is_configured(&self, host: &str) -> bool {
        self.configured.contains(&normalized_host(host))
    }

    /// Checks every later resolution of `host`, a host that a `GET /v1/config`
    /// response or a redirect introduced, unless the operator configured it.
    pub(super) fn introduce(&self, host: &str) {
        if !self.is_configured(host) {
            self.introduced.write().insert(normalized_host(host));
        }
    }

    /// Whether a connection to `host` may only go to public addresses.
    fn is_checked(&self, host: &str) -> bool {
        !url_table::allow_private_hosts() && self.introduced.read().contains(&normalized_host(host))
    }
}

/// Builds the client for the REST catalog of `component` (e.g.
/// `dataset 'orders'`). It shares `hosts` with the catalog's
/// [`ConfigEndpointGuard`](super::ConfigEndpointGuard).
pub(super) fn catalog_http_client(
    component: &str,
    hosts: &CatalogHosts,
) -> reqwest::Result<reqwest::Client> {
    let component: Arc<str> = Arc::from(component);
    let resolver = CatalogResolver {
        component: Arc::clone(&component),
        hosts: hosts.clone(),
    };
    let redirect_hosts = hosts.clone();
    reqwest::Client::builder()
        .dns_resolver(resolver)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            redirect_policy(&component, &redirect_hosts, attempt)
        }))
        .build()
}

/// Resolves an introduced host only to the public addresses it resolves to
/// now, so the connection goes to exactly the addresses this lookup checked.
/// Any other host resolves with the system resolver.
struct CatalogResolver {
    component: Arc<str>,
    hosts: CatalogHosts,
}

impl reqwest::dns::Resolve for CatalogResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = normalized_host(name.as_str());
        let checked = self.hosts.is_checked(&host);
        let component = Arc::clone(&self.component);
        Box::pin(async move {
            if !checked {
                let addrs = tokio::net::lookup_host((host, 0)).await?;
                return Ok(Box::new(addrs) as reqwest::dns::Addrs);
            }
            match public_addrs(host).await {
                Ok(addrs) => Ok(Box::new(addrs.into_iter()) as reqwest::dns::Addrs),
                Err(refused) => {
                    tracing::warn!("{}", catalog_request_refused_message(&component, &refused));
                    Err(Box::new(refused) as Box<dyn std::error::Error + Send + Sync>)
                }
            }
        })
    }
}

/// Follows a redirect to a host the operator configured. Refuses one to an
/// internal literal address or a well-known internal name, and checks every
/// resolution of any other host it introduces.
fn redirect_policy(
    component: &str,
    hosts: &CatalogHosts,
    attempt: reqwest::redirect::Attempt<'_>,
) -> reqwest::redirect::Action {
    if attempt.previous().len() >= MAX_REDIRECTS {
        return attempt.error("too many redirects");
    }
    let url = attempt.url();
    let Some(host) = url.host_str() else {
        return attempt.error("the redirect target has no host");
    };
    if url_table::allow_private_hosts() || hosts.is_configured(host) {
        return attempt.follow();
    }
    if redirect_target_is_internal(url) {
        let refused = Refused::internal(url.origin().ascii_serialization());
        tracing::warn!("{}", catalog_request_refused_message(component, &refused));
        return attempt.error(refused);
    }
    if let Some(url::Host::Domain(domain)) = url.host() {
        hosts.introduce(domain);
    }
    attempt.follow()
}

/// The log line for a catalog request this client does not send. `refused`
/// names only a host or an origin: the rest of a URL the catalog chose may
/// carry credentials.
#[must_use]
fn catalog_request_refused_message(component: &str, refused: &Refused) -> String {
    format!(
        "The Iceberg catalog for {component} directs catalog requests to a host that is not \
         allowed: {refused}, so the request is not sent and the catalog cannot be read. If this \
         endpoint is trusted, configure it in the Spicepod as the catalog URL or the \
         `iceberg_oauth2_server_url` parameter, or set `{}=true`. \
         See: https://spiceai.org/docs/components/data-connectors/iceberg",
        url_table::ALLOW_PRIVATE_HOSTS_ENV
    )
}
