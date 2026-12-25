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

//! An HTTP proxy in front of an object store that fails the requests for some
//! of its objects and forwards every other, so `spiced` loses one object, such
//! as the head of a dataset's log, while its leases and data files keep
//! working.
//!
//! A [`Fault`] counts the PUTs to the objects it matches and starts at the one
//! after the first `after`. From then on every PUT to them is answered with an
//! error, either without reaching the store ([`Writes::Refused`]) or after the
//! store applied it ([`Writes::Lost`]), and so is every read of them, so
//! `spiced` cannot learn which it was.

use std::sync::Arc;

use anyhow::{Context, Result};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, HeaderName, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use parking_lot::Mutex;

/// What happens to a failed PUT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Writes {
    /// It never reaches the store.
    Refused,
    /// The store applies it, and its response is lost.
    Lost,
}

#[derive(Debug, Clone)]
pub struct Fault {
    /// The bucket whose objects it matches: one instance's own.
    pub bucket: String,
    /// The keys it matches contain this and end with `suffix`.
    pub contains: String,
    pub suffix: String,
    pub writes: Writes,
    /// How many PUTs to the matched objects are forwarded first.
    pub after: u64,
    /// The PUTs to the matched objects so far.
    seen: u64,
    /// Whether a PUT failed as `writes` says: for [`Writes::Lost`], one the
    /// store applied.
    applied: bool,
}

impl Fault {
    pub fn new(bucket: &str, contains: &str, suffix: &str, writes: Writes, after: u64) -> Self {
        Self {
            bucket: bucket.into(),
            contains: contains.into(),
            suffix: suffix.into(),
            writes,
            after,
            seen: 0,
            applied: false,
        }
    }

    /// Whether it matches the object at `path`, `/<bucket>/<key>`.
    fn matches(&self, path: &str) -> bool {
        path.strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .is_some_and(|(bucket, key)| {
                bucket == self.bucket && key.contains(&self.contains) && key.ends_with(&self.suffix)
            })
    }

    /// What to do with a request it matches: `None` forwards it.
    fn fail(&mut self, method: &Method) -> Option<Writes> {
        if method == Method::PUT {
            self.seen += 1;
            let failed = self.seen > self.after;
            self.applied |= failed && self.writes == Writes::Refused;
            failed.then_some(self.writes)
        } else {
            (self.seen > self.after).then_some(Writes::Refused)
        }
    }
}

struct Shared {
    client: reqwest::Client,
    /// The store's own endpoint.
    store: String,
    /// At most one fault a bucket.
    faults: Mutex<Vec<Fault>>,
}

pub struct StoreFaults {
    port: u16,
    shared: Arc<Shared>,
    server: tokio::task::JoinHandle<()>,
}

impl StoreFaults {
    /// Starts the proxy in front of the store at `store`, with no fault.
    pub async fn start(store: String) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("Failed to bind the store fault proxy")?;
        let port = listener.local_addr()?.port();
        let shared = Arc::new(Shared {
            client: reqwest::Client::builder().no_proxy().build()?,
            store,
            faults: Mutex::default(),
        });
        let app = axum::Router::new()
            .fallback(forward)
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(Arc::clone(&shared));
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            port,
            shared,
            server,
        })
    }

    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Applies `fault` in place of its bucket's earlier one.
    pub fn set(&self, fault: Fault) {
        let mut faults = self.shared.faults.lock();
        faults.retain(|other| other.bucket != fault.bucket);
        faults.push(fault);
    }

    /// Forwards every request for `bucket` again. Returns whether its fault
    /// failed a PUT as it says, so a script whose fault never applied can tell.
    pub fn clear(&self, bucket: &str) -> bool {
        let mut faults = self.shared.faults.lock();
        let applied = faults
            .iter()
            .any(|fault| fault.bucket == bucket && fault.applied);
        faults.retain(|fault| fault.bucket != bucket);
        applied
    }
}

impl Drop for StoreFaults {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn unavailable(why: impl Into<String>) -> Response {
    (StatusCode::SERVICE_UNAVAILABLE, why.into()).into_response()
}

/// Whether a header describes one connection, not the request or response.
fn hop_by_hop(name: &HeaderName) -> bool {
    [
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
        header::TE,
        header::TRAILER,
    ]
    .contains(name)
        || name.as_str() == "keep-alive"
}

async fn forward(
    State(shared): State<Arc<Shared>>,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    body: Bytes,
) -> Response {
    let fault = shared
        .faults
        .lock()
        .iter_mut()
        .find(|fault| fault.matches(uri.path()))
        .and_then(|fault| fault.fail(&method));
    if fault == Some(Writes::Refused) {
        return unavailable("store fault: the request did not reach the store");
    }
    let url = format!(
        "{}{}",
        shared.store,
        uri.path_and_query().map_or("/", |path| path.as_str())
    );
    // `Host` goes on as it came: the request's signature covers it.
    for name in headers.keys().cloned().collect::<Vec<_>>() {
        if hop_by_hop(&name) {
            headers.remove(name);
        }
    }
    let sent = shared
        .client
        .request(method, url)
        .headers(headers)
        .body(body)
        .send()
        .await;
    let answer = match sent {
        Ok(answer) => answer,
        Err(error) => return unavailable(format!("the store did not answer: {error}")),
    };
    let status = answer.status();
    let mut headers = answer.headers().clone();
    let body = match answer.bytes().await {
        Ok(body) => body,
        Err(error) => return unavailable(format!("the store's answer was cut short: {error}")),
    };
    if fault == Some(Writes::Lost) {
        if status.is_success()
            && let Some(fault) = shared
                .faults
                .lock()
                .iter_mut()
                .find(|fault| fault.matches(uri.path()))
        {
            fault.applied = true;
        }
        return unavailable("store fault: the response was lost");
    }
    for name in headers.keys().cloned().collect::<Vec<_>>() {
        if hop_by_hop(&name) {
            headers.remove(name);
        }
    }
    (status, headers, body).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The PUTs a stub store received, by path.
    type Received = Arc<Mutex<Vec<String>>>;

    /// A stub store that records PUTs and answers every request `stored`, with
    /// `status`.
    async fn stub(status: StatusCode) -> (String, Received) {
        let received = Received::default();
        let state = Arc::clone(&received);
        let app = axum::Router::new().fallback(move |method: Method, uri: Uri| async move {
            if method == Method::PUT {
                state.lock().push(uri.path().to_string());
            }
            (status, "stored")
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the stub");
        let endpoint = format!("http://{}", listener.local_addr().expect("address"));
        tokio::spawn(async move { axum::serve(listener, app).await });
        (endpoint, received)
    }

    async fn send(proxy: &StoreFaults, method: Method, path: &str) -> u16 {
        reqwest::Client::new()
            .request(method, format!("{}{path}", proxy.endpoint()))
            .body("x")
            .send()
            .await
            .expect("an answer")
            .status()
            .as_u16()
    }

    /// One fault fails only the matched objects of its own bucket, only from
    /// the PUT after the first `after`, and the store has the PUT exactly when
    /// the fault loses its response.
    #[tokio::test]
    async fn a_fault_fails_only_its_objects_from_the_nth_write_on() {
        const HEAD: &str = "/b1/datasets/items-1/head";
        for (writes, landed) in [(Writes::Refused, false), (Writes::Lost, true)] {
            let (store, received) = stub(StatusCode::OK).await;
            let proxy = StoreFaults::start(store).await.expect("start");
            proxy.set(Fault::new("b1", "/items-", "/head", writes, 1));

            assert_eq!(send(&proxy, Method::GET, HEAD).await, 200);
            assert_eq!(send(&proxy, Method::PUT, HEAD).await, 200);
            assert_eq!(send(&proxy, Method::GET, HEAD).await, 200);
            assert_eq!(send(&proxy, Method::PUT, HEAD).await, 503);
            assert_eq!(send(&proxy, Method::GET, HEAD).await, 503);
            for other in [
                "/b1/datasets/items-1/leases/writer.json",
                "/b1/datasets/orders-1/head",
                "/b2/datasets/items-1/head",
            ] {
                assert_eq!(send(&proxy, Method::PUT, other).await, 200, "{other}");
            }
            let heads = received.lock().iter().filter(|path| *path == HEAD).count();
            assert_eq!(heads, if landed { 2 } else { 1 }, "{writes:?}");

            assert!(proxy.clear("b1"), "the fault failed a PUT");
            assert_eq!(send(&proxy, Method::PUT, HEAD).await, 200);
            assert!(!proxy.clear("b1"), "no fault is left");
        }
    }

    /// A PUT the store rejected did not land, so losing its response is not
    /// the fault the script asked for.
    #[tokio::test]
    async fn a_rejected_write_is_not_a_lost_one() {
        let (store, _) = stub(StatusCode::PRECONDITION_FAILED).await;
        let proxy = StoreFaults::start(store).await.expect("start");
        proxy.set(Fault::new("b1", "/items-", "/head", Writes::Lost, 0));
        assert_eq!(
            send(&proxy, Method::PUT, "/b1/datasets/items-1/head").await,
            503
        );
        assert!(!proxy.clear("b1"), "the store applied no PUT");
    }
}
