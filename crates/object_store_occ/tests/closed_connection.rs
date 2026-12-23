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

//! The conditional-write probe over real connections to an S3 server that closes
//! one after each `412 Precondition Failed`, as `MinIO` does, without announcing it.
//! The S3 client then sends its next request on a dead connection.
//! Regression test for #17562.

#![expect(clippy::expect_used, reason = "test helpers fail loudly on setup")]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use object_store_occ::headlog::{Error, HeadLog, HeadLogConfig, Writer};
use object_store_occ::probe_conditional_writes_with_error;
use object_store_sim::{Op, fault::FaultStore};
use parking_lot::Mutex;

/// An S3 server on loopback, reduced to what the probe and a head log request.
#[derive(Default)]
struct Server {
    objects: Mutex<HashMap<String, (usize, Vec<u8>)>>,
    writes: AtomicUsize,
    /// Requests that arrived on a connection the server had given up on.
    cut: AtomicUsize,
}

impl Server {
    fn start() -> (Arc<Self>, Arc<dyn ObjectStore>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("loopback port");
        let address = listener.local_addr().expect("bound address");
        let server = Arc::new(Self::default());
        let accepting = Arc::clone(&server);
        std::thread::spawn(move || {
            for connection in listener.incoming().flatten() {
                let server = Arc::clone(&accepting);
                std::thread::spawn(move || server.serve(connection));
            }
        });
        let store = AmazonS3Builder::new()
            .with_endpoint(format!("http://{address}"))
            .with_allow_http(true)
            .with_bucket_name("bucket")
            .with_region("us-east-1")
            .with_access_key_id("key")
            .with_secret_access_key("secret")
            .build()
            .expect("S3 client");
        (server, Arc::new(store))
    }

    /// Answers requests until one is refused with a 412. The connection then closes
    /// when the next request arrives on it, with that request unread, so the kernel
    /// resets it: a client that reuses the connection always loses the race that
    /// closing right after the 412 leaves to timing.
    fn serve(&self, connection: TcpStream) -> Option<()> {
        let mut writer = connection.try_clone().ok()?;
        let mut reader = BufReader::new(connection);
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).ok().filter(|read| *read > 0)?;
            let mut words = line.split_whitespace();
            let (method, target) = (words.next()?.to_string(), words.next()?.to_string());
            let mut headers = HashMap::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).ok()?;
                let Some((name, value)) = line.trim_end().split_once(':') else {
                    break;
                };
                headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
            }
            let length = headers
                .get("content-length")
                .map_or(0, |length| length.parse().expect("content length"));
            let mut body = vec![0; length];
            reader.read_exact(&mut body).ok()?;

            let (status, version, answer) = self.answer(&method, &target, &headers, body);
            let etag = version.map_or_else(String::new, |version| {
                format!("ETag: \"{version}\"\r\nLast-Modified: Thu, 01 Jan 2026 00:00:00 GMT\r\n")
            });
            let head = format!(
                "HTTP/1.1 {status}\r\n{etag}Content-Length: {}\r\n\r\n",
                answer.len()
            );
            writer
                .write_all(&[head.as_bytes(), &answer].concat())
                .ok()?;
            if status.starts_with("412") {
                let mut next = [0; 1];
                if reader.get_ref().peek(&mut next).ok()? > 0 {
                    self.cut.fetch_add(1, Ordering::SeqCst);
                }
                return None;
            }
        }
    }

    fn answer(
        &self,
        method: &str,
        target: &str,
        headers: &HashMap<String, String>,
        body: Vec<u8>,
    ) -> (&'static str, Option<usize>, Vec<u8>) {
        let mut objects = self.objects.lock();
        let current = objects.get(target).cloned();
        match method {
            "PUT" => {
                let at = |version: &String| {
                    current
                        .as_ref()
                        .is_some_and(|(current, _)| *version == format!("\"{current}\""))
                };
                if (headers.contains_key("if-none-match") && current.is_some())
                    || headers.get("if-match").is_some_and(|version| !at(version))
                {
                    return ("412 Precondition Failed", None, Vec::new());
                }
                let version = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
                objects.insert(target.to_string(), (version, body));
                ("200 OK", Some(version), Vec::new())
            }
            "GET" => match current {
                Some((version, body)) => ("200 OK", Some(version), body),
                None => ("404 Not Found", None, Vec::new()),
            },
            // A bulk delete.
            "POST" => ("200 OK", None, b"<DeleteResult></DeleteResult>".to_vec()),
            _ => ("501 Not Implemented", None, Vec::new()),
        }
    }
}

/// The client reports a conditional write on a closed connection as failed, which is
/// what the probe has to get past.
#[tokio::test]
async fn a_conditional_write_after_a_refusal_loses_its_connection() {
    let (server, store) = Server::start();
    let path = Path::from("object");
    let create = || store.put_opts(&path, "body".into(), PutOptions::from(PutMode::Create));
    create().await.expect("created");
    assert!(matches!(
        create().await,
        Err(object_store::Error::AlreadyExists { .. })
    ));
    let error = create().await.expect_err("the connection is closed");
    assert!(
        matches!(error, object_store::Error::Generic { .. }),
        "{error:?}"
    );
    assert_eq!(server.cut.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_probe_gets_past_connections_closed_after_a_refusal() {
    let (server, store) = Server::start();
    let (support, error) =
        probe_conditional_writes_with_error(store.as_ref(), &Path::from("state")).await;
    assert!(support.is_enforced(), "{support:?}");
    assert!(error.is_none(), "{error:?}");
    // The update after the refused create met a closed connection.
    assert!(server.cut.load(Ordering::SeqCst) >= 1);
}

/// Two logs in one store, opened side by side through one client, so each meets the
/// connections the other's probe left closed in the shared pool.
#[tokio::test]
async fn logs_open_side_by_side_over_closed_connections() {
    let (server, store) = Server::start();
    let config = HeadLogConfig::default();
    let open = |name: &'static str| {
        let store = Arc::clone(&store);
        async move {
            let prefix = Path::from(name);
            HeadLog::create(Arc::clone(&store), prefix.clone(), config)
                .await
                .expect("log is created");
            Writer::take_over(store, prefix, config, 1)
                .await
                .expect("log is taken over");
        }
    };
    tokio::join!(open("orders"), open("items"));
    assert!(server.cut.load(Ordering::SeqCst) >= 4);
    for name in ["orders", "items"] {
        store
            .get(&Path::from(format!("{name}/head")))
            .await
            .expect("the log's head exists");
    }
}

/// A probe that could not tell keeps the store's error, so a caller can see that the
/// store was unreachable rather than unsuitable.
#[tokio::test]
async fn an_unreachable_store_is_unconfirmed_not_unsuitable() {
    let store = Arc::new(FaultStore::new(Arc::new(
        object_store::memory::InMemory::new(),
    )));
    store.fail_while(Op::Create, |_| true);
    let error = HeadLog::create(store, Path::from("log"), HeadLogConfig::default())
        .await
        .expect_err("no request succeeds");
    assert!(
        matches!(
            error,
            Error::UnconfirmedStore {
                source: object_store::Error::Generic { .. },
                ..
            }
        ),
        "{error:?}"
    );
}
