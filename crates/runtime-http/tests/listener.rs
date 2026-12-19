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

//! Waiting for one of the runtime's servers to accept connections before a test
//! connects to it.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use tokio::net::TcpStream;

/// How long [`wait_for_listener`] waits for a server to accept a connection.
const LISTENER_DEADLINE: Duration = Duration::from_secs(10);

/// Waits until a TCP connection to `127.0.0.1:{port}` succeeds, for up to ten
/// seconds, and returns the last connection error if none does.
///
/// HTTP `/health` answering does not mean Flight accepts connections: the servers
/// start concurrently, and without TLS the runtime logs `Spice Runtime Flight
/// listening` before tonic binds the port. A Flight client that connects in that
/// window gets `Connection refused` from `127.0.0.1`, which tonic reports as
/// `Address family not supported by protocol` when `localhost` also resolves to
/// `::1` on a host without IPv6.
pub(crate) async fn wait_for_listener(port: u16) -> anyhow::Result<()> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let start = Instant::now();
    loop {
        let attempt =
            tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(address)).await;
        match attempt
            .map_err(anyhow::Error::from)
            .and_then(|r| r.map_err(Into::into))
        {
            Ok(_) => return Ok(()),
            Err(e) if start.elapsed() >= LISTENER_DEADLINE => {
                anyhow::bail!(
                    "Nothing accepted a connection on {address} within {LISTENER_DEADLINE:?}: {e}"
                );
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}
