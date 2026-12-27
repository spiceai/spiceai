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

use imap::{Client, ImapConnection, Session};
use native_tls::TlsConnector;
use parking_lot::Mutex;
use secrecy::{ExposeSecret, SecretString};
use snafu::prelude::*;
use std::{
    io::{self, Read, Write},
    net::{Shutdown, TcpStream},
    str::FromStr,
    sync::Arc,
};

use super::{ExamineMailboxSnafu, FailedToConnectSnafu};

#[derive(Debug, Copy, Clone, Default)]
pub enum ImapSSLMode {
    #[default]
    Tls,
    StartTls,
    Disabled,
    Auto,
}

impl FromStr for ImapSSLMode {
    type Err = super::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "tls" => Ok(Self::Tls),
            "starttls" => Ok(Self::StartTls),
            "disabled" => Ok(Self::Disabled),
            "auto" => Ok(Self::Auto),
            _ => Err(super::Error::InvalidSSLMode {
                ssl_mode: s.to_string(),
            }),
        }
    }
}

#[derive(Debug, Clone)]
pub enum ImapAuthModeParameter {
    OAuth,
    Plain,
}

impl FromStr for ImapAuthModeParameter {
    type Err = super::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "oauth" => Ok(Self::OAuth),
            "plain" => Ok(Self::Plain),
            _ => Err(super::Error::InvalidAuthMode {
                auth_mode: s.to_string(),
            }),
        }
    }
}

impl ImapAuthModeParameter {
    #[must_use]
    pub fn build(&self, username: SecretString, password: SecretString) -> ImapAuthMode {
        match self {
            Self::OAuth => ImapAuthMode::OAuth2 {
                user: username,
                access_token: password,
            },
            Self::Plain => ImapAuthMode::Plain { username, password },
        }
    }
}

#[derive(Debug, Clone)]
pub enum ImapAuthMode {
    OAuth2 {
        user: SecretString,
        access_token: SecretString,
    },
    Plain {
        username: SecretString,
        password: SecretString,
    },
}

impl imap::Authenticator for ImapAuthMode {
    type Response = String;
    fn process(&self, _data: &[u8]) -> Self::Response {
        match self {
            Self::OAuth2 { user, access_token } => {
                format!(
                    "user={}\x01auth=Bearer {}\x01\x01",
                    user.expose_secret(),
                    access_token.expose_secret()
                )
            }
            Self::Plain { .. } => {
                unimplemented!("Use `session.login()` instead");
            }
        }
    }
}

/// ``imap::Client`` cannot be sent between threads safely.
/// Because of this, we need a different wrapper that we can send between threads.
/// This wrapper builds new connections, and authenticates with them before returning the session.
/// This lets us close the session at the end of every query, which is good IMAP practice.
#[derive(Debug, Clone)]
pub struct ImapSession {
    auth_mode: ImapAuthMode,
    host: Arc<str>,
    port: u16,
    mailbox: Arc<str>,
    ssl_mode: ImapSSLMode,
}

impl ImapSession {
    #[must_use]
    pub fn mailbox(&self) -> Arc<str> {
        Arc::clone(&self.mailbox)
    }

    #[must_use]
    pub fn new(auth_mode: ImapAuthMode, host: Arc<str>, port: u16, mailbox: Arc<str>) -> Self {
        Self {
            auth_mode,
            host,
            port,
            mailbox,
            ssl_mode: ImapSSLMode::default(),
        }
    }

    #[must_use]
    pub fn with_ssl_mode(mut self, ssl_mode: ImapSSLMode) -> Self {
        self.ssl_mode = ssl_mode;
        self
    }

    /// Connect and log in, blocking the calling thread. `socket` can end the connection from
    /// another thread at any point.
    pub(crate) fn connect(
        &self,
        socket: &SocketHandle,
    ) -> Result<Session<Box<dyn ImapConnection>>, super::Error> {
        let client = TlsConnector::new()
            .map_err(imap::Error::from)
            .and_then(|tls| self.open(socket, &tls))
            .context(FailedToConnectSnafu)?;

        let mut session = match &self.auth_mode {
            ImapAuthMode::OAuth2 { .. } => client.authenticate("XOAUTH2", &self.auth_mode),
            ImapAuthMode::Plain { username, password } => {
                client.login(username.expose_secret(), password.expose_secret())
            }
        }
        .map_err(|source| super::Error::FailedToLogin { source: source.0 })?;

        session
            .examine(Arc::clone(&self.mailbox))
            .context(ExamineMailboxSnafu)?;

        Ok(session)
    }

    /// Connect and read the server's greeting. This does what `imap::ClientBuilder` does, which
    /// gives no access to the socket before the greeting has arrived.
    fn open(
        &self,
        socket: &SocketHandle,
        tls: &TlsConnector,
    ) -> imap::Result<Client<Box<dyn ImapConnection>>> {
        socket.check()?;
        let tcp = TcpStream::connect((self.host.as_ref(), self.port))?;
        socket.hold(&tcp)?;

        let upgrade = match self.ssl_mode {
            ImapSSLMode::Tls => false,
            ImapSSLMode::Auto => self.port != 993,
            ImapSSLMode::StartTls => true,
            ImapSSLMode::Disabled => {
                let mut client = Client::new(Box::new(tcp) as Box<dyn ImapConnection>);
                client.read_greeting()?;
                return Ok(client);
            }
        };
        if !upgrade {
            let stream = tls.connect(&self.host, tcp)?;
            let mut client = Client::new(Box::new(stream) as Box<dyn ImapConnection>);
            client.read_greeting()?;
            return Ok(client);
        }

        let mut client = Client::new(tcp);
        client.read_greeting()?;
        let stream: Box<dyn ImapConnection> = if client.capabilities()?.has_str("STARTTLS") {
            let mut tcp = client.into_inner()?;
            start_tls(&mut tcp)?;
            Box::new(tls.connect(&self.host, tcp)?)
        } else if matches!(self.ssl_mode, ImapSSLMode::StartTls) {
            return Err(imap::Error::StartTlsNotAvailable);
        } else {
            Box::new(client.into_inner()?)
        };
        let mut client = Client::new(stream);
        client.greeting_read = true;
        Ok(client)
    }
}

/// Ask the server to start TLS. Reads no further than its answer, so what follows it can only be
/// read as part of the TLS handshake.
fn start_tls(tcp: &mut TcpStream) -> imap::Result<()> {
    tcp.write_all(b"s1 STARTTLS\r\n")?;
    loop {
        let mut line = Vec::new();
        while !line.ends_with(b"\n") {
            let mut byte = [0];
            tcp.read_exact(&mut byte)?;
            line.push(byte[0].to_ascii_lowercase());
        }
        if line.starts_with(b"s1 ok") {
            return Ok(());
        }
        if !line.starts_with(b"* ") {
            return Err(imap::Error::StartTlsNotAvailable);
        }
    }
}

/// The socket of a connection that another thread is blocked on.
#[derive(Debug, Clone, Default)]
pub(crate) struct SocketHandle(Arc<Mutex<Socket>>);

#[derive(Debug, Default)]
enum Socket {
    #[default]
    NotOpen,
    Open(TcpStream),
    Closed,
}

impl SocketHandle {
    /// Closes the socket when dropped, which ends every read and write on it, and any later
    /// attempt to open it.
    pub(crate) fn close_on_drop(&self) -> CloseOnDrop {
        CloseOnDrop(self.clone())
    }

    fn check(&self) -> io::Result<()> {
        match *self.0.lock() {
            Socket::Closed => Err(io::ErrorKind::ConnectionAborted.into()),
            Socket::NotOpen | Socket::Open(_) => Ok(()),
        }
    }

    fn hold(&self, stream: &TcpStream) -> io::Result<()> {
        let stream = stream.try_clone()?;
        let mut socket = self.0.lock();
        if matches!(*socket, Socket::Closed) {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        *socket = Socket::Open(stream);
        Ok(())
    }
}

pub(crate) struct CloseOnDrop(SocketHandle);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        if let Socket::Open(stream) = std::mem::replace(&mut *self.0.0.lock(), Socket::Closed) {
            // Fails only when the connection has already ended.
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use native_tls::{Certificate, Identity, TlsAcceptor};
    use std::{
        io::{BufRead, BufReader},
        net::TcpListener,
        sync::mpsc,
        time::Duration,
    };

    fn session(port: u16, mode: ImapSSLMode) -> ImapSession {
        let auth = ImapAuthMode::Plain {
            username: SecretString::from("ann"),
            password: SecretString::from("pw"),
        };
        ImapSession::new(auth, "localhost".into(), port, "INBOX".into()).with_ssl_mode(mode)
    }

    fn listen() -> (TcpListener, u16) {
        let listener = TcpListener::bind("localhost:0").expect("a free port");
        let port = listener.local_addr().expect("a bound address").port();
        (listener, port)
    }

    /// A certificate for `localhost` that signs itself.
    fn certificate() -> (Identity, Certificate) {
        // macOS imports an RSA key in PKCS#8, and no other kind.
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_RSA_SHA256).expect("a key");
        let mut params =
            rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("valid names");
        // macOS refuses a server certificate valid for longer than 825 days.
        let now = std::time::SystemTime::now();
        params.not_before = (now - Duration::from_hours(24)).into();
        params.not_after = (now + Duration::from_hours(24 * 30)).into();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let certificate = params.self_signed(&key).expect("a certificate");
        (
            Identity::from_pkcs8(certificate.pem().as_bytes(), key.serialize_pem().as_bytes())
                .expect("an identity"),
            Certificate::from_pem(certificate.pem().as_bytes()).expect("a root"),
        )
    }

    /// Answers one connection: a greeting, then every command until the client leaves.
    fn answer(stream: impl Read + Write, greet: bool, capabilities: &str) -> io::Result<()> {
        let mut stream = BufReader::new(stream);
        if greet {
            stream.get_mut().write_all(b"* OK ready\r\n")?;
        }
        let mut line = String::new();
        while stream.read_line(&mut line)? > 0 {
            let tag = line.split(' ').next().unwrap_or_default().to_string();
            let reply = format!("* CAPABILITY IMAP4rev1 {capabilities}\r\n{tag} OK done\r\n");
            stream.get_mut().write_all(reply.as_bytes())?;
            if line.contains("STARTTLS") {
                return Ok(());
            }
            line.clear();
        }
        Ok(())
    }

    /// Opens a connection in `mode` to a server that speaks TLS from the start, after
    /// `STARTTLS`, or never, and runs one command over it.
    fn open(mode: ImapSSLMode, server: &'static str, trusted: bool) -> imap::Result<()> {
        let (identity, root) = certificate();
        let (listener, port) = listen();
        std::thread::spawn(move || -> io::Result<()> {
            let (tcp, _) = listener.accept()?;
            let acceptor = TlsAcceptor::new(identity).expect("an acceptor");
            match server {
                "plain" => answer(tcp, true, ""),
                "starttls" => {
                    answer(tcp.try_clone()?, true, "STARTTLS")?;
                    acceptor
                        .accept(tcp)
                        .map_or(Ok(()), |tls| answer(tls, false, ""))
                }
                _ => acceptor
                    .accept(tcp)
                    .map_or(Ok(()), |tls| answer(tls, true, "")),
            }
        });
        let mut tls = TlsConnector::builder();
        if trusted {
            tls.add_root_certificate(root);
        }
        let tls = tls.build().expect("a connector");
        let mut client = session(port, mode).open(&SocketHandle::default(), &tls)?;
        client.capabilities().map(|_| ())
    }

    #[test]
    fn each_mode_uses_tls_as_it_says() {
        for (mode, server) in [
            (ImapSSLMode::Tls, "tls"),
            (ImapSSLMode::StartTls, "starttls"),
            (ImapSSLMode::Auto, "starttls"),
        ] {
            open(mode, server, true).unwrap_or_else(|e| panic!("{mode:?}: {e}"));
            assert!(
                matches!(
                    open(mode, server, false),
                    Err(imap::Error::TlsHandshake(_) | imap::Error::Tls(_))
                ),
                "{mode:?} accepted a certificate nothing vouches for"
            );
        }
        for mode in [ImapSSLMode::Auto, ImapSSLMode::Disabled] {
            open(mode, "plain", false).unwrap_or_else(|e| panic!("{mode:?}: {e}"));
        }
        assert!(matches!(
            open(ImapSSLMode::StartTls, "plain", true),
            Err(imap::Error::StartTlsNotAvailable)
        ));
    }

    #[test]
    fn dropping_the_guard_ends_a_connection_the_server_does_not_answer() {
        for mode in [
            ImapSSLMode::Disabled,
            ImapSSLMode::StartTls,
            ImapSSLMode::Tls,
        ] {
            let (listener, port) = listen();
            let socket = SocketHandle::default();
            let guard = socket.close_on_drop();
            let (done, result) = mpsc::channel();
            std::thread::spawn(move || {
                let _ = done.send(session(port, mode).connect(&socket).is_err());
            });
            let (mut peer, _) = listener.accept().expect("a connection");
            assert_eq!(
                result.recv_timeout(Duration::from_millis(300)),
                Err(mpsc::RecvTimeoutError::Timeout),
                "{mode:?} did not wait for the server"
            );
            drop(guard);
            assert_eq!(
                result.recv_timeout(Duration::from_secs(10)),
                Ok(true),
                "{mode:?}"
            );
            // The server sees the connection end.
            peer.read_to_end(&mut Vec::new()).expect("the end");
        }
    }

    #[test]
    fn a_connection_whose_guard_is_gone_is_never_opened() {
        let (listener, port) = listen();
        listener.set_nonblocking(true).expect("nonblocking");
        let socket = SocketHandle::default();
        drop(socket.close_on_drop());
        session(port, ImapSSLMode::Disabled)
            .connect(&socket)
            .map(drop)
            .expect_err("the query is gone");
        assert!(
            listener
                .accept()
                .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
        );
    }
}
