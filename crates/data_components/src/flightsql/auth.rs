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

//! Bearer-token authentication against a Flight SQL server.
//!
//! A Flight SQL server that authenticates with a username and password issues a bearer
//! token from its `Handshake` RPC, and the client sends that token on every later call.
//! The token is server-side state: a Spice server issues a session ID that lives in an
//! in-memory session store, so the token stops being valid when the server restarts, or
//! when the session expires or is evicted. Other servers expire their tokens too.
//!
//! [`FlightSqlAuth`] keeps the credentials next to the current token, so that a call the
//! server rejects as `Unauthenticated` can log in again and retry instead of failing until
//! the dataset is recreated.

use arrow_flight::error::FlightError;
use secrecy::{ExposeSecret, SecretString};
use tonic::Code;

use super::FlightSqlClient;

struct Credentials {
    username: String,
    password: SecretString,
}

/// The credentials and current bearer token for one Flight SQL server, shared by every
/// table and scan of a dataset.
pub struct FlightSqlAuth {
    credentials: Option<Credentials>,
    token: parking_lot::RwLock<Option<String>>,
    /// Serializes logins, so that concurrent calls rejected with the same token log in once.
    login: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for FlightSqlAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightSqlAuth")
            .field(
                "username",
                &self.credentials.as_ref().map(|c| c.username.as_str()),
            )
            .field("token", &self.token.read().as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

impl Default for FlightSqlAuth {
    fn default() -> Self {
        Self::none()
    }
}

impl FlightSqlAuth {
    /// No credentials: calls carry whatever token the client already has, and a rejected
    /// call is not retried.
    #[must_use]
    pub fn none() -> Self {
        Self {
            credentials: None,
            token: parking_lot::RwLock::new(None),
            login: tokio::sync::Mutex::new(()),
        }
    }

    /// Logs in to the server `client` is connected to and keeps the credentials, so that a
    /// rejected token can be replaced by logging in again.
    ///
    /// # Errors
    ///
    /// Returns the error of the `Handshake` call.
    pub async fn login(
        client: &FlightSqlClient,
        username: &str,
        password: SecretString,
    ) -> Result<Self, FlightError> {
        let auth = Self {
            credentials: Some(Credentials {
                username: username.to_string(),
                password,
            }),
            token: parking_lot::RwLock::new(None),
            login: tokio::sync::Mutex::new(()),
        };
        auth.handshake(client).await?;
        Ok(auth)
    }

    /// The bearer token the server issued on the last login, if it issued one.
    #[must_use]
    pub fn token(&self) -> Option<String> {
        self.token.read().clone()
    }

    /// Sets the current bearer token on `client`. Leaves the client unchanged when there is
    /// no token.
    pub fn apply(&self, client: &mut FlightSqlClient) {
        if let Some(token) = self.token() {
            client.set_token(token);
        }
    }

    /// Replaces `rejected`, the token a call was sent with and the server rejected as
    /// `Unauthenticated`, by logging in again. Returns whether the call should be retried
    /// with [`Self::apply`]: `false` when there are no credentials to log in with.
    ///
    /// When a concurrent caller has already replaced `rejected`, returns `true` without
    /// logging in again.
    ///
    /// # Errors
    ///
    /// Returns the error of the `Handshake` call.
    pub async fn renew(
        &self,
        client: &FlightSqlClient,
        rejected: Option<&str>,
    ) -> Result<bool, FlightError> {
        if self.credentials.is_none() {
            return Ok(false);
        }
        let _login = self.login.lock().await;
        if self.token.read().as_deref() != rejected {
            return Ok(true);
        }
        self.handshake(client).await?;
        tracing::debug!("Logged in to the Flight SQL server again after it rejected the token");
        Ok(true)
    }

    async fn handshake(&self, client: &FlightSqlClient) -> Result<(), FlightError> {
        let Some(credentials) = &self.credentials else {
            return Ok(());
        };
        let mut client = client.clone();
        client.clear_token();
        client
            .handshake(&credentials.username, credentials.password.expose_secret())
            .await?;
        *self.token.write() = client.token().cloned();
        Ok(())
    }
}

/// Whether the server rejected the call's credentials.
#[must_use]
pub fn is_unauthenticated(error: &FlightError) -> bool {
    matches!(error, FlightError::Tonic(status) if status.code() == Code::Unauthenticated)
}
