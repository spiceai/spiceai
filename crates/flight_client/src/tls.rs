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

use base64::{Engine as _, engine::general_purpose};
use hyper_util::client::legacy::connect::{HttpConnector, dns::Name};
use sha2::{Digest, Sha256};
use snafu::prelude::*;
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Identity};
use url::Url;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to load all system TLS certificates: {errors:?}"))]
    FailedToLoadCerts {
        errors: Vec<rustls_native_certs::Error>,
    },

    #[snafu(display("Unable to convert PEMs to string: {source}"))]
    FailedToConvertPems { source: std::string::FromUtf8Error },

    #[snafu(display("Unable to connect to endpoint: {source}"))]
    UnableToConnectToEndpoint { source: tonic::transport::Error },

    #[snafu(display(
        "Unable to connect to endpoint '{endpoint}': it uses TLS but names no valid host. Use a URL such as `grpc+tls://host:port`."
    ))]
    InvalidTlsEndpoint { endpoint: String },

    #[snafu(display("IO error: {source}"))]
    Io { source: std::io::Error },

    #[snafu(display("CA certificate file not found: {path}"))]
    CaCertificateFileNotFound { path: String },

    #[snafu(display("Failed to read CA certificate file '{path}': {source}"))]
    FailedToReadCaCertificate {
        path: String,
        source: std::io::Error,
    },

    #[snafu(display("Client certificate file not found: {path}"))]
    ClientCertificateFileNotFound { path: String },

    #[snafu(display("Failed to read client certificate file '{path}': {source}"))]
    FailedToReadClientCertificate {
        path: String,
        source: std::io::Error,
    },

    #[snafu(display("Client key file not found: {path}"))]
    ClientKeyFileNotFound { path: String },

    #[snafu(display("Failed to read client key file '{path}': {source}"))]
    FailedToReadClientKey {
        path: String,
        source: std::io::Error,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// # Errors
///
/// Will return `Err` if:
///     - `rustls_native_certs` could not load native certificates.
///     - It couldn't convert the PEMs to a string.
pub fn system_tls_certificate() -> Result<tonic::transport::Certificate> {
    // Load root certificates found in the platform's native certificate store.
    let cert_result = rustls_native_certs::load_native_certs();
    if !cert_result.errors.is_empty() {
        return Err(Error::FailedToLoadCerts {
            errors: cert_result.errors,
        });
    }

    let mut pem = Vec::new();
    for cert in cert_result.certs {
        pem.write_all(b"-----BEGIN CERTIFICATE-----\n")
            .context(IoSnafu)?;
        pem.write_all(general_purpose::STANDARD.encode(cert.as_ref()).as_bytes())
            .context(IoSnafu)?;
        pem.write_all(b"\n-----END CERTIFICATE-----\n")
            .context(IoSnafu)?;
    }

    Ok(tonic::transport::Certificate::from_pem(pem))
}

/// Loads a CA certificate from a file path.
///
/// The certificate file should be in PEM format.
///
/// # Errors
///
/// Will return `Err` if:
///     - The file does not exist.
///     - The file could not be read.
pub async fn load_ca_certificate_from_file(path: &Path) -> Result<tonic::transport::Certificate> {
    if !path.exists() {
        return Err(Error::CaCertificateFileNotFound {
            path: path.display().to_string(),
        });
    }

    let pem = tokio::fs::read(path)
        .await
        .context(FailedToReadCaCertificateSnafu {
            path: path.display().to_string(),
        })?;

    Ok(tonic::transport::Certificate::from_pem(pem))
}

/// TLS endpoint information extracted from a URL.
struct TlsEndpointInfo {
    /// The endpoint URL normalized for tonic (using https:// scheme).
    normalized_url: String,
    /// The hostname for TLS certificate verification.
    domain_name: String,
}

/// The schemes that ask for a TLS connection, compared without regard to case.
const TLS_SCHEMES: [&str; 2] = ["https", "grpc+tls"];

/// Whether a channel to `endpoint_str` connects with TLS.
///
/// The scheme decides, compared without regard to case as URI schemes are, so `GRPC+TLS://` and
/// `HTTPS://` connect with TLS like their lower-case forms. Every channel this module builds makes
/// the same decision: one to an endpoint this returns `true` for is encrypted, or is not built.
#[must_use]
pub fn uses_tls(endpoint_str: &str) -> bool {
    endpoint_str.split_once("://").is_some_and(|(scheme, _)| {
        TLS_SCHEMES
            .iter()
            .any(|tls_scheme| scheme.eq_ignore_ascii_case(tls_scheme))
    })
}

/// Extracts TLS endpoint information from a URL.
///
/// Handles the `https://` and `grpc+tls://` schemes, in any case. The scheme is normalized to
/// `https://` since tonic's `Endpoint` only recognizes standard HTTP schemes.
///
/// Returns `Ok(None)` if the URL doesn't use a TLS scheme.
///
/// # Errors
///
/// Will return `Err` if the URL uses a TLS scheme but names no host, so a channel to it is never
/// built without TLS.
fn extract_tls_endpoint_info(endpoint_str: &str) -> Result<Option<TlsEndpointInfo>> {
    if !uses_tls(endpoint_str) {
        return Ok(None);
    }
    let Some((_, rest)) = endpoint_str.split_once("://") else {
        return Ok(None);
    };
    let normalized_url = format!("https://{rest}");
    let domain_name = Url::parse(&normalized_url)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .context(InvalidTlsEndpointSnafu {
            endpoint: endpoint_str,
        })?;
    Ok(Some(TlsEndpointInfo {
        normalized_url,
        domain_name,
    }))
}

/// Source material for a client TLS identity (cert + key pair).
///
/// File-based identities are read from disk at channel-creation time.
/// Inline identities carry the PEM bytes directly — useful when the
/// material comes from a secret store or environment variable rather
/// than from on-disk files.
#[derive(Debug, Clone)]
pub enum ClientIdentity {
    /// Load the cert chain and private key from PEM files on disk.
    FromFiles {
        /// Path to the PEM-encoded client certificate chain.
        cert_path: PathBuf,
        /// Path to the PEM-encoded private key.
        key_path: PathBuf,
    },
    /// Use inline PEM bytes directly.
    FromPem {
        /// PEM-encoded client certificate chain.
        cert_pem: Vec<u8>,
        /// PEM-encoded private key.
        key_pem: Vec<u8>,
    },
}

/// TLS configuration options for an outbound Flight channel.
///
/// All fields are optional. When all are `None`, the channel uses system
/// roots for server verification and presents no client certificate.
#[derive(Debug, Clone, Default)]
pub struct ClientTlsOptions {
    /// Path to a PEM CA bundle used to verify the upstream server
    /// certificate. When `None`, falls back to the platform native trust
    /// store via [`system_tls_certificate`].
    pub ca_certificate_path: Option<PathBuf>,
    /// Optional client identity (cert + key) to present during the TLS
    /// handshake for mutual TLS.
    pub client_identity: Option<ClientIdentity>,
}

impl ClientTlsOptions {
    /// Convenience constructor that mirrors the legacy
    /// [`new_tls_flight_channel`] entry point.
    #[must_use]
    pub fn ca_only(ca_certificate_path: Option<PathBuf>) -> Self {
        Self {
            ca_certificate_path,
            client_identity: None,
        }
    }

    /// Returns true when a client identity (cert + key) has been set.
    #[must_use]
    pub fn has_client_identity(&self) -> bool {
        self.client_identity.is_some()
    }
}

async fn resolve_client_identity(identity: &ClientIdentity) -> Result<(Identity, [u8; 32])> {
    let (cert, key) = match identity {
        ClientIdentity::FromFiles {
            cert_path,
            key_path,
        } => {
            if !cert_path.exists() {
                return Err(Error::ClientCertificateFileNotFound {
                    path: cert_path.display().to_string(),
                });
            }
            if !key_path.exists() {
                return Err(Error::ClientKeyFileNotFound {
                    path: key_path.display().to_string(),
                });
            }
            let cert =
                tokio::fs::read(cert_path)
                    .await
                    .context(FailedToReadClientCertificateSnafu {
                        path: cert_path.display().to_string(),
                    })?;
            let key = tokio::fs::read(key_path)
                .await
                .context(FailedToReadClientKeySnafu {
                    path: key_path.display().to_string(),
                })?;
            (cert, key)
        }
        ClientIdentity::FromPem { cert_pem, key_pem } => (cert_pem.clone(), key_pem.clone()),
    };
    // Hash the bytes actually installed on this channel. Re-reading a certificate
    // path later could group clients across an identity rotation.
    let identity_scope = Sha256::digest(&cert).into();
    Ok((Identity::from_pem(cert, key), identity_scope))
}

/// Creates a new TLS-enabled Flight channel.
///
/// If `ca_certificate_path` is provided, the certificate from that file will be used
/// for server verification. Otherwise, system certificates will be loaded.
///
/// # Errors
///
/// Will return `Err` if:
///    - It couldn't connect to the endpoint.
///    - It couldn't load the TLS certificate (either from file or system).
pub async fn new_tls_flight_channel(
    endpoint_str: &str,
    ca_certificate_path: Option<&Path>,
) -> Result<Channel> {
    let opts = ClientTlsOptions::ca_only(ca_certificate_path.map(PathBuf::from));
    new_tls_flight_channel_with_options(endpoint_str, &opts).await
}

/// Creates a new TLS-enabled Flight channel with full mTLS options.
///
/// Behaves like [`new_tls_flight_channel`] but additionally accepts a
/// client certificate + key for mutual TLS. When the endpoint scheme is
/// not TLS (`http://`, `grpc://`), all TLS options are ignored.
///
/// # Errors
///
/// Will return `Err` if:
///    - It couldn't connect to the endpoint.
///    - It couldn't load any of the configured certificate or key files.
pub async fn new_tls_flight_channel_with_options(
    endpoint_str: &str,
    opts: &ClientTlsOptions,
) -> Result<Channel> {
    Ok(new_tls_flight_channel_with_scope(endpoint_str, opts)
        .await?
        .0)
}

/// Builds a channel together with the identity scope of its resolved certificate.
pub(crate) async fn new_tls_flight_channel_with_scope(
    endpoint_str: &str,
    opts: &ClientTlsOptions,
) -> Result<(Channel, Option<[u8; 32]>)> {
    let (endpoint, identity_scope) = flight_endpoint(endpoint_str, opts).await?;
    let channel = endpoint
        .connect()
        .await
        .context(UnableToConnectToEndpointSnafu)?;
    Ok((channel, identity_scope))
}

/// Creates a Flight channel to `endpoint_str` whose host resolves only to `addresses`.
///
/// Requests still carry the authority of `endpoint_str`, and TLS still verifies the server
/// against its host, so a caller that has checked every address the host resolves to can
/// connect to those addresses and no others. A host that is an IP address is not resolved: the
/// channel connects to that address, which the caller must have checked.
///
/// # Errors
///
/// Will return `Err` if it couldn't load the system TLS certificates or connect to any of
/// `addresses`.
pub async fn new_tls_flight_channel_to_addresses(
    endpoint_str: &str,
    addresses: Vec<IpAddr>,
) -> Result<Channel> {
    let (endpoint, _) = flight_endpoint(endpoint_str, &ClientTlsOptions::default()).await?;
    // Port 0 takes the URI's port, or its scheme's default.
    let addresses: Vec<SocketAddr> = addresses
        .into_iter()
        .map(|ip| SocketAddr::new(ip, 0))
        .collect();
    let resolver = tower::service_fn(move |_: Name| {
        std::future::ready(Ok::<_, std::io::Error>(addresses.clone().into_iter()))
    });
    let mut connector = HttpConnector::new_with_resolver(resolver);
    connector.enforce_http(false);
    connector.set_nodelay(true);
    endpoint
        .connect_with_connector(connector)
        .await
        .context(UnableToConnectToEndpointSnafu)
}

/// The endpoint for `endpoint_str`, with TLS configured when its scheme asks for it.
async fn flight_endpoint(
    endpoint_str: &str,
    opts: &ClientTlsOptions,
) -> Result<(Endpoint, Option<[u8; 32]>)> {
    if let Some(tls_info) = extract_tls_endpoint_info(endpoint_str)? {
        // Use the normalized URL (https://) for tonic compatibility
        let mut endpoint = crate::configure_endpoint_for_high_throughput(
            Endpoint::from_str(&tls_info.normalized_url).context(UnableToConnectToEndpointSnafu)?,
        );

        let cert = if let Some(ca_path) = opts.ca_certificate_path.as_deref() {
            load_ca_certificate_from_file(ca_path).await?
        } else {
            system_tls_certificate()?
        };

        let mut tls_config = ClientTlsConfig::new()
            .ca_certificate(cert)
            .domain_name(tls_info.domain_name);

        let mut identity_scope = None;
        if let Some(identity) = &opts.client_identity {
            let (resolved, scope) = resolve_client_identity(identity).await?;
            tls_config = tls_config.identity(resolved);
            identity_scope = Some(scope);
        }

        endpoint = endpoint
            .tls_config(tls_config)
            .context(UnableToConnectToEndpointSnafu)?;
        Ok((endpoint, identity_scope))
    } else {
        // Non-TLS endpoint, connect without TLS config
        let endpoint = crate::configure_endpoint_for_high_throughput(
            Endpoint::from_str(endpoint_str).context(UnableToConnectToEndpointSnafu)?,
        );
        Ok((endpoint, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls_info(endpoint: &str) -> TlsEndpointInfo {
        extract_tls_endpoint_info(endpoint)
            .expect("a TLS endpoint with a host is valid")
            .expect("the endpoint uses TLS")
    }

    #[test]
    fn test_extract_tls_endpoint_info_grpc_tls_with_port() {
        let info = tls_info("grpc+tls://localhost:31337");
        assert_eq!(info.normalized_url, "https://localhost:31337");
        assert_eq!(info.domain_name, "localhost");
    }

    #[test]
    fn test_extract_tls_endpoint_info_grpc_tls_without_port() {
        let info = tls_info("grpc+tls://example.com");
        assert_eq!(info.normalized_url, "https://example.com");
        assert_eq!(info.domain_name, "example.com");
    }

    #[test]
    fn test_extract_tls_endpoint_info_https_with_port() {
        let info = tls_info("https://myhost.example.com:443");
        assert_eq!(info.normalized_url, "https://myhost.example.com:443");
        assert_eq!(info.domain_name, "myhost.example.com");
    }

    #[test]
    fn test_extract_tls_endpoint_info_https_without_port() {
        let info = tls_info("https://secure.example.org");
        assert_eq!(info.normalized_url, "https://secure.example.org");
        assert_eq!(info.domain_name, "secure.example.org");
    }

    #[test]
    fn test_extract_tls_endpoint_info_https_with_path() {
        let info = tls_info("https://api.example.com:8443/v1/flight");
        assert_eq!(
            info.normalized_url,
            "https://api.example.com:8443/v1/flight"
        );
        assert_eq!(info.domain_name, "api.example.com");
    }

    #[test]
    fn test_extract_tls_endpoint_info_http_returns_none() {
        assert!(
            extract_tls_endpoint_info("http://localhost:8080")
                .expect("a plaintext endpoint is valid")
                .is_none()
        );
    }

    #[test]
    fn test_extract_tls_endpoint_info_grpc_plaintext_returns_none() {
        assert!(
            extract_tls_endpoint_info("grpc://localhost:50051")
                .expect("a plaintext endpoint is valid")
                .is_none()
        );
    }

    #[test]
    fn test_extract_tls_endpoint_info_ipv4_address() {
        let info = tls_info("grpc+tls://192.168.1.100:31337");
        assert_eq!(info.normalized_url, "https://192.168.1.100:31337");
        assert_eq!(info.domain_name, "192.168.1.100");
    }

    #[test]
    fn test_extract_tls_endpoint_info_ipv6_address() {
        let info = tls_info("https://[::1]:8443");
        assert_eq!(info.normalized_url, "https://[::1]:8443");
        assert_eq!(info.domain_name, "[::1]");
    }

    #[test]
    fn test_extract_tls_endpoint_info_empty_string() {
        assert!(
            extract_tls_endpoint_info("")
                .expect("an endpoint without a scheme is not a TLS endpoint")
                .is_none()
        );
    }

    #[test]
    fn test_extract_tls_endpoint_info_invalid_url() {
        assert!(matches!(
            extract_tls_endpoint_info("grpc+tls://"),
            Err(Error::InvalidTlsEndpoint { endpoint }) if endpoint == "grpc+tls://"
        ));
    }

    /// URI schemes are case-insensitive, so an upper- or mixed-case TLS scheme still connects
    /// with TLS; a plaintext channel to it would send the connection's credentials unencrypted.
    #[test]
    fn test_extract_tls_endpoint_info_scheme_is_case_insensitive() {
        for (endpoint, normalized_url) in [
            ("GRPC+TLS://localhost:31337", "https://localhost:31337"),
            ("Grpc+Tls://localhost:31337", "https://localhost:31337"),
            ("HTTPS://localhost:8443", "https://localhost:8443"),
            ("hTtPs://localhost:8443/v1", "https://localhost:8443/v1"),
        ] {
            assert!(uses_tls(endpoint), "{endpoint}");
            let info = tls_info(endpoint);
            assert_eq!(info.normalized_url, normalized_url, "{endpoint}");
            assert_eq!(info.domain_name, "localhost", "{endpoint}");
        }
        for endpoint in [
            "http://localhost:8080",
            "HTTP://localhost:8080",
            "grpc://localhost:50051",
            "GRPC+TCP://localhost:50051",
            " grpc+tls://localhost:31337",
            "grpc+tls:localhost:31337",
            "",
        ] {
            assert!(!uses_tls(endpoint), "{endpoint}");
        }
    }

    /// A channel to a TLS endpoint is built with TLS whatever the scheme's case. A CA file that
    /// does not exist is read only when TLS is configured, so its error shows the TLS branch ran;
    /// a plaintext endpoint never reads it.
    #[tokio::test]
    async fn test_flight_endpoint_configures_tls_for_any_case_of_a_tls_scheme() {
        let opts = ClientTlsOptions::ca_only(Some(PathBuf::from("/nonexistent/path/ca.pem")));
        for endpoint in ["GRPC+TLS://localhost:31337", "HTTPS://localhost:8443"] {
            let result = flight_endpoint(endpoint, &opts).await;
            assert!(
                matches!(result, Err(Error::CaCertificateFileNotFound { .. })),
                "{endpoint} must configure TLS"
            );
        }
        let (endpoint, _) = flight_endpoint("http://localhost:8080", &opts)
            .await
            .expect("a plaintext endpoint ignores TLS options");
        assert_eq!(endpoint.uri().scheme_str(), Some("http"));
        assert!(matches!(
            flight_endpoint("GRPC+TLS://", &opts).await,
            Err(Error::InvalidTlsEndpoint { .. })
        ));
    }

    #[tokio::test]
    async fn test_load_ca_certificate_from_file_not_found() {
        let result = load_ca_certificate_from_file(Path::new("/nonexistent/path/ca.pem")).await;
        assert!(result.is_err());
        let err = result.expect_err("should return error for non-existent file");
        assert!(
            matches!(err, Error::CaCertificateFileNotFound { .. }),
            "expected CaCertificateFileNotFound error, got: {err:?}"
        );
    }
}
