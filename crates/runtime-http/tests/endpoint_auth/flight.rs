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

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use crate::{
    init_tracing,
    utils::{register_test_connectors, test_request_context, wait_until_true},
};
use arrow_flight::{
    FlightDescriptor,
    error::FlightError,
    flight_service_client::FlightServiceClient,
    sql::{CommandStatementQuery, ProstMessageExt},
};
use prost::Message as _;
use repl::cache_control;
use runtime::{Runtime, auth::EndpointAuth, config::Config};
use runtime_auth::{FlightBasicAuth, api_key::ApiKeyAuth};
use runtime_request_context::SPICE_INSTANCE_ID_HEADER;
use spicepod::component::runtime::ApiKey;
use tonic::{Request, metadata::MetadataMap, transport::Channel};

const LOCALHOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// A `GetFlightInfo` for `SELECT 1`, sent with `api_key` as a bearer token, if any.
fn get_flight_info_request(api_key: Option<&str>) -> Request<FlightDescriptor> {
    let command = CommandStatementQuery {
        query: "SELECT 1".to_string(),
        transaction_id: None,
    };
    let mut request = Request::new(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    if let Some(api_key) = api_key {
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {api_key}")
                .parse()
                .expect("a bearer token is valid metadata"),
        );
    }
    request
}

/// The `spice-instance-id` response metadata, if any.
fn instance_id_metadata(metadata: &MetadataMap) -> Option<String> {
    metadata
        .get(SPICE_INSTANCE_ID_HEADER)
        .map(|value| value.to_str().expect("an instance id is ASCII").to_string())
}

#[tokio::test]
async fn test_flight_auth() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;

    test_request_context()
        .scope(async {
            let span = tracing::info_span!("test_flight_auth");
            let _span_guard = span.enter();

            let [http_port, flight_port, metrics_port] = crate::utils::free_ports();

            tracing::debug!(
                "Ports: http: {http_port}, flight: {flight_port}, metrics: {metrics_port}"
            );

            let api_config = Config::new()
                .with_http_bind_address(SocketAddr::new(LOCALHOST, http_port))
                .with_flight_bind_address(SocketAddr::new(LOCALHOST, flight_port));

            let registry = prometheus::Registry::new();

            let app = app::AppBuilder::new("test_app").build();

            let rt = Runtime::builder()
                .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
                .with_metrics_server(SocketAddr::new(LOCALHOST, metrics_port), registry)
                .with_app(app)
                .build()
                .await;

            let cloned_rt = Arc::new(rt.clone());

            let api_key_auth = Arc::new(ApiKeyAuth::new(vec![ApiKey::parse_str("valid")]))
                as Arc<dyn FlightBasicAuth + Send + Sync>;

            // Start the servers
            tokio::spawn(async move {
                Box::pin(Arc::clone(&cloned_rt).start_servers(
                    api_config,
                    None,
                    EndpointAuth::default().with_flight_basic_auth(api_key_auth),
                ))
                .await
            });

            // Wait for the servers to start
            tracing::info!("Waiting for servers to start...");
            let http_started = wait_until_true(Duration::from_secs(10), || async {
                reqwest::get(format!("http://127.0.0.1:{http_port}/health"))
                    .await
                    .is_ok()
            })
            .await;
            anyhow::ensure!(
                http_started,
                "The HTTP server on port {http_port} did not answer /health within 10 seconds"
            );
            crate::listener::wait_for_listener(flight_port).await?;

            let channel = Channel::from_shared(format!("http://127.0.0.1:{flight_port}"))?
                .connect()
                .await
                .expect("to connect to flight endpoint");
            let client = FlightServiceClient::new(channel);
            let mut flight_client = client.clone();

            let result = repl::get_records(
                client.clone(),
                "SELECT 1",
                Some(&"valid".to_string()),
                &format!("spiceci/{}", env!("CARGO_PKG_VERSION")),
                cache_control::CacheControl::Cache,
            )
            .await;
            result.expect("should succeed with valid API key");

            let Err(e) = repl::get_records(
                client,
                "SELECT 1",
                None,
                &format!("spiceci/{}", env!("CARGO_PKG_VERSION")),
                cache_control::CacheControl::Cache,
            )
            .await
            else {
                panic!("expected error");
            };
            match e {
                FlightError::Tonic(status) => {
                    assert_eq!(status.code(), tonic::Code::Unauthenticated);
                }
                _ => panic!("expected tonic error"),
            }

            // Only an authenticated call learns which instance served it.
            let this_instance = Some(util::instance_id::instance_id().to_string());
            let authenticated = flight_client
                .get_flight_info(get_flight_info_request(Some("valid")))
                .await
                .expect("an authenticated call succeeds");
            assert_eq!(
                instance_id_metadata(authenticated.metadata()),
                this_instance
            );
            for api_key in [None, Some("invalid")] {
                let refused = flight_client
                    .get_flight_info(get_flight_info_request(api_key))
                    .await
                    .expect_err("a call without valid credentials is refused");
                assert_eq!(refused.code(), tonic::Code::Unauthenticated);
                assert_eq!(
                    instance_id_metadata(refused.metadata()),
                    None,
                    "a caller without valid credentials must not learn the instance: {refused}"
                );
            }

            Ok(())
        })
        .await
}
