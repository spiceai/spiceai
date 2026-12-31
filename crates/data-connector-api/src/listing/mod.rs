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

use crate::ConnectorComponent;
use datafusion::{
    common::TableReference, datasource::file_format::file_compression_type::FileCompressionType,
};
use runtime_component::dataset::DatasetSpec;
use url::{Url, form_urlencoded};

use runtime_parameters::{ParameterSpec, Parameters};

mod connector;
mod infer;
mod parquet_nan;
pub use connector::{
    FileSelection, ListingSuffix, ListingSuffixOrigin, ListingTableConnector, ListingTableTemplate,
    ObjectStoreFailure, ObjectVersionType, build_table_parquet_options, credentials_can_explain,
    file_matches_extension, object_store_failure, object_store_timeout_message,
};
pub use parquet_nan::listing_parquet_format;

/// Give each dataset its own object-store registry key. `DataFusion` removes URL
/// fragments when it looks up a store during execution, so credentials and
/// endpoints in those fragments cannot distinguish two datasets on one bucket.
/// The structured table reference is encoded so a bare name containing a dot
/// cannot collide with a schema-qualified name.
///
/// # Errors
///
/// Returns a connector error if the dataset identity cannot be encoded as a URL scheme.
pub fn scope_dataset_store_url(
    url: &mut Url,
    dataset: &DatasetSpec,
    dataconnector: &str,
) -> crate::DataConnectorResult<()> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let scheme = url.scheme();
    if !matches!(
        scheme,
        "s3" | "abfs" | "abfss" | "gs" | "gcs" | "ftp" | "sftp" | "smb"
    ) {
        return Ok(());
    }
    // The container can be in URL userinfo. Include it and routing options,
    // but keep credential material out of keys that travel in query plans.
    let mut source = runtime_object_store::registry::redacted_source_url(url);
    source.set_path("/");
    let mut routing = form_urlencoded::Serializer::new(String::new());
    routing.append_pair("source", source.as_str());
    // Each connector builds its fragment in a fixed order.
    for (key, value) in form_urlencoded::parse(url.fragment().unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "endpoint" | "msi_endpoint" => {
                if let Ok(endpoint) = Url::parse(&value) {
                    let endpoint = runtime_object_store::registry::redacted_source_url(&endpoint);
                    routing.append_pair(&key, endpoint.as_str());
                } else {
                    // Some clients accept a host without a scheme.
                    routing.append_pair(&key, &value);
                }
            }
            "user"
            | "region"
            | "url_style"
            | "port"
            | "account"
            | "container_name"
            | "use_fabric_endpoint"
            | "use_emulator" => {
                routing.append_pair(&key, &value);
            }
            _ => {}
        }
    }
    let route = blake3::hash(routing.finish().as_bytes());
    let identity = match &dataset.name {
        TableReference::Bare { table } => serde_json::to_string(&["bare", table.as_ref()]),
        TableReference::Partial { schema, table } => {
            serde_json::to_string(&["partial", schema.as_ref(), table.as_ref()])
        }
        TableReference::Full {
            catalog,
            schema,
            table,
        } => serde_json::to_string(&["full", catalog.as_ref(), schema.as_ref(), table.as_ref()]),
    }
    .map_err(|source| crate::DataConnectorError::InvalidConfiguration {
        dataconnector: dataconnector.to_string(),
        message: format!(
            "Failed to encode object storage identity for dataset '{}'.",
            dataset.name
        ),
        connector_component: ConnectorComponent::from(dataset),
        source: source.into(),
    })?;
    let mut scoped = format!("{scheme}+spice-");
    for &byte in identity.as_bytes() {
        scoped.push(char::from(HEX[usize::from(byte >> 4)]));
        scoped.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    scoped.push('-');
    scoped.push_str(route.to_hex().as_str());
    *url = runtime_object_store::registry::replace_scheme(url, &scoped).map_err(|source| {
        crate::DataConnectorError::InvalidConfiguration {
            dataconnector: dataconnector.to_string(),
            message: format!(
                "Failed to configure object storage for dataset '{}'. Check its `from` URL.",
                dataset.name
            ),
            connector_component: ConnectorComponent::from(dataset),
            source: source.into(),
        }
    })?;
    Ok(())
}

#[cfg(test)]
mod scoped_store_tests {
    use super::scope_dataset_store_url;
    use datafusion::common::TableReference;
    use runtime_component::dataset::DatasetSpec;
    use url::Url;

    #[test]
    fn dataset_names_have_distinct_stable_store_keys() {
        let mut first = Url::parse("s3://data/orders/#endpoint=one").expect("S3 URL");
        let mut second = Url::parse("s3://data/orders/#endpoint=two").expect("S3 URL");
        let a = DatasetSpec::new("s3://data/orders/".to_string(), TableReference::bare("a"));
        let b = DatasetSpec::new("s3://data/orders/".to_string(), TableReference::bare("b"));
        scope_dataset_store_url(&mut first, &a, "s3").expect("first dataset key");
        scope_dataset_store_url(&mut second, &b, "s3").expect("second dataset key");
        assert_ne!(first.scheme(), second.scheme());
        assert_eq!(
            runtime_object_store::registry::source_scheme(first.scheme()),
            "s3"
        );
        assert!(first.as_str().ends_with("://data/orders/#endpoint=one"));
        assert!(second.as_str().ends_with("://data/orders/#endpoint=two"));

        let mut other_name = Url::parse("s3://data/orders/#endpoint=one").expect("S3 URL");
        scope_dataset_store_url(&mut other_name, &b, "s3").expect("other dataset key");
        assert_ne!(first.scheme(), other_name.scheme());
        let mut object = Url::parse("s3://data/orders/part.csv#endpoint=one").expect("object URL");
        scope_dataset_store_url(&mut object, &a, "s3").expect("object lookup");
        assert_eq!(first.scheme(), object.scheme());
        let mut home_a = Url::parse("ftp://files/rows/#user=alice&pass=a").expect("FTP URL");
        let mut home_b = Url::parse("ftp://files/rows/#user=bob&pass=a").expect("FTP URL");
        scope_dataset_store_url(&mut home_a, &a, "ftp").expect("first home");
        scope_dataset_store_url(&mut home_b, &a, "ftp").expect("second home");
        assert_ne!(home_a.scheme(), home_b.scheme());
        let mut changed_config = Url::parse("s3://data/orders/#endpoint=other").expect("S3 URL");
        scope_dataset_store_url(&mut changed_config, &a, "s3").expect("changed endpoint key");
        assert_ne!(first.scheme(), changed_config.scheme());
        let mut changed_secret =
            Url::parse("s3://data/orders/#endpoint=one&secret=rotated").expect("S3 URL");
        scope_dataset_store_url(&mut changed_secret, &a, "s3").expect("changed credentials key");
        assert_eq!(first.scheme(), changed_secret.scheme());
        let mut original_password =
            Url::parse("s3://user:initial@data/orders/#endpoint=one").expect("S3 URL");
        let mut changed_password =
            Url::parse("s3://user:rotated@data/orders/#endpoint=one").expect("S3 URL");
        scope_dataset_store_url(&mut original_password, &a, "s3")
            .expect("original URL password key");
        scope_dataset_store_url(&mut changed_password, &a, "s3").expect("changed URL password key");
        assert_eq!(original_password.scheme(), changed_password.scheme());
        let mut changed_query =
            Url::parse("s3://data/orders/?version=rotated#endpoint=one").expect("S3 URL");
        scope_dataset_store_url(&mut changed_query, &a, "s3").expect("changed URL query key");
        assert_eq!(first.scheme(), changed_query.scheme());
        let mut same_source = Url::parse("s3://data/orders/#endpoint=one").expect("S3 URL");
        scope_dataset_store_url(&mut same_source, &a, "s3").expect("same source key");
        assert_eq!(first.scheme(), same_source.scheme());

        let mut ftp = Url::parse("ftp://localhost/data/#port=21").expect("FTP URL");
        scope_dataset_store_url(&mut ftp, &a, "ftp").expect("FTP dataset key");
        assert_eq!(
            runtime_object_store::registry::source_scheme(ftp.scheme()),
            "ftp"
        );
        assert!(ftp.as_str().ends_with("://localhost/data/#port=21"));

        let mut first_container =
            Url::parse("abfss://first@account.dfs.core.windows.net/rows/").expect("BlobFS URL");
        let mut second_container =
            Url::parse("abfss://second@account.dfs.core.windows.net/rows/").expect("BlobFS URL");
        scope_dataset_store_url(&mut first_container, &a, "abfs").expect("first container key");
        scope_dataset_store_url(&mut second_container, &a, "abfs").expect("second container key");
        assert_ne!(first_container.scheme(), second_container.scheme());

        let mut bare_dot = Url::parse("s3://data/orders/").expect("S3 URL");
        let mut qualified = bare_dot.clone();
        let bare = DatasetSpec::new("s3://data/orders/".to_string(), TableReference::bare("a.b"));
        let partial = DatasetSpec::new(
            "s3://data/orders/".to_string(),
            TableReference::partial("a", "b"),
        );
        scope_dataset_store_url(&mut bare_dot, &bare, "s3").expect("bare dotted name");
        scope_dataset_store_url(&mut qualified, &partial, "s3").expect("qualified name");
        assert_ne!(bare_dot.scheme(), qualified.scheme());

        let mut first_catalog = Url::parse("s3://data/orders/").expect("S3 URL");
        let mut second_catalog = first_catalog.clone();
        let first_table = DatasetSpec::new(
            "s3://data/orders/".to_string(),
            TableReference::full("first", "sales", "orders"),
        );
        let second_table = DatasetSpec::new(
            "s3://data/orders/".to_string(),
            TableReference::full("second", "sales", "orders"),
        );
        scope_dataset_store_url(&mut first_catalog, &first_table, "s3")
            .expect("first catalog table");
        scope_dataset_store_url(&mut second_catalog, &second_table, "s3")
            .expect("second catalog table");
        assert_ne!(first_catalog.scheme(), second_catalog.scheme());
    }
}
pub use parquet_nan::{
    decode_nan_safe_listing_parquet_scan, is_nan_safe_listing_parquet_payload,
    is_nan_safe_listing_parquet_scan, wrap_listing_parquet_scans_to_refuse_untrusted_float_filters,
};

/// All [`super::DataConnectorFactory`] that create [`ListingTableConnector`]s should have at least these parameters returned from the associated [`super::DataConnectorFactory::parameters`].
pub const LISTING_TABLE_PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::runtime("file_format")
        .description("File format: parquet, csv, tsv, json, jsonl, ndjson, ldjson, soda, socrata, vortex, orc, auto, or a document format (md, markdown, txt, text, html, pdf, docx, pptx, xlsx). Inferred from the path extension when unset. A near-miss of a structured format is a configuration error only when the listing has objects in the suggested format and none named `.{claimed}`. Common text extensions and other unknown values fall through to the plain-text table. Document and text formats honor `file_extension`."),
    ParameterSpec::runtime("file_extension"),
    ParameterSpec::runtime("schema_infer_max_records")
        .description("Set a limit in terms of records to scan to infer the schema."),
    ParameterSpec::runtime("tsv_has_header")
        .description("Set true to indicate that the first line is a header.")
        .is_boolean(),
    ParameterSpec::runtime("tsv_quote").description("The quote character in a row."),
    ParameterSpec::runtime("tsv_escape").description("The escape character in a row."),
    ParameterSpec::runtime("tsv_schema_infer_max_records")
        .description("Set a limit in terms of records to scan to infer the schema.")
        .deprecated("use 'schema_infer_max_records' instead"),
    ParameterSpec::runtime("csv_has_header")
        .description("Set true to indicate that the first line is a header.")
        .is_boolean(),
    ParameterSpec::runtime("csv_quote").description("The quote character in a row."),
    ParameterSpec::runtime("csv_escape").description("The escape character in a row."),
    ParameterSpec::runtime("csv_schema_infer_max_records")
        .description("Set a limit in terms of records to scan to infer the schema.")
        .deprecated("use 'schema_infer_max_records' instead"),
    ParameterSpec::runtime("csv_delimiter")
        .description("The character separating values within a row."),
    ParameterSpec::runtime("file_compression_type")
        .description("The type of compression used on the file. If unset, Spice infers compression from file extensions such as .gz, .bz2, .xz, and .zst. Supported types are: GZIP, BZIP2, XZ, ZSTD, UNCOMPRESSED")
        .one_of(&["GZIP", "BZIP2", "XZ", "ZSTD", "UNCOMPRESSED"]),
    ParameterSpec::runtime("hive_partitioning_enabled")
        .description("Enable partitioning using hive-style partitioning from the folder structure. Defaults to false.")
        .is_boolean(),
    ParameterSpec::runtime("schema_source_path")
        .description("Specify a path to use for schema inference."),
    ParameterSpec::runtime("json_format")
        .description("json | jsonl | ndjson | ldjson | array | object | soda | socrata | auto. When 'file_format' is explicitly 'json', effective default is 'json' (no SODA auto-detection).")
        .default("auto")
        .one_of(&["json", "jsonl", "ndjson", "ldjson", "array", "object", "soda", "socrata", "auto"]),
    ParameterSpec::runtime("json_pointer")
        .description("An RFC 6901 JSON Pointer to extract data from within a JSON value. E.g. '/data' for {\"data\": [...]} or '/response/items' for nested objects. A leading '/' is added automatically if missing."),
    ParameterSpec::runtime("json_path")
        .description("Alias for 'json_pointer'. An RFC 6901 JSON Pointer to extract data from within a JSON value."),
    ParameterSpec::runtime("flatten_json")
        .description("Set true to flatten nested structs in JSON as separate columns.")
        .is_boolean(),
    ParameterSpec::runtime("soda_metadata")
        .description("Set to 'enabled' to include Socrata internal metadata columns (sid, id, position, etc.) in the schema for SODA format responses. Defaults to disabled.")
        .default("disabled")
        .one_of(&["enabled", "disabled"]),
    ParameterSpec::runtime("refresh_skip")
        .description("Control skipping refreshes for single-file S3 datasets when cached ETag/Version metadata matches. Set to 'enabled' (default) or 'disabled'.")
        .default("enabled")
        .one_of(&["enabled", "disabled"]),
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedFileExtension {
    pub file_extension: String,
    pub format_extension: Option<String>,
    pub compression: Option<FileCompressionType>,
}

#[must_use]
pub fn parse_file_extension_param(value: &str) -> Option<ParsedFileExtension> {
    let extension = value.trim().trim_start_matches('.');
    parse_extension_components(&extension.split('.').collect::<Vec<_>>(), false)
}

#[must_use]
pub fn detect_file_extension_from_url_or_path(value: &str) -> Option<ParsedFileExtension> {
    Url::parse(value)
        .ok()
        .and_then(|url| detect_file_extension_from_path(url.path()))
        .or_else(|| detect_file_extension_from_path(value))
}

#[must_use]
pub fn detect_file_extension_from_path(path: &str) -> Option<ParsedFileExtension> {
    let path = path
        .split(['?', '#'])
        .next()
        .unwrap_or(path)
        .trim_end_matches('/');
    let file_name = path.rsplit(['/', '\\']).next().unwrap_or(path);

    if file_name.is_empty() || !file_name.contains('.') {
        return None;
    }

    parse_extension_components(&file_name.split('.').collect::<Vec<_>>(), true)
}

fn parse_extension_components(
    components: &[&str],
    has_file_stem: bool,
) -> Option<ParsedFileExtension> {
    let last = components.last().copied()?.trim();
    if last.is_empty() {
        return None;
    }

    if let Some(compression) = compression_from_extension(last) {
        let format_index = if has_file_stem {
            components
                .len()
                .checked_sub(2)
                .filter(|_| components.len() >= 3)
        } else {
            components.len().checked_sub(2)
        };

        let Some(format_index) = format_index else {
            return Some(ParsedFileExtension {
                file_extension: format!(".{last}"),
                format_extension: None,
                compression: Some(compression),
            });
        };

        let format_extension = components[format_index].trim();
        if format_extension.is_empty() {
            return None;
        }

        return Some(ParsedFileExtension {
            file_extension: format!(".{format_extension}.{last}"),
            format_extension: Some(format_extension.to_ascii_lowercase()),
            compression: Some(compression),
        });
    }

    Some(ParsedFileExtension {
        file_extension: format!(".{last}"),
        format_extension: Some(last.to_ascii_lowercase()),
        compression: None,
    })
}

fn compression_from_extension(extension: &str) -> Option<FileCompressionType> {
    let compression = extension.parse::<FileCompressionType>().ok()?;
    compression.is_compressed().then_some(compression)
}

pub enum DelimitedFormat {
    Tsv,
    Csv,
}

impl std::fmt::Display for DelimitedFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DelimitedFormat::Tsv => write!(f, "tsv"),
            DelimitedFormat::Csv => write!(f, "csv"),
        }
    }
}

impl DelimitedFormat {
    fn separator(&self) -> u8 {
        match self {
            DelimitedFormat::Tsv => b'\t',
            DelimitedFormat::Csv => b',',
        }
    }
}

#[must_use]
pub fn build_fragments(params: &Parameters, keys: Vec<&str>) -> String {
    let mut fragments = vec![];
    let mut fragment_builder = form_urlencoded::Serializer::new(String::new());

    for key in keys {
        if let Some(value) = params.get(key).expose().ok() {
            fragment_builder.append_pair(key, value);
        }
    }
    fragments.push(fragment_builder.finish());
    fragments.join("&")
}

/// Moves the port parameter `key` into `url`, so the URL alone names the
/// server: the object store registry keys stores by `scheme://host:port`, and
/// a port carried only in the fragment would let two ports share one store.
///
/// # Errors
///
/// Returns a message if the parameter is not a valid port, or if `url` already
/// names a different port.
pub fn set_port_from_param(url: &mut Url, params: &Parameters, key: &str) -> Result<(), String> {
    let Some(value) = params.get(key).expose().ok() else {
        return Ok(());
    };
    let param = params.user_param(key);
    let port = value
        .parse::<u16>()
        .map_err(|_| format!("Invalid {param}: {value}. Specify a port number."))?;
    match url.port() {
        Some(url_port) if url_port != port => Err(format!(
            "The port in the URL ({url_port}) conflicts with {param} ({port}). Set the port in one place."
        )),
        _ => url
            .set_port(Some(port))
            .map_err(|()| format!("{param} requires a host in the URL.")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_table_providers::util::secrets::to_secret_map;
    use runtime_parameters::ParameterSpec;
    use std::collections::HashMap;

    const TEST_PARAMETERS: &[ParameterSpec] = &[
        ParameterSpec::runtime("file_extension"),
        ParameterSpec::runtime("file_format"),
        ParameterSpec::runtime("schema_infer_max_records"),
        ParameterSpec::runtime("csv_has_header"),
        ParameterSpec::runtime("csv_quote"),
        ParameterSpec::runtime("csv_escape"),
        ParameterSpec::runtime("csv_schema_infer_max_records"),
        ParameterSpec::runtime("csv_delimiter"),
        ParameterSpec::runtime("file_compression_type"),
    ];

    #[test]
    fn test_build_fragments() {
        let mut params = HashMap::new();
        params.insert("file_format".to_string(), "csv".to_string());
        params.insert("csv_has_header".to_string(), "true".to_string());
        let params = Parameters::new(
            to_secret_map(params).into_iter().collect(),
            "test",
            TEST_PARAMETERS,
        );

        assert_eq!(
            build_fragments(&params, vec!["file_format", "csv_has_header"]),
            "file_format=csv&csv_has_header=true"
        );
    }

    const PORT_PARAMETERS: &[ParameterSpec] = &[ParameterSpec::component("port")];

    fn port_params(port: Option<&str>) -> Parameters {
        let params: HashMap<String, String> = port
            .map(|port| ("port".to_string(), port.to_string()))
            .into_iter()
            .collect();
        Parameters::new(
            to_secret_map(params).into_iter().collect(),
            "smb",
            PORT_PARAMETERS,
        )
    }

    fn url_with_port_param(url: &str, port: Option<&str>) -> Result<Url, String> {
        let mut url = Url::parse(url).expect("valid URL");
        set_port_from_param(&mut url, &port_params(port), "port")?;
        Ok(url)
    }

    #[test]
    fn test_set_port_from_param_moves_the_port_into_the_url() {
        assert_eq!(
            url_with_port_param("smb://host/share/", Some("4450")).map(String::from),
            Ok("smb://host:4450/share/".to_string())
        );
        assert_eq!(
            url_with_port_param("smb://host:4450/share/", Some("4450")).map(String::from),
            Ok("smb://host:4450/share/".to_string())
        );
    }

    #[test]
    fn test_set_port_from_param_keeps_the_url_without_the_param() {
        assert_eq!(
            url_with_port_param("smb://host:4450/share/", None).map(String::from),
            Ok("smb://host:4450/share/".to_string())
        );
        assert_eq!(
            url_with_port_param("smb://host/share/", None).map(String::from),
            Ok("smb://host/share/".to_string())
        );
    }

    #[test]
    fn test_set_port_from_param_rejects_a_conflicting_port() {
        assert_eq!(
            url_with_port_param("smb://host:4450/share/", Some("445")),
            Err(
                "The port in the URL (4450) conflicts with smb_port (445). Set the port in one place."
                    .to_string()
            )
        );
    }

    #[test]
    fn test_set_port_from_param_rejects_an_invalid_port() {
        assert_eq!(
            url_with_port_param("smb://host/share/", Some("70000")),
            Err("Invalid smb_port: 70000. Specify a port number.".to_string())
        );
    }
}
