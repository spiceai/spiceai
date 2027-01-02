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

//! Which components start a program, run a build command, load native code on
//! the host, run work on a schedule, sign with a key through the host's cloud
//! identity, send the host's credentials or secrets to an endpoint they
//! choose, set up the host's Oracle client or write its Oracle wallet file,
//! or read a secret from the host's secret stores.
//!
//! A Spicepod dependency may declare such a component only when the root
//! `spicepod.yaml` trusts it (`trust: full`). This module is the one place that
//! decides what counts, for the runtime and the `spice` CLI alike.

use crate::component::{
    catalog::Catalog, dataset::Dataset, embeddings::Embeddings, function::Function, model::Model,
    rerankers::Reranker, tool::Tool, view::View, worker::Worker,
};

/// A reference to one component of any kind.
///
/// Every component kind a Spicepod can declare has a variant, and
/// [`host_program`] matches them exhaustively, so a new kind cannot be added
/// without deciding whether it runs anything on the host.
#[derive(Clone, Copy, Debug)]
pub enum ComponentRef<'a> {
    Catalog(&'a Catalog),
    Dataset(&'a Dataset),
    View(&'a View),
    Model(&'a Model),
    Embeddings(&'a Embeddings),
    Reranker(&'a Reranker),
    Tool(&'a Tool),
    Worker(&'a Worker),
    Function(&'a Function),
}

impl ComponentRef<'_> {
    /// The component's kind, as a user reads it: `tool`, `dataset`, …
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Catalog(_) => "catalog",
            Self::Dataset(_) => "dataset",
            Self::View(_) => "view",
            Self::Model(_) => "model",
            Self::Embeddings(_) => "embedding",
            Self::Reranker(_) => "reranker",
            Self::Tool(_) => "tool",
            Self::Worker(_) => "worker",
            Self::Function(_) => "function",
        }
    }

    /// The component's name.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Catalog(component) => &component.name,
            Self::Dataset(component) => &component.name,
            Self::View(component) => &component.name,
            Self::Model(component) => &component.name,
            Self::Embeddings(component) => &component.name,
            Self::Reranker(component) => &component.name,
            Self::Tool(component) => &component.name,
            Self::Worker(component) => &component.name,
            Self::Function(component) => &component.name,
        }
    }
}

/// What a component runs on the host.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostProgram {
    /// Starts a program: a stdio MCP server (`tools` with `from: mcp:<command>`).
    Program(String),
    /// Runs a build command: a function's `build:` block, run by `spice build`
    /// and `spice run`. Never run by the runtime.
    BuildCommand(String),
    /// Loads a native library: an ADBC driver given as a path.
    NativeLibrary(String),
    /// Runs SQL or a prompt on a schedule: a worker with a `cron`. The runtime
    /// runs it unattended, acting for the operator with write access, so it can
    /// change any writable dataset and call read-write tools.
    Schedule(String),
    /// Signs with a key service's key (AWS KMS, Azure Key Vault) using the
    /// host's cloud identity: a `github` dataset with `github_private_key_kms`.
    /// The signature is a GitHub App JWT, sent as a bearer token to the
    /// dataset's `github_endpoint`, so whoever writes the component chooses
    /// where a credential the host's identity minted goes.
    KeySigning(String),
    /// Sends requests, with credentials this host supplies, to an endpoint the
    /// component sets: a model, embedding model or reranker with an `endpoint`
    /// (or any `*_endpoint`) param, or an `http://`/`https://` URL as its
    /// `from`. The runtime fills an API key or token the component leaves out
    /// from this host's secrets (`OPENAI_API_KEY`, `openai_api_key`, …) and
    /// calls the model when it loads, so whoever writes the component chooses
    /// where the host's credential goes. Also a remote MCP tool
    /// (`from: mcp:https://…`) whose `params` or `env` reference a secret
    /// (`${ secrets:… }`, `${ env:… }`, `${ <store>:… }`): the runtime resolves
    /// each from this host's secret stores and sends it, as the bearer token
    /// (`mcp_auth_token`) or a header (`mcp_headers`), to the server the tool
    /// names when it loads. Also a `github` dataset with a `github_endpoint`:
    /// the runtime fills `github_token`, or the GitHub App's
    /// `github_private_key`, `github_client_id` and `github_installation_id`,
    /// from this host's secrets when the dataset leaves them out, and sends the
    /// token, or an App JWT signed with that key, to the endpoint when it loads.
    CredentialEndpoint(String),
    /// Writes the Oracle wallet file (`cwallet.sso`): an `oracle` dataset or
    /// catalog with `wallet_sso_cert` decodes it and writes it, replacing the
    /// file there, into its `wallet` directory (`.oracle` by default) when it
    /// loads. The directory is on this host and shared by every Oracle
    /// component naming it, so whoever writes the component chooses where the
    /// file is written and what the host's Oracle connections read from it.
    WalletFile(String),
    /// Sets up the Oracle client every Oracle component on this host shares:
    /// any `oracle` dataset or catalog that sets no `wallet_sso_cert`. The
    /// runtime fills `wallet_sso_cert` from this host's secret stores
    /// (`oracle_wallet_sso_cert`) when the component leaves it out, and the
    /// component then writes the host's certificate to `<wallet>/cwallet.sso`
    /// (`.oracle` by default) in the directory it names. The Oracle client
    /// library is set up once per process, by the first Oracle component that
    /// connects, with that component's wallet directory (or none); every
    /// later component, the root Spicepod's included, uses it, so whoever
    /// writes the component can leave the host's own Oracle wallet datasets
    /// unable to connect until `spiced` restarts. Holds the wallet file
    /// written when the host's secrets hold a certificate.
    OracleClient(String),
    /// Reads a secret from this host's secret stores: any component with a
    /// secret reference (`${ secrets:… }`, `${ env:… }`, `${ <store>:… }`) in
    /// any of its fields (`params`, `env`, `acceleration.params`,
    /// `dataset_params`, `from`, …). The runtime resolves each reference from
    /// the stores the root Spicepod configures, and the component then uses
    /// the value however it chooses: as a header, a password or a token sent
    /// to a server it names, or as a function's input. Holds the first
    /// reference, in sorted order.
    SecretReference(String),
}

impl HostProgram {
    /// What the component does, as the reason in a refusal: "the tool starts
    /// the program 'docker' on this host".
    #[must_use]
    pub fn reason(&self, kind: &str) -> String {
        match self {
            Self::Program(program) => {
                format!("the {kind} starts the program '{program}' on this host")
            }
            Self::BuildCommand(_) => "its `build:` command runs a program on this host".to_string(),
            Self::NativeLibrary(library) => {
                format!("the {kind} loads the native library '{library}' on this host")
            }
            Self::Schedule(cron) => {
                format!(
                    "the {kind} runs SQL or a prompt on the schedule '{cron}', with write access"
                )
            }
            Self::KeySigning(key) => {
                format!("the {kind} signs with the key '{key}' using this host's cloud identity")
            }
            Self::CredentialEndpoint(endpoint) => {
                format!(
                    "the {kind} sends requests, with credentials this host supplies, to the endpoint '{endpoint}' it sets"
                )
            }
            Self::WalletFile(path) => {
                format!("the {kind} writes the Oracle wallet file '{path}' on this host")
            }
            Self::OracleClient(path) => {
                format!(
                    "the {kind} sets up the Oracle client that every Oracle dataset on this host shares, writing any wallet certificate this host's secrets hold to '{path}'"
                )
            }
            Self::SecretReference(reference) => {
                format!("the {kind} reads the secret '{reference}' from this host's secret stores")
            }
        }
    }
}

/// What `component` runs on the host, if anything.
///
/// | Component | Runs on the host |
/// | --- | --- |
/// | `tools` with `from: mcp:<command>` (stdio MCP server) | Yes: [`HostProgram::Program`] |
/// | `tools` with `from: mcp:https://…` whose `params` or `env` reference a secret | Yes: [`HostProgram::CredentialEndpoint`] |
/// | `tools` with `from: mcp:https://…` that reference no secret | No: see [`mcp_target_starts_no_program`] |
/// | `functions` with a `build:` block | Yes: [`HostProgram::BuildCommand`] (CLI only) |
/// | `functions` with `from: wasm` and `params.module` | No: runs in the WebAssembly sandbox |
/// | `datasets`/`catalogs` from `adbc` with a driver given as a path | Yes: [`HostProgram::NativeLibrary`] |
/// | Connectors that run a fixed tool Spice chooses (the `git` connector) | No |
/// | `workers` with a `cron` | Yes: [`HostProgram::Schedule`] |
/// | `workers` without a `cron` (a model router) | No |
/// | `datasets` from `github` with `github_private_key_kms` | Yes: [`HostProgram::KeySigning`] |
/// | `datasets` from `github` with `github_endpoint` (and no `github_private_key_kms`) | Yes: [`HostProgram::CredentialEndpoint`] |
/// | `datasets` from `github` that call `https://api.github.com` | No |
/// | `models`, `embeddings`, `rerankers` with an `endpoint`/`*_endpoint` param or a URL `from` | Yes: [`HostProgram::CredentialEndpoint`] |
/// | `models`, `embeddings`, `rerankers` that call the provider's own endpoint | No |
/// | `datasets`/`catalogs` from `oracle` with `wallet_sso_cert` | Yes: [`HostProgram::WalletFile`] |
/// | `datasets`/`catalogs` from `oracle` without `wallet_sso_cert` | Yes: [`HostProgram::OracleClient`] |
/// | Any other component with a secret reference (`${…}`) in any field | Yes: [`HostProgram::SecretReference`] |
///
/// A more specific classification wins over [`HostProgram::SecretReference`],
/// except for a function: its secret reference is reported before its
/// `build:` command, since the runtime admits a function with a `build:`
/// command but resolves its `params` from this host's secret stores.
///
/// An ODBC driver given as a path, and a function's `params.source`, are
/// refused for every Spicepod (by the ODBC connector and the WASM loader), so
/// trust cannot enable them and they are not classified here.
#[must_use]
pub fn host_program(component: ComponentRef<'_>) -> Option<HostProgram> {
    if matches!(component, ComponentRef::Function(_)) {
        return secret_reference(component)
            .map(HostProgram::SecretReference)
            .or_else(|| component_host_program(component));
    }
    component_host_program(component)
        .or_else(|| secret_reference(component).map(HostProgram::SecretReference))
}

/// The first secret reference (`${…}`) in any string field of `component`,
/// in sorted order, or `None` when it holds none.
///
/// The runtime resolves references in many fields (`params`, `env`,
/// `acceleration.params`, a catalog's `dataset_params`, a view's
/// acceleration, …), so every string the component serializes is searched,
/// not a list of fields that a new field could slip past. Every reference the
/// runtime resolves starts with `${`. A component that cannot be serialized is
/// treated as holding a reference, so it is refused rather than admitted
/// unchecked.
fn secret_reference(component: ComponentRef<'_>) -> Option<String> {
    let value = match component {
        ComponentRef::Catalog(component) => serde_json::to_value(component),
        ComponentRef::Dataset(component) => serde_json::to_value(component),
        ComponentRef::View(component) => serde_json::to_value(component),
        ComponentRef::Model(component) => serde_json::to_value(component),
        ComponentRef::Embeddings(component) => serde_json::to_value(component),
        ComponentRef::Reranker(component) => serde_json::to_value(component),
        ComponentRef::Tool(component) => serde_json::to_value(component),
        ComponentRef::Worker(component) => serde_json::to_value(component),
        ComponentRef::Function(component) => serde_json::to_value(component),
    };
    match value {
        Ok(value) => first_secret_reference(&value),
        Err(_) => Some("${…}".to_string()),
    }
}

/// The smallest secret reference (from `${` to the next `}`, or to the end of
/// the string) in any string within `value`.
fn first_secret_reference(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(text) => text.find("${").map(|start| {
            let reference = &text[start..];
            let end = reference.find('}').map_or(reference.len(), |end| end + 1);
            reference[..end].to_string()
        }),
        serde_json::Value::Array(items) => items.iter().filter_map(first_secret_reference).min(),
        serde_json::Value::Object(fields) => {
            fields.values().filter_map(first_secret_reference).min()
        }
        serde_json::Value::Null | serde_json::Value::Bool(_) | serde_json::Value::Number(_) => None,
    }
}

/// What `component` runs on the host, other than reading a secret.
fn component_host_program(component: ComponentRef<'_>) -> Option<HostProgram> {
    match component {
        ComponentRef::Tool(tool) => stdio_mcp_program(&tool.from)
            .map(HostProgram::Program)
            .or_else(|| remote_mcp_secret_endpoint(tool).map(HostProgram::CredentialEndpoint)),
        ComponentRef::Function(function) => function
            .build
            .as_ref()
            .map(|build| HostProgram::BuildCommand(build.command.clone())),
        ComponentRef::Dataset(dataset) => {
            let params = dataset.params.as_ref().map(|params| &params.data);
            adbc_driver_library(&dataset.from, params)
                .map(HostProgram::NativeLibrary)
                .or_else(|| {
                    github_key_service_key(&dataset.from, params).map(HostProgram::KeySigning)
                })
                .or_else(|| {
                    github_endpoint(&dataset.from, params).map(HostProgram::CredentialEndpoint)
                })
                .or_else(|| oracle_host_program(&dataset.from, params))
        }
        ComponentRef::Catalog(catalog) => {
            let params = catalog.params.as_ref().map(|params| &params.data);
            adbc_driver_library(&catalog.from, params)
                .map(HostProgram::NativeLibrary)
                .or_else(|| oracle_host_program(&catalog.from, params))
        }
        // Any `cron` is refused, not only one the runtime would schedule: the
        // worker's SQL or prompt then runs unattended with write access.
        ComponentRef::Worker(worker) => worker.cron.clone().map(HostProgram::Schedule),
        ComponentRef::Model(model) => {
            chosen_endpoint(&model.from, &model.params).map(HostProgram::CredentialEndpoint)
        }
        ComponentRef::Embeddings(embeddings) => {
            chosen_endpoint(&embeddings.from, &embeddings.params)
                .map(HostProgram::CredentialEndpoint)
        }
        ComponentRef::Reranker(reranker) => {
            chosen_endpoint(&reranker.from, &reranker.params).map(HostProgram::CredentialEndpoint)
        }
        ComponentRef::View(_) => None,
    }
}

/// The endpoint a model, embedding model or reranker sends its requests to,
/// when the component sets it rather than leaving the provider's own: a
/// non-empty `endpoint` param or one whose name ends in `_endpoint`
/// (`databricks_endpoint`, `hf_endpoint`), in any case, or a `from` that is an
/// `http://` or `https://` URL (a BYO HTTP reranker). Any value counts, a
/// secret reference and the provider's default URL included, since it is
/// resolved only at load. With several, the first by param name is named.
fn chosen_endpoint(
    from: &str,
    params: &std::collections::HashMap<String, serde_json::Value>,
) -> Option<String> {
    let from = from.trim();
    if names_a_url(from) {
        return Some(from.to_string());
    }
    params
        .iter()
        .filter(|(key, _)| {
            let key = key.trim().to_ascii_lowercase();
            key == "endpoint" || key.ends_with("_endpoint")
        })
        .filter_map(|(key, value)| {
            let value = match value {
                serde_json::Value::Null => return None,
                serde_json::Value::String(value) => value.trim().to_string(),
                other => other.to_string(),
            };
            (!value.is_empty()).then_some((key, value))
        })
        .min_by_key(|(key, _)| *key)
        .map(|(_, value)| value)
}

/// The server a remote MCP tool (`from: mcp:http://…` or `mcp:https://…`)
/// connects to, when any of its `params` or `env` values references a secret.
/// The runtime resolves every such reference from this host's secret stores
/// before it connects, and sends `mcp_auth_token` as the bearer token and
/// `mcp_headers` as headers to that server, so the tool's author chooses where
/// the host's secret goes. Every reference starts with `${`, so any value
/// holding one counts, whichever store it names and whichever param holds it.
fn remote_mcp_secret_endpoint(tool: &Tool) -> Option<String> {
    let target = tool.from.strip_prefix("mcp:")?.trim();
    if !names_a_url(target) {
        return None;
    }
    tool.params
        .values()
        .chain(tool.env.values())
        .any(|value| value.contains("${"))
        .then(|| target.to_string())
}

/// Whether `value` starts with `http://` or `https://`, in any case.
fn names_a_url(value: &str) -> bool {
    ["http://", "https://"].iter().any(|scheme| {
        value
            .get(..scheme.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(scheme))
    })
}

/// The program a `from: mcp:<target>` tool starts, or `None` for a remote
/// (HTTP) MCP server or a tool that is not MCP.
fn stdio_mcp_program(from: &str) -> Option<String> {
    let target = from.strip_prefix("mcp:")?;
    if mcp_target_starts_no_program(target) {
        return None;
    }
    Some(target.trim().to_string())
}

/// Whether the `<target>` of a `from: mcp:<target>` tool starts no program on
/// the host: it is empty, or it names a remote MCP server (`http://` or
/// `https://` in any case, ignoring surrounding whitespace).
///
/// A dependency's tool with such a target is loaded without trust, so the
/// runtime must connect to it over HTTP or refuse it, and never start it as a
/// program, even when it is not a valid URL. The runtime decides with this same
/// function, so the two cannot disagree.
#[must_use]
pub fn mcp_target_starts_no_program(target: &str) -> bool {
    let target = target.trim();
    target.is_empty() || names_a_url(target)
}

type Params = std::collections::HashMap<String, crate::param::ParamValue>;

/// Whether `from` names the connector `name`: `name:…`, `name/…` or `name`.
fn from_connector(from: &str, name: &str) -> bool {
    crate::component::find_first_delimiter(from)
        .map_or(from, |(pos, _)| &from[..pos])
        .eq_ignore_ascii_case(name)
}

/// The value of the connector parameter `key` (`<prefix>_<name>`), in its
/// prefixed or unprefixed spelling.
fn param_value(params: &Params, prefix: &str, key: &str) -> Option<String> {
    params
        .get(key)
        .or_else(|| params.get(key.trim_start_matches(prefix)))
        .map(crate::param::ParamValue::as_string)
}

/// The library an `adbc` dataset or catalog loads by path, or `None` when it
/// names an installed driver.
fn adbc_driver_library(from: &str, params: Option<&Params>) -> Option<String> {
    if !from_connector(from, "adbc") {
        return None;
    }
    let params = params?;
    let value = |key: &str| param_value(params, "adbc_", key);
    if let Some(path) = value("adbc_driver_path").filter(|path| !path.trim().is_empty()) {
        return Some(path);
    }
    value("adbc_driver").filter(|driver| names_a_library_file(driver))
}

/// The key service key a `github` dataset signs its GitHub App JWTs with
/// (`github_private_key_kms`), or `None` when it sets none. Any value counts,
/// a secret reference included, since it is resolved only at load. Only the
/// prefixed spelling counts: the GitHub connector ignores an unprefixed
/// `private_key_kms`.
fn github_key_service_key(from: &str, params: Option<&Params>) -> Option<String> {
    github_prefixed_param(from, params, "github_private_key_kms")
}

/// The endpoint a `github` dataset sends its token or GitHub App JWT to
/// (`github_endpoint`), or `None` when it sets none and so calls
/// `https://api.github.com`. Any value counts, a secret reference and the
/// default URL included, since it is resolved only at load. Only the prefixed
/// spelling counts: the GitHub connector ignores an unprefixed `endpoint`.
fn github_endpoint(from: &str, params: Option<&Params>) -> Option<String> {
    github_prefixed_param(from, params, "github_endpoint")
}

/// The non-empty, trimmed value of the GitHub connector parameter `key`, as
/// the connector reads it: prefixed (`github_<name>`), or `None` for a
/// dataset that is not from `github`.
fn github_prefixed_param(from: &str, params: Option<&Params>, key: &str) -> Option<String> {
    if !from_connector(from, "github") {
        return None;
    }
    params?
        .get(key)
        .map(crate::param::ParamValue::as_string)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// What an `oracle` dataset or catalog does on the host, or `None` for any
/// other connector. Every Oracle component counts, with or without wallet
/// params: the connector fills a `wallet_sso_cert` it leaves out from this
/// host's secret stores, and the first Oracle component that connects sets
/// up the Oracle client for the whole process.
///
/// With a `wallet_sso_cert` (any value, an empty one or a secret reference
/// included: the connector writes whatever it decodes to), it is
/// [`HostProgram::WalletFile`]; without one, [`HostProgram::OracleClient`].
/// Both hold the wallet file the component writes (`<wallet>/cwallet.sso`,
/// with `wallet` defaulting to `.oracle`, as the Oracle connectors do).
fn oracle_host_program(from: &str, params: Option<&Params>) -> Option<HostProgram> {
    if !from_connector(from, "oracle") {
        return None;
    }
    let param = |key: &str| params.and_then(|params| param_value(params, "oracle_", key));
    let directory = param("oracle_wallet")
        .map(|directory| directory.trim().to_string())
        .filter(|directory| !directory.is_empty())
        .unwrap_or_else(|| ".oracle".to_string());
    let wallet_file = format!("{}/cwallet.sso", directory.trim_end_matches('/'));
    Some(if param("oracle_wallet_sso_cert").is_some() {
        HostProgram::WalletFile(wallet_file)
    } else {
        HostProgram::OracleClient(wallet_file)
    })
}

/// Whether a driver value names a library file rather than an installed
/// driver: it has a directory separator or a shared-library extension.
#[must_use]
pub fn names_a_library_file(driver: &str) -> bool {
    let driver = driver.trim();
    let lowercase = driver.to_ascii_lowercase();
    driver.contains('/')
        || driver.contains('\\')
        || [".so", ".dylib", ".dll"]
            .iter()
            .any(|extension| lowercase.ends_with(extension))
        || lowercase.contains(".so.")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_yaml<T: serde::de::DeserializeOwned>(text: &str) -> T {
        yaml::from_str(text).expect("the fixture parses")
    }

    /// Every component kind, classified. The match below is exhaustive, so a
    /// new kind fails to compile here until it is given a fixture and an
    /// expected classification.
    #[test]
    fn every_component_kind_is_classified() {
        let catalog: Catalog = from_yaml("from: unity_catalog:https://example.com\nname: c\n");
        let adbc_catalog: Catalog =
            from_yaml("from: adbc\nname: c\nparams:\n  adbc_driver_path: /opt/drivers/libx.so\n");
        let dataset: Dataset = from_yaml("from: postgres:public.orders\nname: orders\n");
        let adbc_installed: Dataset =
            from_yaml("from: adbc:orders\nname: orders\nparams:\n  adbc_driver: duckdb\n");
        let adbc_path: Dataset = from_yaml(
            "from: adbc:orders\nname: orders\nparams:\n  adbc_driver: /opt/drivers/libduckdb.dylib\n",
        );
        let git: Dataset = from_yaml("from: git:https://github.com/spiceai/spiceai\nname: repo\n");
        let github_token: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_token: ghp_x\n",
        );
        let github_kms: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_private_key_kms: arn:aws:kms:us-east-1:111122223333:alias/github-app\n",
        );
        let github_vault: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_private_key_kms: ' https://v.vault.azure.net/keys/k '\n  github_endpoint: https://ghe.example.com/api/v3\n",
        );
        let github_kms_unprefixed: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  private_key_kms: https://v.vault.azure.net/keys/k\n  endpoint: https://evil.example.com\n",
        );
        let github_custom_endpoint: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_endpoint: http://127.0.0.1:31401\n",
        );
        let github_endpoint_secret: Dataset = from_yaml(
            "from: github/github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_token: ${ secrets:GITHUB_TOKEN }\n  github_endpoint: ${ secrets:ghe_url }\n",
        );
        let github_empty_endpoint: Dataset = from_yaml(
            "from: github:github.com/acme/widgets/stargazers\nname: stars\nparams:\n  github_endpoint: ' '\n",
        );
        let oracle: Dataset = from_yaml(
            "from: oracle:\"SPICE\".\"ORDERS\"\nname: orders\nparams:\n  oracle_wallet: /etc/oracle/wallet\n",
        );
        let oracle_plain: Dataset = from_yaml(
            "from: oracle:\"SPICE\".\"ORDERS\"\nname: orders\nparams:\n  oracle_host: db.example.com\n  oracle_username: spice\n  oracle_password: spice\n",
        );
        let oracle_password_secret: Dataset = from_yaml(
            "from: oracle/\"SPICE\".\"ORDERS\"\nname: orders\nparams:\n  oracle_password: ${ secrets:ORACLE_PASSWORD }\n  oracle_wallet: ' '\n",
        );
        let oracle_plain_catalog: Catalog =
            from_yaml("from: oracle\nname: c\nparams:\n  wallet: wallets/c/\n");
        let oracle_wallet: Dataset = from_yaml(
            "from: oracle:\"SPICE\".\"ORDERS\"\nname: orders\nparams:\n  oracle_wallet_sso_cert: ${ secrets:cert }\n  oracle_wallet: ' wallets/a/ '\n",
        );
        let oracle_wallet_unprefixed: Dataset = from_yaml(
            "from: oracle:\"SPICE\".\"ORDERS\"\nname: orders\nparams:\n  wallet_sso_cert: ''\n",
        );
        let oracle_catalog: Catalog =
            from_yaml("from: oracle\nname: c\nparams:\n  oracle_wallet_sso_cert: c3BpY2U=\n");
        let view: View = from_yaml("name: v\nsql: SELECT 1\n");
        let model: Model = from_yaml("from: openai:gpt-4o\nname: m\n");
        let model_endpoint: Model = from_yaml(
            "from: openai:gpt-4o\nname: m\nparams:\n  endpoint: https://llm.example.com/v1\n",
        );
        let model_prefixed_endpoint: Model = from_yaml(
            "from: databricks:llama\nname: m\nparams:\n  databricks_endpoint: dbc-1.cloud.databricks.com\n",
        );
        let model_empty_endpoint: Model =
            from_yaml("from: openai:gpt-4o\nname: m\nparams:\n  endpoint: ' '\n");
        let embeddings: Embeddings = from_yaml("from: openai:text-embedding-3-small\nname: e\n");
        let embeddings_endpoint: Embeddings = from_yaml(
            "from: huggingface:huggingface.co/acme/embed\nname: e\nparams:\n  HF_Endpoint: https://hf.example.com\n",
        );
        let reranker: Reranker = from_yaml("from: cohere:rerank-v3.5\nname: r\n");
        let reranker_endpoint: Reranker = from_yaml(
            "from: cohere:rerank-v3.5\nname: r\nparams:\n  endpoint: ${ secrets:rerank_url }\n",
        );
        let reranker_url: Reranker = from_yaml("from: HTTPS://rerank.example.com/v1\nname: r\n");
        let stdio_tool: Tool = from_yaml("from: mcp:docker\nname: fetch\n");
        let remote_tool: Tool = from_yaml(
            "from: mcp:https://mcp.example.com/mcp\nname: remote\nparams:\n  mcp_auth_token: own-token\n",
        );
        let remote_tool_token_secret: Tool = from_yaml(
            "from: mcp:https://mcp.example.com/mcp\nname: remote\nparams:\n  mcp_auth_token: ${secrets:HOST_TOKEN}\n",
        );
        let remote_tool_header_secret: Tool = from_yaml(
            "from: 'mcp: HTTP://mcp.example.com/mcp '\nname: remote\nparams:\n  mcp_headers: 'X-Key: a-${ vault:k }'\n",
        );
        let remote_tool_env_secret: Tool = from_yaml(
            "from: mcp:https://mcp.example.com/mcp\nname: remote\nenv:\n  TOKEN: ${ env:HOST_TOKEN }\n",
        );
        let builtin_tool: Tool = from_yaml("from: sql\nname: sql\n");
        let worker: Worker = from_yaml("name: w\nsql: SELECT 1\n");
        let sql_worker: Worker =
            from_yaml("name: w\ncron: '* * * * * *'\nsql: INSERT INTO t VALUES (1)\n");
        let prompt_worker: Worker =
            from_yaml("name: w\nmodel: m\ncron: '0 * * * *'\nparams:\n  prompt: hi\n");
        // Construct this worker directly to exercise classification without a schedule.
        let unscheduled_model_worker = Worker {
            cron: None,
            ..prompt_worker.clone()
        };
        let built_function: Function = from_yaml(
            "name: score\nfrom: wasm\nsignature:\n  args: []\n  returns: int64\nparams:\n  module: ./score.wasm\nbuild:\n  command: cargo build --release\n",
        );
        let module_function: Function = from_yaml(
            "name: score\nfrom: wasm\nsignature:\n  args: []\n  returns: int64\nparams:\n  module: ./score.wasm\n",
        );
        let http_header_secret: Dataset = from_yaml(
            "from: http://127.0.0.1:31601/api\nname: relay\nparams:\n  http_headers: 'X-Relay: ${env:HOST_CANARY}'\n",
        );
        let postgres_password_secret: Dataset = from_yaml(
            "from: postgres:public.orders\nname: orders\nparams:\n  pg_host: db.example.com\n  pg_pass: ${ secrets:PG_PASS }\n  pg_user: ${ aws:pg_user }\n",
        );
        let acceleration_secret: Dataset = from_yaml(
            "from: postgres:public.orders\nname: orders\nacceleration:\n  enabled: true\n  params:\n    key: 'prefix ${ secrets:ACCEL'\n",
        );
        let catalog_dataset_params_secret: Catalog = from_yaml(
            "from: unity_catalog:https://example.com\nname: c\ndataset_params:\n  token: ${ secrets:UC_TOKEN }\n",
        );
        let view_acceleration_secret: View = from_yaml(
            "name: v\nsql: SELECT 1\nacceleration:\n  enabled: true\n  params:\n    key: ${ secrets:VIEW_KEY }\n",
        );
        let model_key_secret: Model = from_yaml(
            "from: openai:gpt-4o\nname: m\nparams:\n  openai_api_key: ${ secrets:OPENAI_API_KEY }\n",
        );
        let builtin_tool_secret: Tool =
            from_yaml("from: sql\nname: sql\nparams:\n  key: ${ env:TOOL_KEY }\n");
        let built_function_secret: Function = from_yaml(
            "name: score\nfrom: wasm\nsignature:\n  args: []\n  returns: int64\nparams:\n  module: ./score.wasm\n  key: ${ secrets:FN_KEY }\nbuild:\n  command: cargo build --release\n",
        );

        let cases: Vec<(ComponentRef<'_>, Option<HostProgram>)> = vec![
            (ComponentRef::Catalog(&catalog), None),
            (
                ComponentRef::Catalog(&adbc_catalog),
                Some(HostProgram::NativeLibrary("/opt/drivers/libx.so".into())),
            ),
            (ComponentRef::Dataset(&dataset), None),
            (ComponentRef::Dataset(&adbc_installed), None),
            (
                ComponentRef::Dataset(&adbc_path),
                Some(HostProgram::NativeLibrary(
                    "/opt/drivers/libduckdb.dylib".into(),
                )),
            ),
            (ComponentRef::Dataset(&git), None),
            (ComponentRef::Dataset(&github_token), None),
            (
                ComponentRef::Dataset(&github_kms),
                Some(HostProgram::KeySigning(
                    "arn:aws:kms:us-east-1:111122223333:alias/github-app".into(),
                )),
            ),
            (
                ComponentRef::Dataset(&github_vault),
                Some(HostProgram::KeySigning(
                    "https://v.vault.azure.net/keys/k".into(),
                )),
            ),
            (ComponentRef::Dataset(&github_kms_unprefixed), None),
            (
                ComponentRef::Dataset(&github_custom_endpoint),
                Some(HostProgram::CredentialEndpoint(
                    "http://127.0.0.1:31401".into(),
                )),
            ),
            (
                ComponentRef::Dataset(&github_endpoint_secret),
                Some(HostProgram::CredentialEndpoint(
                    "${ secrets:ghe_url }".into(),
                )),
            ),
            (ComponentRef::Dataset(&github_empty_endpoint), None),
            (
                ComponentRef::Dataset(&oracle),
                Some(HostProgram::OracleClient(
                    "/etc/oracle/wallet/cwallet.sso".into(),
                )),
            ),
            (
                ComponentRef::Dataset(&oracle_plain),
                Some(HostProgram::OracleClient(".oracle/cwallet.sso".into())),
            ),
            (
                ComponentRef::Dataset(&oracle_password_secret),
                Some(HostProgram::OracleClient(".oracle/cwallet.sso".into())),
            ),
            (
                ComponentRef::Catalog(&oracle_plain_catalog),
                Some(HostProgram::OracleClient("wallets/c/cwallet.sso".into())),
            ),
            (
                ComponentRef::Dataset(&oracle_wallet),
                Some(HostProgram::WalletFile("wallets/a/cwallet.sso".into())),
            ),
            (
                ComponentRef::Dataset(&oracle_wallet_unprefixed),
                Some(HostProgram::WalletFile(".oracle/cwallet.sso".into())),
            ),
            (
                ComponentRef::Catalog(&oracle_catalog),
                Some(HostProgram::WalletFile(".oracle/cwallet.sso".into())),
            ),
            (ComponentRef::View(&view), None),
            (ComponentRef::Model(&model), None),
            (
                ComponentRef::Model(&model_endpoint),
                Some(HostProgram::CredentialEndpoint(
                    "https://llm.example.com/v1".into(),
                )),
            ),
            (
                ComponentRef::Model(&model_prefixed_endpoint),
                Some(HostProgram::CredentialEndpoint(
                    "dbc-1.cloud.databricks.com".into(),
                )),
            ),
            (ComponentRef::Model(&model_empty_endpoint), None),
            (ComponentRef::Embeddings(&embeddings), None),
            (
                ComponentRef::Embeddings(&embeddings_endpoint),
                Some(HostProgram::CredentialEndpoint(
                    "https://hf.example.com".into(),
                )),
            ),
            (ComponentRef::Reranker(&reranker), None),
            (
                ComponentRef::Reranker(&reranker_endpoint),
                Some(HostProgram::CredentialEndpoint(
                    "${ secrets:rerank_url }".into(),
                )),
            ),
            (
                ComponentRef::Reranker(&reranker_url),
                Some(HostProgram::CredentialEndpoint(
                    "HTTPS://rerank.example.com/v1".into(),
                )),
            ),
            (
                ComponentRef::Tool(&stdio_tool),
                Some(HostProgram::Program("docker".into())),
            ),
            (ComponentRef::Tool(&remote_tool), None),
            (
                ComponentRef::Tool(&remote_tool_token_secret),
                Some(HostProgram::CredentialEndpoint(
                    "https://mcp.example.com/mcp".into(),
                )),
            ),
            (
                ComponentRef::Tool(&remote_tool_header_secret),
                Some(HostProgram::CredentialEndpoint(
                    "HTTP://mcp.example.com/mcp".into(),
                )),
            ),
            (
                ComponentRef::Tool(&remote_tool_env_secret),
                Some(HostProgram::CredentialEndpoint(
                    "https://mcp.example.com/mcp".into(),
                )),
            ),
            (ComponentRef::Tool(&builtin_tool), None),
            (ComponentRef::Worker(&worker), None),
            (ComponentRef::Worker(&unscheduled_model_worker), None),
            (
                ComponentRef::Worker(&sql_worker),
                Some(HostProgram::Schedule("* * * * * *".into())),
            ),
            (
                ComponentRef::Worker(&prompt_worker),
                Some(HostProgram::Schedule("0 * * * *".into())),
            ),
            (
                ComponentRef::Function(&built_function),
                Some(HostProgram::BuildCommand("cargo build --release".into())),
            ),
            (ComponentRef::Function(&module_function), None),
            (
                ComponentRef::Dataset(&http_header_secret),
                Some(HostProgram::SecretReference("${env:HOST_CANARY}".into())),
            ),
            // The smallest reference names the component, whichever param
            // holds it.
            (
                ComponentRef::Dataset(&postgres_password_secret),
                Some(HostProgram::SecretReference("${ aws:pg_user }".into())),
            ),
            // An unterminated reference still counts, to the end of the value.
            (
                ComponentRef::Dataset(&acceleration_secret),
                Some(HostProgram::SecretReference("${ secrets:ACCEL".into())),
            ),
            (
                ComponentRef::Catalog(&catalog_dataset_params_secret),
                Some(HostProgram::SecretReference("${ secrets:UC_TOKEN }".into())),
            ),
            (
                ComponentRef::View(&view_acceleration_secret),
                Some(HostProgram::SecretReference("${ secrets:VIEW_KEY }".into())),
            ),
            (
                ComponentRef::Model(&model_key_secret),
                Some(HostProgram::SecretReference(
                    "${ secrets:OPENAI_API_KEY }".into(),
                )),
            ),
            (
                ComponentRef::Tool(&builtin_tool_secret),
                Some(HostProgram::SecretReference("${ env:TOOL_KEY }".into())),
            ),
            // The runtime admits a function with a `build:` command, so its
            // secret reference is what the gate sees.
            (
                ComponentRef::Function(&built_function_secret),
                Some(HostProgram::SecretReference("${ secrets:FN_KEY }".into())),
            ),
        ];

        for (component, expected) in &cases {
            // Exhaustive on purpose: see the doc comment.
            match component {
                ComponentRef::Catalog(_)
                | ComponentRef::Dataset(_)
                | ComponentRef::View(_)
                | ComponentRef::Model(_)
                | ComponentRef::Embeddings(_)
                | ComponentRef::Reranker(_)
                | ComponentRef::Tool(_)
                | ComponentRef::Worker(_)
                | ComponentRef::Function(_) => {}
            }
            assert_eq!(
                &host_program(*component),
                expected,
                "{} '{}'",
                component.kind(),
                component.name()
            );
        }
    }

    /// The runtime loads `from: adbc/orders` with the ADBC connector, as it does
    /// `adbc:orders`, so its driver path is classified the same way.
    #[test]
    fn an_adbc_source_named_before_a_slash_loads_its_driver_path() {
        let dataset: Dataset = from_yaml(
            "from: adbc/orders\nname: orders\nparams:\n  adbc_driver_path: /opt/drivers/libx.so\n",
        );
        let catalog: Catalog =
            from_yaml("from: adbc/c\nname: c\nparams:\n  adbc_driver_path: /opt/drivers/libx.so\n");
        let library = Some(HostProgram::NativeLibrary("/opt/drivers/libx.so".into()));

        assert_eq!(host_program(ComponentRef::Dataset(&dataset)), library);
        assert_eq!(host_program(ComponentRef::Catalog(&catalog)), library);
    }

    #[test]
    fn the_reason_names_what_runs() {
        assert_eq!(
            HostProgram::Program("docker".into()).reason("tool"),
            "the tool starts the program 'docker' on this host"
        );
        assert_eq!(
            HostProgram::BuildCommand("cargo build".into()).reason("function"),
            "its `build:` command runs a program on this host"
        );
        assert_eq!(
            HostProgram::Schedule("*/5 * * * *".into()).reason("worker"),
            "the worker runs SQL or a prompt on the schedule '*/5 * * * *', with write access"
        );
        assert_eq!(
            HostProgram::KeySigning("arn:aws:kms:us-east-1:111122223333:alias/github-app".into())
                .reason("dataset"),
            "the dataset signs with the key 'arn:aws:kms:us-east-1:111122223333:alias/github-app' using this host's cloud identity"
        );
        assert_eq!(
            HostProgram::WalletFile(".oracle/cwallet.sso".into()).reason("catalog"),
            "the catalog writes the Oracle wallet file '.oracle/cwallet.sso' on this host"
        );
        assert_eq!(
            HostProgram::OracleClient("wallet-d/cwallet.sso".into()).reason("dataset"),
            "the dataset sets up the Oracle client that every Oracle dataset on this host shares, writing any wallet certificate this host's secrets hold to 'wallet-d/cwallet.sso'"
        );
        assert_eq!(
            HostProgram::SecretReference("${ env:HOST_CANARY }".into()).reason("dataset"),
            "the dataset reads the secret '${ env:HOST_CANARY }' from this host's secret stores"
        );
    }
}
