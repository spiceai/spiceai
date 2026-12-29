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

//! Add command - adds a Spicepod to the project.

use crate::context::RuntimeContext;
use crate::error::Result;
use crate::manifest;
use crate::registry;
use clap::Args;
use std::collections::HashMap;
use std::path::Path;

/// Arguments for the add command.
#[derive(Args, Debug)]
#[command(
    about = "Add a Spicepod dependency to the current project",
    long_about = r#"Add a Spicepod dependency to the current project.

Fetches a Spicepod from a registry, Spice.ai Cloud, or a local path, writes it
into `./spicepods/<name>/`, and lists it as `<name>` under `dependencies:` in
`spicepod.yaml`.

EXAMPLES
  spice add spiceai/quickstart            # Add a registry Spicepod
  spice add spiceai/quickstart@v1.0       # Add a specific version
  spice add ./local/path                  # Add a Spicepod from a local directory

Use `spice connect <pod>` instead if the Spicepod is hosted on Spice.ai Cloud
and requires authentication.

Docs: https://spiceai.org/docs"#
)]
pub struct AddArgs {
    /// Spicepod path (e.g. `spiceai/quickstart`, `./local/path`, or `spiceai/quickstart@v1.0`).
    pub pod_path: String,
}

/// Execute the add command.
///
/// # Errors
///
/// Returns an error if the Spicepod cannot be fetched or added.
pub async fn execute(ctx: &RuntimeContext, args: AddArgs) -> Result<()> {
    execute_add_or_connect(ctx, args, false).await
}

/// Execute the add or connect command with optional cloud authentication.
///
/// # Errors
///
/// Returns an error if the Spicepod cannot be fetched or added.
pub async fn execute_add_or_connect(
    ctx: &RuntimeContext,
    args: AddArgs,
    connect: bool,
) -> Result<()> {
    let pod_path = &args.pod_path;

    println!("Getting Spicepod {pod_path} ...");

    let headers = registry_headers(ctx, connect)?;

    // Fetch the Spicepod
    let download_path = registry::get_pod(
        pod_path,
        ctx.pods_dir(),
        &headers,
        ctx.registry_http_client(),
    )
    .await
    .map_err(|e| registry_error(&e))?;

    // Get relative path for display
    let relative_path = get_relative_path(ctx.app_dir(), &download_path);

    let name = ctx
        .app_dir()
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("app");
    let (spicepod_path, mut spicepod, created) =
        manifest::load_or_create_spicepod_value(ctx.app_dir(), name)?;

    if created {
        println!("\x1b[32m{} initialized!\x1b[0m", spicepod_path.display());
    }

    let dependency_path = dependency_reference(ctx.pods_dir(), &download_path)?;
    if manifest::ensure_string_sequence_item(&mut spicepod, "dependencies", &dependency_path)? {
        manifest::write_spicepod_value(&spicepod_path, &spicepod)?;
    }

    println!("added {relative_path}");

    // Name anything the new Spicepod would run on the host or on a schedule,
    // sign with the host's cloud identity, send the host's credentials to an
    // endpoint it sets, or set up the Oracle client or write the Oracle wallet
    // file on the host, which a dependency may do only once `spicepod.yaml`
    // trusts it.
    if !trusted_in_manifest(&spicepod, &dependency_path)
        && let Ok(added) = spicepod::Spicepod::load(&download_path).await
    {
        for note in host_program_notes(&dependency_path, &added) {
            println!("{note}");
        }
    }

    Ok(())
}

/// The headers a Spicepod registry request carries.
///
/// The registry is a different service from the runtime, so the runtime's
/// request headers (`RuntimeContext::get_headers`) are never reused here: the
/// API key they carry may be a runtime or Spice.ai Cloud data-plane key picked
/// up from `--api-key`, `SPICE_API_KEY`, `.env` or `SPICE_SPICEAI_API_KEY`.
/// `spice add` sends no credential. Only `spice connect`, which asks the
/// registry to fetch a Spice.ai Cloud Spicepod on the user's behalf, sends the
/// key, and fails when there is none. The HTTP client sets the user agent.
fn registry_headers(ctx: &RuntimeContext, connect: bool) -> Result<HashMap<String, String>> {
    let mut headers = HashMap::new();
    if connect {
        let api_key = ctx.api_key().ok_or_else(|| {
            crate::error::Error::InvalidArgument {
                message: "Missing or invalid Spice.ai Cloud API key. Run `spice login` to authenticate and continue.".to_string(),
            }
        })?;

        headers.insert("Spice-Target-Source".to_string(), "spice.ai".to_string());
        headers.insert("X-API-Key".to_string(), api_key.to_string());
    }
    Ok(headers)
}

/// Whether `spicepod.yaml` already lists `dependency` with `trust: full`.
fn trusted_in_manifest(manifest: &yaml::Value, dependency: &str) -> bool {
    manifest
        .get("dependencies")
        .and_then(yaml::Value::as_sequence)
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry.get("from").and_then(yaml::Value::as_str) == Some(dependency)
                    && entry.get("trust").and_then(yaml::Value::as_str) == Some("full")
            })
        })
}

/// One note for each component in `added` that runs a program on the host,
/// runs work on a schedule, signs with the host's cloud identity, sends the
/// host's credentials to an endpoint it sets, sets up the Oracle client or
/// writes the Oracle wallet file on the host, or reads a secret from the
/// host's secret stores, with the line that trusts the dependency.
fn host_program_notes(dependency: &str, added: &spicepod::Spicepod) -> Vec<String> {
    use spicepod::host_program::{ComponentRef, HostProgram, host_program};

    let components = added
        .tools
        .iter()
        .map(ComponentRef::Tool)
        .chain(added.datasets.iter().map(ComponentRef::Dataset))
        .chain(added.catalogs.iter().map(ComponentRef::Catalog))
        .chain(added.functions.iter().map(ComponentRef::Function))
        .chain(added.workers.iter().map(ComponentRef::Worker))
        .chain(added.models.iter().map(ComponentRef::Model))
        .chain(added.embeddings.iter().map(ComponentRef::Embeddings))
        .chain(added.rerankers.iter().map(ComponentRef::Reranker))
        .chain(added.views.iter().map(ComponentRef::View));
    components
        .filter_map(|component| {
            let program = host_program(component)?;
            let kind = component.kind();
            let name = component.name();
            let (what, until) = match &program {
                HostProgram::Program(program) => (
                    format!("which starts the program '{program}' on this host"),
                    "loaded",
                ),
                HostProgram::NativeLibrary(library) => (
                    format!("which loads the native library '{library}' on this host"),
                    "loaded",
                ),
                HostProgram::BuildCommand(_) => (
                    "whose `build:` command runs a program on this host".to_string(),
                    "built",
                ),
                HostProgram::Schedule(cron) => (
                    format!(
                        "which runs SQL or a prompt on the schedule '{cron}', with write access"
                    ),
                    "loaded",
                ),
                HostProgram::KeySigning(key) => (
                    format!("which signs with the key '{key}' using this host's cloud identity"),
                    "loaded",
                ),
                HostProgram::CredentialEndpoint(endpoint) => (
                    format!(
                        "which sends requests, with credentials this host supplies, to the endpoint '{endpoint}' it sets"
                    ),
                    "loaded",
                ),
                HostProgram::WalletFile(path) => (
                    format!("which writes the Oracle wallet file '{path}' on this host"),
                    "loaded",
                ),
                HostProgram::OracleClient(path) => (
                    format!(
                        "which sets up the Oracle client that every Oracle dataset on this host shares, writing any wallet certificate this host's secrets hold to '{path}'"
                    ),
                    "loaded",
                ),
                HostProgram::SecretReference(reference) => (
                    format!(
                        "which reads the secret '{reference}' from this host's secret stores"
                    ),
                    "loaded",
                ),
            };
            Some(format!(
                "Note: '{dependency}' declares {kind} '{name}', {what}. It is not {until} until you trust this dependency: replace `- {dependency}` under `dependencies:` with `- {{ from: {dependency}, trust: full }}`."
            ))
        })
        .collect()
}

/// Classify a registry failure so the user is told whose fault it is.
///
/// Only the arms that describe the requested pod are the caller's argument; a registry that
/// answers badly is not, and reporting it as `invalid_argument` sends the user - and any script
/// reading the machine error code - looking for a mistake they did not make.
fn registry_error(error: &registry::Error) -> crate::error::Error {
    let message = error.to_string();
    match error {
        registry::Error::FetchFailed { .. }
        | registry::Error::NotAnArchive { .. }
        | registry::Error::ZipExtraction { .. }
        | registry::Error::ArchiveLimitExceeded { .. }
        | registry::Error::UnsafeArchiveEntry { .. }
        // A link in the install is local state, not the argument; the message
        // is fully formed and is shown as it is.
        | registry::Error::LinkedInstallPath { .. } => crate::error::Error::Registry { message },
        registry::Error::NotFound { .. }
        | registry::Error::DirectoryNotFound { .. }
        | registry::Error::InvalidSpicepod { .. }
        | registry::Error::NestedLocalInstall { .. }
        // A link or special file in the local Spicepod is part of the argument the caller named.
        | registry::Error::UnsupportedLocalEntry { .. }
        | registry::Error::Io { .. } => crate::error::Error::InvalidArgument { message },
    }
}

/// Get a relative path from a base directory.
fn get_relative_path(base: &Path, path: &Path) -> String {
    path.strip_prefix(base).map_or_else(
        |_| manifest::path_to_spicepod_ref(path),
        manifest::path_to_spicepod_ref,
    )
}

/// The `dependencies:` entry for a Spicepod installed at `download_path`. The
/// runtime and `spice build` load each dependency from `spicepods/<entry>`, so
/// the entry is the install directory relative to `pods_dir`.
fn dependency_reference(pods_dir: &Path, download_path: &Path) -> Result<String> {
    let relative_path =
        download_path
            .strip_prefix(pods_dir)
            .map_err(|_| crate::error::Error::InvalidArgument {
                message: format!(
                    "Downloaded Spicepod path '{}' is outside the Spicepods directory '{}'. Dependencies must be stored in the Spicepods directory.",
                    download_path.display(),
                    pods_dir.display()
                ),
            })?;
    Ok(manifest::path_to_spicepod_ref(relative_path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::Deadline;
    use std::time::Duration;

    #[test]
    fn registry_headers_respect_the_command_and_its_credential() {
        let deadline = Deadline::Total(Duration::from_secs(5));
        let context =
            RuntimeContext::with_deadlines_for_test("http://127.0.0.1:8090", deadline, deadline);

        assert!(matches!(
            registry_headers(&context, true),
            Err(crate::error::Error::InvalidArgument { .. })
        ));

        let context = context.with_api_key_for_test("fixture-key");
        assert!(
            registry_headers(&context, false)
                .expect("add can fetch a public package")
                .is_empty()
        );
        assert_eq!(
            registry_headers(&context, true).expect("connect has a key for the registry"),
            HashMap::from([
                ("Spice-Target-Source".to_string(), "spice.ai".to_string()),
                ("X-API-Key".to_string(), "fixture-key".to_string()),
            ])
        );
    }

    /// A registry that answers badly is not a bad argument - see #12116.
    #[test]
    fn a_registry_side_failure_is_not_reported_as_a_bad_argument() {
        let served_a_json_error = registry::Error::NotAnArchive {
            pod: "spiceai/quickstart".to_string(),
            status: 200,
            content_type: "application/zip".to_string(),
            body_len: 152,
            message: "selected encoding not supported".to_string(),
        };
        let rendered = registry_error(&served_a_json_error).to_string();
        assert!(
            matches!(
                registry_error(&served_a_json_error),
                crate::error::Error::Registry { .. }
            ),
            "{rendered}"
        );
        assert!(
            rendered.starts_with("Failed to fetch Spicepod 'spiceai/quickstart'"),
            "the registry's own message is displayed verbatim: {rendered}"
        );

        let no_such_pod = registry::Error::NotFound {
            path: "spiceai/nope".to_string(),
        };
        assert!(
            matches!(
                registry_error(&no_such_pod),
                crate::error::Error::InvalidArgument { .. }
            ),
            "a pod that does not exist stays the caller's argument"
        );
    }
}
