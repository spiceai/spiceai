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

//! The name a host-network source container reaches `spiced` at, and the HTTP
//! `Host` policy that has to answer to it.
//!
//! Under a rootful Docker daemon the runner gives such a container
//! `host.docker.internal` (`${instance.host_from_container}`). `spiced`
//! answers a `Host` that is not an IP address or a local name only when the
//! name is in `runtime.allowed_hosts` (or in the deprecated
//! `runtime.mcp.allowed_hosts`, when only that is set), or when it requires
//! authentication and neither list is set
//! (`crates/runtime/src/http/host_policy.rs`). A container that posts to
//! `spiced` by that name, as Debezium Server's HTTP sink does, is refused
//! unless the spicepod lets it in.
//!
//! So the spicepod `spiced` is served adds `<name>:<HTTP port>` to the list in
//! effect, or starts `runtime.allowed_hosts` with it when there is none and
//! `spiced` requires no authentication. Only the served copy carries it, never
//! the instance's own spicepod: a later patch that configures authentication
//! serves a spicepod that answers to any host again, as the script wrote it.
//! And only a `spiced` with that policy is served it: the releases before it
//! (2.4 and earlier) refuse a spicepod that sets `runtime.allowed_hosts`, and
//! answer to any `Host` anyway.

use std::{borrow::Cow, path::Path};

use anyhow::{Context, Result};
use serde_json::{Map, Value, json};

use super::arg_value;

/// The name and port a host-network source container reaches `spiced` at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ContainerHost {
    name: String,
    http_port: u16,
}

/// The host list an entry joined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Joined {
    /// `runtime.allowed_hosts`, which the script set.
    Existing,
    /// `runtime.allowed_hosts`, which the entry started.
    Started,
    /// The deprecated `runtime.mcp.allowed_hosts`, set without
    /// `runtime.allowed_hosts`: setting both stops `spiced` from starting.
    DeprecatedMcp,
}

/// The `runtime` keys whose `--set-runtime` override decides the `Host`
/// policy after `spiced` reads the spicepod.
const POLICY_KEYS: [&str; 4] = ["auth", "tls", "allowed_hosts", "mcp"];

/// The first `spiced` version with the HTTP `Host` policy and
/// `runtime.allowed_hosts`, as (major, minor).
const HOST_POLICY_SINCE: (u64, u64) = (2, 5);

/// Whether `binary` has the HTTP `Host` policy, by its `--version`: a `spiced`
/// that reports a version before [`HOST_POLICY_SINCE`] does not, and refuses a
/// spicepod that sets `runtime.allowed_hosts`. A version that cannot be read
/// counts as having it, as the build under test does.
pub(super) async fn has_host_policy(binary: &Path) -> bool {
    match tokio::process::Command::new(binary)
        .arg("--version")
        .output()
        .await
    {
        Ok(output) => version_has_host_policy(&String::from_utf8_lossy(&output.stdout)),
        Err(_) => true,
    }
}

/// [`has_host_policy`] for a `--version` line such as
/// `v2.5.0-unstable+models (16ba45aa3b)` or `v2.4.3+models`.
fn version_has_host_policy(version: &str) -> bool {
    let Some(number) = version
        .split_whitespace()
        .next()
        .and_then(|word| word.strip_prefix('v'))
        .and_then(|word| word.split(['-', '+']).next())
    else {
        return true;
    };
    let mut parts = number.split('.').map(str::parse::<u64>);
    match (parts.next(), parts.next()) {
        (Some(Ok(major)), Some(Ok(minor))) => (major, minor) >= HOST_POLICY_SINCE,
        _ => true,
    }
}

impl ContainerHost {
    /// The name containers reach `spiced` at when it is a name rather than an
    /// address, which the `Host` policy answers to anyway.
    pub(super) fn named(host: &str, http_port: u16) -> Option<Self> {
        host.parse::<std::net::IpAddr>().is_err().then(|| Self {
            name: host.to_string(),
            http_port,
        })
    }

    /// The host list entry: the name on the port `spiced` serves HTTP on, and
    /// no other port.
    fn entry(&self) -> String {
        format!("{}:{}", self.name, self.http_port)
    }

    /// Adds [`Self::entry`] to the host list `spiced` uses with `spicepod` and
    /// `spiced_args`, where `spiced` would otherwise refuse it, and returns the
    /// list it joined. A spicepod under which `spiced` answers to it already
    /// (any host, or an entry for this name or this name and port), or whose
    /// policy `--set-runtime` decides, is left as it is.
    pub(super) fn allow(&self, spicepod: &mut Value, spiced_args: &[String]) -> Option<Joined> {
        if decided_by_arguments(spiced_args) {
            return None;
        }
        let runtime = spicepod
            .as_object_mut()?
            .entry("runtime")
            .or_insert_with(|| json!({}))
            .as_object_mut()?;
        let is_set = |value: Option<&Value>| value.is_some_and(|value| !value.is_null());
        let joined = if is_set(runtime.get("allowed_hosts")) {
            Joined::Existing
        } else if is_set(runtime.get("mcp").and_then(|mcp| mcp.get("allowed_hosts"))) {
            Joined::DeprecatedMcp
        } else if requires_auth(runtime, spiced_args) {
            // `spiced` answers to any host.
            return None;
        } else {
            runtime.insert("allowed_hosts".into(), json!([]));
            Joined::Started
        };
        let Value::Array(hosts) = host_list(runtime, joined)? else {
            return None;
        };
        let entry = self.entry();
        let answers = hosts
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .any(|listed| {
                listed == "*"
                    || listed.eq_ignore_ascii_case(&self.name)
                    || listed.eq_ignore_ascii_case(&entry)
            });
        if answers {
            return None;
        }
        hosts.push(json!(entry));
        Some(joined)
    }

    /// Removes the entry [`Self::allow`] added to `joined` from a spicepod
    /// that was served with it, such as the one a `spice` command rewrote.
    /// Returns whether it was there.
    pub(super) fn forget(&self, spicepod: &mut Value, joined: Joined) -> bool {
        let Some(runtime) = spicepod.get_mut("runtime").and_then(Value::as_object_mut) else {
            return false;
        };
        let entry = self.entry();
        let Some(Value::Array(hosts)) = host_list(runtime, joined) else {
            return false;
        };
        let Some(at) = hosts
            .iter()
            .rposition(|listed| listed.as_str() == Some(entry.as_str()))
        else {
            return false;
        };
        hosts.remove(at);
        if joined == Joined::Started && hosts.is_empty() {
            runtime.remove("allowed_hosts");
        }
        true
    }
}

/// The spicepod a `spiced` is given: `spicepod_yaml`, unless `host` is set and
/// the `Host` policy would refuse it, in which case `spicepod` with
/// [`ContainerHost::allow`] applied; and the host list the entry joined, if added.
pub(super) fn served_with_entry<'a>(
    spicepod: &Value,
    spicepod_yaml: &'a str,
    host: Option<&ContainerHost>,
    spiced_args: &[String],
) -> Result<(Cow<'a, str>, Option<Joined>)> {
    if let Some(host) = host {
        let mut served = spicepod.clone();
        if let Some(joined) = host.allow(&mut served, spiced_args) {
            return Ok((Cow::Owned(yaml::to_string(&served)?), Some(joined)));
        }
    }
    Ok((Cow::Borrowed(spicepod_yaml), None))
}

/// The host lists a `spice` command assigned itself, through `--set`,
/// `--file`, or `--stdin`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Assigned {
    /// `runtime.allowed_hosts`.
    pub(super) root: bool,
    /// The deprecated `runtime.mcp.allowed_hosts`.
    pub(super) mcp: bool,
}

impl Assigned {
    /// Whether the command assigned any host list.
    pub(super) fn any(self) -> bool {
        self.root || self.mcp
    }

    /// What a command that exited with `success` assigned: nothing when it
    /// failed, whatever its flags said.
    pub(super) fn if_succeeded(self, success: bool) -> Self {
        if success { self } else { Self::default() }
    }

    /// Whether the command assigned the list an entry `joined`.
    fn covers(self, joined: Joined) -> bool {
        match joined {
            Joined::Existing | Joined::Started => self.root,
            Joined::DeprecatedMcp => self.mcp,
        }
    }

    /// Records the list at `segments`, a path relative to the `runtime`
    /// section `spice runtime configure` edits: only `allowed_hosts` and
    /// `mcp.allowed_hosts` are host lists (`params.allowed_hosts`, say, is not).
    fn add_path(&mut self, segments: &[&str]) {
        match segments {
            [key] if key.trim() == "allowed_hosts" => self.root = true,
            [parent, key] if parent.trim() == "mcp" && key.trim() == "allowed_hosts" => {
                self.mcp = true;
            }
            _ => {}
        }
    }
}

/// Removes the entry from a spicepod a `spice` command rewrote, only when the
/// file it rewrote actually carried one (`on_disk`, the list the entry was
/// written into, as tracked when the file was served) and the command did
/// not assign that list itself. Returns whether the rewritten spicepod still
/// carried the injected entry, which is what the file on disk carries until
/// the next served write: a list the script or the command set itself
/// (`--set`, `--file`, or `--stdin`) is never touched, while the entry is
/// still taken out of the other list, which `spiced` refuses to run with
/// both set.
pub(super) fn forget_written(
    host: Option<&ContainerHost>,
    on_disk: Option<Joined>,
    spicepod: &mut Value,
    assigned: Assigned,
) -> bool {
    match (host, on_disk) {
        (Some(host), Some(joined)) if !assigned.covers(joined) => host.forget(spicepod, joined),
        _ => false,
    }
}

/// The instance spicepod and served-entry tracking after a `spice` command may
/// have rewritten the served file. `None` when the file is unchanged and the
/// command assigned no host list, so the caller leaves the instance as it was.
pub(super) struct Adopted {
    pub forgot: bool,
    pub served_entry: Option<Joined>,
    pub spicepod_yaml: String,
    pub spicepod: Value,
}

/// Adopts a `spice` rewrite of the served spicepod as the instance's own:
/// drops an injected entry the command did not assign, and forgets the
/// tracking when the command assigned that list (including when the file
/// bytes did not change).
pub(super) fn adopt_rewrite(
    host: Option<&ContainerHost>,
    served_entry: Option<Joined>,
    on_disk: &str,
    before: &str,
    assigned: Assigned,
) -> Result<Option<Adopted>> {
    if on_disk == before && !assigned.any() {
        return Ok(None);
    }
    let mut spicepod: Value = yaml::from_str(on_disk)
        .with_context(|| format!("the spicepod `spice` wrote is not YAML: {on_disk}"))?;
    let forgot = forget_written(host, served_entry, &mut spicepod, assigned);
    let spicepod_yaml = if forgot {
        yaml::to_string(&spicepod)?
    } else {
        on_disk.to_string()
    };
    Ok(Some(Adopted {
        forgot,
        served_entry: served_entry.filter(|_| forgot),
        spicepod_yaml,
        spicepod,
    }))
}

/// The host lists a `spice runtime configure` command assigned itself in the
/// instance's `spicepod.yaml` in `cwd`, through `--set`, `--file`, or
/// `--stdin`, rather than leaving an injected entry it inherited from the
/// served file. Paths are relative to the `runtime` section. Any other
/// command, or one whose `--manifest` names another file, assigns nothing
/// here. A flag without a value is skipped, for the CLI to reject.
/// Global `spice` options that take a value. Their values are not subcommand
/// words, so `runtime configure` after `--tls-root-certificate-file ca.pem`
/// is still recognized.
const GLOBAL_VALUE_OPTIONS: &[&str] = &[
    "--api-key",
    "--cloud-region",
    "--http-endpoint",
    "--tls-root-certificate-file",
];

/// Whether `args` is a `spice runtime configure` command, after skipping flags
/// and the values of global options that take one.
fn is_runtime_configure(args: &[String]) -> bool {
    let mut words = Vec::new();
    let mut args = args.iter().map(String::as_str);
    while let Some(arg) = args.next() {
        if GLOBAL_VALUE_OPTIONS.iter().copied().any(|name| {
            arg == name
                || arg
                    .strip_prefix(name)
                    .is_some_and(|rest| rest.starts_with('='))
        }) {
            if !arg.contains('=') {
                args.next();
            }
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        words.push(arg);
        if words.len() == 2 {
            break;
        }
    }
    words == ["runtime", "configure"]
}

pub(super) fn assigned_host_list(args: &[String], stdin: Option<&str>, cwd: &Path) -> Assigned {
    let mut assigned = Assigned::default();
    if !is_runtime_configure(args) {
        return assigned;
    }
    if !edits_instance_manifest(args, cwd) {
        return assigned;
    }
    let mut i = 0;
    while i < args.len() {
        if let Some(value) = flag_value(args, &mut i, "--set") {
            set_assigns_host_list(value, &mut assigned);
        } else if let Some(path) = flag_value(args, &mut i, "--file") {
            file_assigns_host_list(cwd, path, &mut assigned);
        } else if args[i] == "--stdin" || args[i] == "--stdin=true" {
            i += 1;
            if let Some(stdin) = stdin {
                body_text_assigns_host_list(stdin, &[], &mut assigned);
            }
        } else {
            i += 1;
        }
    }
    assigned
}

/// Whether the command edits `cwd/spicepod.yaml`: it names no `--manifest`,
/// or one that resolves (against `cwd`) to that file or to `cwd` itself.
fn edits_instance_manifest(args: &[String], cwd: &Path) -> bool {
    let mut manifest = None;
    let mut i = 0;
    while i < args.len() {
        match flag_value(args, &mut i, "--manifest") {
            Some(value) => manifest = Some(value),
            None => i += 1,
        }
    }
    let Some(manifest) = manifest else {
        return true;
    };
    let resolve = |path: &Path| {
        let path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd.join(path)
        };
        let path = if path.is_dir() {
            path.join("spicepod.yaml")
        } else {
            path
        };
        std::fs::canonicalize(&path).unwrap_or(path)
    };
    resolve(Path::new(manifest)) == resolve(Path::new("spicepod.yaml"))
}

/// The value of `name <value>` or `name=<value>` at `args[i]`, advancing `i`
/// past it; `i` stays put when `args[i]` is not that flag or has no value.
fn flag_value<'a>(args: &'a [String], i: &mut usize, name: &str) -> Option<&'a str> {
    let arg = &args[*i];
    if arg == name {
        let value = args.get(*i + 1).map(String::as_str)?;
        *i += 2;
        Some(value)
    } else if let Some(value) = arg
        .strip_prefix(name)
        .and_then(|rest| rest.strip_prefix('='))
    {
        *i += 1;
        Some(value)
    } else {
        None
    }
}

fn set_assigns_host_list(assignment: &str, assigned: &mut Assigned) {
    let (path, value) = assignment.split_once('=').unwrap_or((assignment, ""));
    let segments: Vec<&str> = path.trim().split('.').collect();
    assigned.add_path(&segments);
    body_text_assigns_host_list(value, &segments, assigned);
}

fn file_assigns_host_list(cwd: &Path, path: &str, assigned: &mut Assigned) {
    let path = Path::new(path);
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    if let Ok(text) = std::fs::read_to_string(path) {
        body_text_assigns_host_list(&text, &[], assigned);
    }
}

fn body_text_assigns_host_list(text: &str, at: &[&str], assigned: &mut Assigned) {
    if let Ok(value) = yaml::from_str::<Value>(text) {
        value_assigns_host_list(&value, at, assigned);
    }
}

fn value_assigns_host_list(value: &Value, at: &[&str], assigned: &mut Assigned) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let mut path = at.to_vec();
                path.push(key.as_str());
                assigned.add_path(&path);
                value_assigns_host_list(child, &path, assigned);
            }
        }
        Value::Array(items) => {
            for item in items {
                value_assigns_host_list(item, at, assigned);
            }
        }
        _ => {}
    }
}

fn host_list(runtime: &mut Map<String, Value>, joined: Joined) -> Option<&mut Value> {
    match joined {
        Joined::Existing | Joined::Started => runtime.get_mut("allowed_hosts"),
        Joined::DeprecatedMcp => runtime
            .get_mut("mcp")
            .and_then(|mcp| mcp.get_mut("allowed_hosts")),
    }
}

/// Whether `spiced` authenticates every caller, as it decides that: an enabled
/// `runtime.auth.api_key`, or TLS on (`--tls-enabled`, or
/// `runtime.tls.enabled`) with client certificates required by
/// `--tls-client-auth-mode`, or else by `runtime.tls.client_auth_mode`.
fn requires_auth(runtime: &Map<String, Value>, spiced_args: &[String]) -> bool {
    let api_key_enabled = runtime
        .get("auth")
        .and_then(|auth| auth.get("api_key").or_else(|| auth.get("api-key")))
        .is_some_and(|api_key| {
            !api_key.is_null() && api_key.get("enabled") != Some(&Value::Bool(false))
        });
    let tls = runtime.get("tls");
    let tls_enabled = arg_value(spiced_args, "--tls-enabled") == Some("true")
        || tls.and_then(|tls| tls.get("enabled")) == Some(&Value::Bool(true));
    let client_auth_mode = arg_value(spiced_args, "--tls-client-auth-mode").or_else(|| {
        tls.and_then(|tls| tls.get("client_auth_mode"))
            .and_then(Value::as_str)
    });
    api_key_enabled || (tls_enabled && client_auth_mode == Some("required"))
}

/// Whether a `--set-runtime` override in `spiced_args` changes the `Host`
/// policy, which `spiced` applies after reading the spicepod.
fn decided_by_arguments(spiced_args: &[String]) -> bool {
    spiced_args
        .iter()
        .enumerate()
        .filter_map(|(i, arg)| match arg.strip_prefix("--set-runtime") {
            Some("") => spiced_args.get(i + 1).map(String::as_str),
            Some(value) => value.strip_prefix('='),
            None => None,
        })
        .any(|assignment| {
            let key = assignment.split(['.', '=']).next().unwrap_or_default();
            POLICY_KEYS.contains(&key.trim())
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const HOST: &str = "host.docker.internal";
    const ENTRY: &str = "host.docker.internal:8090";

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(ToString::to_string).collect()
    }

    fn host() -> ContainerHost {
        ContainerHost::named(HOST, 8090).expect("a name")
    }

    /// The entry joins the host list `spiced` uses, only where `spiced` would
    /// otherwise refuse it, and `forget` takes it out again.
    #[test]
    fn the_container_host_joins_the_hosts_spiced_answers_to_only_where_refused() {
        let cases = [
            (
                "no authentication and no list: a list of the entry alone",
                json!({ "version": "v1" }),
                args(&[]),
                Some(Joined::Started),
                json!({ "version": "v1", "runtime": { "allowed_hosts": [ENTRY] } }),
            ),
            (
                "a list: the entry joins it",
                json!({ "runtime": { "allowed_hosts": ["spice.internal"] } }),
                args(&[]),
                Some(Joined::Existing),
                json!({ "runtime": { "allowed_hosts": ["spice.internal", ENTRY] } }),
            ),
            (
                "an empty list: the entry joins it",
                json!({ "runtime": { "allowed_hosts": [] } }),
                args(&[]),
                Some(Joined::Existing),
                json!({ "runtime": { "allowed_hosts": [ENTRY] } }),
            ),
            (
                "a list that pins the name to another port: only this port joins it",
                json!({ "runtime": { "allowed_hosts": ["host.docker.internal:9999"] } }),
                args(&[]),
                Some(Joined::Existing),
                json!({ "runtime": { "allowed_hosts": ["host.docker.internal:9999", ENTRY] } }),
            ),
            (
                "a list that names it on any port, in another case: left as it is",
                json!({ "runtime": { "allowed_hosts": ["Host.Docker.Internal"] } }),
                args(&[]),
                None,
                json!({ "runtime": { "allowed_hosts": ["Host.Docker.Internal"] } }),
            ),
            (
                "a list that names it on this port: left as it is",
                json!({ "runtime": { "allowed_hosts": [ENTRY] } }),
                args(&[]),
                None,
                json!({ "runtime": { "allowed_hosts": [ENTRY] } }),
            ),
            (
                "a list that answers to every host: left as it is",
                json!({ "runtime": { "allowed_hosts": [" * "] } }),
                args(&[]),
                None,
                json!({ "runtime": { "allowed_hosts": [" * "] } }),
            ),
            (
                "only the deprecated MCP list: the entry joins it, and no second list starts",
                json!({ "runtime": { "mcp": { "allowed_hosts": ["spice.internal"] } } }),
                args(&[]),
                Some(Joined::DeprecatedMcp),
                json!({ "runtime": { "mcp": { "allowed_hosts": ["spice.internal", ENTRY] } } }),
            ),
            (
                "API keys and no list, so any host is answered: left as it is",
                json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
                args(&[]),
                None,
                json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
            ),
            (
                "API keys and a list: the entry joins it",
                json!({ "runtime": { "auth": { "api_key": { "keys": ["k"] } }, "allowed_hosts": ["spice.internal"] } }),
                args(&[]),
                Some(Joined::Existing),
                json!({ "runtime": { "auth": { "api_key": { "keys": ["k"] } }, "allowed_hosts": ["spice.internal", ENTRY] } }),
            ),
            (
                "API keys disabled: no authentication, so a list of the entry",
                json!({ "runtime": { "auth": { "api_key": { "enabled": false, "keys": ["k"] } } } }),
                args(&[]),
                Some(Joined::Started),
                json!({ "runtime": { "auth": { "api_key": { "enabled": false, "keys": ["k"] } }, "allowed_hosts": [ENTRY] } }),
            ),
            (
                "client certificates required over TLS: left as it is",
                json!({ "runtime": { "tls": { "enabled": true, "client_auth_mode": "required" } } }),
                args(&[]),
                None,
                json!({ "runtime": { "tls": { "enabled": true, "client_auth_mode": "required" } } }),
            ),
            (
                "client certificates required by arguments over TLS: left as it is",
                json!({}),
                args(&["--tls-enabled", "true", "--tls-client-auth-mode=required"]),
                None,
                json!({ "runtime": {} }),
            ),
            (
                "client certificates required with TLS off, which spiced ignores: a list of the entry",
                json!({ "runtime": { "tls": { "client_auth_mode": "required" } } }),
                args(&[]),
                Some(Joined::Started),
                json!({ "runtime": { "tls": { "client_auth_mode": "required" }, "allowed_hosts": [ENTRY] } }),
            ),
            (
                "an argument that overrides the spicepod's required mode: a list of the entry",
                json!({ "runtime": { "tls": { "enabled": true, "client_auth_mode": "required" } } }),
                args(&["--tls-client-auth-mode", "request"]),
                Some(Joined::Started),
                json!({ "runtime": { "tls": { "enabled": true, "client_auth_mode": "required" }, "allowed_hosts": [ENTRY] } }),
            ),
            (
                "a --set-runtime override of the policy: left as it is",
                json!({ "version": "v1" }),
                args(&["--set-runtime", "auth.api_key.keys=[k]"]),
                None,
                json!({ "version": "v1" }),
            ),
            (
                "a --set-runtime override of something else: a list of the entry",
                json!({ "version": "v1" }),
                args(&["--set-runtime=caching.sql_results.enabled=false"]),
                Some(Joined::Started),
                json!({ "version": "v1", "runtime": { "allowed_hosts": [ENTRY] } }),
            ),
        ];
        for (case, given, spiced_args, joined, expected) in cases {
            let mut spicepod = given.clone();
            assert_eq!(host().allow(&mut spicepod, &spiced_args), joined, "{case}");
            assert_eq!(spicepod, expected, "{case}");
            if let Some(joined) = joined {
                assert!(host().forget(&mut spicepod, joined), "{case}");
                let mut runtime_as_given = given.clone();
                runtime_as_given
                    .as_object_mut()
                    .expect("a mapping")
                    .entry("runtime")
                    .or_insert_with(|| json!({}));
                assert_eq!(spicepod, runtime_as_given, "{case}: forget");
            }
        }
    }

    /// A spicepod the policy already lets the containers in is served as
    /// written, and one it refuses them is served with the entry while the
    /// instance's own spicepod keeps none: a patch that adds API keys later
    /// serves a spicepod that answers to any host again.
    #[test]
    fn only_the_served_spicepod_carries_the_container_host() {
        let spicepod = json!({ "version": "v1" });
        let served_yaml = served_with_entry(&spicepod, "as written", Some(&host()), &[])
            .expect("served")
            .0;
        let served_spicepod: Value = yaml::from_str(&served_yaml).expect("YAML");
        assert_eq!(
            served_spicepod,
            json!({ "version": "v1", "runtime": { "allowed_hosts": [ENTRY] } })
        );
        assert_eq!(spicepod, json!({ "version": "v1" }));

        let mut patched = spicepod.clone();
        crate::template::merge_patch(
            &mut patched,
            &json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
        );
        assert_eq!(
            served_with_entry(&patched, "as written", Some(&host()), &[])
                .expect("served")
                .0,
            "as written"
        );
        assert_eq!(
            served_with_entry(&spicepod, "as written", None, &[])
                .expect("served")
                .0,
            "as written"
        );
    }

    /// A `spice` command that runs before any served write sets its own list
    /// with the entry in it: nothing was injected, so the list stays.
    #[test]
    fn an_explicit_list_written_before_any_served_file_is_kept() {
        let mut rewritten = json!({
            "version": "v1",
            "runtime": {
                "auth": { "api-key": { "keys": ["k"] } },
                "allowed_hosts": [ENTRY],
            },
        });
        assert!(!forget_written(
            Some(&host()),
            None,
            &mut rewritten,
            Assigned::default()
        ));
        assert_eq!(rewritten["runtime"]["allowed_hosts"], json!([ENTRY]));
    }

    /// Served with a started list, then rewritten twice by `spice` (first
    /// enabling API keys, then an unrelated edit): both rewrites still carry
    /// the injected entry on disk, and both drop it from the instance's own.
    #[test]
    fn consecutive_rewrites_of_a_served_file_drop_the_injected_entry() {
        let spicepod = json!({ "version": "v1" });
        let (served_yaml, joined) =
            served_with_entry(&spicepod, "as written", Some(&host()), &[]).expect("served");
        assert_eq!(joined, Some(Joined::Started));
        let mut on_disk: Value = yaml::from_str(&served_yaml).expect("YAML");

        // `spice` enables API keys on the served file.
        crate::template::merge_patch(
            &mut on_disk,
            &json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
        );
        let first_yaml = yaml::to_string(&on_disk).expect("YAML");
        let first = adopt_rewrite(
            Some(&host()),
            joined,
            &first_yaml,
            &served_yaml,
            Assigned::default(),
        )
        .expect("YAML")
        .expect("adopted");
        assert!(first.forgot);
        assert_eq!(first.served_entry, joined);
        assert_eq!(first.spicepod["runtime"].get("allowed_hosts"), None);

        // An unrelated edit rewrites the file, which still holds the entry.
        crate::template::merge_patch(&mut on_disk, &json!({ "runtime": { "results_cache": {} } }));
        let second_yaml = yaml::to_string(&on_disk).expect("YAML");
        let second = adopt_rewrite(
            Some(&host()),
            first.served_entry,
            &second_yaml,
            &first_yaml,
            Assigned::default(),
        )
        .expect("YAML")
        .expect("adopted");
        assert!(second.forgot);
        assert_eq!(second.served_entry, joined);
        assert_eq!(second.spicepod["runtime"].get("allowed_hosts"), None);
    }

    /// Served with a started list, then `spice runtime configure` sets the
    /// same list while enabling API keys: the assignment is the command's, so
    /// the list stays and a later rewrite no longer drops it.
    #[test]
    fn an_explicit_list_set_after_start_is_kept() {
        let spicepod = json!({ "version": "v1" });
        let (served_yaml, joined) =
            served_with_entry(&spicepod, "as written", Some(&host()), &[]).expect("served");
        assert_eq!(joined, Some(Joined::Started));
        let mut on_disk: Value = yaml::from_str(&served_yaml).expect("YAML");

        // `spice runtime configure` sets the same list and enables API keys.
        crate::template::merge_patch(
            &mut on_disk,
            &json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
        );
        let first_yaml = yaml::to_string(&on_disk).expect("YAML");
        let first = adopt_rewrite(
            Some(&host()),
            joined,
            &first_yaml,
            &served_yaml,
            Assigned {
                root: true,
                mcp: false,
            },
        )
        .expect("YAML")
        .expect("adopted");
        assert!(!first.forgot);
        assert_eq!(first.served_entry, None);
        assert_eq!(first.spicepod["runtime"]["allowed_hosts"], json!([ENTRY]));

        // An unrelated edit must not drop the explicit list.
        crate::template::merge_patch(&mut on_disk, &json!({ "runtime": { "results_cache": {} } }));
        let second_yaml = yaml::to_string(&on_disk).expect("YAML");
        let second = adopt_rewrite(
            Some(&host()),
            first.served_entry,
            &second_yaml,
            &first_yaml,
            Assigned::default(),
        )
        .expect("YAML")
        .expect("adopted");
        assert!(!second.forgot);
        assert_eq!(second.served_entry, None);
        assert_eq!(second.spicepod["runtime"]["allowed_hosts"], json!([ENTRY]));
    }

    const ROOT: Assigned = Assigned {
        root: true,
        mcp: false,
    };
    const MCP: Assigned = Assigned {
        root: false,
        mcp: true,
    };

    #[test]
    fn configure_flags_report_the_host_list_assigned() {
        let dir = std::env::temp_dir();
        assert_eq!(
            assigned_host_list(
                &args(&[
                    "runtime",
                    "configure",
                    "--set",
                    &format!("allowed_hosts=[{ENTRY}]"),
                    "--set",
                    "auth.api-key.keys=[k]",
                ]),
                None,
                &dir,
            ),
            ROOT
        );
        assert_eq!(
            assigned_host_list(
                &args(&[
                    "runtime",
                    "configure",
                    &format!("--set=mcp.allowed_hosts=[{ENTRY}]")
                ]),
                None,
                &dir,
            ),
            MCP
        );
        assert_eq!(
            assigned_host_list(
                &args(&["runtime", "configure", "--set", "mcp={allowed_hosts: [a]}"]),
                None,
                &dir,
            ),
            MCP
        );
        assert_eq!(
            assigned_host_list(
                &args(&["runtime", "configure", "--stdin"]),
                Some(&format!(
                    "allowed_hosts: [{ENTRY}]\nauth:\n  api-key:\n    keys: [k]\n"
                )),
                &dir,
            ),
            ROOT
        );
        let path = dir.join(format!(
            "spicescript-assigned-hosts-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, "mcp:\n  allowed_hosts: [a]\n").expect("write");
        assert_eq!(
            assigned_host_list(
                &args(&[
                    "runtime",
                    "configure",
                    "--file",
                    path.to_str().expect("utf-8")
                ]),
                None,
                &dir,
            ),
            MCP
        );
        let _ = std::fs::remove_file(&path);
        assert!(
            !assigned_host_list(
                &args(&["runtime", "configure", "--set", "auth.api-key.keys=[k]"]),
                None,
                &dir,
            )
            .any()
        );
    }

    /// Served with a started list, then `spice runtime configure --set
    /// allowed_hosts=[<entry>]` repeats it, leaving the file's bytes as they
    /// were: the list is adopted as the command's, so a later edit that
    /// enables API keys still serves it rather than dropping it.
    #[test]
    fn repeating_the_injected_list_makes_it_explicit() {
        let spicepod = json!({ "version": "v1" });
        let (served_yaml, joined) =
            served_with_entry(&spicepod, "as written", Some(&host()), &[]).expect("served");
        assert_eq!(joined, Some(Joined::Started));
        let assigned = assigned_host_list(
            &args(&[
                "runtime",
                "configure",
                "--set",
                &format!("allowed_hosts=[{ENTRY}]"),
            ]),
            None,
            &std::env::temp_dir(),
        );
        // `adopt_rewrite` adopts an unchanged file when a list was assigned.
        assert!(assigned.any());
        let adopted = adopt_rewrite(Some(&host()), joined, &served_yaml, &served_yaml, assigned)
            .expect("YAML")
            .expect("adopted");
        assert!(!adopted.forgot);
        assert_eq!(adopted.served_entry, None);
        assert_eq!(adopted.spicepod["runtime"]["allowed_hosts"], json!([ENTRY]));

        // A later patch enables API keys; the explicit list is still served.
        let mut spicepod = adopted.spicepod;
        crate::template::merge_patch(
            &mut spicepod,
            &json!({ "runtime": { "auth": { "api-key": { "keys": ["k"] } } } }),
        );
        let adopted_yaml = yaml::to_string(&spicepod).expect("YAML");
        let (served, joined) =
            served_with_entry(&spicepod, &adopted_yaml, Some(&host()), &[]).expect("served");
        assert_eq!(joined, None);
        let served: Value = yaml::from_str(&served).expect("YAML");
        assert_eq!(served["runtime"]["allowed_hosts"], json!([ENTRY]));
    }

    /// An unchanged file with no host-list assignment is left as it was:
    /// tracking is not cleared, and an injected entry is not dropped.
    #[test]
    fn an_unchanged_file_with_no_assignment_is_left_as_it_was() {
        let spicepod = json!({ "version": "v1" });
        let (served_yaml, joined) =
            served_with_entry(&spicepod, "as written", Some(&host()), &[]).expect("served");
        assert_eq!(joined, Some(Joined::Started));
        assert!(
            adopt_rewrite(
                Some(&host()),
                joined,
                &served_yaml,
                &served_yaml,
                Assigned::default(),
            )
            .expect("YAML")
            .is_none()
        );
    }

    /// Only `allowed_hosts` and `mcp.allowed_hosts` of the instance's own
    /// `runtime` section are host lists: a nested `params.allowed_hosts`,
    /// another command, or another `--manifest` assigns nothing here, and a
    /// failed command assigns nothing.
    #[test]
    fn only_the_instance_runtime_host_lists_count_as_assigned() {
        let dir = std::env::temp_dir().join(format!("spicescript-manifest-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let none = Assigned::default();
        for (list, expected) in [
            (
                vec![
                    "runtime",
                    "configure",
                    "--set",
                    "params.allowed_hosts=example",
                ],
                none,
            ),
            (
                vec!["runtime", "configure", "--set", "a.mcp.allowed_hosts=[x]"],
                none,
            ),
            (
                vec![
                    "runtime",
                    "configure",
                    "--set",
                    "params={allowed_hosts: [x]}",
                ],
                none,
            ),
            (
                vec!["dataset", "configure", "d", "--set", "allowed_hosts=[x]"],
                none,
            ),
            (
                vec![
                    "runtime",
                    "configure",
                    "--manifest",
                    "other.yaml",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                none,
            ),
            (
                vec![
                    "runtime",
                    "configure",
                    "--manifest=../x/spicepod.yaml",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                none,
            ),
            (
                vec![
                    "runtime",
                    "configure",
                    "--manifest",
                    "spicepod.yaml",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                ROOT,
            ),
            (
                vec![
                    "runtime",
                    "configure",
                    "--manifest",
                    ".",
                    "--set",
                    "mcp.allowed_hosts=[x]",
                ],
                MCP,
            ),
            (
                vec!["-v", "runtime", "configure", "--set", "allowed_hosts=[x]"],
                ROOT,
            ),
            (
                vec![
                    "--tls-root-certificate-file",
                    "ca.pem",
                    "runtime",
                    "configure",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                ROOT,
            ),
            (
                vec![
                    "runtime",
                    "--tls-root-certificate-file",
                    "ca.pem",
                    "configure",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                ROOT,
            ),
            (
                vec![
                    "--tls-root-certificate-file=ca.pem",
                    "runtime",
                    "configure",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                ROOT,
            ),
            (
                vec![
                    "--http-endpoint",
                    "http://127.0.0.1:8090",
                    "--api-key",
                    "k",
                    "runtime",
                    "configure",
                    "--set",
                    "allowed_hosts=[x]",
                ],
                ROOT,
            ),
        ] {
            assert_eq!(
                assigned_host_list(&args(&list), None, &dir),
                expected,
                "{list:?}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(ROOT.if_succeeded(false), none);
        assert_eq!(ROOT.if_succeeded(true), ROOT);
    }

    /// A trailing `--set` or `--file` has no value: it assigns nothing and is
    /// left for the CLI to reject, rather than panicking the runner.
    #[test]
    fn a_trailing_flag_without_a_value_assigns_nothing() {
        let dir = std::env::temp_dir();
        for flag in ["--set", "--file"] {
            assert_eq!(
                assigned_host_list(&args(&["runtime", "configure", flag]), None, &dir),
                Assigned::default(),
                "{flag}"
            );
            assert_eq!(
                assigned_host_list(
                    &args(&["runtime", "configure", "--set", "allowed_hosts=[a]", flag]),
                    None,
                    &dir,
                ),
                ROOT,
                "{flag}"
            );
        }
    }

    /// Served with a started `runtime.allowed_hosts`, then `spice runtime
    /// configure --set mcp.allowed_hosts=[example.com]`: the command assigned
    /// only the deprecated list, so the injected root list is taken out and
    /// `spiced` is not left with both lists set.
    #[test]
    fn assigning_the_other_list_drops_the_injected_one() {
        let spicepod = json!({ "version": "v1" });
        let (served_yaml, joined) =
            served_with_entry(&spicepod, "as written", Some(&host()), &[]).expect("served");
        assert_eq!(joined, Some(Joined::Started));
        let mut on_disk: Value = yaml::from_str(&served_yaml).expect("YAML");
        crate::template::merge_patch(
            &mut on_disk,
            &json!({ "runtime": { "mcp": { "allowed_hosts": ["example.com"] } } }),
        );
        let assigned = assigned_host_list(
            &args(&[
                "runtime",
                "configure",
                "--set",
                "mcp.allowed_hosts=[example.com]",
            ]),
            None,
            &std::env::temp_dir(),
        );
        assert_eq!(assigned, MCP);
        let mut adopted = on_disk;
        assert!(forget_written(
            Some(&host()),
            joined,
            &mut adopted,
            assigned
        ));
        assert_eq!(adopted["runtime"].get("allowed_hosts"), None);
        assert_eq!(
            adopted["runtime"]["mcp"]["allowed_hosts"],
            json!(["example.com"])
        );
    }

    #[test]
    fn only_versions_from_2_5_have_the_host_policy() {
        for (version, expected) in [
            ("v2.5.0-unstable+models (16ba45aa3b)\n", true),
            ("v2.5.0+models (6c9b6e4a7e)", true),
            ("v2.6.1", true),
            ("v3.0.0-rc.1+models", true),
            ("v2.4.3+models\n", false),
            ("v2.3.4+models", false),
            ("v1.11.7", false),
            ("", true),
            ("spiced", true),
        ] {
            assert_eq!(version_has_host_policy(version), expected, "{version:?}");
        }
    }

    #[test]
    fn an_address_needs_no_entry() {
        assert_eq!(ContainerHost::named("10.0.0.5", 8090), None);
        assert_eq!(ContainerHost::named("fd00::5", 8090), None);
        assert_eq!(ContainerHost::named(HOST, 8090), Some(host()));
    }
}
