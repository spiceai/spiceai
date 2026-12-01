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

use anyhow::Result;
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

/// Removes the entry from a spicepod a `spice` command rewrote, only when the
/// file it rewrote actually carried one (`on_disk`, the list the entry was
/// written into, as tracked when the file was served) and the command did
/// not assign a host list itself. Returns whether the rewritten spicepod
/// still carried the injected entry, which is what the file on disk carries
/// until the next served write: an explicit list the script or the command
/// set itself (`--set`, `--file`, or `--stdin`) is never touched.
pub(super) fn forget_written(
    host: Option<&ContainerHost>,
    on_disk: Option<Joined>,
    spicepod: &mut Value,
    assigned: bool,
) -> bool {
    if assigned {
        return false;
    }
    match (host, on_disk) {
        (Some(host), Some(joined)) => host.forget(spicepod, joined),
        _ => false,
    }
}

/// Whether a `spice` command assigned a host list itself, through `--set`,
/// `--file`, or `--stdin`, rather than leaving an injected entry it inherited
/// from the served file.
pub(super) fn assigned_host_list(args: &[String], stdin: Option<&str>, cwd: &Path) -> bool {
    let mut i = 0;
    while i < args.len() {
        if let Some(value) = flag_value(args, &mut i, "--set") {
            if set_assigns_host_list(value) {
                return true;
            }
        } else if let Some(path) = flag_value(args, &mut i, "--file") {
            if file_assigns_host_list(cwd, path) {
                return true;
            }
        } else if args[i] == "--stdin" || args[i] == "--stdin=true" {
            i += 1;
            if stdin.is_some_and(body_text_assigns_host_list) {
                return true;
            }
        } else {
            i += 1;
        }
    }
    false
}

/// The value of `name` or `name=...` at `args[i]`, advancing `i` past it.
fn flag_value<'a>(args: &'a [String], i: &mut usize, name: &str) -> Option<&'a str> {
    let arg = &args[*i];
    if arg == name {
        let value = args.get(*i + 1).map(String::as_str);
        *i += 1 + usize::from(value.is_some());
        value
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

fn set_assigns_host_list(assignment: &str) -> bool {
    let (path, value) = assignment.split_once('=').unwrap_or((assignment, ""));
    let path = path.trim();
    path == "allowed_hosts"
        || path.ends_with(".allowed_hosts")
        || body_text_assigns_host_list(value)
}

fn file_assigns_host_list(cwd: &Path, path: &str) -> bool {
    let path = Path::new(path);
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    std::fs::read_to_string(path).is_ok_and(|text| body_text_assigns_host_list(&text))
}

fn body_text_assigns_host_list(text: &str) -> bool {
    yaml::from_str::<Value>(text).is_ok_and(|value| value_assigns_host_list(&value))
}

fn value_assigns_host_list(value: &Value) -> bool {
    match value {
        Value::Object(map) => map
            .iter()
            .any(|(key, child)| key == "allowed_hosts" || value_assigns_host_list(child)),
        Value::Array(items) => items.iter().any(value_assigns_host_list),
        _ => false,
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
        assert!(!forget_written(Some(&host()), None, &mut rewritten, false));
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
        let mut adopted = on_disk.clone();
        let still = forget_written(Some(&host()), joined, &mut adopted, false);
        assert!(still);
        assert_eq!(adopted["runtime"].get("allowed_hosts"), None);
        let tracked = joined.filter(|_| still);

        // An unrelated edit rewrites the file, which still holds the entry.
        crate::template::merge_patch(&mut on_disk, &json!({ "runtime": { "results_cache": {} } }));
        let mut adopted = on_disk.clone();
        assert!(forget_written(Some(&host()), tracked, &mut adopted, false));
        assert_eq!(adopted["runtime"].get("allowed_hosts"), None);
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
        let mut adopted = on_disk.clone();
        assert!(!forget_written(Some(&host()), joined, &mut adopted, true));
        assert_eq!(adopted["runtime"]["allowed_hosts"], json!([ENTRY]));
        // The command assigned the list, so it is no longer tracked as injected.
        let tracked = joined.filter(|_| false);
        assert_eq!(tracked, None);

        // An unrelated edit must not drop the explicit list.
        crate::template::merge_patch(&mut on_disk, &json!({ "runtime": { "results_cache": {} } }));
        let mut adopted = on_disk.clone();
        assert!(!forget_written(Some(&host()), tracked, &mut adopted, false));
        assert_eq!(adopted["runtime"]["allowed_hosts"], json!([ENTRY]));
    }

    #[test]
    fn configure_flags_report_an_assigned_host_list() {
        let dir = std::env::temp_dir();
        assert!(assigned_host_list(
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
        ));
        assert!(assigned_host_list(
            &args(&[
                "runtime",
                "configure",
                &format!("--set=mcp.allowed_hosts=[{ENTRY}]")
            ]),
            None,
            &dir,
        ));
        assert!(assigned_host_list(
            &args(&["runtime", "configure", "--stdin"]),
            Some(&format!(
                "allowed_hosts: [{ENTRY}]\nauth:\n  api-key:\n    keys: [k]\n"
            )),
            &dir,
        ));
        let path = dir.join(format!(
            "spicescript-assigned-hosts-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, format!("allowed_hosts: [{ENTRY}]\n")).expect("write");
        assert!(assigned_host_list(
            &args(&[
                "runtime",
                "configure",
                "--file",
                path.to_str().expect("utf-8")
            ]),
            None,
            &dir,
        ));
        let _ = std::fs::remove_file(&path);
        assert!(!assigned_host_list(
            &args(&["runtime", "configure", "--set", "auth.api-key.keys=[k]"]),
            None,
            &dir,
        ));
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
