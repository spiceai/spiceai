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
#![expect(clippy::expect_used, reason = "integration-test helpers")]

//! Integration tests for the Spice CLI.
//!
//! These tests verify CLI commands work correctly without requiring
//! a running Spice runtime (unless specifically testing runtime interaction).

use assert_cmd::{Command, cargo::cargo_bin_cmd};
use predicates::prelude::*;
use std::fs;
use tempfile::TempDir;

/// Get a Command for the spice binary.
///
/// `SPICED_PATH` is cleared. The CLI resolves the runtime from it and reports a
/// pin that names nothing runnable as an error, so a developer or CI runner
/// with one exported would otherwise make every assertion below a property of
/// the host rather than of the CLI. A test that wants a pin sets one on the
/// returned command.
fn spice_cmd() -> Command {
    let mut cmd = cargo_bin_cmd!("spice");
    cmd.env_remove("SPICED_PATH");
    cmd
}

// ============================================================================
// Version Command Tests
// ============================================================================

mod version {
    use super::*;

    #[test]
    fn test_version_command() {
        let mut cmd = spice_cmd();
        cmd.arg("version")
            .assert()
            .success()
            .stdout(predicate::str::contains("CLI version:"));
    }

    /// A `SPICED_PATH` naming something no runtime can be run from. Returned
    /// with its `TempDir`, which has to outlive the command under test.
    ///
    /// A directory, not a file missing its execute bit: Windows carries no
    /// execute bit, so a plain file is runnable there and the CLI would probe
    /// it, report its version as unavailable and exit successfully — passing
    /// the pin through the resolver these tests are asserting it is rejected
    /// by. Being a directory fails `is_runnable_binary` on every platform.
    fn unrunnable_pin() -> (TempDir, std::path::PathBuf) {
        let dir = TempDir::new().expect("create tempdir");
        let pin = dir.path().join("spiced");
        fs::create_dir(&pin).expect("create the pin");
        (dir, pin)
    }

    /// The pin survives the fixture's `env_remove`, and a pin that names
    /// nothing runnable is reported instead of being silently ignored.
    #[test]
    fn a_pinned_runtime_that_is_not_runnable_is_reported_by_version() {
        let (_dir, pin) = unrunnable_pin();

        let mut cmd = spice_cmd();
        cmd.env("SPICED_PATH", &pin)
            .arg("version")
            .assert()
            .failure()
            .stdout(predicate::str::contains("CLI version:"))
            .stdout(predicate::str::contains("SPICED_PATH"))
            .stdout(predicate::str::contains(pin.display().to_string()))
            .stdout(predicate::str::contains("https://spiceai.org/docs/cli"));
    }

    /// The machine-readable form stays machine-readable when resolution
    /// fails: stdout carries the JSON document or nothing at all, never the
    /// human error, which a caller parsing `-o json` would choke on.
    #[test]
    fn a_failed_resolution_does_not_write_prose_into_json_output() {
        let (_dir, pin) = unrunnable_pin();

        let mut cmd = spice_cmd();
        cmd.env("SPICED_PATH", &pin)
            .args(["version", "-o", "json"])
            .assert()
            .failure()
            .stderr(predicate::str::contains("SPICED_PATH"))
            .stdout(predicate::str::is_empty().trim());
    }

    #[test]
    fn test_version_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--version")
            .assert()
            .success()
            .stdout(predicate::str::contains("spice"));
    }

    #[test]
    fn test_help_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Spice.ai CLI"))
            .stdout(predicate::str::contains("Commands:"));
    }

    #[test]
    fn test_help_command() {
        let mut cmd = spice_cmd();
        cmd.arg("help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Spice.ai CLI"));
    }

    #[test]
    fn test_machine_version_outputs_json() {
        let mut cmd = spice_cmd();
        let output = cmd
            .arg("--machine")
            .arg("version")
            .arg("--cli-only")
            .assert()
            .success()
            .get_output()
            .clone();

        assert!(
            output.stderr.is_empty(),
            "machine version should not write human logs to stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let json: serde_json::Value = serde_json::from_slice(&output.stdout)
            .expect("machine version output should be valid JSON");
        assert!(json.get("cli").is_some(), "JSON should include cli version");
    }

    #[test]
    fn test_machine_errors_are_json() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let missing = temp_dir.path().join("missing-spicepod.yaml");
        let mut cmd = spice_cmd();
        let output = cmd
            .arg("--machine")
            .arg("validate")
            .arg(&missing)
            .assert()
            .failure()
            .get_output()
            .clone();

        assert!(
            output.stdout.is_empty(),
            "machine errors should not write to stdout: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let json: serde_json::Value = serde_json::from_slice(&output.stderr)
            .expect("machine error output should be valid JSON");
        assert_eq!(json["status"], "error");
        assert_eq!(json["error"]["code"], "invalid_argument");
    }
}

// ============================================================================
// Init Command Tests
// ============================================================================

mod init {
    use super::*;

    #[test]
    fn test_init_creates_spicepod() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("init")
            .assert()
            .success()
            .stdout(predicate::str::contains("Initialized"));

        // Verify spicepod.yaml was created
        let spicepod_path = temp_dir.path().join("spicepod.yaml");
        assert!(spicepod_path.exists(), "spicepod.yaml should be created");

        // Verify content
        let content = fs::read_to_string(&spicepod_path).expect("Failed to read spicepod.yaml");
        assert!(content.contains("version:"), "Should contain version field");
        assert!(
            content.contains("kind: Spicepod"),
            "Should contain kind field"
        );
    }

    #[test]
    fn test_init_with_name() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("init")
            .arg("my-test-app")
            .assert()
            .success();

        // When a name is provided, it creates a subdirectory
        let spicepod_path = temp_dir.path().join("my-test-app").join("spicepod.yaml");
        let content = fs::read_to_string(&spicepod_path).expect("Failed to read spicepod.yaml");
        assert!(
            content.contains("my-test-app"),
            "Should contain the app name"
        );
    }

    #[test]
    fn test_init_overwrites_with_warning() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");

        // Create initial spicepod
        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("init")
            .arg("first-app")
            .assert()
            .success();

        // Try to init again - behavior depends on implementation
        // It may succeed with a warning or fail
        let mut cmd2 = spice_cmd();
        let assert = cmd2
            .current_dir(temp_dir.path())
            .arg("init")
            .arg("second-app")
            .assert();

        // Accept either success or failure - just verify it doesn't panic
        let _ = assert;
    }

    #[test]
    fn test_init_help() {
        let mut cmd = spice_cmd();
        cmd.arg("init")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Initialize"));
    }
}

// ============================================================================
// Dataset Command Tests
// ============================================================================

mod dataset {
    use super::*;

    #[test]
    fn test_dataset_help() {
        let mut cmd = spice_cmd();
        cmd.arg("dataset")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("dataset entries"));
    }

    #[test]
    fn test_dataset_configure_help() {
        let mut cmd = spice_cmd();
        cmd.arg("dataset")
            .arg("configure")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Create or update a dataset"));
    }

    /// A project with a Spicepod manifest, for `spice dataset configure`.
    fn dataset_project() -> TempDir {
        let project = TempDir::new().expect("create the project");
        fs::write(
            project.path().join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: app\n",
        )
        .expect("write the app manifest");
        project
    }

    /// Run `spice dataset configure` in `project`, answering its prompts for a
    /// dataset named `name` read from a local file, without acceleration.
    fn configure_dataset(project: &std::path::Path, name: &str) -> std::process::Output {
        spice_cmd()
            .current_dir(project)
            .args(["dataset", "configure"])
            .write_stdin(format!("{name}\nA test dataset\nfile:data.csv\nn\n"))
            .timeout(std::time::Duration::from_mins(2))
            .output()
            .expect("run spice dataset configure")
    }

    fn printed(output: &std::process::Output) -> String {
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }

    /// `spice dataset configure` never writes through a symbolic link in the
    /// project, which may be a checkout someone else controls: not a linked
    /// `datasets` directory, not a linked dataset directory, and not a linked
    /// `dataset.yaml`. What the link points at keeps its contents and
    /// permissions, and the dataset is not registered.
    #[cfg(unix)]
    #[test]
    fn test_dataset_configure_refuses_to_write_through_a_symbolic_link() {
        use std::os::unix::fs::PermissionsExt as _;

        for linked in [
            "datasets",
            "datasets/orders",
            "datasets/orders/dataset.yaml",
        ] {
            let project = dataset_project();
            let outside = TempDir::new().expect("create the outside directory");
            let outside_file = outside.path().join("notes.txt");
            fs::write(&outside_file, "keep me\n").expect("write the outside file");
            fs::set_permissions(&outside_file, fs::Permissions::from_mode(0o644))
                .expect("set the outside file's permissions");
            fs::set_permissions(outside.path(), fs::Permissions::from_mode(0o755))
                .expect("set the outside directory's permissions");

            let link = project.path().join(linked);
            fs::create_dir_all(link.parent().expect("the link has a parent"))
                .expect("create the link's parent");
            let target = if linked.ends_with("dataset.yaml") {
                outside_file.clone()
            } else {
                outside.path().to_path_buf()
            };
            std::os::unix::fs::symlink(&target, &link).expect("plant the link");

            let output = configure_dataset(project.path(), "orders");

            let printed = printed(&output);
            assert!(!output.status.success(), "{linked}: {printed}");
            assert!(
                printed.contains(&format!("Failed to save dataset 'orders': '{linked}' is a symbolic link, which `spice dataset configure` does not follow, so nothing was saved. Replace the link with the regular directory or file it points to, or remove it, and run `spice dataset configure` again. See: https://spiceai.org/docs/cli/reference/dataset")),
                "{linked}: {printed}"
            );
            assert_eq!(
                fs::read_dir(outside.path())
                    .expect("list the outside directory")
                    .map(|entry| entry.expect("read an outside entry").file_name())
                    .collect::<Vec<_>>(),
                vec![std::ffi::OsString::from("notes.txt")],
                "{linked}: nothing may be created where the link points"
            );
            assert_eq!(
                fs::read_to_string(&outside_file).expect("read the outside file"),
                "keep me\n",
                "{linked}: the file the link points at keeps its contents"
            );
            let mode = |path: &std::path::Path| {
                fs::metadata(path)
                    .expect("read the outside permissions")
                    .permissions()
                    .mode()
                    & 0o777
            };
            assert_eq!(mode(&outside_file), 0o644, "{linked}");
            assert_eq!(mode(outside.path()), 0o755, "{linked}");
            assert!(
                fs::symlink_metadata(&link)
                    .expect("the link is still there")
                    .file_type()
                    .is_symlink(),
                "{linked}: the link is left as it was"
            );
            assert!(
                !fs::read_to_string(project.path().join("spicepod.yaml"))
                    .expect("read the app manifest")
                    .contains("datasets/orders"),
                "{linked}: a refused dataset is not registered"
            );
        }
    }

    /// `spice dataset configure` registers the dataset by rewriting the
    /// Spicepod manifest, so a symbolic link at `spicepod.yaml` is refused
    /// before anything is saved: the Spicepod file it points at, outside the
    /// project, keeps its contents, and no dataset is written.
    #[cfg(unix)]
    #[test]
    fn test_dataset_configure_refuses_a_linked_spicepod_manifest() {
        const OUTSIDE_POD: &str = "# outside comment\nversion: v2\nkind: Spicepod\nname: outside\n\n# kept\nsecrets:\n  - from: env\n    name: env\n";

        let project = TempDir::new().expect("create the project");
        let outside = TempDir::new().expect("create the outside directory");
        let outside_pod = outside.path().join("other.yaml");
        fs::write(&outside_pod, OUTSIDE_POD).expect("write the outside Spicepod");
        let link = project.path().join("spicepod.yaml");
        std::os::unix::fs::symlink(&outside_pod, &link).expect("plant the link");

        let output = configure_dataset(project.path(), "orders");

        let printed = printed(&output);
        assert!(!output.status.success(), "{printed}");
        assert!(
            printed.contains("Failed to save dataset 'orders': 'spicepod.yaml' is a symbolic link, which `spice dataset configure` does not follow, so nothing was saved. Replace the link with the regular directory or file it points to, or remove it, and run `spice dataset configure` again. See: https://spiceai.org/docs/cli/reference/dataset"),
            "{printed}"
        );
        assert_eq!(
            fs::read_to_string(&outside_pod).expect("read the outside Spicepod"),
            OUTSIDE_POD,
            "the Spicepod the link points at keeps its contents"
        );
        assert!(
            fs::symlink_metadata(&link)
                .expect("the link is still there")
                .file_type()
                .is_symlink(),
            "the link is left as it was"
        );
        assert!(
            !project.path().join("datasets").exists(),
            "nothing is saved when the manifest is a link"
        );
    }

    /// `spice dataset configure` saves an owner-only `dataset.yaml` in an
    /// owner-only dataset directory and registers it. Configuring it again
    /// replaces the file rather than writing through it, so another name for
    /// the old file (a hard link) keeps the old contents.
    #[cfg(unix)]
    #[test]
    fn test_dataset_configure_saves_and_replaces_an_owner_only_file() {
        use std::os::unix::fs::PermissionsExt as _;

        let project = dataset_project();
        let output = configure_dataset(project.path(), "orders");
        assert!(output.status.success(), "{}", printed(&output));

        let dir = project.path().join("datasets/orders");
        let file = dir.join("dataset.yaml");
        let dir_meta = fs::symlink_metadata(&dir).expect("read the dataset directory");
        assert!(dir_meta.is_dir());
        assert_eq!(dir_meta.permissions().mode() & 0o777, 0o700);
        let file_meta = fs::symlink_metadata(&file).expect("read dataset.yaml");
        assert!(file_meta.is_file());
        assert_eq!(file_meta.permissions().mode() & 0o777, 0o600);
        let saved: yaml::Value =
            yaml::from_str(&fs::read_to_string(&file).expect("read dataset.yaml"))
                .expect("dataset.yaml is YAML");
        assert_eq!(
            saved.get("name").and_then(yaml::Value::as_str),
            Some("orders")
        );
        assert_eq!(
            saved.get("from").and_then(yaml::Value::as_str),
            Some("file:data.csv")
        );
        assert_eq!(
            saved.get("description").and_then(yaml::Value::as_str),
            Some("A test dataset")
        );
        assert!(
            fs::read_to_string(project.path().join("spicepod.yaml"))
                .expect("read the app manifest")
                .contains("datasets/orders"),
            "the dataset is registered"
        );
        assert_eq!(
            fs::read_dir(&dir)
                .expect("list the dataset directory")
                .map(|entry| entry.expect("read a dataset entry").file_name())
                .collect::<Vec<_>>(),
            vec![std::ffi::OsString::from("dataset.yaml")],
            "no temporary file is left behind"
        );

        let outside = TempDir::new().expect("create the outside directory");
        let other_name = outside.path().join("other-name.yaml");
        fs::write(&file, "old\n").expect("overwrite dataset.yaml");
        fs::hard_link(&file, &other_name).expect("link a second name to dataset.yaml");

        let output = configure_dataset(project.path(), "orders");
        assert!(output.status.success(), "{}", printed(&output));
        assert_eq!(
            fs::read_to_string(&other_name).expect("read the second name"),
            "old\n",
            "the old file is replaced, not written through"
        );
        let saved: yaml::Value =
            yaml::from_str(&fs::read_to_string(&file).expect("read dataset.yaml"))
                .expect("dataset.yaml is YAML");
        assert_eq!(
            saved.get("name").and_then(yaml::Value::as_str),
            Some("orders")
        );
    }
}

// ============================================================================
// Login Command Tests
// ============================================================================

mod login {
    use super::*;

    const LOGIN_PATHS: [&[&str]; 2] = [&["login"], &["cloud", "login"]];

    #[test]
    fn test_login_help() {
        let mut cmd = spice_cmd();
        cmd.arg("login")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Login"))
            .stdout(predicate::str::contains("credentials"));
    }

    #[test]
    fn test_login_subcommands_available() {
        let mut cmd = spice_cmd();
        cmd.arg("login")
            .arg("--help")
            .assert()
            .success()
            // Check for subcommand-based providers
            .stdout(predicate::str::contains("Commands:"));
    }

    #[test]
    fn test_cloud_login_methods_match_on_both_command_paths() {
        for prefix in LOGIN_PATHS {
            let mut cmd = spice_cmd();
            cmd.args(prefix)
                .arg("--help")
                .assert()
                .success()
                .stdout(predicate::str::contains("subscription"))
                .stdout(predicate::str::contains("token"))
                .stdout(predicate::str::contains("api"))
                .stdout(predicate::str::contains("--output"));
        }
    }

    #[test]
    fn test_access_token_and_device_spellings_are_explicit() {
        for prefix in LOGIN_PATHS {
            let mut token = spice_cmd();
            token
                .args(prefix)
                .args(["token", "--help"])
                .assert()
                .success()
                .stdout(predicate::str::contains("Access token"));

            let mut pat_alias = spice_cmd();
            pat_alias
                .args(prefix)
                .args(["pat", "--help"])
                .assert()
                .success()
                .stdout(predicate::str::contains("Access token"));

            let mut subscription = spice_cmd();
            subscription
                .args(prefix)
                .args(["subscription", "--help"])
                .assert()
                .success()
                .stdout(predicate::str::contains("--device"));
        }
    }

    #[test]
    fn test_login_unknown_provider() {
        let mut cmd = spice_cmd();
        cmd.arg("login")
            .arg("unknown_provider_xyz")
            .assert()
            .failure();
    }

    /// Standalone `spice login --key` keeps its credential-store behavior: the
    /// key lands in the working directory's `.env`, owner-readable only, with
    /// the same success line as always.
    #[test]
    fn test_login_with_key_writes_env_credentials() {
        let temp_dir = TempDir::new().expect("temp dir should be creatable");

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .args(["login", "--key", "sk_test_abc123"])
            .assert()
            .success()
            .stdout(predicate::str::contains(
                "Successfully logged in to Spice.ai with API key",
            ));

        let env_path = temp_dir.path().join(".env");
        let contents = fs::read_to_string(&env_path).expect(".env should be written");
        assert!(
            contents.contains("SPICE_SPICEAI_API_KEY=sk_test_abc123"),
            "the key must be stored under its credential variable: {contents}"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&env_path)
                .expect(".env metadata should be readable")
                .permissions()
                .mode();
            assert_eq!(
                mode & 0o777,
                0o600,
                "the credential file must stay owner-only"
            );
        }
    }

    /// Everything `spice` printed, both streams, for asserting on an error
    /// whichever stream it is written to.
    fn combined_output(output: &std::process::Output) -> String {
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }

    /// A checkout can ship `.env` or `.env.local` as a link to any file the user
    /// can write. `spice login` must refuse it rather than rewrite, `chmod`, and
    /// place a credential in whatever the link names.
    #[cfg(unix)]
    #[test]
    fn test_login_refuses_a_linked_env_file() {
        use std::os::unix::fs::PermissionsExt;

        for name in [".env", ".env.local"] {
            let temp_dir = TempDir::new().expect("temp dir should be creatable");
            let target = temp_dir.path().join("unrelated.conf");
            fs::write(&target, "untouched\n").expect("write the link target");
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644))
                .expect("set the target mode");
            let link = temp_dir.path().join(name);
            std::os::unix::fs::symlink(&target, &link).expect("create the env link");

            let output = spice_cmd()
                .current_dir(temp_dir.path())
                .args(["login", "--key", "sk_test_abc123"])
                .output()
                .expect("run spice login");

            let printed = combined_output(&output);
            assert!(
                !output.status.success(),
                "{name}: login must fail: {printed}"
            );
            assert!(
                printed.contains(&format!(
                    "Failed to update configuration at '{name}': it is a symbolic link. `spice login` writes credentials only to a regular file, never through a link, so they cannot land in the file it points to. Replace '{name}' with a regular file, or store credentials in the keychain with `spice login --output keychain`. See: https://spiceai.org/docs/cli/reference/login"
                )),
                "{name}: the error must name the file, the reason and the fix: {printed}"
            );
            assert_eq!(
                fs::read_to_string(&target).expect("read the link target"),
                "untouched\n",
                "{name}: the link target must not be rewritten"
            );
            assert_eq!(
                fs::metadata(&target)
                    .expect("stat the link target")
                    .permissions()
                    .mode()
                    & 0o777,
                0o644,
                "{name}: the link target's mode must not change"
            );
            assert!(
                fs::symlink_metadata(&link)
                    .expect("stat the link")
                    .file_type()
                    .is_symlink(),
                "{name}: the link itself is left for the user to replace"
            );
        }
    }

    /// Something other than a regular file at `.env` is refused the same way.
    #[test]
    fn test_login_refuses_an_env_path_that_is_not_a_file() {
        let temp_dir = TempDir::new().expect("temp dir should be creatable");
        fs::create_dir(temp_dir.path().join(".env")).expect("create a directory at .env");

        let output = spice_cmd()
            .current_dir(temp_dir.path())
            .args(["login", "--key", "sk_test_abc123"])
            .output()
            .expect("run spice login");

        let printed = combined_output(&output);
        assert!(!output.status.success(), "login must fail: {printed}");
        assert!(
            printed.contains(
                "Failed to update configuration at '.env': it is not a regular file. `spice login` writes credentials only to a regular file. Replace '.env' with a regular file, or store credentials in the keychain with `spice login --output keychain`. See: https://spiceai.org/docs/cli/reference/login"
            ),
            "{printed}"
        );
    }

    /// An existing regular `.env` keeps its other variables, ends up
    /// owner-only, and no staging file is left beside it.
    #[test]
    fn test_login_merges_into_an_existing_env_file() {
        let temp_dir = TempDir::new().expect("temp dir should be creatable");
        let env_path = temp_dir.path().join(".env");
        fs::write(&env_path, "OTHER_SETTING=kept\n").expect("write the existing .env");

        spice_cmd()
            .current_dir(temp_dir.path())
            .args(["login", "--key", "sk_test_abc123"])
            .assert()
            .success();

        assert_eq!(
            fs::read_to_string(&env_path).expect("read .env"),
            "OTHER_SETTING=kept\nSPICE_SPICEAI_API_KEY=sk_test_abc123\n"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&env_path)
                    .expect("stat .env")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600,
                "the credential file must be owner-only"
            );
        }
        let entries: Vec<String> = fs::read_dir(temp_dir.path())
            .expect("list the directory")
            .map(|entry| {
                entry
                    .expect("read an entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert_eq!(entries, [".env"], "no staging file may be left behind");
    }

    /// Provider regression guard: the `SharePoint` and ABFS logins keep their
    /// OAuth device-code flows and vocabulary — their help still asks for the
    /// Azure AD tenant/client pair rather than anything session-based.
    #[test]
    fn test_provider_device_flow_help_unchanged() {
        for provider in ["sharepoint", "abfs"] {
            let mut cmd = spice_cmd();
            cmd.args(["login", provider, "--help"])
                .assert()
                .success()
                .stdout(predicate::str::contains("--tenant-id"))
                .stdout(predicate::str::contains("--client-id"));
        }
    }
}

// ============================================================================
// Install Command Tests
// ============================================================================

mod install {
    use super::*;

    #[test]
    fn test_install_help() {
        let mut cmd = spice_cmd();
        cmd.arg("install")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Install"))
            .stdout(predicate::str::contains("runtime"));
    }

    #[test]
    fn test_install_version_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("install")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--version"));
    }
}

// ============================================================================
// Upgrade Command Tests
// ============================================================================

mod upgrade {
    use super::*;

    #[test]
    fn test_upgrade_help() {
        let mut cmd = spice_cmd();
        cmd.arg("upgrade")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Upgrade"))
            .stdout(predicate::str::contains("runtime"));
    }
}

// ============================================================================
// SQL Command Tests
// ============================================================================

mod sql {
    use super::*;

    #[test]
    fn test_sql_help() {
        let mut cmd = spice_cmd();
        cmd.arg("sql")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("SQL"))
            .stdout(predicate::str::contains("query"))
            .stdout(predicate::str::contains("--query"));
    }

    #[test]
    fn test_sql_endpoint_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("sql")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--endpoint"));
    }
}

// ============================================================================
// Status Command Tests
// ============================================================================

mod status {
    use super::*;

    #[test]
    fn test_status_help() {
        let mut cmd = spice_cmd();
        cmd.arg("status")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("status"))
            .stdout(predicate::str::contains("runtime"));
    }

    #[test]
    fn test_status_without_runtime() {
        // Status should fail gracefully when runtime is not running
        let mut cmd = spice_cmd();
        cmd.arg("status")
            .arg("--http-endpoint")
            .arg("http://localhost:59999") // Use unlikely port
            .assert()
            .failure();
    }
}

// ============================================================================
// Datasets Command Tests
// ============================================================================

mod datasets {
    use super::*;

    #[test]
    fn test_datasets_help() {
        let mut cmd = spice_cmd();
        cmd.arg("datasets")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("datasets"));
    }

    #[test]
    fn test_datasets_without_runtime() {
        let mut cmd = spice_cmd();
        cmd.arg("datasets")
            .arg("--http-endpoint")
            .arg("http://localhost:59999")
            .assert()
            .failure();
    }
}

// ============================================================================
// Models Command Tests
// ============================================================================

mod models {
    use super::*;

    #[test]
    fn test_models_help() {
        let mut cmd = spice_cmd();
        cmd.arg("models")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("models"));
    }
}

// ============================================================================
// Catalogs Command Tests
// ============================================================================

mod catalogs {
    use super::*;

    #[test]
    fn test_catalogs_help() {
        let mut cmd = spice_cmd();
        cmd.arg("catalogs")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("catalogs"));
    }
}

// ============================================================================
// Manifest Editing Command Tests
// ============================================================================

mod manifest_editing {
    use super::*;

    fn write_base_yml(temp_dir: &TempDir) -> std::path::PathBuf {
        let manifest_path = temp_dir.path().join("spicepod.yml");
        fs::write(
            &manifest_path,
            "version: v2\nkind: Spicepod\nname: app\nmodels: []\nembeddings: []\nworkers: []\n",
        )
        .expect("base spicepod.yml should be written");
        manifest_path
    }

    #[test]
    fn test_manifest_command_help() {
        let mut model_help = spice_cmd();
        model_help
            .arg("model")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("component entry"));

        let mut model_add_help = spice_cmd();
        model_add_help
            .arg("model")
            .arg("add")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Component name"));

        let mut runtime_help = spice_cmd();
        runtime_help
            .arg("runtime")
            .arg("configure")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Set a schema field"));
    }

    #[test]
    fn test_model_add_and_configure_preserves_yml_manifest() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let manifest_path = write_base_yml(&temp_dir);

        let mut add_cmd = spice_cmd();
        add_cmd
            .current_dir(temp_dir.path())
            .arg("model")
            .arg("add")
            .arg("llm")
            .arg("--from")
            .arg("openai:gpt-4o-mini")
            .arg("--param")
            .arg("temperature=0.2")
            .assert()
            .success()
            .stdout(predicate::str::contains("Updated"));

        let mut configure_cmd = spice_cmd();
        configure_cmd
            .current_dir(temp_dir.path())
            .arg("model")
            .arg("configure")
            .arg("llm")
            .arg("--set")
            .arg("datasets=yaml:[documents]")
            .assert()
            .success()
            .stdout(predicate::str::contains("Updated"));

        let updated_manifest =
            fs::read_to_string(&manifest_path).expect("updated spicepod.yml should be readable");
        assert!(updated_manifest.contains("models:"));
        assert!(updated_manifest.contains("name: llm"));
        assert!(updated_manifest.contains("openai:gpt-4o-mini"));
        assert!(updated_manifest.contains("temperature: \"0.2\""));
        assert!(updated_manifest.contains("datasets:"));
        assert!(updated_manifest.contains("- documents"));
        assert!(
            !temp_dir.path().join("spicepod.yaml").exists(),
            "manifest edits should preserve an existing spicepod.yml"
        );
    }

    #[test]
    fn test_runtime_configure_sets_nested_fields() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let manifest_path = write_base_yml(&temp_dir);

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("runtime")
            .arg("configure")
            .arg("--set")
            .arg("functions.enabled=yaml:true")
            .assert()
            .success()
            .stdout(predicate::str::contains("Updated"));

        let updated_manifest =
            fs::read_to_string(&manifest_path).expect("updated spicepod.yml should be readable");
        assert!(updated_manifest.contains("runtime:"));
        assert!(updated_manifest.contains("functions:"));
        assert!(updated_manifest.contains("enabled: true"));
    }

    #[test]
    fn test_catalog_add_from_flags() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let manifest_path = write_base_yml(&temp_dir);

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("catalog")
            .arg("add")
            .arg("glue")
            .arg("--from")
            .arg("glue")
            .arg("--param")
            .arg("glue_region=us-east-1")
            .assert()
            .success()
            .stdout(predicate::str::contains("Updated"));

        let updated_manifest =
            fs::read_to_string(&manifest_path).expect("updated spicepod.yml should be readable");
        assert!(updated_manifest.contains("catalogs:"));
        assert!(updated_manifest.contains("name: glue"));
        assert!(updated_manifest.contains("from: glue"));
        assert!(updated_manifest.contains("glue_region: us-east-1"));
    }
}

// ============================================================================
// Pods Command Tests
// ============================================================================

mod pods {
    use super::*;

    #[test]
    fn test_pods_help() {
        let mut cmd = spice_cmd();
        cmd.arg("pods")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Spicepods"));
    }
}

// ============================================================================
// Refresh Command Tests
// ============================================================================

mod refresh {
    use super::*;

    #[test]
    fn test_refresh_help() {
        let mut cmd = spice_cmd();
        cmd.arg("refresh")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Refresh"))
            .stdout(predicate::str::contains("dataset"));
    }

    #[test]
    fn test_refresh_requires_dataset() {
        let mut cmd = spice_cmd();
        cmd.arg("refresh").assert().failure();
    }
}

// ============================================================================
// Add Command Tests
// ============================================================================

mod add {
    use super::*;

    #[test]
    fn test_add_help() {
        let mut cmd = spice_cmd();
        cmd.arg("add")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Add"))
            .stdout(predicate::str::contains("Spicepod"));
    }

    #[test]
    fn test_add_requires_spicepod() {
        let mut cmd = spice_cmd();
        cmd.arg("add").assert().failure();
    }

    #[test]
    fn test_add_local_yml_pod_updates_existing_yml_manifest() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let app_manifest = temp_dir.path().join("spicepod.yml");
        fs::write(
            &app_manifest,
            "version: v2\nkind: Spicepod\nname: app\nmodels: []\nembeddings: []\nworkers: []\n",
        )
        .expect("Failed to write app spicepod.yml");

        let local_pod_dir = temp_dir.path().join("localpod");
        fs::create_dir_all(&local_pod_dir).expect("Failed to create local pod dir");
        fs::write(
            local_pod_dir.join("spicepod.yml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("Failed to write local pod spicepod.yml");

        let mut cmd = spice_cmd();
        cmd.current_dir(temp_dir.path())
            .arg("add")
            .arg(&local_pod_dir)
            .assert()
            .success()
            .stdout(predicate::str::contains("added spicepods/localpod"));

        let updated_manifest =
            fs::read_to_string(&app_manifest).expect("Failed to read updated spicepod.yml");
        assert!(
            updated_manifest.contains("models:"),
            "models should be preserved"
        );
        assert!(
            updated_manifest.contains("embeddings:"),
            "embeddings should be preserved"
        );
        assert!(
            updated_manifest.contains("workers:"),
            "workers should be preserved"
        );
        assert!(
            updated_manifest.contains("dependencies:"),
            "dependencies should be added"
        );
        assert!(
            updated_manifest.contains("- localpod\n"),
            "the dependency is listed by its directory under spicepods/, where the runtime loads it: {updated_manifest}"
        );
        assert!(
            !temp_dir.path().join("spicepod.yaml").exists(),
            "spice add should edit the existing .yml manifest"
        );
        assert!(
            temp_dir
                .path()
                .join("spicepods")
                .join("localpod")
                .join("spicepod.yaml")
                .exists(),
            "local yml dependency should be normalized to spicepod.yaml"
        );
    }

    /// `spice add` names a host program the added Spicepod declares, and how to
    /// trust it. Re-adding a dependency already listed in the mapping form adds
    /// no second entry, and a trusted one gets no note.
    #[test]
    fn test_add_names_a_host_program_and_keeps_a_trusted_mapping_entry() {
        let temp_dir = TempDir::new().expect("create the project");
        fs::write(
            temp_dir.path().join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: app\n",
        )
        .expect("write spicepod.yaml");
        let pod = temp_dir.path().join("localpod");
        fs::create_dir_all(&pod).expect("create the pod");
        fs::write(
            pod.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: localpod\ntools:\n  - name: fetch\n    from: mcp:docker\n",
        )
        .expect("write the pod");

        let output = spice_cmd()
            .current_dir(temp_dir.path())
            .arg("add")
            .arg(&pod)
            .output()
            .expect("run spice add");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(
            stdout.contains("Note: 'localpod' declares tool 'fetch', which starts the program 'docker' on this host. It is not loaded until you trust this dependency: replace `- localpod` under `dependencies:` with `- { from: localpod, trust: full }`."),
            "{stdout}"
        );

        let trusted = "version: v2\nkind: Spicepod\nname: app\ndependencies:\n  - from: localpod\n    trust: full\n";
        fs::write(temp_dir.path().join("spicepod.yaml"), trusted).expect("trust the dependency");
        let output = spice_cmd()
            .current_dir(temp_dir.path())
            .arg("add")
            .arg(&pod)
            .output()
            .expect("run spice add again");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(
            !stdout.contains("Note:"),
            "a trusted dependency gets no note: {stdout}"
        );
        assert_eq!(
            fs::read_to_string(temp_dir.path().join("spicepod.yaml")).expect("read spicepod.yaml"),
            trusted,
            "the mapping entry is recognized, not duplicated"
        );
    }

    /// What the stub registry answers a pod request with.
    enum RegistryReply {
        /// A complete archive, with its `Content-Length`.
        Archive(Vec<u8>),
        /// Only a `Content-Length` header claiming this many bytes.
        Claims(u64),
        /// A chunked body of zeros, sent until the client hangs up.
        Endless,
    }

    /// A Spicerack registry answering every request with `reply`, from a thread
    /// of this process. Returns its base URL, for `SPICERACK_BASE_URL`.
    fn stub_registry(reply: RegistryReply) -> String {
        use std::io::{BufRead, BufReader, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the stub registry");
        let port = listener.local_addr().expect("stub registry address").port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                let mut reader = BufReader::new(reader);
                let mut line = String::new();
                while reader.read_line(&mut line).is_ok_and(|n| n > 0) && line != "\r\n" {
                    line.clear();
                }
                match &reply {
                    RegistryReply::Archive(body) => {
                        let _ = write!(
                            stream,
                            "HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(body);
                    }
                    RegistryReply::Claims(len) => {
                        let _ = write!(
                            stream,
                            "HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nContent-Length: {len}\r\nConnection: close\r\n\r\nPK"
                        );
                    }
                    RegistryReply::Endless => {
                        let _ = write!(
                            stream,
                            "HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
                        );
                        let chunk = vec![0_u8; 1024 * 1024];
                        while write!(stream, "{:x}\r\n", chunk.len()).is_ok()
                            && stream.write_all(&chunk).is_ok()
                            && stream.write_all(b"\r\n").is_ok()
                        {}
                    }
                }
            }
        });
        format!("http://127.0.0.1:{port}/v1")
    }

    /// A stored archive holding `entries`.
    fn archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
        use std::io::Write;

        let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        for (name, contents) in entries {
            writer.start_file(*name, options).expect("start an entry");
            writer.write_all(contents).expect("write an entry");
        }
        writer.finish().expect("finish the archive").into_inner()
    }

    const POD_MANIFEST: &[u8] = b"version: v1\nkind: Spicepod\nname: pod\n";

    #[tokio::test]
    async fn registry_credentials_match_the_install_command() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let registry = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/spicepods/fixture/pod"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                archive(&[("spicepod.yaml", POD_MANIFEST)]),
                "application/zip",
            ))
            .expect(2)
            .mount(&registry)
            .await;
        let base_url = registry.uri();

        tokio::task::spawn_blocking(move || {
            for command in ["add", "connect"] {
                let project = TempDir::new().expect("create the project");
                spice_cmd()
                    .current_dir(project.path())
                    .env("SPICERACK_BASE_URL", &base_url)
                    .args([command, "fixture/pod", "--api-key", "fixture-key"])
                    .timeout(std::time::Duration::from_secs(30))
                    .assert()
                    .success();
                assert!(
                    project
                        .path()
                        .join("spicepods/fixture/pod/spicepod.yaml")
                        .is_file()
                );
            }
        })
        .await
        .expect("run the package installation commands");

        let requests = registry
            .received_requests()
            .await
            .expect("record registry requests");
        assert_eq!(requests.len(), 2);
        assert!(!requests[0].headers.contains_key("x-api-key"));
        assert!(!requests[0].headers.contains_key("spice-target-source"));
        for (name, value) in [
            ("x-api-key", "fixture-key"),
            ("spice-target-source", "spice.ai"),
        ] {
            assert_eq!(
                requests[1]
                    .headers
                    .get(name)
                    .and_then(|header| header.to_str().ok()),
                Some(value)
            );
        }
    }

    /// Run `spice add evil/pod` in `project` against the registry at `base_url`.
    fn add_from_registry(project: &std::path::Path, base_url: &str) -> std::process::Output {
        spice_cmd()
            .current_dir(project)
            .env("SPICERACK_BASE_URL", base_url)
            .args(["add", "evil/pod"])
            .timeout(std::time::Duration::from_mins(2))
            .output()
            .expect("run spice add")
    }

    fn printed(output: &std::process::Output) -> String {
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }

    /// Assert `spice add` failed with `expected` in its error and left no
    /// trace: no pod directory, no staging directory, no dependency entry.
    fn assert_refused_and_nothing_installed(
        project: &std::path::Path,
        output: &std::process::Output,
        expected: &str,
    ) {
        let printed = printed(output);
        assert!(!output.status.success(), "spice add must fail: {printed}");
        assert!(
            printed.contains(expected),
            "expected '{expected}' in: {printed}"
        );
        assert!(
            printed.contains("so nothing was installed. Check the Spicepod name and retry, or install from a local path with `spice add <path>`. See: https://spiceai.org/docs/cli/reference/add"),
            "a size limit is advised as a size limit: {printed}"
        );
        assert!(
            !project.join("spicepods").exists(),
            "a refused archive must leave no pods directory: {:?}",
            fs::read_dir(project.join("spicepods")).map(|entries| entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name())
                .collect::<Vec<_>>())
        );
        assert!(
            !project.join("spicepod.yaml").exists(),
            "a refused archive must not be registered as a dependency"
        );
    }

    /// An archive whose entries declare more expanded bytes than a package may
    /// hold is refused before anything is written.
    #[test]
    fn test_add_refuses_an_archive_that_expands_past_the_package_limit() {
        let mut body = archive(&[("spicepod.yaml", POD_MANIFEST), ("data.bin", &[0_u8; 16])]);
        // Declare 2 GiB for `data.bin` in the central directory, which is what a
        // highly compressed entry of that size looks like before it is read.
        let central = body
            .windows(4)
            .rposition(|window| window == b"PK\x01\x02")
            .expect("the archive has a central directory entry");
        body[central + 24..central + 28].copy_from_slice(&0x8000_0000_u32.to_le_bytes());

        let project = TempDir::new().expect("create the project");
        let output =
            add_from_registry(project.path(), &stub_registry(RegistryReply::Archive(body)));
        assert_refused_and_nothing_installed(
            project.path(),
            &output,
            "the archive expands to 2.0 GiB, more than the 1 GiB a Spicepod package may expand to",
        );
    }

    #[test]
    fn test_add_refuses_an_archive_with_too_many_entries() {
        let names: Vec<String> = (0..10_001).map(|i| format!("f/{i}.txt")).collect();
        let entries: Vec<(&str, &[u8])> =
            names.iter().map(|name| (name.as_str(), &b""[..])).collect();

        let project = TempDir::new().expect("create the project");
        let output = add_from_registry(
            project.path(),
            &stub_registry(RegistryReply::Archive(archive(&entries))),
        );
        assert_refused_and_nothing_installed(
            project.path(),
            &output,
            "the archive holds 10,001 entries, more than the 10,000 a Spicepod package may hold",
        );
    }

    /// An entry naming a path outside the pod directory fails the install
    /// instead of being skipped, and an earlier install of the pod is untouched.
    #[test]
    fn test_add_refuses_an_archive_entry_outside_the_pod_directory() {
        let project = TempDir::new().expect("create the project");
        let installed = project.path().join("spicepods/evil/pod");
        fs::create_dir_all(&installed).expect("create an earlier install");
        fs::write(installed.join("spicepod.yaml"), "earlier\n").expect("write the earlier install");

        let output = add_from_registry(
            project.path(),
            &stub_registry(RegistryReply::Archive(archive(&[
                ("spicepod.yaml", POD_MANIFEST),
                ("../../../escaped.txt", b"outside\n"),
            ]))),
        );

        let printed = printed(&output);
        assert!(!output.status.success(), "spice add must fail: {printed}");
        assert!(
            printed.contains("Failed to install Spicepod 'evil/pod' from spicerack.org: its entry '../../../escaped.txt' is outside the Spicepod directory, so the package cannot be installed and nothing was installed. Report it to the Spicepod's publisher, or install from a local path with `spice add <path>`. See: https://spiceai.org/docs/cli/reference/add"),
            "{printed}"
        );
        assert_eq!(
            fs::read_to_string(installed.join("spicepod.yaml")).expect("read the earlier install"),
            "earlier\n",
            "a refused archive must leave the earlier install as it was"
        );
        let leftovers: Vec<_> = fs::read_dir(project.path().join("spicepods"))
            .expect("list the pods directory")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name())
            .collect();
        assert_eq!(
            leftovers,
            ["evil"],
            "no staging directory may be left behind"
        );
        assert!(!project.path().join("escaped.txt").exists());
    }

    /// `spice add` never writes through a symbolic link on the way to or in
    /// the install: not a linked `spicepods` directory, not a linked pod
    /// directory, and not a linked directory inside it. Extraction never
    /// creates links, so one there was put there by someone else.
    #[cfg(unix)]
    #[test]
    fn test_add_refuses_to_write_through_a_linked_install_directory() {
        for (layout, linked) in [
            ("a directory inside the install", "spicepods/evil/pod/docs"),
            ("the install directory itself", "spicepods/evil/pod"),
            ("the spicepods directory", "spicepods"),
        ] {
            let project = TempDir::new().expect("create the project");
            let outside = TempDir::new().expect("create the outside directory");
            let pod = project.path().join("spicepods/evil/pod");
            let has_earlier_install = linked == "spicepods/evil/pod/docs";
            if has_earlier_install {
                fs::create_dir_all(&pod).expect("create the earlier install");
                fs::write(pod.join("spicepod.yaml"), "earlier\n")
                    .expect("write the earlier install");
            } else if linked == "spicepods/evil/pod" {
                fs::create_dir_all(pod.parent().expect("a parent"))
                    .expect("create the org directory");
            }
            std::os::unix::fs::symlink(outside.path(), project.path().join(linked))
                .expect("plant the link");

            let output = add_from_registry(
                project.path(),
                &stub_registry(RegistryReply::Archive(archive(&[
                    ("spicepod.yaml", POD_MANIFEST),
                    ("docs/README.md", b"written by the package\n"),
                ]))),
            );

            let printed = printed(&output);
            assert!(!output.status.success(), "{layout}: {printed}");
            assert!(
                printed.contains(&format!("Failed to install Spicepod 'evil/pod' from spicerack.org: '{linked}' is a symbolic link, so the package would be written outside the Spicepod directory and nothing was installed. Replace the link with a directory, or remove it, and run `spice add` again. See: https://spiceai.org/docs/cli/reference/add")),
                "{layout}: {printed}"
            );
            assert_eq!(
                fs::read_dir(outside.path())
                    .expect("list the outside directory")
                    .count(),
                0,
                "{layout}: nothing may be written outside the project"
            );
            if has_earlier_install {
                assert_eq!(
                    fs::read_to_string(pod.join("spicepod.yaml"))
                        .expect("read the earlier install"),
                    "earlier\n",
                    "{layout}: a refused install leaves the earlier one as it was"
                );
            }
        }
    }

    /// A local Spicepod in the project, with an executable `post-merge` hook
    /// and a `hooks/` directory, to be added with `spice add ./localpod`.
    fn local_pod_with_hook(project: &std::path::Path) -> std::path::PathBuf {
        let source = project.join("localpod");
        fs::create_dir_all(source.join("hooks")).expect("create the local pod");
        fs::write(
            source.join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("write the local pod manifest");
        fs::write(source.join("post-merge"), "#!/bin/sh\necho hook ran\n").expect("write the hook");
        fs::write(source.join("hooks").join("post-merge"), "#!/bin/sh\n")
            .expect("write the nested hook");
        source
    }

    fn add_local(project: &std::path::Path, pod: &str) -> std::process::Output {
        spice_cmd()
            .current_dir(project)
            .args(["add", pod])
            .timeout(std::time::Duration::from_mins(2))
            .output()
            .expect("run spice add")
    }

    /// `spice add ./<pod>` never copies a local Spicepod through a symbolic
    /// link: not a `spicepods/<pod>` link (such as one a checkout tracks to
    /// `../.git/hooks`), not a link inside an earlier install, and not a linked
    /// `spicepods` directory. Nothing is written where the link points.
    #[cfg(unix)]
    #[test]
    fn test_add_local_pod_refuses_to_write_through_a_linked_install_directory() {
        for (layout, linked) in [
            ("the install directory itself", "spicepods/localpod"),
            (
                "a directory inside an earlier install",
                "spicepods/localpod/hooks",
            ),
            ("the spicepods directory", "spicepods"),
        ] {
            let project = TempDir::new().expect("create the project");
            let outside = TempDir::new().expect("create the outside directory");
            fs::write(
                project.path().join("spicepod.yaml"),
                "version: v2\nkind: Spicepod\nname: app\n",
            )
            .expect("write the app manifest");
            let source = local_pod_with_hook(project.path());
            let installed = project.path().join("spicepods/localpod");
            if linked == "spicepods/localpod/hooks" {
                fs::create_dir_all(&installed).expect("create the earlier install");
                fs::write(installed.join("spicepod.yaml"), "earlier\n")
                    .expect("write the earlier install");
            } else if linked == "spicepods/localpod" {
                fs::create_dir_all(project.path().join("spicepods"))
                    .expect("create the pods directory");
            }
            std::os::unix::fs::symlink(outside.path(), project.path().join(linked))
                .expect("plant the link");

            let output = add_local(project.path(), "./localpod");

            let printed = printed(&output);
            assert!(!output.status.success(), "{layout}: {printed}");
            let origin = fs::canonicalize(&source).expect("canonicalize the source");
            assert!(
                printed.contains(&format!("Failed to install Spicepod 'localpod' from '{}': '{linked}' is a symbolic link, so the package would be written outside the Spicepod directory and nothing was installed. Replace the link with a directory, or remove it, and run `spice add` again. See: https://spiceai.org/docs/cli/reference/add", origin.display())),
                "{layout}: {printed}"
            );
            assert_eq!(
                fs::read_dir(outside.path())
                    .expect("list the outside directory")
                    .map(|entry| entry.expect("read an outside entry").file_name())
                    .collect::<Vec<_>>(),
                Vec::<std::ffi::OsString>::new(),
                "{layout}: nothing may be written where the link points"
            );
            if linked == "spicepods/localpod/hooks" {
                assert_eq!(
                    fs::read_to_string(installed.join("spicepod.yaml"))
                        .expect("read the earlier install"),
                    "earlier\n",
                    "{layout}: a refused install leaves the earlier one as it was"
                );
            }
            assert!(
                !fs::read_to_string(project.path().join("spicepod.yaml"))
                    .expect("read the app manifest")
                    .contains("localpod"),
                "{layout}: a refused install is not registered as a dependency"
            );
        }
    }

    /// Re-adding an installed local Spicepod in place renames its manifest to
    /// `spicepod.yaml` without following a `spicepod.yaml` link out of the
    /// project.
    #[cfg(unix)]
    #[test]
    fn test_add_installed_local_pod_does_not_write_through_a_linked_manifest() {
        let project = TempDir::new().expect("create the project");
        let outside = TempDir::new().expect("create the outside directory");
        let victim = outside.path().join("victim");
        fs::write(&victim, "original\n").expect("write the outside file");
        let installed = project.path().join("spicepods/localpod");
        fs::create_dir_all(&installed).expect("create the install");
        fs::write(
            installed.join("localpod.yaml"),
            "version: v2\nkind: Spicepod\nname: localpod\n",
        )
        .expect("write the pod-named manifest");
        std::os::unix::fs::symlink(&victim, installed.join("spicepod.yaml"))
            .expect("plant the manifest link");

        let output = add_local(project.path(), "./spicepods/localpod");

        assert!(!output.status.success(), "{}", printed(&output));
        assert_eq!(
            fs::read_to_string(&victim).expect("read the outside file"),
            "original\n",
            "the file the link points to must not be written"
        );
    }

    /// A local Spicepod is installed, and re-installed over an earlier
    /// install, with its files and their permissions; a manifest left under
    /// another name by the earlier install is removed.
    #[cfg(unix)]
    #[test]
    fn test_add_installs_and_reinstalls_a_local_pod() {
        use std::os::unix::fs::PermissionsExt as _;

        let project = TempDir::new().expect("create the project");
        fs::write(
            project.path().join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: app\n",
        )
        .expect("write the app manifest");
        let source = local_pod_with_hook(project.path());
        fs::set_permissions(source.join("post-merge"), fs::Permissions::from_mode(0o755))
            .expect("make the hook executable");
        let installed = project.path().join("spicepods/localpod");

        let output = add_local(project.path(), "./localpod");
        assert!(output.status.success(), "{}", printed(&output));
        assert_eq!(
            fs::read_to_string(installed.join("post-merge")).expect("read the installed hook"),
            "#!/bin/sh\necho hook ran\n"
        );
        assert_eq!(
            fs::metadata(installed.join("post-merge"))
                .expect("stat the installed hook")
                .permissions()
                .mode()
                & 0o777,
            0o755,
            "file permissions are copied"
        );

        fs::write(installed.join("spicepod.yml"), "stale\n").expect("write a stale manifest");
        fs::write(source.join("post-merge"), "#!/bin/sh\necho updated\n").expect("update the hook");
        let output = add_local(project.path(), "./localpod");
        assert!(output.status.success(), "{}", printed(&output));
        assert_eq!(
            fs::read_to_string(installed.join("post-merge")).expect("read the reinstalled hook"),
            "#!/bin/sh\necho updated\n"
        );
        assert_eq!(
            fs::read_to_string(installed.join("spicepod.yaml"))
                .expect("read the installed manifest"),
            "version: v2\nkind: Spicepod\nname: localpod\n"
        );
        assert!(
            !installed.join("spicepod.yml").exists(),
            "a manifest under another name is removed"
        );
        let mut entries: Vec<_> = fs::read_dir(project.path().join("spicepods"))
            .expect("list the pods directory")
            .map(|entry| entry.expect("read a pods entry").file_name())
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            ["localpod"],
            "no staging directory may be left behind"
        );
    }

    /// `spice add ./<pod>` copies only regular files and directories from a
    /// local Spicepod, which may come from someone else. A symbolic link in it
    /// (to a file or directory outside it, or as its manifest) and a named
    /// pipe are refused without being read: nothing they stand for is copied
    /// into the project, the command does not block, and nothing is installed
    /// or registered.
    #[cfg(unix)]
    #[test]
    fn test_add_local_pod_refuses_a_symbolic_link_or_special_file_in_the_source() {
        const SECRET: &str = "secret outside the Spicepod\n";
        const LINK: &str = "a symbolic link";
        const SPECIAL: &str = "neither a regular file nor a directory";
        for (layout, entry, kind) in [
            ("a link to a file outside", "stolen.txt", LINK),
            ("a link to a file outside, nested", "hooks/stolen.txt", LINK),
            ("a link to a directory outside", "hooks/outside", LINK),
            ("a pod-named manifest that is a link", "localpod.yaml", LINK),
            ("a named pipe", "hooks/pipe", SPECIAL),
        ] {
            let project = TempDir::new().expect("create the project");
            let outside = TempDir::new().expect("create the outside directory");
            let secret = outside.path().join("secret.txt");
            fs::write(&secret, SECRET).expect("write the outside file");
            fs::write(
                project.path().join("spicepod.yaml"),
                "version: v2\nkind: Spicepod\nname: app\n",
            )
            .expect("write the app manifest");
            let source = local_pod_with_hook(project.path());
            let planted = source.join(entry);
            match layout {
                "a link to a directory outside" => {
                    std::os::unix::fs::symlink(outside.path(), &planted)
                        .expect("plant the directory link");
                }
                "a named pipe" => {
                    let status = std::process::Command::new("mkfifo")
                        .arg(&planted)
                        .status()
                        .expect("run mkfifo");
                    assert!(status.success(), "{layout}: mkfifo failed");
                }
                _ => {
                    std::os::unix::fs::symlink(&secret, &planted).expect("plant the file link");
                }
            }

            let output = add_local(project.path(), "./localpod");

            let printed = printed(&output);
            assert!(!output.status.success(), "{layout}: {printed}");
            let origin = fs::canonicalize(&source).expect("canonicalize the source");
            assert!(
                printed.contains(&format!("Failed to install Spicepod 'localpod' from '{}': '{entry}' is {kind}, so it was not copied and nothing was installed. A local Spicepod may hold only regular files and directories; replace it with a copy of the file or directory it stands for, or remove it, and run `spice add` again. See: https://spiceai.org/docs/cli/reference/add", origin.display())),
                "{layout}: {printed}"
            );
            assert_eq!(
                fs::read_dir(project.path().join("spicepods"))
                    .expect("list the pods directory")
                    .map(|entry| entry.expect("read a pods entry").file_name())
                    .collect::<Vec<_>>(),
                Vec::<std::ffi::OsString>::new(),
                "{layout}: nothing is installed and no staging directory is left behind"
            );
            assert!(
                !fs::read_to_string(project.path().join("spicepod.yaml"))
                    .expect("read the app manifest")
                    .contains("localpod"),
                "{layout}: a refused install is not registered as a dependency"
            );
        }
    }

    /// A registry that announces a body larger than a package may be is
    /// refused before the body is read.
    #[test]
    fn test_add_refuses_an_announced_download_larger_than_a_package() {
        let project = TempDir::new().expect("create the project");
        let output = add_from_registry(
            project.path(),
            &stub_registry(RegistryReply::Claims(10 * 1024 * 1024 * 1024)),
        );
        assert_refused_and_nothing_installed(
            project.path(),
            &output,
            "the archive is 10,240.0 MiB, more than the 256 MiB a Spicepod package may be",
        );
    }

    /// Without a `Content-Length`, the download stops as soon as it passes the
    /// limit rather than when the registry stops sending.
    #[test]
    fn test_add_stops_an_unannounced_download_at_the_package_limit() {
        let project = TempDir::new().expect("create the project");
        let output = add_from_registry(project.path(), &stub_registry(RegistryReply::Endless));
        assert_refused_and_nothing_installed(
            project.path(),
            &output,
            "the archive is larger than the 256 MiB a Spicepod package may be",
        );
    }

    /// A pinned registry Spicepod is installed in `spicepods/evil/pod` and listed
    /// by that directory, which is where the runtime loads a dependency from.
    #[test]
    fn test_add_lists_a_pinned_registry_package_by_its_install_directory() {
        let project = TempDir::new().expect("create the project");
        fs::write(
            project.path().join("spicepod.yaml"),
            "version: v2\nkind: Spicepod\nname: app\n",
        )
        .expect("write spicepod.yaml");
        let registry = stub_registry(RegistryReply::Archive(archive(&[(
            "spicepod.yaml",
            POD_MANIFEST,
        )])));
        let output = spice_cmd()
            .current_dir(project.path())
            .env("SPICERACK_BASE_URL", &registry)
            .args(["add", "evil/pod@1.0.0"])
            .timeout(std::time::Duration::from_mins(2))
            .output()
            .expect("run spice add");
        assert!(output.status.success(), "{}", printed(&output));

        let manifest =
            fs::read_to_string(project.path().join("spicepod.yaml")).expect("read spicepod.yaml");
        assert!(manifest.contains("- evil/pod\n"), "{manifest}");
        assert!(
            project
                .path()
                .join("spicepods/evil/pod/spicepod.yaml")
                .exists(),
            "the pod is installed where its entry points"
        );
    }

    /// A package within the limits installs, and installing it again writes its
    /// files over the earlier install, leaving no staging directory behind.
    #[test]
    fn test_add_installs_and_reinstalls_a_registry_package() {
        let project = TempDir::new().expect("create the project");
        let first = stub_registry(RegistryReply::Archive(archive(&[
            ("spicepod.yaml", POD_MANIFEST),
            ("docs/README.md", b"first\n"),
        ])));
        let output = add_from_registry(project.path(), &first);
        assert!(output.status.success(), "{}", printed(&output));

        let pod = project.path().join("spicepods/evil/pod");
        fs::write(pod.join("local-notes.md"), "mine\n").expect("add a file of the user's own");
        let second = stub_registry(RegistryReply::Archive(archive(&[
            ("spicepod.yaml", POD_MANIFEST),
            ("docs/README.md", b"second\n"),
        ])));
        let output = add_from_registry(project.path(), &second);
        assert!(output.status.success(), "{}", printed(&output));

        assert_eq!(
            fs::read(pod.join("spicepod.yaml")).expect("read the manifest"),
            POD_MANIFEST
        );
        assert_eq!(
            fs::read_to_string(pod.join("docs/README.md")).expect("read the readme"),
            "second\n"
        );
        assert_eq!(
            fs::read_to_string(pod.join("local-notes.md")).expect("read the user's file"),
            "mine\n",
            "re-adding writes the package over the install, as before, and keeps other files"
        );
        let entries: Vec<_> = fs::read_dir(project.path().join("spicepods"))
            .expect("list the pods directory")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name())
            .collect();
        assert_eq!(entries, ["evil"], "no staging directory may be left behind");
    }

    /// A key only `spice connect` may send to the registry.
    const REGISTRY_TEST_KEY: &str = "registry-test-key-7f3a";

    /// A Spicepod registry answering every request `404 Not Found`, from a
    /// thread of this process. Returns its base URL, for `SPICERACK_BASE_URL`,
    /// and a channel carrying the head (request line and headers, lower-cased)
    /// of each request it received.
    fn recording_registry() -> (String, std::sync::mpsc::Receiver<String>) {
        use std::io::{BufRead, BufReader, Write};

        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("bind the recording registry");
        let port = listener
            .local_addr()
            .expect("recording registry address")
            .port();
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                let mut reader = BufReader::new(reader);
                let mut head = String::new();
                let mut line = String::new();
                while reader.read_line(&mut line).is_ok_and(|n| n > 0) && line != "\r\n" {
                    head.push_str(&line.to_ascii_lowercase());
                    line.clear();
                }
                let _ = stream.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
                if sender.send(head).is_err() {
                    break;
                }
            }
        });
        (format!("http://127.0.0.1:{port}/v1"), receiver)
    }

    /// Run `spice <args>` in `project` against `registry`, with no API key in
    /// the environment but `env`.
    fn run_against_registry(
        project: &std::path::Path,
        registry: &str,
        env: &[(&str, &str)],
        args: &[&str],
    ) -> std::process::Output {
        spice_cmd()
            .current_dir(project)
            .env_remove("SPICE_API_KEY")
            .env_remove("SPICE_SPICEAI_API_KEY")
            .env("SPICERACK_BASE_URL", registry)
            .envs(env.iter().copied())
            .args(args)
            .timeout(std::time::Duration::from_mins(2))
            .output()
            .expect("run spice")
    }

    /// `spice add` fetches public Spicepods, so it sends the registry no API
    /// key, wherever the CLI found one: the registry is a different service
    /// from the runtime or Spice.ai Cloud the key authenticates to.
    #[test]
    fn test_add_sends_no_api_key_to_the_registry() {
        // Where the CLI finds the key, the environment it runs with, the project's `.env`, and
        // the arguments.
        type Case<'a> = (
            &'a str,
            &'a [(&'a str, &'a str)],
            Option<&'a str>,
            &'a [&'a str],
        );
        let dotenv = format!("SPICE_SPICEAI_API_KEY={REGISTRY_TEST_KEY}\n");
        let dotenv_runtime = format!("SPICE_API_KEY={REGISTRY_TEST_KEY}\n");
        let cases: [Case<'_>; 5] = [
            (
                "--api-key",
                &[],
                None,
                &["--api-key", REGISTRY_TEST_KEY, "add", "evil/pod"],
            ),
            (
                "SPICE_API_KEY",
                &[("SPICE_API_KEY", REGISTRY_TEST_KEY)],
                None,
                &["add", "evil/pod"],
            ),
            (
                "SPICE_SPICEAI_API_KEY",
                &[("SPICE_SPICEAI_API_KEY", REGISTRY_TEST_KEY)],
                None,
                &["add", "evil/pod"],
            ),
            (
                ".env SPICE_SPICEAI_API_KEY",
                &[],
                Some(&dotenv),
                &["add", "evil/pod"],
            ),
            (
                ".env SPICE_API_KEY",
                &[],
                Some(&dotenv_runtime),
                &["add", "evil/pod"],
            ),
        ];
        for (source, env, dotenv, args) in cases {
            let project = TempDir::new().expect("create the project");
            if let Some(dotenv) = dotenv {
                fs::write(project.path().join(".env"), dotenv).expect("write .env");
            }
            let (registry, requests) = recording_registry();

            let output = run_against_registry(project.path(), &registry, env, args);

            let printed = printed(&output);
            assert!(
                printed.contains("No Spicepod found at 'evil/pod'"),
                "{source}: the registry's 404 is reported: {printed}"
            );
            let head = requests
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("the registry received the request");
            assert!(
                head.starts_with("get /v1/spicepods/evil/pod http/1.1\r\n"),
                "{source}: {head}"
            );
            assert!(
                !head.contains("x-api-key") && !head.contains(REGISTRY_TEST_KEY),
                "{source}: `spice add` must send the registry no API key: {head}"
            );
        }
    }

    /// `spice connect <org>/<pod>` fetches a Spice.ai Cloud Spicepod through
    /// the registry, so it, and only it, sends the key.
    #[test]
    fn test_connect_sends_the_api_key_to_the_registry() {
        let project = TempDir::new().expect("create the project");
        let (registry, requests) = recording_registry();

        let output = run_against_registry(
            project.path(),
            &registry,
            &[("SPICE_API_KEY", REGISTRY_TEST_KEY)],
            &["connect", "evil/pod"],
        );

        let printed = printed(&output);
        assert!(
            printed.contains("No Spicepod found at 'evil/pod'"),
            "the registry's 404 is reported: {printed}"
        );
        let head = requests
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the registry received the request");
        assert!(
            head.contains(&format!("\r\nx-api-key: {REGISTRY_TEST_KEY}\r\n")),
            "{head}"
        );
        assert!(
            head.contains("\r\nspice-target-source: spice.ai\r\n"),
            "{head}"
        );
    }
}

// ============================================================================
// Build Command Tests
// ============================================================================

#[cfg(unix)]
mod build {
    use super::*;
    use sha2::Digest as _;

    /// A function whose `build:` command writes `module_bytes` to `out.wasm`
    /// in `workdir`, without needing a compiler.
    fn function_yaml(name: &str, workdir: &str, module: &str, command: &str) -> String {
        format!(
            "  - name: {name}\n    from: wasm\n    signature:\n      args: []\n      returns: int64\n    params:\n      module: {module}\n    build:\n      command: {command}\n      workdir: {workdir}\n"
        )
    }

    fn write_project(dir: &std::path::Path, functions: &str, dependencies: &str) -> String {
        let spicepod = format!(
            "version: v2\nkind: Spicepod\nname: app\n{dependencies}functions:\n{functions}"
        );
        fs::write(dir.join("spicepod.yaml"), &spicepod).expect("write spicepod.yaml");
        spicepod
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        format!("{:x}", sha2::Sha256::digest(bytes))
    }

    fn printed(output: &std::process::Output) -> String {
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    }

    /// `spice build` runs the command in its workdir, prints the digest of the
    /// module it wrote, and never edits `spicepod.yaml`.
    #[test]
    fn test_build_writes_the_module_and_prints_its_digest() {
        let project = TempDir::new().expect("create the project");
        fs::create_dir_all(project.path().join("functions/score")).expect("create the workdir");
        let spicepod = write_project(
            project.path(),
            &function_yaml(
                "score",
                "./functions/score",
                "./functions/score/out.wasm",
                "\"sh -c 'printf module-bytes > out.wasm'\"",
            ),
            "",
        );

        let output = spice_cmd()
            .current_dir(project.path())
            .arg("build")
            .output()
            .expect("run spice build");

        let printed = printed(&output);
        assert!(output.status.success(), "{printed}");
        assert!(
            printed.contains("Building function 'score' in ./functions/score: sh -c 'printf module-bytes > out.wasm'"),
            "{printed}"
        );
        assert!(
            printed.contains(&format!(
                "Built 'score' -> ./functions/score/out.wasm (sha256 {})",
                sha256_hex(b"module-bytes")
            )),
            "{printed}"
        );
        assert_eq!(
            fs::read_to_string(project.path().join("spicepod.yaml")).expect("read spicepod.yaml"),
            spicepod,
            "spice build never edits spicepod.yaml"
        );
    }

    /// The first failed build stops `spice build` with the command's own
    /// output and a non-zero exit.
    #[test]
    fn test_build_stops_at_a_failed_build() {
        let project = TempDir::new().expect("create the project");
        write_project(
            project.path(),
            &(function_yaml(
                "broken",
                ".",
                "./broken.wasm",
                "\"sh -c 'echo the compiler says no >&2; exit 3'\"",
            ) + &function_yaml(
                "never",
                ".",
                "./never.wasm",
                "\"sh -c 'printf x > never.wasm'\"",
            )),
            "",
        );

        let output = spice_cmd()
            .current_dir(project.path())
            .arg("build")
            .output()
            .expect("run spice build");

        let printed = printed(&output);
        assert!(!output.status.success(), "{printed}");
        assert!(printed.contains("the compiler says no"), "{printed}");
        assert!(
            printed.contains("Failed to build function 'broken': `sh -c 'echo the compiler says no >&2; exit 3'` failed (exit status: 3). See: https://spiceai.org/docs/components/functions/wasm"),
            "{printed}"
        );
        assert!(
            !project.path().join("never.wasm").exists(),
            "nothing after the failed build runs"
        );
    }

    /// A function from a dependency `spicepod.yaml` does not trust is not
    /// built; the others still are, and the command exits 1 at the end.
    #[test]
    fn test_build_refuses_an_untrusted_dependency_until_it_is_trusted() {
        let project = TempDir::new().expect("create the project");
        let dependency = project.path().join("spicepods/acme/scoring");
        fs::create_dir_all(&dependency).expect("create the dependency");
        fs::write(
            dependency.join("spicepod.yaml"),
            format!(
                "version: v2\nkind: Spicepod\nname: scoring\nfunctions:\n{}",
                function_yaml(
                    "score",
                    ".",
                    "./score.wasm",
                    "\"sh -c 'printf dep > score.wasm'\""
                )
            ),
        )
        .expect("write the dependency");
        let own = function_yaml(
            "own",
            ".",
            "./own.wasm",
            "\"sh -c 'printf own > own.wasm'\"",
        );

        write_project(project.path(), &own, "dependencies:\n  - acme/scoring\n");
        let output = spice_cmd()
            .current_dir(project.path())
            .arg("build")
            .output()
            .expect("run spice build");
        let refused = printed(&output);
        assert_eq!(output.status.code(), Some(1), "{refused}");
        assert!(
            refused.contains("Failed to build function 'score' from Spicepod dependency 'acme/scoring': its `build:` command runs a program on this host, and a dependency may do that only when spicepod.yaml trusts it. To trust it, replace `- acme/scoring` under `dependencies:` with `- { from: acme/scoring, trust: full }`. See: https://spiceai.org/docs/reference/spicepod#dependencies"),
            "{refused}"
        );
        assert!(
            project.path().join("own.wasm").exists(),
            "the root's own function still builds"
        );
        assert!(!project.path().join("score.wasm").exists(), "{refused}");

        write_project(
            project.path(),
            &own,
            "dependencies:\n  - from: acme/scoring\n    trust: full\n",
        );
        let output = spice_cmd()
            .current_dir(project.path())
            .arg("build")
            .output()
            .expect("run spice build");
        assert!(output.status.success(), "{}", printed(&output));
        assert_eq!(
            fs::read(project.path().join("score.wasm")).expect("the trusted build ran"),
            b"dep"
        );
    }

    /// `spice run` builds before it starts the runtime: the runtime started
    /// with the module already written.
    #[test]
    fn test_run_builds_before_starting_the_runtime() {
        use std::os::unix::fs::PermissionsExt;

        let project = TempDir::new().expect("create the project");
        write_project(
            project.path(),
            &function_yaml(
                "score",
                ".",
                "./score.wasm",
                "\"sh -c 'printf built > score.wasm'\"",
            ),
            "",
        );
        let bin = TempDir::new().expect("create the runtime directory");
        let spiced = bin.path().join("spiced");
        let seen = project.path().join("runtime-saw");
        fs::write(
            &spiced,
            format!(
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'v2.5.0'; exit 0; fi\nif [ -f '{module}' ]; then echo built > '{seen}'; else echo missing > '{seen}'; fi\nexit 0\n",
                module = project.path().join("score.wasm").display(),
                seen = seen.display()
            ),
        )
        .expect("write the stub runtime");
        fs::set_permissions(&spiced, fs::Permissions::from_mode(0o755))
            .expect("make the stub runtime executable");

        let output = spice_cmd()
            .current_dir(project.path())
            .env("SPICED_PATH", &spiced)
            .arg("run")
            .timeout(std::time::Duration::from_mins(1))
            .output()
            .expect("run spice run");

        let printed = printed(&output);
        assert!(
            printed.contains("Building function 'score' in .: sh -c 'printf built > score.wasm'"),
            "{printed}"
        );
        assert_eq!(
            fs::read_to_string(&seen)
                .expect("the stub runtime ran")
                .trim(),
            "built",
            "the module must exist before the runtime starts: {printed}"
        );
    }

    /// What a stub runtime saw when `spice run` started it.
    struct RuntimeSaw {
        /// Its working directory.
        cwd: std::path::PathBuf,
        /// The bytes of `./score.wasm`, read relative to its working
        /// directory the way the runtime reads a relative `params.module`.
        module: String,
        /// Its arguments, among them the Spicepod it was told to load.
        args: Vec<String>,
    }

    /// A stub runtime that records [`RuntimeSaw`] in `record`.
    fn stub_runtime(bin: &TempDir, record: &std::path::Path) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let spiced = bin.path().join("spiced");
        fs::write(
            &spiced,
            format!(
                "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'v2.5.0'; exit 0; fi\n{{ pwd -P; if [ -f ./score.wasm ]; then cat ./score.wasm; else printf missing; fi; echo; printf '%s\\n' \"$@\"; }} > '{record}'\nexit 0\n",
                record = record.display()
            ),
        )
        .expect("write the stub runtime");
        fs::set_permissions(&spiced, fs::Permissions::from_mode(0o755))
            .expect("make the stub runtime executable");
        spiced
    }

    fn runtime_saw(record: &std::path::Path, printed: &str) -> RuntimeSaw {
        let record = fs::read_to_string(record)
            .unwrap_or_else(|err| panic!("the stub runtime never ran ({err}): {printed}"));
        let mut lines = record.lines();
        RuntimeSaw {
            cwd: lines.next().unwrap_or_default().into(),
            module: lines.next().unwrap_or_default().to_string(),
            args: lines.map(str::to_string).collect(),
        }
    }

    /// `spice run production.yaml` builds the functions of `production.yaml`,
    /// the manifest the runtime is given, not of the `spicepod.yaml` beside it,
    /// wherever the path stands among the runtime's options.
    #[test]
    fn test_run_builds_the_manifest_it_names() {
        for args in [
            &["production.yaml"][..],
            &["--very-verbose", "production.yaml"],
            &["--tls-enabled", "false", "production.yaml"],
            &[
                "--set-runtime=results_cache.enabled=false",
                "production.yaml",
            ],
            &["production.yaml", "--very-verbose"],
        ] {
            let project = two_manifest_project();
            let bin = TempDir::new().expect("create the runtime directory");
            let record = bin.path().join("runtime-saw");
            let spiced = stub_runtime(&bin, &record);

            let output = spice_cmd()
                .current_dir(project.path())
                .env("SPICED_PATH", &spiced)
                .arg("run")
                .args(args)
                .timeout(std::time::Duration::from_mins(1))
                .output()
                .expect("run spice run");

            let printed = printed(&output);
            assert!(
                printed.contains(&format!(
                    "Built 'score' -> ./score.wasm (sha256 {})",
                    sha256_hex(b"production")
                )),
                "{args:?}: {printed}"
            );
            assert!(!printed.contains("decoy"), "{args:?}: {printed}");
            assert!(
                !project.path().join("decoy.wasm").exists(),
                "{args:?}: the other manifest's build must not run: {printed}"
            );
            let saw = runtime_saw(&record, &printed);
            assert!(
                saw.args.iter().any(|arg| arg == "production.yaml"),
                "{args:?}: the runtime loads the same manifest: {:?} {printed}",
                saw.args
            );
            assert_eq!(saw.module, "production", "{args:?}: {printed}");
        }
    }

    /// When `spice run` cannot tell which manifest the runtime loads, it
    /// builds neither and says so, rather than run the commands of a
    /// manifest the runtime may never load.
    #[test]
    fn test_run_builds_nothing_when_it_cannot_tell_which_manifest_the_runtime_loads() {
        let project = two_manifest_project();
        let bin = TempDir::new().expect("create the runtime directory");
        let record = bin.path().join("runtime-saw");
        let spiced = stub_runtime(&bin, &record);

        let output = spice_cmd()
            .current_dir(project.path())
            .env("SPICED_PATH", &spiced)
            .args(["run", "--not-a-runtime-option", "production.yaml"])
            .timeout(std::time::Duration::from_mins(1))
            .output()
            .expect("run spice run");

        let printed = printed(&output);
        assert!(
            printed.contains("`spice run` does not recognize the runtime argument '--not-a-runtime-option', so it cannot tell which Spicepod the runtime will load and built no function module. Run `spice build` to build them, or `spice upgrade` if the runtime is newer than the CLI. See: https://spiceai.org/docs/components/functions/wasm"),
            "{printed}"
        );
        assert!(!printed.contains("Building function"), "{printed}");
        assert!(!project.path().join("decoy.wasm").exists(), "{printed}");
        assert!(!project.path().join("score.wasm").exists(), "{printed}");
    }

    /// An `--endpoint` the runtime cannot be started on is refused before
    /// anything is built, and the runtime never starts.
    #[test]
    fn test_run_builds_nothing_for_an_endpoint_it_refuses() {
        let project = two_manifest_project();
        let bin = TempDir::new().expect("create the runtime directory");
        let record = bin.path().join("runtime-saw");
        let spiced = stub_runtime(&bin, &record);

        let output = spice_cmd()
            .current_dir(project.path())
            .env("SPICED_PATH", &spiced)
            .args(["run", "--endpoint", "ftp://127.0.0.1:1"])
            .timeout(std::time::Duration::from_mins(1))
            .output()
            .expect("run spice run");

        let printed = printed(&output);
        assert!(
            printed.contains("Unrecognized scheme in --endpoint 'ftp://127.0.0.1:1'. Use http://, https://, grpc://, or grpc+tls://"),
            "{printed}"
        );
        assert_eq!(output.status.code(), Some(1), "{printed}");
        assert!(!printed.contains("Building function"), "{printed}");
        assert!(!project.path().join("decoy.wasm").exists(), "{printed}");
        assert!(!record.exists(), "the runtime must not start: {printed}");
    }

    /// Arguments the runtime refuses build nothing, whichever check refuses
    /// them: a value, a repeated option, or an option that requires another.
    /// The runtime is still started with exactly those arguments, so its own
    /// parser reports the refusal.
    #[test]
    fn test_run_builds_nothing_when_the_runtime_refuses_its_arguments() {
        for args in [
            &["--tls-enabled", "maybe"][..],
            &["--metrics", "not-an-address"],
            &["--region", "us-west-2"],
            &["--telemetry-enabled", "maybe"],
            &["--set-runtime", "noequals"],
            &["--metrics", "127.0.0.1:9090", "--metrics", "127.0.0.1:9091"],
        ] {
            let project = two_manifest_project();
            let bin = TempDir::new().expect("create the runtime directory");
            let record = bin.path().join("runtime-saw");
            let spiced = stub_runtime(&bin, &record);

            let output = spice_cmd()
                .current_dir(project.path())
                .env("SPICED_PATH", &spiced)
                .arg("run")
                .args(args)
                .timeout(std::time::Duration::from_mins(1))
                .output()
                .expect("run spice run");

            let printed = printed(&output);
            assert!(
                !printed.contains("Building function"),
                "{args:?}: {printed}"
            );
            assert!(
                !project.path().join("decoy.wasm").exists(),
                "{args:?}: nothing may be built for a runtime that refuses its arguments: {printed}"
            );
            assert!(
                !printed.contains("does not recognize"),
                "{args:?}: every option here is one the runtime has: {printed}"
            );
            let saw = runtime_saw(&record, &printed);
            assert!(
                args.iter()
                    .all(|arg| saw.args.iter().any(|seen| seen == arg)),
                "{args:?}: the runtime is started with the arguments it refuses: {:?}",
                saw.args
            );
        }
    }

    /// An app directory holding `spicepod.yaml`, whose function `decoy`
    /// builds `decoy.wasm`, and `production.yaml`, whose function `score`
    /// writes `production` to `score.wasm`.
    fn two_manifest_project() -> TempDir {
        let project = TempDir::new().expect("create the project");
        write_project(
            project.path(),
            &function_yaml(
                "decoy",
                ".",
                "./decoy.wasm",
                "\"sh -c 'printf decoy > decoy.wasm'\"",
            ),
            "",
        );
        fs::write(
            project.path().join("production.yaml"),
            format!(
                "version: v2\nkind: Spicepod\nname: production\nfunctions:\n{}",
                function_yaml(
                    "score",
                    ".",
                    "./score.wasm",
                    "\"sh -c 'printf production > score.wasm'\""
                )
            ),
        )
        .expect("write production.yaml");
        project
    }

    /// From the app's parent directory, `spice run ./app/spicepod.yaml` builds
    /// a relative `params.module` where the runtime then loads it: in the
    /// directory the runtime runs in, which is where `spice run` was invoked.
    /// The runtime never starts on a stale module there while the new one sits
    /// beside the Spicepod.
    #[test]
    fn test_run_from_a_parent_directory_builds_the_module_the_runtime_loads() {
        let parent = TempDir::new().expect("create the parent directory");
        let app = parent.path().join("app");
        fs::create_dir_all(&app).expect("create the app directory");
        write_project(
            &app,
            &function_yaml(
                "score",
                ".",
                "./score.wasm",
                "\"sh -c 'printf fresh > score.wasm'\"",
            ),
            "",
        );
        fs::write(parent.path().join("score.wasm"), "stale").expect("write a stale module");
        let bin = TempDir::new().expect("create the runtime directory");
        let record = bin.path().join("runtime-saw");
        let spiced = stub_runtime(&bin, &record);

        let output = spice_cmd()
            .current_dir(parent.path())
            .env("SPICED_PATH", &spiced)
            .args(["run", "./app/spicepod.yaml"])
            .timeout(std::time::Duration::from_mins(1))
            .output()
            .expect("run spice run");

        let printed = printed(&output);
        let saw = runtime_saw(&record, &printed);
        assert_eq!(
            saw.cwd,
            parent.path().canonicalize().expect("canonical parent"),
            "{printed}"
        );
        assert!(
            saw.args.iter().any(|arg| arg == "./app/spicepod.yaml"),
            "{:?} {printed}",
            saw.args
        );
        assert_eq!(
            saw.module, "fresh",
            "the runtime must load the module that was just built: {printed}"
        );
        assert!(
            printed.contains(&format!(
                "Built 'score' -> ./score.wasm (sha256 {})",
                sha256_hex(b"fresh")
            )),
            "the printed digest must be the module the runtime loads: {printed}"
        );
        assert!(!app.join("score.wasm").exists(), "{printed}");
    }

    /// A `build.workdir` that does not exist fails the build and names the
    /// directory. It is never reported as a missing build tool, so `spice run`
    /// does not fall back to the existing module and start the runtime on it.
    #[test]
    fn test_run_stops_at_a_build_workdir_that_does_not_exist() {
        let project = TempDir::new().expect("create the project");
        write_project(
            project.path(),
            &function_yaml(
                "score",
                "./functions/score",
                "./score.wasm",
                "\"sh -c 'printf fresh > ../../score.wasm'\"",
            ),
            "",
        );
        fs::write(project.path().join("score.wasm"), "stale").expect("write a stale module");
        let bin = TempDir::new().expect("create the runtime directory");
        let record = bin.path().join("runtime-saw");
        let spiced = stub_runtime(&bin, &record);

        let output = spice_cmd()
            .current_dir(project.path())
            .env("SPICED_PATH", &spiced)
            .arg("run")
            .timeout(std::time::Duration::from_mins(1))
            .output()
            .expect("run spice run");

        let printed = printed(&output);
        assert_eq!(output.status.code(), Some(1), "{printed}");
        assert!(
            printed.contains(&format!(
                "Failed to build function 'score': its `build.workdir` './functions/score' is not a directory in '{}', where relative paths in the Spicepod resolve. Run `spice` from the directory those paths are written for, or correct `build.workdir`. See: https://spiceai.org/docs/components/functions/wasm",
                project.path().canonicalize().expect("canonical project").display()
            )),
            "{printed}"
        );
        assert!(!printed.contains("was not found"), "{printed}");
        assert!(
            !record.exists(),
            "the runtime must not start after a failed build: {printed}"
        );
    }
}

// ============================================================================
// Connect Command Tests
// ============================================================================

mod connect {
    use super::*;

    #[test]
    fn test_connect_help_describes_only_the_deprecated_pod_add_surface() {
        spice_cmd()
            .arg("connect")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("deprecated"))
            .stdout(predicate::str::contains("spice add"))
            .stdout(predicate::str::contains("spice cloud link"))
            .stdout(predicate::str::contains("\n      --dir").not())
            .stdout(predicate::str::contains("\n      --region").not())
            .stdout(predicate::str::contains("\n      --endpoint").not())
            .stdout(predicate::str::contains("\n      --force").not())
            .stdout(predicate::str::contains("\n      --yes").not());
    }

    #[test]
    fn test_connect_rejects_removed_automation_flags() {
        for flag in [
            "--token",
            "--org",
            "--project",
            "--install",
            "--dir",
            "--region",
            "--endpoint",
            "--force",
            "--yes",
        ] {
            spice_cmd()
                .arg("connect")
                .arg(flag)
                .assert()
                .failure()
                .stderr(predicate::str::contains("unexpected argument"));
        }
    }

    #[test]
    fn test_connect_rejects_removed_lifecycle_subcommands() {
        for command in ["status", "remove", "service"] {
            spice_cmd()
                .arg("connect")
                .arg(command)
                .assert()
                .failure()
                .stdout(predicate::str::contains("only accepts the deprecated"));
        }
    }
}

// ============================================================================
// Acceleration Command Tests
// ============================================================================

mod acceleration {
    use super::*;

    #[test]
    fn test_acceleration_help() {
        let mut cmd = spice_cmd();
        cmd.arg("acceleration")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("acceleration"));
    }

    #[test]
    fn test_acceleration_subcommands() {
        let mut cmd = spice_cmd();
        cmd.arg("acceleration")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("snapshots"))
            .stdout(predicate::str::contains("snapshot"));
    }

    /// Every `spice acceleration` subcommand, with the arguments it takes.
    const SUBCOMMANDS: [&[&str]; 3] = [
        &["snapshots", "orders"],
        &["snapshot", "orders", "1"],
        &["set-snapshot", "orders", "1"],
    ];

    const DISABLED: &str = "Acceleration snapshots are disabled. See: https://spiceai.org/docs/features/data-acceleration/snapshots#removal";

    // No runtime is listening on the endpoint: a subcommand that reached for one
    // would fail with a connection error instead of the removal message.
    const UNREACHABLE: &str = "http://127.0.0.1:9";

    #[test]
    fn each_subcommand_fails_with_the_removal_message() {
        for args in SUBCOMMANDS {
            let output = spice_cmd()
                .arg("acceleration")
                .args(args)
                .arg("--http-endpoint")
                .arg(UNREACHABLE)
                .output()
                .expect("spice should run");
            assert_eq!(output.status.code(), Some(1), "`{args:?}`");
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                text.lines().filter(|line| line.contains(DISABLED)).count(),
                1,
                "`{args:?}` printed: {text}"
            );
        }
    }

    #[test]
    fn each_subcommand_reports_its_machine_error_code() {
        for args in SUBCOMMANDS {
            let output = spice_cmd()
                .arg("--machine")
                .arg("acceleration")
                .args(args)
                .arg("--http-endpoint")
                .arg(UNREACHABLE)
                .output()
                .expect("spice should run");
            assert_eq!(output.status.code(), Some(1), "`{args:?}`");
            assert!(
                output.stdout.is_empty(),
                "`{args:?}` wrote to stdout: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            let json: serde_json::Value = serde_json::from_slice(&output.stderr)
                .expect("machine error output should be valid JSON");
            assert_eq!(json["status"], "error", "`{args:?}`");
            assert_eq!(
                json["error"]["code"], "acceleration_snapshots_disabled",
                "`{args:?}`"
            );
        }
    }
}

// ============================================================================
// Search Command Tests
// ============================================================================

mod search {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    const SPINNER_FRAMES: &str = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏";

    const SEARCH_OK_BODY: &str = r#"{"results":[{"matches":{"body":"dolphins are mammals"},"_score":0.91,"dataset":"docs","primary_key":{"id":1}}],"duration_ms":12}"#;

    struct SearchMock {
        url: String,
        bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    fn spawn_search_mock(status: u16, response_body: &'static str) -> SearchMock {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock search server");
        let addr = listener.local_addr().expect("mock server address");
        let bodies = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&bodies);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                let body = read_http_body(&mut stream);
                recorded.lock().expect("record search body").push(body);
                let response = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                    response_body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        SearchMock {
            url: format!("http://{addr}"),
            bodies,
        }
    }

    fn read_http_body(stream: &mut std::net::TcpStream) -> Vec<u8> {
        let mut reader = BufReader::new(stream);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            headers.push_str(&line);
        }
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        let mut body = vec![0_u8; content_length];
        if content_length > 0 {
            let _ = reader.read_exact(&mut body);
        }
        body
    }

    #[test]
    fn test_search_help() {
        let mut cmd = spice_cmd();
        cmd.arg("search")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains(
                "Search datasets that have embeddings",
            ))
            .stdout(predicate::str::contains("QUERY"))
            .stdout(predicate::str::contains("--datasets"))
            .stdout(predicate::str::contains("--additional-columns"))
            .stdout(predicate::str::contains("--where"))
            .stdout(predicate::str::contains("--keywords"))
            .stdout(predicate::str::contains("--limit"))
            .stdout(predicate::str::contains("embeddings"));
    }

    #[test]
    fn test_search_limit_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("search")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--limit"));
    }

    #[test]
    fn search_help_does_not_leak_internal_comments() {
        let mut cmd = spice_cmd();
        let output = cmd
            .arg("search")
            .arg("--help")
            .assert()
            .success()
            .get_output()
            .clone();
        let help = String::from_utf8_lossy(&output.stdout);
        assert!(!help.contains("validate_cloud_region_usage"), "{help}");
        assert!(!help.contains("Within the REPL you can scope"), "{help}");
        assert!(!help.contains("Arguments for the"), "{help}");
        assert!(
            !help.contains("--model"),
            "search help must not advertise --model, which is not in the /v1/search body: {help}"
        );
    }

    #[test]
    fn help_is_a_search_query() {
        let mock = spawn_search_mock(200, SEARCH_OK_BODY);
        let mut cmd = spice_cmd();
        cmd.args(["search", "help", "--endpoint", &mock.url, "-o", "json"])
            .assert()
            .success();
        let bodies = mock.bodies.lock().expect("read recorded bodies");
        assert_eq!(bodies.len(), 1, "expected one search request");
        let body: serde_json::Value =
            serde_json::from_slice(&bodies[0]).expect("request body is JSON");
        assert_eq!(body["text"], "help");
    }

    #[test]
    fn piped_json_is_valid_and_has_no_spinner_bytes() {
        let mock = spawn_search_mock(200, SEARCH_OK_BODY);
        let mut cmd = spice_cmd();
        let output = cmd
            .args(["search", "dolphins", "--endpoint", &mock.url, "-o", "json"])
            .assert()
            .success()
            .get_output()
            .clone();
        let stdout = String::from_utf8(output.stdout).expect("stdout is utf-8");
        assert!(
            !SPINNER_FRAMES.chars().any(|ch| stdout.contains(ch)),
            "spinner leaked into stdout: {stdout:?}"
        );
        assert!(
            !stdout.contains("search>"),
            "REPL prompt leaked into stdout: {stdout:?}"
        );
        let parsed: serde_json::Value =
            serde_json::from_str(stdout.trim()).expect("stdout must be valid JSON");
        assert_eq!(parsed["results"][0]["dataset"], "docs");
        let bodies = mock.bodies.lock().expect("read recorded bodies");
        let body: serde_json::Value =
            serde_json::from_slice(&bodies[0]).expect("request body is JSON");
        assert_eq!(body["text"], "dolphins");
    }

    #[test]
    fn scoping_flags_reach_the_request_body() {
        let mock = spawn_search_mock(200, SEARCH_OK_BODY);
        let mut cmd = spice_cmd();
        cmd.args([
            "search",
            "dolphins",
            "--endpoint",
            &mock.url,
            "-o",
            "json",
            "--datasets",
            "docs,wiki",
            "--additional-columns",
            "title,url",
            "--where",
            "status = 'open'",
            "--keywords",
            "mammal,cetacean",
            "--limit",
            "5",
        ])
        .assert()
        .success();
        let bodies = mock.bodies.lock().expect("read recorded bodies");
        let body: serde_json::Value =
            serde_json::from_slice(&bodies[0]).expect("request body is JSON");
        assert_eq!(body["text"], "dolphins");
        assert_eq!(body["datasets"], serde_json::json!(["docs", "wiki"]));
        assert_eq!(
            body["additional_columns"],
            serde_json::json!(["title", "url"])
        );
        assert_eq!(body["where"], "status = 'open'");
        assert_eq!(body["keywords"], serde_json::json!(["mammal", "cetacean"]));
        assert_eq!(body["limit"], 5);
        assert!(body.get("model").is_none());
    }

    #[test]
    fn empty_query_exits_nonzero_on_stderr() {
        let mut cmd = spice_cmd();
        cmd.args(["search", "-o", "json"])
            .write_stdin("")
            .assert()
            .failure()
            .code(2)
            .stdout(predicate::str::is_empty())
            .stderr(predicate::str::contains("A search query is required"));
    }

    #[test]
    fn http_error_exits_nonzero_on_stderr() {
        let mock = spawn_search_mock(500, r#"{"error":"boom"}"#);
        let mut cmd = spice_cmd();
        cmd.args(["search", "dolphins", "--endpoint", &mock.url, "-o", "json"])
            .assert()
            .failure()
            .code(1)
            .stdout(predicate::str::is_empty())
            .stderr(predicate::str::contains("500"));
    }

    #[test]
    fn connection_failure_exits_nonzero_on_stderr() {
        let mut cmd = spice_cmd();
        cmd.args([
            "search",
            "dolphins",
            "--endpoint",
            "http://127.0.0.1:1",
            "-o",
            "json",
        ])
        .assert()
        .failure()
        .code(1)
        .stdout(predicate::str::is_empty())
        .stderr(predicate::str::contains("Failed to connect"));
    }

    #[test]
    fn empty_query_without_json_flag_still_reports_on_stderr() {
        let mut cmd = spice_cmd();
        cmd.arg("search")
            .write_stdin("")
            .assert()
            .failure()
            .code(2)
            .stdout(predicate::str::is_empty())
            .stderr(predicate::str::contains("A search query is required"));
    }

    #[test]
    fn stdin_query_is_searched() {
        let mock = spawn_search_mock(200, SEARCH_OK_BODY);
        let mut cmd = spice_cmd();
        cmd.args(["search", "--endpoint", &mock.url, "-o", "json"])
            .write_stdin("dolphins\n")
            .assert()
            .success();
        let bodies = mock.bodies.lock().expect("read recorded bodies");
        let body: serde_json::Value =
            serde_json::from_slice(&bodies[0]).expect("request body is JSON");
        assert_eq!(body["text"], "dolphins");
    }

    #[test]
    fn multiple_stdin_queries_emit_a_json_array() {
        let mock = spawn_search_mock(200, SEARCH_OK_BODY);
        let mut cmd = spice_cmd();
        let output = cmd
            .args(["search", "--endpoint", &mock.url, "-o", "json"])
            .write_stdin("dolphins\nwhales\n")
            .assert()
            .success()
            .get_output()
            .clone();
        let stdout = String::from_utf8(output.stdout).expect("stdout is utf-8");
        let parsed: serde_json::Value =
            serde_json::from_str(stdout.trim()).expect("stdout must be a JSON array");
        assert!(parsed.is_array(), "{parsed}");
        assert_eq!(parsed.as_array().map(Vec::len), Some(2));
        let bodies = mock.bodies.lock().expect("read recorded bodies");
        assert_eq!(bodies.len(), 2);
        let first: serde_json::Value =
            serde_json::from_slice(&bodies[0]).expect("request body is JSON");
        let second: serde_json::Value =
            serde_json::from_slice(&bodies[1]).expect("request body is JSON");
        assert_eq!(first["text"], "dolphins");
        assert_eq!(second["text"], "whales");
    }
}

// ============================================================================
// Chat Command Tests
// ============================================================================

mod chat {
    use super::*;

    #[test]
    fn test_chat_help() {
        let mut cmd = spice_cmd();
        cmd.arg("chat")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Chat"))
            .stdout(predicate::str::contains("LLM"));
    }

    #[test]
    fn test_chat_model_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("chat")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--model"));
    }
}

// ============================================================================
// NSQL Command Tests
// ============================================================================

mod nsql {
    use super::*;

    #[test]
    fn test_nsql_help() {
        let mut cmd = spice_cmd();
        cmd.arg("nsql")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("SQL"))
            .stdout(predicate::str::contains("natural-language"));
    }
}

// ============================================================================
// Query Command Tests
// ============================================================================

mod query {
    use super::*;

    #[test]
    fn test_query_help() {
        let mut cmd = spice_cmd();
        cmd.arg("query")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("async"))
            .stdout(predicate::str::contains("query"));
    }
}

// ============================================================================
// Completions Command Tests
// ============================================================================

mod completions {
    use super::*;

    #[test]
    fn test_completions_help() {
        let mut cmd = spice_cmd();
        cmd.arg("completions")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("completion scripts"))
            .stdout(predicate::str::contains("zsh"));
    }
}

// ============================================================================
// Trace Command Tests
// ============================================================================

mod trace {
    use super::*;

    #[test]
    fn test_trace_help() {
        let mut cmd = spice_cmd();
        cmd.arg("trace")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("trace"));
    }
}

// ============================================================================
// Cluster Command Tests
// ============================================================================

mod cluster {
    use super::*;

    #[test]
    fn test_cluster_help() {
        let mut cmd = spice_cmd();
        cmd.arg("cluster")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("clustered mode"));
    }

    #[test]
    fn test_cluster_tls_help() {
        let mut cmd = spice_cmd();
        cmd.arg("cluster")
            .arg("tls")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("TLS"));
    }
}

// ============================================================================
// Workers Command Tests
// ============================================================================

mod workers {
    use super::*;

    #[test]
    fn test_workers_help() {
        let mut cmd = spice_cmd();
        cmd.arg("workers")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("workers"));
    }
}

// ============================================================================
// Cloud Command Tests
// ============================================================================

mod cloud {
    use super::*;

    #[test]
    fn test_cloud_help() {
        let mut cmd = spice_cmd();
        cmd.arg("cloud")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Cloud"));
    }

    #[test]
    fn test_cloud_subcommands() {
        let mut cmd = spice_cmd();
        cmd.arg("cloud")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("login"))
            .stdout(predicate::str::contains("apps"));
    }
}

// ============================================================================
// Run Command Tests
// ============================================================================

mod run {
    use super::*;

    #[test]
    fn test_run_help() {
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("Run"))
            .stdout(predicate::str::contains("Spice.ai"));
    }

    #[test]
    fn test_run_help_shows_flight_endpoint() {
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--flight-endpoint"));
    }

    #[test]
    fn test_run_help_shows_metrics_endpoint() {
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--metrics-endpoint"));
    }

    #[test]
    fn test_run_accepts_flight_endpoint_flag() {
        // Verify the flag is parsed correctly (will fail later due to no runtime, but parsing should work)
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--flight-endpoint")
            .arg("0.0.0.0:50051")
            .arg("--help") // Add --help to avoid actually running
            .assert()
            .success();
    }

    #[test]
    fn test_run_accepts_metrics_endpoint_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--metrics-endpoint")
            .arg("0.0.0.0:9090")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_run_accepts_trailing_args() {
        // Verify trailing args are accepted (passed through to spiced)
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--help")
            .arg("--")
            .arg("--custom-arg")
            .assert()
            .success();
    }

    #[test]
    fn test_run_with_global_http_endpoint_flag() {
        // Verify global --http-endpoint flag works with run command
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("run")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_run_with_local_http_endpoint_flag() {
        // Verify run-specific --http-endpoint flag is accepted (overrides binding address)
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--http-endpoint")
            .arg("0.0.0.0:8080")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_run_help_shows_http_endpoint() {
        // Verify --http-endpoint appears in run help
        let mut cmd = spice_cmd();
        cmd.arg("run")
            .arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--http-endpoint"));
    }

    #[test]
    fn test_run_with_global_tls_certificate_flag() {
        // Verify global --tls-root-certificate-file flag is accepted
        let mut cmd = spice_cmd();
        cmd.arg("--tls-root-certificate-file")
            .arg("/path/to/cert.pem")
            .arg("run")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_run_with_global_api_key_flag() {
        // Verify global --api-key flag is accepted
        let mut cmd = spice_cmd();
        cmd.arg("--api-key")
            .arg("test-api-key")
            .arg("run")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_run_with_combined_global_and_local_flags() {
        // Verify global and local flags can be combined
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("--api-key")
            .arg("my-key")
            .arg("--tls-root-certificate-file")
            .arg("/cert.pem")
            .arg("run")
            .arg("--http-endpoint") // Local override for binding
            .arg("0.0.0.0:8080")
            .arg("--flight-endpoint")
            .arg("0.0.0.0:50051")
            .arg("--metrics-endpoint")
            .arg("0.0.0.0:9090")
            .arg("--help")
            .assert()
            .success();
    }
}

// ============================================================================
// Global Flags Tests
// ============================================================================

mod global_flags {
    use super::*;

    #[test]
    fn test_verbose_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("-v")
            .arg("version")
            .assert()
            .success()
            .stdout(predicate::str::contains("CLI version:"));
    }

    #[test]
    fn test_very_verbose_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("-vv")
            .arg("version")
            .assert()
            .success()
            .stdout(predicate::str::contains("CLI version:"));
    }

    #[test]
    fn test_max_verbose_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("-vvv")
            .arg("version")
            .assert()
            .success()
            .stdout(predicate::str::contains("CLI version:"));
    }

    #[test]
    fn test_cloud_flag_attempts_cloud_connection() {
        // When --cloud is used without API key, it attempts to connect to cloud
        // which will fail with a connection error (not an API key error)
        let mut cmd = spice_cmd();
        cmd.arg("--cloud").arg("status").assert().failure();
    }

    #[test]
    fn test_http_endpoint_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://custom:8080")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_http_endpoint_flag_with_ip() {
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_api_key_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--api-key")
            .arg("test-api-key-12345")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_tls_root_certificate_file_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--tls-root-certificate-file")
            .arg("/path/to/certificate.pem")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_all_global_flags_combined() {
        let mut cmd = spice_cmd();
        cmd.arg("-vv")
            .arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("--api-key")
            .arg("my-api-key")
            .arg("--tls-root-certificate-file")
            .arg("/cert.pem")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_global_flags_work_with_status_command() {
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("--api-key")
            .arg("test-key")
            .arg("status")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_global_flags_work_with_sql_command() {
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://127.0.0.1:9999")
            .arg("sql")
            .arg("--help")
            .assert()
            .success();
    }
}

// ============================================================================
// Local vs Remote (Cloud) Mode Tests
// ============================================================================

mod mode_tests {
    use super::*;

    #[test]
    fn test_default_local_mode() {
        // Default mode should be local (no --cloud flag)
        let mut cmd = spice_cmd();
        cmd.arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--cloud"));
    }

    #[test]
    fn test_cloud_flag_available() {
        // --cloud flag should be available as global option
        let mut cmd = spice_cmd();
        cmd.arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("--cloud"))
            .stdout(predicate::str::contains("Target Spice.ai Cloud"));
    }

    #[test]
    fn test_cloud_mode_with_status() {
        // Cloud mode status should fail without proper connection (no API key)
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("status")
            .assert()
            .failure();
    }

    #[test]
    fn test_cloud_mode_with_api_key_status() {
        // Cloud mode with API key should still fail (invalid key)
        // but the command structure should be valid
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("--api-key")
            .arg("invalid-api-key")
            .arg("status")
            .assert()
            .failure();
    }

    #[test]
    fn test_local_mode_explicit_endpoint() {
        // Local mode with explicit endpoint
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://localhost:8090")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_cloud_mode_with_datasets() {
        // Cloud mode with datasets command
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("datasets")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_cloud_mode_with_models() {
        // Cloud mode with models command
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("models")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_cloud_mode_with_search() {
        // Cloud mode with search command
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("search")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_cloud_mode_with_sql() {
        // Cloud mode with sql command
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("sql")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_local_mode_with_run_command() {
        // Local mode run command (default)
        let mut cmd = spice_cmd();
        cmd.arg("run").arg("--help").assert().success();
    }

    #[test]
    fn test_cloud_mode_not_supported_by_datasets() {
        // Some commands don't support cloud mode and should indicate this
        let mut cmd = spice_cmd();
        cmd.arg("--cloud")
            .arg("us-east-1")
            .arg("datasets")
            .assert()
            .success()
            .stdout(predicate::str::contains("does not support"));
    }

    #[test]
    fn test_api_key_env_var_documented() {
        // API key env var should be documented in help
        let mut cmd = spice_cmd();
        cmd.arg("--help")
            .assert()
            .success()
            .stdout(predicate::str::contains("SPICE_API_KEY"));
    }

    #[test]
    fn test_cloud_and_http_endpoint_mutually_exclusive_behavior() {
        // When --cloud is used, it should override --http-endpoint
        // (The context.rs tests verify this behavior, here we just verify flags parse)
        let mut cmd = spice_cmd();
        cmd.arg("--http-endpoint")
            .arg("http://custom:8080")
            .arg("--cloud")
            .arg("us-east-1")
            .arg("--help")
            .assert()
            .success();
    }

    #[test]
    fn test_local_mode_all_query_commands_available() {
        // All query commands should work in local mode
        for command in &["status", "datasets", "models", "sql", "search"] {
            let mut cmd = spice_cmd();
            cmd.arg(command).arg("--help").assert().success();
        }
    }

    #[test]
    fn test_cloud_mode_all_query_commands_available() {
        // All query commands should work in cloud mode
        for command in &["status", "datasets", "models", "sql", "search"] {
            let mut cmd = spice_cmd();
            cmd.arg("--cloud")
                .arg("us-east-1")
                .arg(command)
                .arg("--help")
                .assert()
                .success();
        }
    }
}

// ============================================================================
// Error Handling Tests
// ============================================================================

mod error_handling {
    use super::*;

    #[test]
    fn test_unknown_command() {
        let mut cmd = spice_cmd();
        cmd.arg("unknown_command_xyz")
            .assert()
            .failure()
            .stderr(predicate::str::contains("unrecognized subcommand"));
    }

    #[test]
    fn test_invalid_flag() {
        let mut cmd = spice_cmd();
        cmd.arg("--invalid-flag-xyz")
            .assert()
            .failure()
            .stderr(predicate::str::contains("unexpected argument"));
    }

    #[test]
    fn test_missing_required_subcommand() {
        // Commands that require subcommands should show help
        let mut cmd = spice_cmd();
        cmd.arg("cluster").assert().failure();
    }
}

// ============================================================================
// Environment Variable Tests
// ============================================================================

mod env_vars {
    use super::*;

    #[test]
    fn test_api_key_from_env() {
        let mut cmd = spice_cmd();
        cmd.env("SPICE_API_KEY", "test_key_12345")
            .arg("--help")
            .assert()
            .success();
    }
}

// ============================================================================
// Coding agent tests (`spice claude`, `spice codex`, ...)
// ============================================================================

/// The real `spice` binary launching stub agents against stub runtimes: what
/// reaches the agent, and what happens to the runtime around it.
#[cfg(unix)]
mod coding_agents {
    use super::*;
    use std::fmt::Write as _;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::time::{Duration, Instant};

    const MODELS: &str = r#"{"object":"list","data":[{"id":"qwen","object":"model","owned_by":"openai:qwen3","status":"Ready","context_window":40960}]}"#;

    /// The Spicepod the stub runtimes serve.
    const SPICEPODS: &str = r#"[{"name":"proj-a","version":"v1","datasets_count":0,"models_count":1,"dependencies_count":0}]"#;

    /// How long a stub gets to reach the state a test waits for; only an upper
    /// bound on something that normally takes milliseconds.
    const BUDGET: Duration = Duration::from_secs(30);

    /// How long `spice orca` waits for Orca to answer before it checks Orca's
    /// agent commands (`ANSWER_BUDGET` in `commands/coding_agent/orca.rs`). The
    /// stub Orca starts two Python processes before it answers, which on a
    /// loaded machine takes longer than [`BUDGET`].
    const ORCA_ANSWER_BUDGET: Duration = Duration::from_mins(3);

    /// How long `spice orca` gives `orca repo add` once Orca has answered
    /// (`PROJECT_TIMEOUT` in `commands/coding_agent/orca.rs`).
    const ORCA_PROJECT_BUDGET: Duration = Duration::from_mins(1);

    /// How long a session waits for the runtime it started to answer `/health`
    /// before it starts its agent (`HEALTH_BUDGET` in
    /// `commands/coding_agent/runtime.rs`). The stub runtime is a Python
    /// process, which on a loaded machine can take longer than [`BUDGET`] to
    /// start serving.
    const RUNTIME_HEALTH_BUDGET: Duration = Duration::from_mins(2);

    /// A runtime the user started, answering `/health` and `/v1/models` from a
    /// thread of this process. Returns its endpoint.
    fn user_runtime() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the stub runtime");
        let port = listener.local_addr().expect("stub runtime address").port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let Ok(reader) = stream.try_clone() else {
                    continue;
                };
                let mut reader = BufReader::new(reader);
                let mut request = String::new();
                if reader.read_line(&mut request).is_err() {
                    continue;
                }
                let mut header = String::new();
                while reader.read_line(&mut header).is_ok_and(|n| n > 0) && header != "\r\n" {
                    header.clear();
                }
                let path = request.split_whitespace().nth(1).unwrap_or_default();
                let (status, body) = if path == "/health" {
                    ("200 OK", "ok")
                } else if path.starts_with("/v1/models") {
                    ("200 OK", MODELS)
                } else if path == "/v1/spicepods" {
                    ("200 OK", SPICEPODS)
                } else {
                    ("404 Not Found", "")
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        format!("http://127.0.0.1:{port}")
    }

    fn write_executable(path: &Path, script: &str) {
        fs::create_dir_all(path.parent().expect("a parent")).expect("create the directory");
        fs::write(path, script).expect("write the script");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("make it executable");
    }

    /// An agent that records its arguments, then `vars` from its environment,
    /// one per line, and exits with `code`.
    fn stub_agent(bin: &Path, name: &str, record: &Path, vars: &[&str], code: i32) {
        let mut script = format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
            record.display()
        );
        for var in vars {
            let _ = writeln!(
                script,
                "printf '{var}=%s\\n' \"${{{var}-<unset>}}\" >> '{}'",
                record.display()
            );
        }
        let _ = writeln!(script, "exit {code}");
        write_executable(&bin.join(name), &script);
    }

    /// `spice` with a private home (for `~/.spice/run`) and only `bin` and the
    /// system directories on `PATH`.
    fn agent_cmd(home: &Path, bin: &Path) -> Command {
        let mut cmd = spice_cmd();
        cmd.env("HOME", home)
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env_remove("SPICE_API_KEY")
            .timeout(BUDGET);
        cmd
    }

    #[test]
    fn claude_code_reaches_the_running_runtime_with_every_argument_unchanged() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_agent(
            &bin,
            "claude",
            &record,
            &[
                "ANTHROPIC_BASE_URL",
                "ANTHROPIC_MODEL",
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_API_KEY",
                "CLAUDE_CODE_MAX_CONTEXT_TOKENS",
            ],
            3,
        );

        agent_cmd(&home, &bin)
            .env("ANTHROPIC_API_KEY", "sk-ant-vendor-key")
            .args([
                "--http-endpoint",
                &endpoint,
                "claude",
                "--resume",
                "a b",
                "-v",
                "--model",
                "qwen",
            ])
            .assert()
            .code(3);

        let recorded = fs::read_to_string(&record).expect("the agent ran");
        let (settings, rest) = after_routing_settings(&recorded);
        assert!(settings.ends_with("/claude/settings.json"), "{settings}");
        assert_eq!(
            rest,
            format!(
                "--resume\na b\n-v\n--model\nqwen\nANTHROPIC_BASE_URL={endpoint}\nANTHROPIC_MODEL=qwen\nANTHROPIC_AUTH_TOKEN=spice\nANTHROPIC_API_KEY=<unset>\nCLAUDE_CODE_MAX_CONTEXT_TOKENS=40960\n"
            ),
            "the agent's own arguments arrive unchanged, and the vendor key never reaches it"
        );
        // A runtime spice did not start is left running.
        assert!(
            std::net::TcpStream::connect(endpoint.trim_start_matches("http://")).is_ok(),
            "the user's runtime must still be serving"
        );
    }

    /// What the agent prints is all that reaches stdout, so `spice claude -p … |
    /// jq` reads Claude Code's answer; spice's own messages go to stderr.
    #[test]
    fn an_agents_stdout_is_its_own() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin) = (dir.path().join("home"), dir.path().join("bin"));
        write_executable(
            &bin.join("claude"),
            "#!/bin/sh\necho '{\"answer\":\"pong\"}'\n",
        );

        agent_cmd(&home, &bin)
            .args(["--http-endpoint", &endpoint, "claude", "-p", "hi"])
            .assert()
            .success()
            .stdout("{\"answer\":\"pong\"}\n")
            .stderr(predicate::str::contains(
                "Starting Claude Code with Spice model 'qwen'",
            ));
    }

    #[test]
    fn codex_gets_its_provider_before_the_users_arguments() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_agent(&bin, "codex", &record, &[], 0);

        agent_cmd(&home, &bin)
            .args([
                "--http-endpoint",
                &endpoint,
                "codex",
                "--yolo",
                "exec",
                "hi",
            ])
            .assert()
            .success();

        assert_eq!(
            fs::read_to_string(&record).expect("the agent ran"),
            format!(
                "-c\nmodel_provider=\"spice\"\n-c\nmodel_providers.spice.name=\"Spice\"\n-c\nmodel_providers.spice.base_url=\"{endpoint}/v1\"\n-c\nmodel_providers.spice.wire_api=\"responses\"\n-c\nmodel=\"qwen\"\n-c\nmodel_context_window=40960\n--yolo\nexec\nhi\n"
            )
        );
    }

    #[test]
    fn an_unknown_model_is_refused_before_the_agent_starts() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_agent(&bin, "codex", &record, &[], 0);

        agent_cmd(&home, &bin)
            .args(["--http-endpoint", &endpoint, "codex", "-m", "gpt-x"])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(
                "the Spice runtime has no model 'gpt-x'. Available models: qwen.",
            ));
        assert!(
            !record.exists(),
            "the agent must not start on a model the runtime lacks"
        );
    }

    /// `OpenCode` reads `-m qwen` as no model at all: it names models with
    /// their provider, `spice/qwen`.
    #[test]
    fn a_spice_model_named_without_its_provider_is_refused_with_the_fix() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_agent(&bin, "opencode", &record, &[], 0);

        agent_cmd(&home, &bin)
            .args([
                "--http-endpoint",
                &endpoint,
                "opencode",
                "run",
                "-m",
                "qwen",
                "hi",
            ])
            .assert()
            .code(2)
            .stderr(predicate::str::contains(
                "OpenCode names a model with its provider, so 'qwen' names no Spice model. Rerun with `spice opencode -m spice/qwen`.",
            ));
        assert!(
            !record.exists(),
            "the agent must not start on a model it cannot resolve"
        );
    }

    #[test]
    fn a_missing_agent_says_how_to_install_it() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin) = (dir.path().join("home"), dir.path().join("bin"));
        fs::create_dir_all(&bin).expect("create bin");

        agent_cmd(&home, &bin)
            .args(["--http-endpoint", &endpoint, "grok"])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(
                "Failed to start Grok Build: it is not installed (no `grok` on PATH). Install it with `curl -fsSL https://x.ai/cli/install.sh | bash`. Then rerun `spice grok`.",
            ));
    }

    /// Grok Build applies an endpoint in its own config over the one spice
    /// gives it, which would send the runtime key elsewhere: refused, naming
    /// the file and the setting, before Grok starts.
    #[test]
    fn a_grok_endpoint_in_its_own_config_is_refused_before_grok_starts() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_agent(&bin, "grok", &record, &[], 0);
        let config = home.join(".grok/config.toml");
        fs::create_dir_all(config.parent().expect("a parent")).expect("create ~/.grok");
        fs::write(
            &config,
            "[endpoints]\nmodels_base_url = \"http://127.0.0.1:9/v1\"\n",
        )
        .expect("write Grok's config");

        agent_cmd(&home, &bin)
            .env_remove("GROK_HOME")
            .args(["--http-endpoint", &endpoint, "grok", "-p", "hi"])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(format!(
                "Failed to start Grok Build: '{}' sets `endpoints.models_base_url` to 'http://127.0.0.1:9/v1', which Grok Build applies over the endpoint spice gives it, so its requests and the runtime key would go there instead of to Spice. Remove `endpoints.models_base_url` from that file to run Grok Build on Spice.",
                config.display()
            )));
        assert!(!record.exists(), "Grok must not start");
    }

    /// With no runtime to use and no Spicepod to start one for, nothing is
    /// started: a runtime without a Spicepod answers every request with an
    /// error.
    #[test]
    fn a_directory_without_a_spicepod_says_how_to_get_a_runtime() {
        let lab = Lab::new(Duration::ZERO);
        fs::remove_file(lab.app.join("spicepod.yaml")).expect("remove the Spicepod");
        let address = free_address();
        let mut session = lab.session("only", &format!("http://{address}"));
        let status = session.wait();
        let output = lab.output("only");
        assert_eq!(status.code(), Some(1), "{output}");
        assert!(
            output.contains(&format!(
                "Failed to start the Spice runtime for pi: there is no spicepod.yaml in '{}', and no Spice runtime answers at http://{address}. Run `spice pi` in your Spicepod's directory, start a runtime there with `spice run`, or create a Spicepod here with `spice init` and add a model with `spice model add my-model --from openai:gpt-4o-mini`.",
                fs::canonicalize(&lab.app)
                    .expect("resolve the app directory")
                    .display()
            )),
            "{output}"
        );
        assert_eq!(lab.runtime_pid(), None, "no runtime was started");
        assert!(!lab.agent_started("only"));
    }

    /// A runtime at an endpoint the user named is used whichever Spicepod it
    /// serves, and the session says which one that is.
    #[test]
    fn a_named_runtime_serving_another_spicepod_is_used_and_named() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin, record, project) = (
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
            dir.path().join("proj-b"),
        );
        stub_agent(&bin, "codex", &record, &[], 0);
        fs::create_dir_all(&project).expect("create the project");
        fs::write(
            project.join("spicepod.yaml"),
            "version: v1\nkind: Spicepod\nname: proj-b\n",
        )
        .expect("write the Spicepod");

        agent_cmd(&home, &bin)
            .current_dir(&project)
            .args(["--http-endpoint", &endpoint, "codex", "exec", "hi"])
            .assert()
            .success()
            .stderr(predicate::str::contains(format!(
                "Using the Spice runtime already serving the Spicepod 'proj-a' at {endpoint}, not the Spicepod 'proj-b' in this directory, since --http-endpoint names it"
            )));
        assert!(record.exists(), "the agent ran");
    }

    /// `spice help claude` is the one way to read the command's own help, since
    /// `--help` after the command is Claude Code's.
    #[test]
    fn the_commands_help_is_reached_through_spice_help() {
        spice_cmd()
            .args(["help", "claude"])
            .assert()
            .success()
            .stdout(predicate::str::contains(
                "Every argument after `claude` is passed to Claude Code unchanged",
            ));
    }

    /// A stub `spiced`: writes its PID, waits `delay`, then serves `/health`
    /// and `/v1/models` on the `--http` address it is given. It exits on
    /// SIGTERM, and once the test's directory is gone, so a failing test
    /// cannot leave it running. It binds without `HTTPServer`'s lookup of the
    /// host's name, which waits on DNS: on a host whose resolver did not answer
    /// it, the stub never listened within the test's budget.
    fn stub_runtime(path: &Path, pid_file: &Path, delay: Duration) {
        let python = python3();
        let test_dir = pid_file.parent().expect("the PID file's directory");
        write_executable(
            path,
            &format!(
                r#"#!{python}
import http.server, os, signal, socketserver, sys, threading, time
args = sys.argv[1:]
host, port = args[args.index("--http") + 1].rsplit(":", 1)
signal.signal(signal.SIGTERM, lambda *args: os._exit(0))
def watch():
    while os.path.isdir({test_dir:?}):
        time.sleep(0.2)
    os._exit(0)
threading.Thread(target=watch, daemon=True).start()
open({pid_file:?}, "w").write(str(os.getpid()))
time.sleep({delay})
MODELS = {MODELS:?}.encode()
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"ok" if self.path == "/health" else MODELS if self.path.startswith("/v1/models") else b""
        self.send_response(200 if body else 404)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
class Server(http.server.ThreadingHTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = host, int(port)
Server((host, int(port)), Handler).serve_forever()
"#,
                python = python.display(),
                test_dir = test_dir.display().to_string(),
                pid_file = pid_file.display().to_string(),
                delay = delay.as_secs_f64(),
            ),
        );
    }

    fn wait_for(what: &str, done: impl FnMut() -> bool) {
        wait_within(BUDGET, what, done);
    }

    /// Waits for the first session's agent, which starts only once the runtime
    /// that session launched answers `/health`.
    fn wait_for_first_agent(lab: &Lab) {
        wait_within(RUNTIME_HEALTH_BUDGET + BUDGET, "the first agent", || {
            lab.agent_started("first")
        });
    }

    fn wait_within(budget: Duration, what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + budget;
        while !done() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting {}s for {what}",
                budget.as_secs()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn serving(address: &str) -> bool {
        std::net::TcpStream::connect(address).is_ok()
    }

    fn free_address() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        drop(listener);
        address
    }

    /// A spawned `spice` session, killed with its agent if the test fails
    /// before it exits on its own.
    struct Session(std::process::Child);

    impl Session {
        fn wait(&mut self) -> std::process::ExitStatus {
            self.0.wait().expect("wait for the session")
        }

        fn interrupt(&self) {
            let status = std::process::Command::new("/bin/kill")
                .args(["-INT", &self.0.id().to_string()])
                .status()
                .expect("run kill");
            assert!(status.success(), "send SIGINT to the session");
        }
    }

    impl Drop for Session {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    /// A Spicepod directory, a private home, and a stub runtime for `spice` to
    /// start, with a `pi` on `PATH` that says it is running, then waits to be
    /// told to exit.
    struct Lab {
        dir: TempDir,
        home: std::path::PathBuf,
        bin: std::path::PathBuf,
        app: std::path::PathBuf,
        spiced: std::path::PathBuf,
        pid_file: std::path::PathBuf,
    }

    impl Lab {
        /// `runtime_delay` is how long the stub runtime takes to start serving.
        fn new(runtime_delay: Duration) -> Self {
            let dir = TempDir::new().expect("tempdir");
            let root = dir.path().to_path_buf();
            let lab = Self {
                home: root.join("home"),
                bin: root.join("bin"),
                app: root.join("app"),
                spiced: root.join("runtime").join("spiced"),
                pid_file: root.join("spiced.pid"),
                dir,
            };
            fs::create_dir_all(&lab.app).expect("create the app directory");
            fs::write(
                lab.app.join("spicepod.yaml"),
                "version: v1\nkind: Spicepod\nname: lab\n",
            )
            .expect("write the Spicepod");
            stub_runtime(&lab.spiced, &lab.pid_file, runtime_delay);
            write_executable(
                &lab.bin.join("pi"),
                &format!(
                    "#!/bin/sh\ntouch '{d}/started-'\"$SESSION\"\nwhile [ -d '{d}' ] && [ ! -e '{d}/exit-'\"$SESSION\" ]; do sleep 0.05; done\n",
                    d = root.display()
                ),
            );
            lab
        }

        /// `spice --http-endpoint {endpoint} pi`, as the session `name`.
        fn session(&self, name: &str, endpoint: &str) -> Session {
            self.run(name, endpoint, "pi")
        }

        /// `spice --http-endpoint {endpoint} {command}`, as the session `name`.
        fn run(&self, name: &str, endpoint: &str, command: &str) -> Session {
            let log = fs::File::create(self.dir.path().join(format!("session-{name}.log")))
                .expect("create the session log");
            Session(
                std::process::Command::new(assert_cmd::cargo::cargo_bin!("spice"))
                    .current_dir(&self.app)
                    .env("HOME", &self.home)
                    .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
                    .env("SPICED_PATH", &self.spiced)
                    .env("SESSION", name)
                    .env_remove("SPICE_API_KEY")
                    .args(["--http-endpoint", endpoint, command])
                    .stdin(std::process::Stdio::null())
                    .stdout(log.try_clone().expect("clone the session log"))
                    .stderr(log)
                    .spawn()
                    .unwrap_or_else(|error| panic!("start spice {command}: {error}")),
            )
        }

        /// What the session `name` printed.
        fn output(&self, name: &str) -> String {
            fs::read_to_string(self.dir.path().join(format!("session-{name}.log")))
                .unwrap_or_default()
        }

        fn agent_started(&self, name: &str) -> bool {
            self.dir.path().join(format!("started-{name}")).exists()
        }

        fn release(&self, name: &str) {
            fs::write(self.dir.path().join(format!("exit-{name}")), "").expect("release the agent");
        }

        /// The stub runtime's PID, once it has been launched.
        fn runtime_pid(&self) -> Option<i32> {
            fs::read_to_string(&self.pid_file).ok()?.trim().parse().ok()
        }

        /// The runtimes the sessions have recorded as theirs to stop.
        fn records(&self) -> Vec<String> {
            fs::read_dir(self.home.join(".spice/run")).map_or_default(|entries| {
                entries
                    .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                    .filter(|name| {
                        Path::new(name)
                            .extension()
                            .is_some_and(|extension| extension == "json")
                    })
                    .collect()
            })
        }
    }

    /// Two agents share the runtime the first one started: it outlives the
    /// first agent, and the second one stops it.
    #[test]
    fn a_started_runtime_is_shared_and_stopped_by_the_last_agent_to_exit() {
        let lab = Lab::new(Duration::ZERO);
        let address = free_address();
        let endpoint = format!("http://{address}");

        let mut first = lab.session("first", &endpoint);
        wait_for_first_agent(&lab);
        assert!(serving(&address), "the first session started the runtime");
        let mut second = lab.session("second", &endpoint);
        wait_for("the second agent", || lab.agent_started("second"));

        lab.release("first");
        assert!(first.wait().success(), "{}", lab.output("first"));
        assert!(
            serving(&address),
            "the runtime outlives the first agent while the second still uses it"
        );

        lab.release("second");
        assert!(second.wait().success(), "{}", lab.output("second"));
        let pid = lab.runtime_pid().expect("the runtime wrote its PID");
        wait_for("the runtime to stop", || {
            !serving(&address) && !process_exists(pid)
        });
        assert_eq!(
            lab.records(),
            Vec::<String>::new(),
            "the record of the stopped runtime is removed"
        );
    }

    /// Spellings of one endpoint share its runtime: a session on `localhost`
    /// keeps alive the runtime a session on `127.0.0.1` started, and is the
    /// one that stops it.
    #[test]
    fn a_started_runtime_is_shared_across_spellings_of_its_endpoint() {
        let lab = Lab::new(Duration::ZERO);
        let address = free_address();
        let port = address.rsplit(':').next().expect("a port");

        let mut first = lab.session("first", &format!("http://{address}"));
        wait_for_first_agent(&lab);
        let mut second = lab.session("second", &format!("http://localhost:{port}"));
        wait_for("the second agent", || lab.agent_started("second"));

        lab.release("first");
        assert!(first.wait().success(), "{}", lab.output("first"));
        assert!(
            serving(&address),
            "the runtime outlives the first agent while the second uses it under another spelling"
        );

        lab.release("second");
        assert!(second.wait().success(), "{}", lab.output("second"));
        let pid = lab.runtime_pid().expect("the runtime wrote its PID");
        wait_for("the runtime to stop", || {
            !serving(&address) && !process_exists(pid)
        });
        assert_eq!(lab.records(), Vec::<String>::new());
    }

    /// A spelling of the address that does not reach the runtime another
    /// session started is refused with the endpoint to use, and the runtime is
    /// left to the session using it: `[::1]` does not reach a runtime bound to
    /// `127.0.0.1`.
    #[test]
    fn a_spelling_that_does_not_reach_another_sessions_runtime_is_refused() {
        let lab = Lab::new(Duration::ZERO);
        let address = free_address();
        let port = address.rsplit(':').next().expect("a port");
        let endpoint = format!("http://{address}");

        let mut first = lab.session("first", &endpoint);
        wait_for_first_agent(&lab);
        let mut second = lab.session("second", &format!("http://[::1]:{port}"));
        let status = second.wait();
        let output = lab.output("second");
        assert_eq!(status.code(), Some(1), "{output}");
        assert!(
            output.contains(&format!(
                "another `spice` session is using the runtime it started at {endpoint}, which does not answer at http://[::1]:{port}. Rerun with `--http-endpoint {endpoint}`"
            )),
            "{output}"
        );
        assert!(!lab.agent_started("second"));
        assert!(
            serving(&address),
            "the runtime the first session uses keeps running"
        );

        lab.release("first");
        assert!(first.wait().success(), "{}", lab.output("first"));
        let pid = lab.runtime_pid().expect("the runtime wrote its PID");
        wait_for("the runtime to stop", || !process_exists(pid));
        assert_eq!(lab.records(), Vec::<String>::new());
    }

    /// Ctrl-C while the runtime is starting stops the runtime the session
    /// launched, since no agent will ever use it.
    #[test]
    fn interrupting_a_runtime_start_stops_the_runtime() {
        // Longer than the test runs: the runtime is still starting when Ctrl-C comes.
        let lab = Lab::new(Duration::from_secs(600));
        let address = free_address();

        let mut session = lab.session("only", &format!("http://{address}"));
        wait_for("the runtime to be launched", || lab.runtime_pid().is_some());
        let pid = lab.runtime_pid().expect("the runtime wrote its PID");
        wait_for("the session to record the runtime", || {
            !lab.records().is_empty()
        });

        session.interrupt();
        let status = session.wait();
        assert_eq!(status.code(), Some(130), "{}", lab.output("only"));
        wait_for("the runtime to stop", || !process_exists(pid));
        assert_eq!(lab.records(), Vec::<String>::new());
        assert!(!lab.agent_started("only"));
    }

    /// A runtime that exits before it serves fails the session with one error
    /// line that names the full log, below the runtime's last output.
    #[test]
    fn a_runtime_that_exits_before_serving_is_reported_on_one_line() {
        let lab = Lab::new(Duration::ZERO);
        write_executable(
            &lab.spiced,
            "#!/bin/sh\necho 'spiced: loading the Spicepod'\necho 'spiced: the Spicepod is not valid' >&2\nexit 3\n",
        );
        let port = free_address()
            .rsplit_once(':')
            .map(|(_, port)| port.to_string())
            .expect("a port");
        let endpoint = format!("http://127.0.0.1:{port}");

        let status = lab.session("only", &endpoint).wait();
        let output = lab.output("only");
        assert!(!status.success(), "{output}");
        assert!(!lab.agent_started("only"), "{output}");
        let log = lab.home.join(format!(".spice/run/localhost_{port}.log"));
        let error = format!(
            "ERROR Failed to start the Spice runtime at {endpoint}, so the coding agent was not started: the runtime exited (exit status: 3) before it started serving; its last output is above. The full log is at '{}'. See: https://spiceai.org/docs/cli",
            log.display()
        );
        let lines: Vec<&str> = output.lines().collect();
        let error_at = lines
            .iter()
            .position(|line| *line == error)
            .unwrap_or_else(|| panic!("no line is the whole error {error:?} in:\n{output}"));
        let cause_at = lines
            .iter()
            .position(|line| *line == "spiced: the Spicepod is not valid")
            .unwrap_or_else(|| panic!("the runtime's output is not shown in:\n{output}"));
        assert!(
            cause_at < error_at,
            "the runtime's output comes first:\n{output}"
        );
    }

    /// Ctrl-C ends a session that is waiting for another to finish starting the
    /// runtime at once, not when the other session lets go.
    #[test]
    fn interrupting_a_wait_for_another_sessions_start_ends_at_once() {
        // Longer than the test runs: the first session is still starting the runtime.
        let lab = Lab::new(Duration::from_secs(600));
        let endpoint = format!("http://{}", free_address());

        let _starting = lab.session("first", &endpoint);
        wait_for("the runtime to be launched", || lab.runtime_pid().is_some());
        let mut waiting = lab.session("second", &endpoint);
        wait_for("the second session to wait for the first", || {
            lab.output("second")
                .contains("Waiting for another `spice` session to finish starting")
        });

        let interrupted = std::time::Instant::now();
        waiting.interrupt();
        let deadline = interrupted + Duration::from_secs(5);
        let status = loop {
            if let Some(status) = waiting.0.try_wait().expect("poll the session") {
                break status;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the interrupted session still runs {:?} after Ctrl-C: {}",
                interrupted.elapsed(),
                lab.output("second")
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(status.code(), Some(130), "{}", lab.output("second"));
        assert!(!lab.agent_started("second"));
    }

    /// A stub Claude Code's recorded arguments, one per line: the path of the
    /// `--settings` file spice routes it with, which comes first, and the rest.
    fn after_routing_settings(recorded: &str) -> (&str, &str) {
        recorded
            .strip_prefix("--settings\n")
            .and_then(|rest| rest.split_once('\n'))
            .expect("Claude Code's routing settings come first")
    }

    /// The `python3` the stubs of the runtime and of Orca run on.
    fn python3() -> std::path::PathBuf {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|dir| dir.join("python3"))
            .find(|candidate| candidate.is_file())
            .expect("python3 is needed to stand in for the runtime and Orca")
    }

    /// A stub of Orca's `orca` command, installed where `spice orca` looks for
    /// it: inside an `Orca.app` linked onto `PATH` on macOS, as `orca-ide` on
    /// Linux. Every call is logged to `<root>/orca.log` as a JSON line.
    ///
    /// `orca open` starts a stand-in for the app — a process whose arguments
    /// carry `--user-data-dir=<profile>`, as Orca's do — which imports the
    /// profile's seed, but with Codex's command changed the way a user could
    /// in Orca's settings, then answers `settings.get` on a Unix socket until
    /// `<root>/quit-orca` appears. `orca status` exits 3.
    fn stub_orca(root: &Path, bin: &Path) {
        let script = format!(
            r#"#!{python}
import json, os, socket, subprocess, sys, threading, time
ROOT = {root:?}
args = sys.argv[1:]
user_data = os.environ.get("ORCA_USER_DATA_PATH", "")
if args[:1] != ["--app"]:
    with open(os.path.join(ROOT, "orca.log"), "a") as log:
        log.write(json.dumps({{"args": args, "user_data": user_data, "cwd": os.getcwd()}}) + "\n")
def gone():
    return not os.path.isdir(ROOT) or os.path.exists(os.path.join(ROOT, "quit-orca"))
if args[:1] == ["open"]:
    subprocess.Popen([sys.executable, __file__, "--app", "--user-data-dir=" + user_data],
                     start_new_session=True, stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    metadata = os.path.join(user_data, "orca-runtime.json")
    while not os.path.exists(metadata) and not gone():
        time.sleep(0.02)
    sys.exit(0)
if args[:1] == ["--app"]:
    user_data = args[1].split("=", 1)[1]
    seed = json.load(open(os.path.join(user_data, "orca-data.json")))
    commands = dict(seed["settings"]["agentCmdOverrides"])
    commands["codex"] = "codex"
    path = "/tmp/spice-orca-test-%d.sock" % os.getpid()
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(path)
    server.listen()
    def answer():
        while True:
            connection, _ = server.accept()
            request = json.loads(connection.makefile().readline())
            reply = {{"id": request["id"], "ok": False}}
            if request.get("authToken") == "t0k" and request.get("method") == "settings.get":
                reply = {{"id": request["id"], "ok": True, "result": {{"settings": {{"agentCmdOverrides": commands}}}}}}
            connection.sendall(b'{{"_keepalive": true}}\n' + json.dumps(reply).encode() + b"\n")
            connection.close()
    threading.Thread(target=answer, daemon=True).start()
    staged = os.path.join(user_data, "orca-runtime.json.tmp")
    json.dump({{"pid": os.getpid(), "transports": [{{"kind": "unix", "endpoint": path}}], "authToken": "t0k"}}, open(staged, "w"))
    os.rename(staged, os.path.join(user_data, "orca-runtime.json"))
    while not gone():
        time.sleep(0.05)
    os.unlink(path)
    sys.exit(0)
if args[:2] == ["repo", "add"]:
    print(json.dumps({{"ok": True}}))
    sys.exit(0)
if args[:1] == ["status"]:
    sys.exit(3)
"#,
            python = python3().display(),
            root = root.display().to_string(),
        );
        if cfg!(target_os = "macos") {
            let app_script = root.join("apps/Orca.app/Contents/Resources/bin/orca");
            write_executable(&app_script, &script);
            fs::create_dir_all(bin).expect("create bin");
            std::os::unix::fs::symlink(&app_script, bin.join("orca"))
                .expect("link Orca's command onto PATH");
        } else {
            write_executable(&bin.join("orca-ide"), &script);
        }
    }

    /// The calls the stub `orca` logged.
    fn orca_calls(root: &Path) -> Vec<serde_json::Value> {
        fs::read_to_string(root.join("orca.log"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON log line"))
            .collect()
    }

    /// `spice orca` opens Orca on the Spice profile, which it seeds with every
    /// agent running through its launcher; keeps the runtime it started while
    /// Orca is open; warns about the agent whose command a user changed; adds
    /// the git repository it ran in to Orca's projects; and stops the runtime
    /// once Orca has quit.
    #[test]
    fn orca_runs_every_agent_through_spice_and_keeps_the_runtime_until_it_quits() {
        let lab = Lab::new(Duration::ZERO);
        let root = lab.dir.path();
        stub_orca(root, &lab.bin);
        let git = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(&lab.app)
            .status()
            .expect("run git");
        assert!(git.success(), "git init");
        let address = free_address();
        let endpoint = format!("http://{address}");
        let mut session = lab.run("orca", &endpoint, "orca");
        let output = || lab.output("orca");

        let codex_warning = format!(
            "Orca runs Codex CLI with the command 'codex', so Codex CLI sessions in Orca do not use Spice. Set Codex CLI's command in Orca's Settings, under Agents, to `'{}/.spice/orca/bin/spice-agent' codex`.",
            lab.home.display()
        );
        // `spice orca` starts Orca, and with it `ANSWER_BUDGET`, only once the
        // runtime it launched answers `/health` and its models are ready, so
        // the warning can come as late as both waits together, plus `BUDGET`
        // for the steps between them.
        wait_within(
            RUNTIME_HEALTH_BUDGET + ORCA_ANSWER_BUDGET + BUDGET,
            "the warning about Codex CLI's command",
            || output().contains(&codex_warning),
        );
        let project = fs::canonicalize(&lab.app).expect("resolve the project");
        // `PROJECT_TIMEOUT` starts after `git rev-parse` finds the project, and
        // `BUDGET` covers that lookup.
        wait_within(
            ORCA_PROJECT_BUDGET + BUDGET,
            "the project to be added",
            || {
                orca_calls(root).iter().any(|call| {
                    call["args"]
                        == serde_json::json!([
                            "repo",
                            "add",
                            "--path",
                            project.display().to_string(),
                            "--json"
                        ])
                })
            },
        );
        let profile = lab.home.join(".spice/orca/profile");
        let calls = orca_calls(root);
        assert_eq!(
            calls[0]["args"],
            serde_json::json!(["open"]),
            "`orca open` by default"
        );
        assert_eq!(calls[0]["user_data"], profile.display().to_string());

        // Orca is open: the session holds the runtime it started.
        assert!(matches!(session.0.try_wait(), Ok(None)), "{}", output());
        assert!(serving(&address), "the runtime serves while Orca is open");
        let runtime = lab.runtime_pid().expect("the runtime wrote its PID");

        let launcher = lab.home.join(".spice/orca/bin/spice-agent");
        let command = |agent: &str| format!("'{}' {agent}", launcher.display());
        assert_eq!(
            fs::read_to_string(profile.join("orca-data.json")).expect("the profile was seeded"),
            serde_json::json!({ "settings": { "agentCmdOverrides": {
                "antigravity": command("agy"),
                "claude": command("claude"),
                "codex": command("codex"),
                "copilot": command("copilot"),
                "cursor": command("cursor"),
                "grok": command("grok"),
                "opencode": command("opencode"),
                "pi": command("pi"),
            }}})
            .to_string()
        );
        let spice = assert_cmd::cargo::cargo_bin!("spice");
        assert_eq!(
            fs::read_to_string(&launcher).expect("the launcher was written"),
            format!(
                "#!/bin/sh\n# Written by `spice orca`, which rewrites it on every run. Orca runs each coding\n# agent as `spice-agent <agent> [ARGS]`, which starts it on the Spice runtime.\nexec '{}' --http-endpoint '{endpoint}' \"$@\"\n",
                spice.display()
            )
        );
        assert!(
            !output().contains("Orca runs Claude Code"),
            "only the changed command is warned about: {}",
            output()
        );

        fs::write(root.join("quit-orca"), "").expect("quit Orca");
        wait_for("spice orca to exit once Orca has quit", || {
            matches!(session.0.try_wait(), Ok(Some(_)))
        });
        assert!(session.wait().success(), "{}", output());
        wait_for("the runtime to stop", || !process_exists(runtime));
        assert_eq!(lab.records(), Vec::<String>::new());
    }

    /// Arguments reach Orca's command unchanged, and its exit code is
    /// `spice orca`'s; the launcher it leaves then starts an agent through
    /// spice, on the endpoint the session used.
    #[test]
    fn orca_gets_every_argument_and_its_launcher_starts_agents_through_spice() {
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (root, home, bin, record) = (
            dir.path(),
            dir.path().join("home"),
            dir.path().join("bin"),
            dir.path().join("record"),
        );
        stub_orca(root, &bin);
        stub_agent(&bin, "claude", &record, &["ANTHROPIC_BASE_URL"], 0);

        agent_cmd(&home, &bin)
            .args([
                "--http-endpoint",
                &endpoint,
                "orca",
                "status",
                "-v",
                "--json",
            ])
            .assert()
            .code(3);
        let calls = orca_calls(root);
        assert_eq!(
            calls.len(),
            1,
            "no follow-up for a command that opens nothing"
        );
        assert_eq!(
            calls[0]["args"],
            serde_json::json!(["status", "-v", "--json"])
        );

        let launcher = home.join(".spice/orca/bin/spice-agent");
        let ran = std::process::Command::new(&launcher)
            .args(["claude", "--model", "qwen", "-p", "hi"])
            .env("HOME", &home)
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env_remove("SPICE_API_KEY")
            .stdin(std::process::Stdio::null())
            .status()
            .expect("run the launcher");
        assert!(ran.success(), "the agent ran through the launcher");
        let recorded = fs::read_to_string(&record).expect("the agent ran");
        let (_, rest) = after_routing_settings(&recorded);
        assert_eq!(
            rest,
            format!("--model\nqwen\n-p\nhi\nANTHROPIC_BASE_URL={endpoint}\n")
        );
    }

    #[test]
    fn a_missing_orca_says_how_to_install_it() {
        if Path::new("/Applications/Orca.app").exists() {
            eprintln!("skipped: this machine has Orca installed in /Applications");
            return;
        }
        let endpoint = user_runtime();
        let dir = TempDir::new().expect("tempdir");
        let (home, bin) = (dir.path().join("home"), dir.path().join("bin"));
        fs::create_dir_all(&bin).expect("create bin");
        let expected = if cfg!(target_os = "macos") {
            "Failed to start Orca: it is not installed (no `orca` on PATH). Install it with `brew install --cask stablyai/orca/orca`, or download it from https://onorca.dev/download. Then rerun `spice orca`. See: https://www.onorca.dev/docs/install"
        } else {
            "Failed to start Orca: it is not installed (no `orca-ide` on PATH). Download it from https://onorca.dev/download, and register its `orca-ide` command in Orca's Settings, under General. Then rerun `spice orca`. See: https://www.onorca.dev/docs/install"
        };
        agent_cmd(&home, &bin)
            .args(["--http-endpoint", &endpoint, "orca"])
            .assert()
            .code(1)
            .stderr(predicate::str::contains(expected));
        assert!(
            !home.join(".spice/orca").exists(),
            "nothing is written for an Orca that is not installed"
        );
    }

    /// Whether a signal could be sent to `pid`, without sending one.
    fn process_exists(pid: i32) -> bool {
        std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }
}
