#!/usr/bin/env python3
"""Tests for the keys .github/actions/setup-sccache uses on macOS: merge-queue runs share one prefix,
and a runner's own paths stay out of them. Runs the action's own steps under bash, as GitHub would."""

import os
import subprocess
import tempfile
import tomllib
import unittest
from pathlib import Path

import yaml

ACTION = Path(__file__).resolve().parents[1] / "actions" / "setup-sccache" / "action.yml"
STEPS = {s["name"]: s for s in yaml.safe_load(ACTION.read_text())["runs"]["steps"]}
QUEUE = "refs/heads/gh-readonly-queue/trunk/pr-1-abc"


class SetupSccacheTest(unittest.TestCase):
    def configure(self, ref, event, work="_work", repository_id="42"):
        """The step's result, the job environment and the key prefix after the action's configuration steps."""
        with tempfile.TemporaryDirectory() as tmp:
            temp = Path(tmp) / work / "_temp"
            temp.mkdir(parents=True)
            github_env = Path(tmp) / "env"
            github_env.write_text("")
            stub = Path(tmp) / "bin"
            stub.mkdir()
            (stub / "sccache").write_text("#!/bin/sh\n")
            (stub / "sccache").chmod(0o755)
            env = {
                "PATH": f"{stub}:{os.environ['PATH']}", "RUNNER_OS": "macOS", "RUNNER_TEMP": str(temp),
                "GITHUB_ENV": str(github_env), "GITHUB_REF": ref, "GITHUB_EVENT_NAME": event,
                "GITHUB_REPOSITORY_ID": repository_id, "CI_STORE_PREFIX": f"untrusted/42/{ref}/",
                "SPICEIO_ENDPOINT": "http://127.0.0.1:8333", "INPUT_SPICEIO_ENDPOINT": "http://127.0.0.1:8333",
                "INPUT_MINIO_ENDPOINT": "",
            }
            result = subprocess.run(["bash", "-eo", "pipefail", "-c", STEPS["Set sccache environment variables"]["run"]],
                                    env=env, capture_output=True, text=True, timeout=30)
            if result.returncode:
                return result, None, None
            job = dict(line.split("=", 1) for line in github_env.read_text().splitlines())
            result = subprocess.run(["bash", "-eo", "pipefail", "-c", STEPS["Set up sccache (macOS)"]["run"]],
                                    env=env | job, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            job["SCCACHE_BASEDIRS"] = os.path.relpath(job["SCCACHE_BASEDIRS"], tmp)
            return result, job, tomllib.loads(Path(job["SCCACHE_CONF"]).read_text())["cache"]["s3"]["key_prefix"]

    def test_every_merge_queue_entry_shares_one_prefix(self):
        for ref in (QUEUE, "refs/heads/gh-readonly-queue/trunk/pr-2-def"):
            with self.subTest(ref=ref):
                self.assertEqual(self.configure(ref, "merge_group")[2], "merge-queue-v1/42/sccache")

    def test_any_other_run_keeps_its_own_prefix(self):
        for ref, event in (("refs/pull/1/merge", "pull_request"), ("refs/heads/x", "workflow_dispatch"), (QUEUE, "push"),
                           ("refs/heads/gh-readonly-queue/release/2.4/pr-1-abc", "merge_group")):
            with self.subTest(ref=ref, event=event):
                self.assertEqual(self.configure(ref, event)[2], f"untrusted/42/{ref}/sccache")

    def test_the_runners_work_directory_stays_out_of_the_keys(self):
        self.assertEqual(self.configure(QUEUE, "merge_group", work="runner-2/_work")[1]["SCCACHE_BASEDIRS"], "runner-2/_work")

    def test_variables_that_embed_a_path_stay_in_the_keys(self):
        verbatim = self.configure(QUEUE, "merge_group")[1]["SCCACHE_BASEDIRS_VERBATIM_ENV_DEPS"].split(",")
        for name in ("CARGO_MANIFEST_DIR", "CARGO_MANIFEST_PATH", "LLAMA_CPP_VOCABULARIES", "PDFIUM_LIB_DIR",
                     "DEBUG_OUTPUT_DIR"):
            with self.subTest(name=name):
                self.assertIn(name, verbatim)

    def test_proc_macros_are_cached(self):
        self.assertEqual(self.configure(QUEUE, "merge_group")[1]["SCCACHE_CACHE_PROC_MACROS"], "1")

    def test_a_missing_repository_id_is_refused(self):
        self.assertEqual(self.configure(QUEUE, "merge_group", repository_id="")[0].returncode, 1)


if __name__ == "__main__":
    unittest.main()
