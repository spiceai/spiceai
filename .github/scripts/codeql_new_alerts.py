#!/usr/bin/env python3
# Copyright 2024-2026 The Spice.ai OSS Authors
#
# Merge-queue CodeQL gate: fail a batch whose CodeQL results contain a result
# that its base branch's analysis does not, at the thresholds code scanning
# merge protection uses.
#
# A result blocks when its level is `error` (the `errors` alert threshold) or
# its rule's `security-severity` is 7.0 or higher (`high_or_higher`: high is
# 7.0-8.9, critical 9.0 and up). CodeQL leaves `level` off its results, so the
# level comes from the rule's `defaultConfiguration`, as SARIF 2.1.0 specifies.
#
# The baseline is the SARIF artifact of the newest successful `push` run of
# `codeql-analysis.yml` on the batch's base branch, for the batch's base commit
# or, failing that, the nearest of its first-parent ancestors (at most
# --max-ancestors). The walk is needed because `push` skips `docs/**` and
# `.github/**` changes, and because the queue builds several batches at once:
# a batch's base is often the previous batch's commit, whose push analysis has
# not run yet. Only push runs count: they analyze commits that already reached
# the protected branch, with that branch's copy of the workflow. Merge-queue
# runs analyze code that has not been accepted yet.
#
# Results match on `ruleId` plus `partialFingerprints.primaryLocationLineHash`,
# the key code scanning itself tracks alerts by. The hash covers the flagged
# line's content and its neighbours, not its number, so moved code still
# matches. A blocking result with no hash cannot be matched and counts as new.
#
# Every way the comparison can fail to happen fails the gate: no baseline run
# within the walk, an expired or unreadable artifact, a SARIF that does not
# parse, a result whose rule the SARIF does not define, a batch analysis whose
# extraction was incomplete. A batch that was not compared is not a batch that
# passed.
#
# An incomplete extraction still reports success: when rust-analyzer cannot
# load the workspace, macro expansion is skipped and most results silently
# disappear, which would pass any comparison. CodeQL's own telemetry says so:
# complete analyses of this repository resolve about 92% of macro calls, and
# the one truncated analysis seen resolved none. Below MIN_MACRO_RESOLUTION
# the batch fails closed, and a baseline is passed over for the next ancestor.
#
# The gate also fails a batch whose `codeql-analysis.yml` differs from the
# base branch's current copy, because that file defines this gate and a batch
# must not judge itself with its own copy. It compares with the branch, not
# with the merge group's base commit: a queued group's base is the previous
# group's queue commit, so an edit made earlier in the queue would already be
# in it. The workflow downloads this script from the default branch for the
# same reason.
#
# What this protects against is a batch that adds results by accident or
# oversight. It is not a defense against a batch that sets out to defeat it:
# `merge_group` runs the workflow from the queue commit, so a pull request can
# delete the gate from its copy, and the analysis job runs the batch's own
# code and same-repository actions, which can rewrite the SARIF this gate
# reads. Review of the pull request is the control for that.
#
# Usage (the workflow passes the merge_group event's fields):
#   codeql_new_alerts.py gate --repository OWNER/REPO --run-id ID \
#       --queue-sha SHA --base-sha SHA --base-ref refs/heads/BRANCH
#   codeql_new_alerts.py compare HEAD.sarif BASE.sarif
#
# `gate` reads GITHUB_TOKEN (`actions: read`, `contents: read`), and optionally
# GITHUB_API_URL and GITHUB_STEP_SUMMARY. Exit status: 0 no new blocking
# results, 1 new blocking results or a changed gate workflow, 2 the comparison
# could not be made. On a pass, `--verdict-file` receives `pass`; the workflow
# requires it, so a file that merely runs and exits 0 does not pass the gate.
# Standard library only.
"""Fail a merge-queue batch whose CodeQL SARIF has new results at the merge-protection thresholds."""

from __future__ import annotations

import argparse
import http.client
import io
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass

ANALYSIS_WORKFLOW = ".github/workflows/codeql-analysis.yml"
ANALYSIS_WORKFLOW_FILE = "codeql-analysis.yml"
DEFAULT_ARTIFACT = "codeql-sarif-rust"
DEFAULT_MAX_ANCESTORS = 50
HIGH_SECURITY_SEVERITY = 7.0

# CodeQL's Rust extraction telemetry, reported in each run's metricResults.
EXTRACTION_METRIC_RULE = "rust/telemetry/extraction-information"
MACRO_RESOLUTION_METRIC = "Percentage of macro calls with call target"
MIN_MACRO_RESOLUTION = 50.0

EXIT_PASS = 0
EXIT_BLOCKED = 1
EXIT_UNDECIDED = 2

# A real Rust SARIF artifact is about 1 MB zipped and 6 MB unzipped. The bounds
# only stop a corrupt or hostile archive from exhausting the runner's memory.
MAX_ARCHIVE_BYTES = 256 * 1024 * 1024
MAX_SARIF_BYTES = 1024 * 1024 * 1024

DEFAULT_API_URL = "https://api.github.com"
TIMEOUT_SECONDS = 60
ATTEMPTS = 3

SHA = re.compile(r"^[0-9a-f]{40}$")
REPOSITORY = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
BRANCH_REF = "refs/heads/"
LEVELS = ("none", "note", "warning", "error")
CONTROL_CHARACTERS = re.compile(r"[\x00-\x1f\x7f]+")


class GateError(Exception):
    """The comparison could not be made, so the gate fails closed."""


@dataclass(frozen=True)
class SarifResult:
    rule_id: str
    fingerprint: str | None
    level: str
    security_severity: float | None
    uri: str
    line: int | None
    message: str

    @property
    def key(self) -> tuple[str, str | None]:
        return (self.rule_id, self.fingerprint)

    @property
    def blocking(self) -> bool:
        if self.level == "error":
            return True
        return self.security_severity is not None and self.security_severity >= HIGH_SECURITY_SEVERITY


@dataclass(frozen=True)
class Sarif:
    results: list[SarifResult]
    tools: tuple[str, ...]
    # The lowest macro-call resolution any run reports, or None when no run does.
    macro_resolution: float | None = None


def one_line(text: object, limit: int = 300) -> str:
    """Flatten text from a SARIF file so the runner reads no workflow command in it.

    The runner splits output into lines at CR and LF and reads `::` commands
    only at the start of a line, so removing control characters and printing
    the text after a fixed prefix stops those. Its legacy `##[` commands are
    read anywhere in a line, so that sequence is broken up.
    """
    flat = CONTROL_CHARACTERS.sub(" ", str(text)).strip().replace("##[", "## [")
    return flat if len(flat) <= limit else flat[: limit - 3] + "..."


def _rules(component: object) -> list:
    if not isinstance(component, dict):
        return []
    rules = component.get("rules") or []
    return rules if isinstance(rules, list) else []


def _resolve_rule(tool: dict, result: dict) -> tuple[str, dict]:
    reference = result.get("rule") if isinstance(result.get("rule"), dict) else {}
    rule_id = result.get("ruleId") or reference.get("id")
    if not isinstance(rule_id, str) or not rule_id:
        raise GateError("A SARIF result has no rule id, so its severity cannot be determined.")

    driver = tool.get("driver") if isinstance(tool.get("driver"), dict) else {}
    extensions = tool.get("extensions") if isinstance(tool.get("extensions"), list) else []

    # SARIF 2.1.0 3.52: a reference with no toolComponent names the driver, and
    # toolComponent.index is an index into tool.extensions.
    component: object = driver
    component_ref = reference.get("toolComponent")
    if isinstance(component_ref, dict) and "index" in component_ref:
        index = component_ref["index"]
        component = extensions[index] if isinstance(index, int) and 0 <= index < len(extensions) else None
    rule_index = reference.get("index", result.get("ruleIndex"))
    rules = _rules(component)
    if isinstance(rule_index, int) and 0 <= rule_index < len(rules):
        candidate = rules[rule_index]
        if isinstance(candidate, dict) and candidate.get("id") == rule_id:
            return rule_id, candidate

    for candidate_component in [driver, *extensions]:
        for candidate in _rules(candidate_component):
            if isinstance(candidate, dict) and candidate.get("id") == rule_id:
                return rule_id, candidate
    # SARIF lets a result omit its rule, but then neither a default level nor a
    # security severity is known, and treating it as a plain warning would let
    # a stripped file pass. CodeQL always writes the rule.
    raise GateError(
        f"A SARIF result for rule '{one_line(rule_id)}' has no rule definition in the file, "
        "so its severity cannot be determined."
    )


def _level(result: dict, rule: dict | None) -> str:
    # SARIF 2.1.0 3.27.10: the result's level, else `none` for a result that is
    # not a failure, else the rule's default level, else `warning`.
    level = result.get("level")
    if level is None:
        if result.get("kind", "fail") != "fail":
            level = "none"
        else:
            default = (rule or {}).get("defaultConfiguration")
            level = default.get("level", "warning") if isinstance(default, dict) else "warning"
    if level not in LEVELS:
        raise GateError(f"A SARIF result has level '{one_line(level)}', which SARIF does not define.")
    return level


def _security_severity(rule: dict | None, rule_id: str) -> float | None:
    properties = (rule or {}).get("properties")
    if not isinstance(properties, dict) or "security-severity" not in properties:
        return None
    raw = properties["security-severity"]
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = math.nan
    if not math.isfinite(value):
        raise GateError(
            f"Rule '{one_line(rule_id)}' has security-severity '{one_line(raw)}', which is not a number."
        )
    return value


def _location(result: dict) -> tuple[str, int | None]:
    locations = result.get("locations")
    if not isinstance(locations, list) or not locations or not isinstance(locations[0], dict):
        return "<no location>", None
    physical = locations[0].get("physicalLocation")
    if not isinstance(physical, dict):
        return "<no location>", None
    artifact = physical.get("artifactLocation") if isinstance(physical.get("artifactLocation"), dict) else {}
    region = physical.get("region") if isinstance(physical.get("region"), dict) else {}
    line = region.get("startLine")
    return str(artifact.get("uri", "<no location>")), line if isinstance(line, int) else None


def _macro_resolution(run: dict) -> float | None:
    properties = run.get("properties") if isinstance(run.get("properties"), dict) else {}
    metrics = properties.get("metricResults") if isinstance(properties.get("metricResults"), list) else []
    for metric in metrics:
        if not isinstance(metric, dict):
            continue
        rule = metric.get("rule") if isinstance(metric.get("rule"), dict) else {}
        message = metric.get("message") if isinstance(metric.get("message"), dict) else {}
        if (metric.get("ruleId") or rule.get("id")) != EXTRACTION_METRIC_RULE:
            continue
        if message.get("text") != MACRO_RESOLUTION_METRIC:
            continue
        value = metric.get("value")
        if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
            return float(value)
    return None


def parse_sarif(document: object, label: str) -> Sarif:
    """Read every result of a SARIF document with its effective level and security severity."""
    if not isinstance(document, dict) or not isinstance(document.get("runs"), list):
        raise GateError(f"The {label} SARIF has no 'runs' list, so it is not a SARIF log.")
    if not document["runs"]:
        raise GateError(f"The {label} SARIF contains no analysis runs.")

    results: list[SarifResult] = []
    tools: list[str] = []
    resolutions: list[float] = []
    for run in document["runs"]:
        if not isinstance(run, dict) or not isinstance(run.get("tool"), dict):
            raise GateError(f"A run in the {label} SARIF does not name its tool.")
        tool = run["tool"]
        extensions = tool.get("extensions") if isinstance(tool.get("extensions"), list) else []
        components = [tool.get("driver"), *extensions]
        tools.extend(
            f"{component.get('name', '?')} {component.get('semanticVersion') or component.get('version') or '?'}"
            for component in components
            if isinstance(component, dict)
        )
        resolution = _macro_resolution(run)
        if resolution is not None:
            resolutions.append(resolution)
        run_results = run.get("results") or []
        if not isinstance(run_results, list):
            raise GateError(f"A run in the {label} SARIF has a 'results' value that is not a list.")
        for result in run_results:
            if not isinstance(result, dict):
                raise GateError(f"The {label} SARIF has a result that is not an object.")
            rule_id, rule = _resolve_rule(tool, result)
            fingerprints = result.get("partialFingerprints")
            fingerprint = fingerprints.get("primaryLocationLineHash") if isinstance(fingerprints, dict) else None
            message = result.get("message") if isinstance(result.get("message"), dict) else {}
            uri, line = _location(result)
            results.append(
                SarifResult(
                    rule_id=rule_id,
                    fingerprint=fingerprint if isinstance(fingerprint, str) and fingerprint else None,
                    level=_level(result, rule),
                    security_severity=_security_severity(rule, rule_id),
                    uri=uri,
                    line=line,
                    message=str(message.get("text", "")),
                )
            )
    return Sarif(
        results=results,
        tools=tuple(sorted(set(tools))),
        macro_resolution=min(resolutions) if resolutions else None,
    )


def parse_sarif_bytes(data: bytes, label: str) -> Sarif:
    try:
        document = json.loads(data)
    except (UnicodeDecodeError, ValueError) as error:
        raise GateError(f"The {label} SARIF is not valid JSON ({one_line(error)}).") from error
    return parse_sarif(document, label)


def merge_sarif(parts: list[Sarif]) -> Sarif:
    resolutions = [part.macro_resolution for part in parts if part.macro_resolution is not None]
    return Sarif(
        results=[result for part in parts for result in part.results],
        tools=tuple(sorted({tool for part in parts for tool in part.tools})),
        macro_resolution=min(resolutions) if resolutions else None,
    )


def incomplete_extraction(sarif: Sarif) -> str | None:
    """Why an analysis cannot be trusted to contain all its results, or None."""
    if sarif.macro_resolution is None:
        return (
            f"it does not report '{MACRO_RESOLUTION_METRIC}' ({EXTRACTION_METRIC_RULE}), so whether its "
            "extraction was complete cannot be told; if CodeQL renamed that metric, update codeql_new_alerts.py"
        )
    if sarif.macro_resolution < MIN_MACRO_RESOLUTION:
        return (
            f"it resolved {sarif.macro_resolution:.1f}% of macro calls (complete analyses resolve about 92%, the "
            f"gate requires {MIN_MACRO_RESOLUTION:g}%), so its extraction was incomplete and results are missing"
        )
    return None


def sarif_from_archive(data: bytes, label: str) -> Sarif:
    """Read every `.sarif` file of an artifact archive."""
    try:
        archive = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile as error:
        raise GateError(f"The {label} artifact is not a zip archive ({one_line(error)}).") from error
    with archive:
        members = [info for info in archive.infolist() if info.filename.endswith(".sarif")]
        if not members:
            raise GateError(f"The {label} artifact contains no .sarif file.")
        parts = []
        for info in members:
            if info.file_size > MAX_SARIF_BYTES:
                raise GateError(f"The {label} artifact's {one_line(info.filename)} is larger than {MAX_SARIF_BYTES} bytes.")
            with archive.open(info) as handle:
                body = handle.read(MAX_SARIF_BYTES + 1)
            if len(body) > MAX_SARIF_BYTES:
                raise GateError(f"The {label} artifact's {one_line(info.filename)} is larger than {MAX_SARIF_BYTES} bytes.")
            parts.append(parse_sarif_bytes(body, label))
    return merge_sarif(parts)


def new_blocking_results(head: Sarif, base: Sarif) -> list[SarifResult]:
    """Blocking results of `head` whose rule and fingerprint no result of `base` has."""
    known = {result.key for result in base.results if result.fingerprint is not None}
    return [
        result
        for result in head.results
        if result.blocking and (result.fingerprint is None or result.key not in known)
    ]


class GitHub:
    """The few GitHub REST calls the gate makes, with the job's token."""

    def __init__(self, token: str, api_url: str = DEFAULT_API_URL, sleep=time.sleep):
        if not token:
            raise GateError("GITHUB_TOKEN is not set, so the gate cannot read workflow runs or artifacts.")
        self._token = token
        self._api_url = api_url.rstrip("/")
        self._sleep = sleep

    def _open(self, path: str, accept: str, limit: int) -> bytes:
        if not path.startswith("/"):
            raise GateError(f"Refusing to request '{one_line(path)}': only paths on the GitHub API are requested.")
        url = f"{self._api_url}{path}"
        last_error = ""
        for attempt in range(ATTEMPTS):
            request = urllib.request.Request(url, headers={"Accept": accept, "X-GitHub-Api-Version": "2022-11-28"})
            # An unredirected header is not copied onto a redirect, so the token
            # never reaches the storage host an artifact download redirects to.
            request.add_unredirected_header("Authorization", f"Bearer {self._token}")
            try:
                with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                    body = response.read(limit + 1)
                if len(body) > limit:
                    raise GateError(f"GET {path} returned more than {limit} bytes.")
                return body
            except urllib.error.HTTPError as error:
                error.close()
                last_error = f"HTTP {error.code}"
                if error.code < 500 and error.code != 429:
                    raise GitHubHttpError(path, error.code) from error
            except (OSError, http.client.HTTPException) as error:
                last_error = one_line(getattr(error, "reason", error))
            if attempt + 1 < ATTEMPTS:
                self._sleep(2 ** (attempt + 1))
        raise GateError(f"GET {path} failed after {ATTEMPTS} attempts ({last_error}).")

    def get_json(self, path: str, params: dict | None = None) -> object:
        query = f"?{urllib.parse.urlencode(params)}" if params else ""
        body = self._open(f"{path}{query}", "application/vnd.github+json", 64 * 1024 * 1024)
        try:
            return json.loads(body)
        except ValueError as error:
            raise GateError(f"GET {path} did not return JSON.") from error

    def get_bytes(self, path: str, limit: int) -> bytes:
        return self._open(path, "application/vnd.github+json", limit)


class GitHubHttpError(GateError):
    def __init__(self, path: str, status: int):
        super().__init__(f"GET {path} failed with HTTP {status}.")
        self.status = status


def file_blob(github: GitHub, repository: str, path: str, ref: str) -> str:
    entry = github.get_json(f"/repos/{repository}/contents/{path}", {"ref": ref})
    blob = entry.get("sha") if isinstance(entry, dict) else None
    if not isinstance(blob, str) or not SHA.match(blob):
        raise GateError(f"Could not read the blob of '{path}' at {ref}.")
    return blob


def first_parent(github: GitHub, repository: str, sha: str) -> str | None:
    commit = github.get_json(f"/repos/{repository}/git/commits/{sha}")
    parents = commit.get("parents") if isinstance(commit, dict) else None
    if not isinstance(parents, list):
        raise GateError(f"Could not read the parents of commit {sha}.")
    if not parents:
        return None
    parent = parents[0].get("sha") if isinstance(parents[0], dict) else None
    if not isinstance(parent, str) or not SHA.match(parent):
        raise GateError(f"Commit {sha} has a first parent that is not a commit id.")
    return parent


def successful_push_run(github: GitHub, repository: str, branch: str, sha: str) -> dict | None:
    """The newest successful push run of the analysis workflow for `sha` on `branch`."""
    listing = github.get_json(
        f"/repos/{repository}/actions/workflows/{ANALYSIS_WORKFLOW_FILE}/runs",
        {"event": "push", "branch": branch, "head_sha": sha, "status": "success", "per_page": 20},
    )
    runs = listing.get("workflow_runs") if isinstance(listing, dict) else None
    if not isinstance(runs, list):
        raise GateError(f"Listing CodeQL runs for {sha} did not return workflow runs.")
    # The query filters already say this; each run is checked again so that a
    # filter the API ignores cannot turn another run into the baseline.
    matching = [
        run
        for run in runs
        if isinstance(run, dict)
        and run.get("event") == "push"
        and run.get("head_branch") == branch
        and run.get("head_sha") == sha
        and run.get("conclusion") == "success"
        and run.get("path") == ANALYSIS_WORKFLOW
        and (run.get("repository") or {}).get("full_name") == repository
        and isinstance(run.get("id"), int)
    ]
    matching.sort(key=lambda run: str(run.get("created_at", "")), reverse=True)
    return matching[0] if matching else None


def baseline_candidates(github: GitHub, repository: str, branch: str, base_sha: str, max_ancestors: int):
    """Yield (run, sha, depth) for each commit with a successful push analysis, walking first parents."""
    sha: str | None = base_sha
    for depth in range(max_ancestors + 1):
        if sha is None:
            return
        run = successful_push_run(github, repository, branch, sha)
        if run is not None:
            yield run, sha, depth
        if depth < max_ancestors:
            sha = first_parent(github, repository, sha)


def run_sarif(github: GitHub, repository: str, run_id: int, artifact: str, label: str, remedy: str) -> Sarif:
    listing = github.get_json(
        f"/repos/{repository}/actions/runs/{run_id}/artifacts", {"name": artifact, "per_page": 100}
    )
    artifacts = listing.get("artifacts") if isinstance(listing, dict) else None
    if not isinstance(artifacts, list):
        raise GateError(f"Listing the artifacts of run {run_id} did not return artifacts.")
    live = [
        entry
        for entry in artifacts
        if isinstance(entry, dict)
        and entry.get("name") == artifact
        and entry.get("expired") is False
        and isinstance(entry.get("id"), int)
    ]
    if not live:
        raise GateError(
            f"Run {run_id} has no unexpired '{artifact}' artifact, so the {label} results cannot be read "
            f"and the gate fails closed. {remedy}"
        )
    newest = max(live, key=lambda entry: str(entry.get("created_at", "")))
    # The download path is built from the artifact id, never taken from the
    # response, so the token is only ever sent to the GitHub API.
    data = github.get_bytes(f"/repos/{repository}/actions/artifacts/{newest['id']}/zip", MAX_ARCHIVE_BYTES)
    return sarif_from_archive(data, label)


def describe(result: SarifResult) -> str:
    where = f"{result.uri}:{result.line}" if result.line is not None else result.uri
    severity = f", security severity {result.security_severity:g}" if result.security_severity is not None else ""
    return one_line(f"{result.rule_id} at {where} (level {result.level}{severity}): {result.message}")


def report(new: list[SarifResult], head: Sarif, base: Sarif, baseline: str, out) -> None:
    blocking_head = sum(result.blocking for result in head.results)
    print(
        f"Batch: {len(head.results)} results, {blocking_head} at the thresholds. "
        f"Baseline ({baseline}): {len(base.results)} results.",
        file=out,
    )
    if head.tools != base.tools:
        print(
            f"Tool versions differ. Batch: {one_line(', '.join(head.tools))}. Baseline: {one_line(', '.join(base.tools))}. "
            "A new query or query version can report existing code as new.",
            file=out,
        )
    if not new:
        print(f"No new results at the thresholds compared with {baseline}.", file=out)
        return
    print(
        f"::error::CodeQL reports {len(new)} new result(s) at the merge-protection thresholds (level error, or "
        f"security severity {HIGH_SECURITY_SEVERITY:g} or higher) compared with {baseline}. Fix the code each one "
        "points at and requeue. For a false positive, a repository admin can merge the pull request with a bypass; "
        "the next push analysis then makes the result part of the baseline.",
        file=out,
    )
    for result in new:
        print(f"  - {describe(result)}", file=out)


def write_summary(path: str | None, new: list[SarifResult], baseline: str, notes: list[str]) -> None:
    if not path:
        return
    lines = ["## CodeQL merge-queue gate", "", f"Baseline: {baseline}", ""]
    lines += [f"- {note}" for note in notes]
    if new:
        lines += ["", f"**{len(new)} new result(s) at the merge-protection thresholds:**", ""]
        lines += [f"- `{describe(result).replace('`', chr(39))}`" for result in new]
    else:
        lines += ["", "No new results at the merge-protection thresholds."]
    with open(path, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def run_gate(
    github: GitHub,
    repository: str,
    run_id: int,
    queue_sha: str,
    base_sha: str,
    base_ref: str,
    artifact: str = DEFAULT_ARTIFACT,
    max_ancestors: int = DEFAULT_MAX_ANCESTORS,
    out=sys.stdout,
    summary_path: str | None = None,
) -> int:
    if not REPOSITORY.match(repository):
        raise GateError(f"'{one_line(repository)}' is not an owner/repository name.")
    for name, sha in (("queue", queue_sha), ("base", base_sha)):
        if not SHA.match(sha):
            raise GateError(f"The merge group's {name} commit '{one_line(sha)}' is not a 40-character commit id.")
    if not base_ref.startswith(BRANCH_REF) or len(base_ref) == len(BRANCH_REF):
        raise GateError(f"The merge group's base ref '{one_line(base_ref)}' is not a branch.")
    branch = base_ref[len(BRANCH_REF) :]

    notes: list[str] = []
    workflow_changed = False
    queue_blob = file_blob(github, repository, ANALYSIS_WORKFLOW, queue_sha)
    # The full ref, so a tag that shares the branch's name is never read instead.
    branch_blob = file_blob(github, repository, ANALYSIS_WORKFLOW, base_ref)
    if queue_blob != branch_blob:
        workflow_changed = True
        print(
            f"::error::This batch's '{ANALYSIS_WORKFLOW}' differs from '{branch}' (blob {queue_blob[:12]} at the "
            f"batch commit, {branch_blob[:12]} on '{branch}'). That file defines this gate, so a batch that changes "
            "it, or is queued behind a pull request that does, cannot pass it. Merge the workflow change on its "
            "own, with a repository admin bypassing this check.",
            file=out,
        )
        notes.append(f"`{ANALYSIS_WORKFLOW}` differs from `{branch}`.")

    rerun = "Re-run the Analyze job of this workflow run, or requeue the pull request."
    head = run_sarif(github, repository, run_id, artifact, "batch", rerun)
    problem = incomplete_extraction(head)
    if problem:
        raise GateError(f"This batch's CodeQL analysis cannot be checked: {problem}. {rerun}")

    base: Sarif | None = None
    baseline = ""
    passed_over = 0
    for baseline_run, baseline_sha, depth in baseline_candidates(github, repository, branch, base_sha, max_ancestors):
        candidate = run_sarif(
            github,
            repository,
            baseline_run["id"],
            artifact,
            "baseline",
            f"Re-run CodeQL run {baseline_run['id']}, or wait for a newer '{branch}' push analysis, then requeue.",
        )
        described = (
            f"the '{branch}' push analysis of {baseline_sha[:12]} (run {baseline_run['id']}, "
            f"{depth} first-parent step(s) from base {base_sha[:12]})"
        )
        problem = incomplete_extraction(candidate)
        if problem:
            passed_over += 1
            print(f"Not using {described} as the baseline: {problem}.", file=out)
            notes.append(f"Passed over {described}: incomplete extraction.")
            continue
        base, baseline = candidate, described
        break
    if base is None:
        skipped = f" ({passed_over} with an incomplete extraction were passed over)" if passed_over else ""
        raise GateError(
            f"No usable CodeQL push analysis of '{branch}' exists for the batch's base commit {base_sha[:12]} "
            f"or its {max_ancestors} nearest first-parent ancestors{skipped}, so there is no baseline to compare "
            f"this batch with and the gate fails closed. Wait for the CodeQL run on the latest '{branch}' push "
            "to finish, then requeue the pull request."
        )

    new = new_blocking_results(head, base)
    report(new, head, base, baseline, out)
    write_summary(summary_path, new, baseline, notes)
    return EXIT_BLOCKED if workflow_changed or new else EXIT_PASS


def compare_files(head_path: str, base_path: str, out=sys.stdout) -> int:
    def load(path: str, label: str) -> Sarif:
        try:
            with open(path, "rb") as handle:
                return parse_sarif_bytes(handle.read(MAX_SARIF_BYTES + 1), label)
        except OSError as error:
            raise GateError(f"Could not read the {label} SARIF '{one_line(path)}' ({one_line(error)}).") from error

    head = load(head_path, "batch")
    base = load(base_path, "baseline")
    for label, sarif in (("batch", head), ("baseline", base)):
        problem = incomplete_extraction(sarif)
        if problem:
            raise GateError(f"The {label} analysis cannot be used: {problem}.")
    new = new_blocking_results(head, base)
    report(new, head, base, os.path.basename(base_path), out)
    return EXIT_BLOCKED if new else EXIT_PASS


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    gate = commands.add_parser("gate", help="Compare this merge-queue run's SARIF with its base branch's.")
    gate.add_argument("--repository", required=True)
    gate.add_argument("--run-id", required=True, type=int)
    gate.add_argument("--queue-sha", required=True)
    gate.add_argument("--base-sha", required=True)
    gate.add_argument("--base-ref", required=True)
    gate.add_argument("--artifact", default=DEFAULT_ARTIFACT)
    gate.add_argument("--max-ancestors", type=int, default=DEFAULT_MAX_ANCESTORS)
    gate.add_argument("--verdict-file", help="written with 'pass' when the gate passes, and only then")

    compare = commands.add_parser("compare", help="Compare two local SARIF files.")
    compare.add_argument("head")
    compare.add_argument("base")

    args = parser.parse_args(argv)
    try:
        if args.command == "compare":
            return compare_files(args.head, args.base)
        github = GitHub(os.environ.get("GITHUB_TOKEN", ""), os.environ.get("GITHUB_API_URL") or DEFAULT_API_URL)
        code = run_gate(
            github,
            args.repository,
            args.run_id,
            args.queue_sha,
            args.base_sha,
            args.base_ref,
            artifact=args.artifact,
            max_ancestors=args.max_ancestors,
            summary_path=os.environ.get("GITHUB_STEP_SUMMARY"),
        )
        if code == EXIT_PASS and args.verdict_file:
            with open(args.verdict_file, "w", encoding="utf-8") as handle:
                handle.write("pass")
        return code
    except GateError as error:
        print(f"::error::{one_line(error, limit=2000)}")
        return EXIT_UNDECIDED


if __name__ == "__main__":
    sys.exit(main())
