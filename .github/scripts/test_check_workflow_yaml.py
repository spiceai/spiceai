"""Unit tests for check_workflow_yaml.py."""
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_workflow_yaml  # noqa: E402

VALID_WORKFLOW = """\
---
name: Check Rust Advisories

on:
  schedule:
    - cron: '20 5 * * *'
  workflow_dispatch:

jobs:
  advisories:
    name: Check Rust Advisories
    runs-on: ubuntu-24.04
    steps:
      - run: echo hello
"""

VALID_ACTION = """\
name: Set up make
description: Installs make

runs:
  using: composite
  steps:
    - run: echo hello
      shell: bash
"""

# The exact shape of #12181: a non-empty line inside a `script: |` block scalar
# sits at column 0, which terminates the scalar and leaves YAML reading a bare
# string where a mapping key belongs.
DEDENTED_BLOCK_SCALAR_WORKFLOW = """\
---
name: Check Rust Advisories

on:
  workflow_dispatch:

jobs:
  advisories:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/github-script@v9
        with:
          script: |
            const body = [
              marker,
'`cargo deny check advisories` found Rust dependency advisory violations.',
              '',
            ].join('\\n');
"""


class CheckWorkflowTest(unittest.TestCase):
    def test_valid_workflow_has_no_problems(self):
        self.assertEqual(check_workflow_yaml.check_workflow(VALID_WORKFLOW), [])

    def test_dedented_block_scalar_is_reported_as_a_syntax_error(self):
        problems = check_workflow_yaml.check_workflow(DEDENTED_BLOCK_SCALAR_WORKFLOW)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("is not valid YAML", problems[0])
        # The line of the offending dedent is what makes the failure actionable.
        self.assertIn("line 16 ", problems[0])

    def test_quoted_on_key_is_accepted(self):
        problems = check_workflow_yaml.check_workflow(
            VALID_WORKFLOW.replace("\non:\n", '\n"on":\n')
        )
        self.assertEqual(problems, [])

    def test_missing_trigger_block_is_reported(self):
        without_on = VALID_WORKFLOW.replace(
            "on:\n  schedule:\n    - cron: '20 5 * * *'\n  workflow_dispatch:\n", ""
        )
        self.assertEqual(
            check_workflow_yaml.check_workflow(without_on), ["has no `on:` trigger block"]
        )

    def test_missing_jobs_block_is_reported(self):
        problems = check_workflow_yaml.check_workflow(
            "name: x\non:\n  workflow_dispatch:\n"
        )
        self.assertEqual(problems, ["has no `jobs:` block"])

    def test_empty_jobs_block_is_reported(self):
        problems = check_workflow_yaml.check_workflow(
            "name: x\non:\n  workflow_dispatch:\njobs: {}\n"
        )
        self.assertEqual(
            problems, ["has a `jobs:` block that is not a non-empty mapping"]
        )

    def test_jobs_as_a_list_is_reported(self):
        problems = check_workflow_yaml.check_workflow(
            "name: x\non:\n  workflow_dispatch:\njobs:\n  - build\n"
        )
        self.assertEqual(
            problems, ["has a `jobs:` block that is not a non-empty mapping"]
        )

    def test_empty_file_is_reported(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(""),
            ["does not parse to a mapping of top-level keys"],
        )

    def test_a_workflow_missing_both_keys_reports_both(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow("name: x\n"),
            ["has no `on:` trigger block", "has no `jobs:` block"],
        )


def _workflow_with_budgets(job_budget: str, step_budget: str) -> str:
    """A one-step workflow, with each budget line omitted when passed empty."""
    return "".join(
        [
            "---\non:\n  workflow_dispatch:\n\njobs:\n  gate:\n    runs-on: ubuntu-24.04\n",
            f"    timeout-minutes: {job_budget}\n" if job_budget else "",
            "    steps:\n      - name: Run the checks\n        run: echo hello\n",
            f"        timeout-minutes: {step_budget}\n" if step_budget else "",
        ]
    )


class CheckStepBudgetTest(unittest.TestCase):
    """#12340: a step budget its job's budget pre-empts can never fire."""

    def test_a_step_budget_below_the_jobs_is_accepted(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_with_budgets("358", "355")), []
        )

    def test_a_step_budget_equal_to_the_jobs_is_reported(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_with_budgets("358", "358")),
            [
                "job `gate` gives `Run the checks` a 358-minute budget that its own "
                "358-minute budget pre-empts"
            ],
        )

    def test_a_step_budget_above_the_jobs_is_reported(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_with_budgets("358", "360")),
            [
                "job `gate` gives `Run the checks` a 360-minute budget that its own "
                "358-minute budget pre-empts"
            ],
        )

    def test_a_step_budget_without_a_job_budget_is_left_alone(self):
        """Common and legitimate: a short probe inside an otherwise unbounded job."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_with_budgets("", "1")), []
        )

    def test_a_job_budget_without_step_budgets_is_left_alone(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_with_budgets("358", "")), []
        )

    def test_an_unnamed_step_is_reported_by_position(self):
        workflow = (
            "---\non:\n  workflow_dispatch:\n\njobs:\n  gate:\n"
            "    runs-on: ubuntu-24.04\n    timeout-minutes: 5\n"
            "    steps:\n      - run: echo first\n"
            "      - run: echo second\n        timeout-minutes: 5\n"
        )
        self.assertEqual(
            check_workflow_yaml.check_workflow(workflow),
            ["job `gate` gives `step 2` a 5-minute budget that its own 5-minute budget pre-empts"],
        )


def _nightly_with_suites(*suites: tuple[str, str], trigger: str = "schedule") -> str:
    """A scheduled job running each `(name, if)` suite in turn; empty `if` omits it."""
    header = (
        "---\non:\n"
        + ("  schedule:\n    - cron: '0 0 * * *'\n" if trigger == "schedule" else "")
        + ("  workflow_dispatch:\n" if trigger != "schedule" else "")
        + "\njobs:\n  nightly:\n    runs-on: ubuntu-24.04\n    steps:\n"
    )
    body = "".join(
        f"      - name: {name}\n"
        + (f"        if: {condition}\n" if condition else "")
        + "        run: cargo nextest run -- suite\n"
        for name, condition in suites
    )
    return header + body


def _hidden(label: str) -> str:
    return (
        f"job `nightly` lets an earlier suite's failure skip `{label}`; give it "
        "`if: ${{ !cancelled() && <its existing condition> }}` so the job's "
        "conclusion reports every suite"
    )


CREDENTIALED = """\
---
name: Bench
on:
  workflow_dispatch:
    inputs:
      spicepod_path:
        type: string
jobs:
  bench:
    runs-on: ubuntu-24.04
    environment: ci
    permissions:
      contents: read
      id-token: write
    steps:
{steps}
"""


class CheckUntrustedExpansionsTest(unittest.TestCase):
    def problems(self, steps, document=CREDENTIALED):
        return [p for p in check_workflow_yaml.check_workflow(document.format(steps=steps)) if "expands" in p]

    def test_a_dispatch_input_in_a_script_is_reported(self):
        problems = self.problems(
            "      - name: Run\n        run: testoperator -p ${{ github.event.inputs.spicepod_path }}"
        )
        self.assertEqual(len(problems), 1)
        self.assertIn(
            "job `bench` step `Run` expands `${{ github.event.inputs.spicepod_path }}`", problems[0]
        )

    def test_every_untrusted_context_is_reported(self):
        for expression in (
            "inputs.spicepod_path",
            "github.ref_name",
            "github.head_ref",
            "github.event.pull_request.title",
            "github.event.inputs.x != '' && format('--x {0}', github.event.inputs.x) || ''",
        ):
            with self.subTest(expression=expression):
                self.assertEqual(len(self.problems(f"      - run: echo \"${{{{ {expression} }}}}\"")), 1)

    def test_a_github_script_is_checked_too(self):
        steps = (
            "      - uses: actions/github-script@v7\n"
            "        with:\n"
            "          script: core.info('${{ inputs.spicepod_path }}')"
        )
        self.assertEqual(len(self.problems(steps)), 1)

    def test_the_value_through_env_is_accepted(self):
        steps = (
            "      - env:\n"
            "          INPUT_SPICEPOD_PATH: ${{ github.event.inputs.spicepod_path }}\n"
            "        run: testoperator -p \"$INPUT_SPICEPOD_PATH\""
        )
        self.assertEqual(self.problems(steps), [])

    def test_trusted_contexts_and_non_script_keys_are_accepted(self):
        steps = (
            "      - name: Run ${{ github.event.inputs.spicepod_path }}\n"
            "        if: ${{ contains(github.event.inputs.spicepod_path, 'mysql') }}\n"
            "        with:\n"
            "          path: ${{ inputs.spicepod_path }}\n"
            "        uses: ./.github/actions/x\n"
            "      - run: echo ${{ github.sha }} ${{ runner.temp }} ${{ secrets.TOKEN }}"
            " ${{ steps.a.outputs.b }}"
        )
        self.assertEqual(self.problems(steps), [])

    def test_a_workflow_without_id_token_is_left_alone(self):
        document = CREDENTIALED.replace("      id-token: write\n", "")
        self.assertEqual(self.problems("      - run: echo ${{ inputs.spicepod_path }}", document), [])

    def test_write_all_at_the_workflow_level_counts_as_holding_the_token(self):
        document = CREDENTIALED.replace(
            "    permissions:\n      contents: read\n      id-token: write\n", ""
        ).replace("jobs:\n", "permissions: write-all\njobs:\n")
        self.assertEqual(len(self.problems("      - run: echo ${{ inputs.spicepod_path }}", document)), 1)

    def test_a_step_output_built_from_an_input_is_followed(self):
        # The step reads the input from env as $X, so only its output carries it on.
        steps = (
            "      - id: path\n"
            "        env:\n"
            "          RAW: ${{ inputs.spicepod_path }}\n"
            "        run: echo \"p=./test/$RAW\" >> \"$GITHUB_OUTPUT\"\n"
            "      - run: test -f \"${{ steps.path.outputs.p }}\""
        )
        problems = self.problems(steps)
        self.assertEqual(len(problems), 1)
        self.assertIn("`${{ steps.path.outputs.p }}`", problems[0])

    def test_a_job_env_holding_an_input_is_followed_through_shell_and_env_reads(self):
        document = CREDENTIALED.replace(
            "    steps:\n", "    env:\n      CB_PATH: ${{{{ inputs.spicepod_path }}}}\n    steps:\n"
        )
        steps = (
            "      - id: set\n"
            "        run: echo \"p=$CB_PATH\" >> \"$GITHUB_OUTPUT\"\n"
            "      - run: echo \"${{ steps.set.outputs.p }}\" \"${{ env.CB_PATH }}\""
        )
        self.assertEqual(len(self.problems(steps, document)), 2)

    def test_a_job_output_and_a_matrix_built_from_an_input_are_followed(self):
        document = CREDENTIALED + (
            "    outputs:\n"
            "      p: ${{{{ inputs.spicepod_path }}}}\n"
            "  use:\n"
            "    needs: bench\n"
            "    runs-on: ubuntu-24.04\n"
            "    strategy:\n"
            "      matrix:\n"
            "        p: ${{{{ fromJson(needs.bench.outputs.p) }}}}\n"
            "    steps:\n"
            "      - run: echo ${{{{ needs.bench.outputs.p }}}} ${{{{ matrix.p }}}}\n"
        )
        self.assertEqual(len(self.problems("      - run: echo ok", document)), 2)

    def test_a_long_chain_of_job_outputs_declared_last_first_is_followed(self):
        # Each pass of the fixpoint carries the value one job further when the jobs are
        # declared after the job that reads them, so the chain needs a pass per link.
        # Doubled braces twice over: an f-string, then str.format.
        hops = 20
        jobs = (
            "  sink:\n"
            f"    needs: j{hops}\n"
            "    runs-on: ubuntu-24.04\n"
            "    steps:\n"
            f"      - run: echo ${{{{{{{{ needs.j{hops}.outputs.v }}}}}}}}\n"
        )
        for k in range(hops, 0, -1):
            source = "inputs.spicepod_path" if k == 1 else f"needs.j{k - 1}.outputs.v"
            jobs += (
                f"  j{k}:\n"
                + (f"    needs: j{k - 1}\n" if k > 1 else "")
                + "    runs-on: ubuntu-24.04\n"
                "    outputs:\n"
                f"      v: ${{{{{{{{ {source} }}}}}}}}\n"
                "    steps:\n"
                "      - run: echo ok\n"
            )
        problems = self.problems("      - run: echo ok", CREDENTIALED + jobs)
        self.assertEqual(len(problems), 1, "\n".join(problems))
        self.assertIn("job `sink`", problems[0])

    def test_bracket_syntax_and_json_dumps_are_reported(self):
        expressions = ("inputs['spicepod_path']", "github['head_ref']", "toJSON(github.event)", "github.ref")
        for expression in expressions:
            with self.subTest(expression=expression):
                self.assertEqual(len(self.problems(f"      - run: echo '${{{{ {expression} }}}}'")), 1)

    def test_a_whole_context_dump_is_reported(self):
        dumps = ("toJSON(inputs)", "inputs", "toJSON(github.event)", "github.event", "toJSON(github)")
        for expression in dumps:
            with self.subTest(expression=expression):
                self.assertEqual(len(self.problems(f"      - run: printf '%s' '${{{{ {expression} }}}}'")), 1)

    def test_bracket_reads_match_their_dot_forms(self):
        for expression in (
            "github.event['inputs'].spicepod_path",
            "github['event']['inputs']['spicepod_path']",
            "github['ref_name']",
            "inputs[matrix.key]",
        ):
            with self.subTest(expression=expression):
                self.assertEqual(len(self.problems(f"      - run: echo \"${{{{ {expression} }}}}\"")), 1)

    def test_bracket_reads_of_tainted_env_steps_needs_and_matrix_are_followed(self):
        document = CREDENTIALED.replace(
            "    steps:\n", "    env:\n      CB_PATH: ${{{{ inputs.spicepod_path }}}}\n    steps:\n"
        ) + (
            "    outputs:\n"
            "      p: ${{{{ inputs.spicepod_path }}}}\n"
            "  use:\n"
            "    needs: bench\n"
            "    runs-on: ubuntu-24.04\n"
            "    strategy:\n"
            "      matrix:\n"
            "        p: ${{{{ fromJson(needs['bench'].outputs['p']) }}}}\n"
            "    steps:\n"
            "      - run: echo ${{{{ needs['bench'].outputs['p'] }}}}"
            " ${{{{ needs.bench.outputs[matrix.k] }}}}\n"
            "      - run: echo ${{{{ matrix['p'] }}}}\n"
        )
        steps = (
            "      - id: set\n"
            "        run: echo \"p=$CB_PATH\" >> \"$GITHUB_OUTPUT\"\n"
            "      - run: echo \"${{ env['CB_PATH'] }}\" \"${{ steps['set'].outputs['p'] }}\""
            " \"${{ env[matrix.k] }}\""
        )
        problems = self.problems(steps, document)
        self.assertEqual(len(problems), 6, "\n".join(problems))

    def test_brackets_in_separate_literals_do_not_hide_a_read_between_them(self):
        steps = "      - run: echo \"${{ format('{0}{1}{2}', '[', inputs.spicepod_path, ']') }}\""
        self.assertEqual(len(self.problems(steps)), 1)

    def test_closing_braces_inside_a_literal_do_not_end_the_expansion(self):
        # GitHub ends `${{ }}` at the first `}}` outside a string literal.
        with self.subTest(where="script"):
            steps = "      - run: echo '${{ format('{{\"k\":\"{0}\"}}', inputs.spicepod_path) }}'"
            self.assertEqual(len(self.problems(steps)), 1)
        with self.subTest(where="env source"):
            document = CREDENTIALED.replace(
                "    steps:\n",
                "    env:\n"
                "      J: ${{{{ format('{{{{\"k\":\"{{0}}\"}}}}', inputs.spicepod_path) }}}}\n"
                "    steps:\n",
            )
            self.assertEqual(len(self.problems("      - run: echo \"${{ env.J }}\"", document)), 1)

    def test_string_literals_naming_a_context_are_not_a_read(self):
        steps = (
            "      - run: echo \"${{ format('github {0} inputs', github.sha) }}\""
            " \"${{ contains(github.event_name, 'github.event') && 'x' || 'y' }}\""
        )
        self.assertEqual(self.problems(steps), [])

    def test_a_github_script_step_output_is_not_followed(self):
        steps = (
            "      - id: m\n"
            "        uses: actions/github-script@v7\n"
            "        with:\n"
            "          script: return context.payload.inputs.x === 'a' ? 'one' : 'two'\n"
            "      - run: echo ${{ steps.m.outputs.result }}"
        )
        self.assertEqual(self.problems(steps), [])

    def test_a_job_without_the_token_in_a_credentialed_workflow_is_checked(self):
        document = CREDENTIALED + (
            "  setup:\n"
            "    runs-on: ubuntu-24.04\n"
            "    steps:\n"
            # Doubled braces: the document goes through str.format.
            "      - run: echo ${{{{ inputs.spicepod_path }}}}\n"
        )
        problems = self.problems("      - run: echo ok", document)
        self.assertEqual(len(problems), 1)
        self.assertIn("job `setup`", problems[0])


REUSABLE_CI_ROLE = """\
---
on:
  workflow_call:
    inputs:
      spiced_commit:
        type: string
        default: ''
      runner_type:
        type: string
        required: true
jobs:
  bench:
    runs-on: ubuntu-24.04
    environment: ci
    permissions:
      id-token: write
    steps:
{steps}
"""

CHOOSE = (
    "      - name: Choose the CI role\n"
    "        id: ci-role\n"
    f"        uses: {check_workflow_yaml.CI_ROLE_ACTION}\n"
    "        with:\n"
    "          pull-request-role-set: ${{ secrets.CI_AWS_PULL_REQUEST_ROLE_ARN != '' }}\n"
    "          builds: |\n"
    "            spiced_commit=${{ inputs.spiced_commit }}\n"
)
ASSUME = (
    "      - uses: aws-actions/configure-aws-credentials@e1253824e5c10ff9df46874f81ed3ec929e19cfd\n"
    "        with:\n"
    "          role-to-assume: {role}\n"
)
CHOSEN = "${{ steps.ci-role.outputs.full == 'true' && secrets.CI_AWS_DYNAMODB_ROLE_ARN || secrets.CI_AWS_PULL_REQUEST_ROLE_ARN }}"


class CheckCiRoleJobsTest(unittest.TestCase):
    def problems(self, steps, document=REUSABLE_CI_ROLE):
        return [p for p in check_workflow_yaml.check_workflow(document.replace("{steps}", steps)) if "role" in p]

    def test_a_chosen_role_in_a_reusable_workflow_is_accepted(self):
        self.assertEqual(self.problems(CHOOSE + ASSUME.format(role=CHOSEN)), [])

    def test_a_ci_role_job_in_a_dispatched_workflow_is_reported(self):
        document = REUSABLE_CI_ROLE.replace("  workflow_call:\n", "  workflow_dispatch:\n")
        problems = self.problems(CHOOSE + ASSUME.format(role=CHOSEN), document)
        self.assertEqual(len(problems), 1)
        self.assertIn("job `bench` assumes a CI AWS role in a workflow with triggers of its own", problems[0])

    def test_a_reusable_workflow_that_also_has_its_own_trigger_is_reported(self):
        document = REUSABLE_CI_ROLE.replace("on:\n", "on:\n  push:\n")
        self.assertEqual(len(self.problems(CHOOSE + ASSUME.format(role=CHOSEN), document)), 1)

    def test_the_pull_request_role_alone_makes_no_ci_role_job(self):
        document = REUSABLE_CI_ROLE.replace("  workflow_call:\n", "  workflow_dispatch:\n")
        steps = ASSUME.format(role="${{ secrets.CI_AWS_PULL_REQUEST_ROLE_ARN }}")
        self.assertEqual(self.problems(steps, document), [])

    def test_a_job_that_does_not_choose_its_role_first_is_reported(self):
        for steps in (ASSUME.format(role=CHOSEN), "      - run: echo first\n" + CHOOSE + ASSUME.format(role=CHOSEN)):
            with self.subTest(steps=steps[:30]):
                problems = self.problems(steps)
                self.assertEqual(len(problems), 1)
                self.assertIn("does not choose it first", problems[0])

    def test_a_role_not_chosen_by_the_first_step_is_reported(self):
        for role in (
            "${{ secrets.CI_AWS_DYNAMODB_ROLE_ARN }}",
            "${{ steps.ci-role.outputs.full != 'true' && secrets.CI_AWS_PULL_REQUEST_ROLE_ARN || secrets.CI_AWS_DYNAMODB_ROLE_ARN }}",
            "${{ env.FULL == 'true' && secrets.CI_AWS_DYNAMODB_ROLE_ARN || secrets.CI_AWS_PULL_REQUEST_ROLE_ARN }}",
        ):
            with self.subTest(role=role):
                problems = self.problems(CHOOSE + ASSUME.format(role=role))
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("sets `role-to-assume:", problems[0])

    def test_an_artifact_upload_needs_a_gate(self):
        upload = (
            "      - name: Upload\n{cond}        run: mc cp target/release/x \"spice-minio/artifacts/x/$SHA/x\"\n"
            "      - name: Download\n        run: mc cp \"spice-minio/artifacts/x/$SHA/x\" target/x\n"
            f"      - name: Verify\n        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            "        with:\n          file: target/x\n          signer-workflow: .github/workflows/x.yml\n"
        )
        steps = CHOOSE + ASSUME.format(role=CHOSEN)
        with self.subTest(gated=False):
            problems = self.problems(steps + upload.format(cond=""))
            self.assertEqual(len(problems), 1, problems)
            self.assertIn("step `Upload` writes to shared state", problems[0])
        with self.subTest(gated=True):
            cond = "        if: env.CI_CACHE_READ_ONLY != 'true'\n"
            self.assertEqual(self.problems(steps + upload.format(cond=cond)), [])
        with self.subTest(wrapper=True):
            wrapped = "      - name: Upload\n        run: bash .github/scripts/mc_cp.sh out/x spice-minio/artifacts/x\n"
            self.assertEqual(len(self.problems(steps + wrapped)), 1)

    def test_a_repository_write_is_not_gated_by_the_environment_flag(self):
        # Any earlier step can rewrite CI_CACHE_READ_ONLY through GITHUB_ENV; the step output cannot change.
        write = (
            "      - name: Push snapshots\n        if: env.CI_CACHE_READ_ONLY != 'true'\n"
            "        uses: ./.github/actions/push-snap-changes\n"
        )
        problems = self.problems(CHOOSE + ASSUME.format(role=CHOSEN) + write)
        self.assertEqual(len(problems), 1, problems)
        script = (
            "      - name: Open the pull request\n        uses: actions/github-script@v9\n"
            "        with:\n          script: require('child_process').execSync('git push origin x')\n"
        )
        self.assertEqual(len(self.problems(CHOOSE + ASSUME.format(role=CHOSEN) + script)), 1)

    def test_a_store_download_must_be_verified_before_it_runs(self):
        download = (
            "      - name: Download\n"
            "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/${CI_STORE_PREFIX?}x.tar.zst\" ./x.tar.zst\n"
            "      - name: Fallback\n        uses: actions/download-artifact@v8\n"
        )
        verify = (
            "      - name: Verify\n        if: steps.ci-role.outputs.full == 'true'\n"
            f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            "        with:\n          file: ./x.tar.zst\n          signer-workflow: .github/workflows/x.yml\n"
        )
        run = "      - name: Run\n        run: tar -xf x.tar.zst && ./x\n"
        steps = CHOOSE + ASSUME.format(role=CHOSEN)
        self.assertEqual(self.problems(steps + download + verify + run), [])
        problems = self.problems(steps + download + run + verify)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("step `Download` downloads from the CI object store", problems[0])

    def test_full_roles_verify_the_spiceio_destination_without_a_nonexistent_output_gate(self):
        steps = CHOOSE + ASSUME.format(role=CHOSEN) + (
            "      - uses: $/.github/actions/download-spiceio\n"
            "        id: download\n"
            "        with:\n          destination: ./x.tar.zst\n"
        )
        verify = (
            "      - uses: $/.github/actions/verify-attestation\n"
            "        if: steps.ci-role.outputs.full == 'true'\n"
            "        with:\n          file: ./x.tar.zst\n"
        )
        self.assertEqual(self.problems(steps + verify), [])
        mutable = (steps + verify).replace("./x.tar.zst", "${{ env.TARGET }}")
        self.assertEqual(len(self.problems(mutable)), 1)
        for invalid in (
            verify.replace("./x.tar.zst", "./other.tar.zst"),
            verify.replace("'true'", "'true' && steps.download.outputs.path != ''"),
            verify + "        continue-on-error: true\n",
            verify + "      - if: always()\n        run: tar -xf ./x.tar.zst\n",
        ):
            with self.subTest(verify=invalid):
                self.assertEqual(len(self.problems(steps + invalid)), 1)

    def test_full_roles_require_success_for_independent_steps_after_a_spiceio_download(self):
        steps = CHOOSE + ASSUME.format(role=CHOSEN) + (
            "      - uses: $/.github/actions/download-spiceio\n"
            "        with:\n          destination: ./x.tar.zst\n"
            "      - uses: $/.github/actions/verify-attestation\n"
            "        id: verify\n"
            "        with:\n          file: ./x.tar.zst\n"
            "      - id: ready\n        run: test -s ./x.tar.zst\n"
        )
        for condition in ("!cancelled() && steps.verify.outcome == 'success'",
                          "!cancelled() && steps.ready.outcome == 'success'", "success() && always()"):
            consumer = "      - if: ${{ " + condition + " }}\n        run: tar -xf x.tar.zst\n"
            self.assertEqual(self.problems(steps + consumer), [], condition)
        cleanup = "      - if: always()\n        run: kill ${{ steps.setup-spiceio.outputs.pid }} || true\n"
        self.assertEqual(len(self.problems(steps + cleanup)), 1)
        explicit = cleanup.replace("        run:", "        shell: /bin/bash --noprofile --norc -p -e {0}\n        run:")
        self.assertEqual(self.problems(steps + explicit), [])
        for consumer in (
            "if: always()\n        run: tar -xf x.tar.zst",
            "if: always()\n        shell: bash ./x {0}\n        run: kill ${{ steps.setup-spiceio.outputs.pid }} || true",
            "if: always()\n        run: ./indirect-consumer",
            "if: always()\n        uses: ./consume\n        with:\n          file: ./x.tar.zst",
            "if: steps.ready.outcome == 'success' || always()\n        run: tar -xf ./x.tar.zst",
            "if: always() && steps.ci-role.outcome == 'success'\n        run: tar -xf ./x.tar.zst",
        ):
            with self.subTest(consumer=consumer):
                self.assertEqual(len(self.problems(steps + "      - " + consumer + "\n")), 1)

    def test_spiced_and_verify_steps_follow_the_role_steps_output(self):
        steps = CHOOSE + ASSUME.format(role=CHOSEN)
        spiced = f"      - name: Setup spiced\n        uses: {check_workflow_yaml.SETUP_SPICED}\n"
        with self.subTest(case="setup-spiced without verify"):
            problems = self.problems(steps + spiced)
            self.assertEqual(len(problems), 1, problems)
            self.assertIn("runs setup-spiced without", problems[0])
        with self.subTest(case="setup-spiced with verify"):
            ok = spiced + "        with:\n          verify: ${{ steps.ci-role.outputs.full }}\n"
            self.assertEqual(self.problems(steps + ok), [])
        with self.subTest(case="verify gated on the environment"):
            verify = (
                "      - name: Verify\n        if: env.CI_ROLE_FULL == 'true'\n"
                f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            )
            problems = self.problems(steps + verify)
            self.assertEqual(len(problems), 1, problems)
            self.assertIn("on no `env` value", problems[0])
        with self.subTest(case="verify gated on the role and an input its download also needs"):
            download = (
                "      - name: Download\n        if: inputs.x == 'true'\n"
                "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/${CI_STORE_PREFIX?}x\" ./x\n"
            )
            verify = (
                "      - name: Verify\n        if: steps.ci-role.outputs.full == 'true' && inputs.x == 'true'\n"
                f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            )
            self.assertEqual(self.problems(steps + download + verify), [])
        with self.subTest(case="verify skipped by a condition its download does not have"):
            download = (
                "      - name: Download\n"
                "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/${CI_STORE_PREFIX?}x\" ./x\n"
            )
            for extra in ("inputs.x == 'true'", "inputs.skip != 'true'", "always()"):
                verify = (
                    f"      - name: Verify\n        if: steps.ci-role.outputs.full == 'true' && {extra}\n"
                    f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
                )
                self.assertEqual(len(self.problems(steps + download + verify)), 1, extra)
        with self.subTest(case="verify that a top-level || can skip"):
            verify = (
                "      - name: Verify\n        if: steps.ci-role.outputs.full == 'true' || inputs.x == 'true'\n"
                f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            )
            self.assertEqual(len(self.problems(steps + verify)), 1)
        with self.subTest(case="verify gated on a trunk run and a step output"):
            verify = (
                "      - name: Verify\n        if: github.ref == 'refs/heads/trunk' && steps.x.outputs.image != ''\n"
                f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            )
            self.assertEqual(self.problems(steps + verify), [])
        with self.subTest(case="verify gated on a trunk run and the environment"):
            verify = (
                "      - name: Verify\n        if: github.ref == 'refs/heads/trunk' && env.IMAGE != ''\n"
                f"        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            )
            self.assertIn("on no `env` value", self.problems(steps + verify)[0])

    def test_an_image_input_goes_to_images_not_builds(self):
        document = REUSABLE_CI_ROLE.replace(
            "      runner_type:\n", "      custom_image_tag:\n        type: string\n      runner_type:\n"
        )
        as_build = CHOOSE + "            custom_image_tag=${{ inputs.custom_image_tag }}\n"
        problems = self.problems(as_build + ASSUME.format(role=CHOSEN), document)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("does not give it to the `ci-role` step's `images`", problems[0])
        as_image = CHOOSE + "          images: |\n            custom_image_tag=${{ inputs.custom_image_tag }}\n"
        self.assertEqual(self.problems(as_image + ASSUME.format(role=CHOSEN), document), [])

    def test_a_role_arn_outside_the_choice_is_reported(self):
        env_step = "      - name: Run\n        env:\n          AWS_ROLE_ARN: {value}\n        run: make test\n"
        steps = CHOOSE + ASSUME.format(role=CHOSEN)
        with self.subTest(case="raw ARN"):
            problems = self.problems(steps + env_step.format(value="${{ secrets.CI_AWS_BEDROCK_ROLE_ARN }}"))
            self.assertEqual(len(problems), 1, problems)
            self.assertIn("a CI role ARN may appear only in the role choice", problems[0])
        with self.subTest(case="chosen ARN"):
            value = "${{ steps.ci-role.outputs.full == 'true' && secrets.CI_AWS_BEDROCK_ROLE_ARN || secrets.CI_AWS_PULL_REQUEST_ROLE_ARN }}"
            self.assertEqual(self.problems(steps + env_step.format(value=value)), [])
        with self.subTest(case="presence test"):
            value = "${{ secrets.CI_AWS_BEDROCK_ROLE_ARN != '' }}"
            self.assertEqual(self.problems(steps + env_step.format(value=value)), [])

    def test_a_build_input_the_role_step_is_not_given_is_reported(self):
        steps = CHOOSE.replace("          builds: |\n            spiced_commit=${{ inputs.spiced_commit }}\n", "")
        problems = self.problems(steps + ASSUME.format(role=CHOSEN))
        self.assertEqual(len(problems), 1)
        self.assertIn("takes input `spiced_commit`, which names another build", problems[0])

    def test_a_repository_write_needs_the_full_roles(self):
        write = "      - name: Push snapshots\n{cond}        uses: ./.github/actions/push-snap-changes\n"
        with self.subTest(gated=False):
            problems = self.problems(CHOOSE + ASSUME.format(role=CHOSEN) + write.format(cond=""))
            self.assertEqual(len(problems), 1)
            self.assertIn("step `Push snapshots` writes to shared state", problems[0])
        with self.subTest(gated=True):
            cond = "        if: ${{ always() && steps.ci-role.outputs.full == 'true' }}\n"
            self.assertEqual(self.problems(CHOOSE + ASSUME.format(role=CHOSEN) + write.format(cond=cond)), [])


class CheckAttestedBuildsTest(unittest.TestCase):
    DOC = (
        "on: push\njobs:\n  build:\n    runs-on: ubuntu-24.04\n    steps:\n"
        "      - name: Set up sccache\n{cond}        uses: $/.github/actions/setup-sccache\n"
        "      - run: make\n"
        "      - name: Attest\n        uses: actions/attest-build-provenance@v4\n"
        "        with:\n          subject-path: out\n"
    )

    def problems(self, cond):
        text = self.DOC.replace("{cond}", cond)
        return [p for p in check_workflow_yaml.check_workflow(text) if "shared build cache" in p]

    def test_a_cache_on_trunk_in_an_attesting_job_is_reported(self):
        for cond in ("", "        if: runner.os == 'macOS'\n"):
            with self.subTest(cond=cond):
                self.assertEqual(len(self.problems(cond)), 1)

    def test_a_cache_kept_off_trunk_is_accepted(self):
        self.assertEqual(self.problems("        if: runner.os == 'macOS' && github.ref != 'refs/heads/trunk'\n"), [])

    def test_a_job_that_attests_nothing_may_use_the_cache(self):
        text = self.DOC.replace("{cond}", "").split("      - name: Attest")[0]
        self.assertEqual([p for p in check_workflow_yaml.check_workflow(text) if "shared build cache" in p], [])

    def test_a_build_that_a_separate_job_attests_is_covered_too(self):
        split = (
            "on: push\njobs:\n  build:\n    runs-on: ubuntu-24.04\n    steps:\n"
            "      - name: Set up sccache\n{cond}        uses: $/.github/actions/setup-sccache\n"
            "      - run: make\n"
            "  attest:\n    needs: [build]\n    runs-on: ubuntu-24.04\n    steps:\n"
            "      - uses: actions/download-artifact@v8\n"
            "      - name: Attest\n        uses: actions/attest-build-provenance@v4\n"
            "        with:\n          subject-path: out\n"
        )
        found = [p for p in check_workflow_yaml.check_workflow(split.replace("{cond}", ""))
                 if "shared build cache" in p]
        self.assertEqual(len(found), 1)
        self.assertIn("`build`'s output is attested by job `attest`", found[0])
        kept_off = split.replace("{cond}", "        if: github.ref != 'refs/heads/trunk'\n")
        self.assertEqual([p for p in check_workflow_yaml.check_workflow(kept_off) if "shared build cache" in p], [])

    ARCHIVE = (
        "on: push\n{workflow}jobs:\n  build:\n    runs-on: ubuntu-24.04\n    permissions:\n      contents: read\n    steps:\n"
        "      - name: Set up sccache\n{cond}        uses: $/.github/actions/setup-sccache\n"
        "      - run: cargo nextest archive --archive-file tests.tar.zst\n"
        "  test:\n    needs: build\n    runs-on: ubuntu-24.04\n{permissions}"
        "    steps:\n      - run: |\n          {command}\n"
    )
    WRITE = "    permissions:\n      contents: write\n"
    READ = "    permissions:\n      contents: read\n"
    RUN = "cargo nextest run --workspace-remap . \\\n            --archive-file tests.tar.zst"

    def archive_problems(self, cond="", permissions=WRITE, command=RUN, workflow="", text=None):
        text = text or self.ARCHIVE
        for key, value in (("{cond}", cond), ("{permissions}", permissions), ("{command}", command), ("{workflow}", workflow)):
            text = text.replace(key, value)
        return [p for p in check_workflow_yaml.check_workflow(text) if "shared build cache" in p]

    def test_a_test_archive_run_with_a_write_token_is_built_without_the_cache_on_trunk(self):
        found = self.archive_problems()
        self.assertEqual(len(found), 1)
        self.assertIn("job `test` runs a test archive with a token that can write the repository, and waits for job `build`", found[0])
        self.assertIn("step `Set up sccache` of `build`", found[0])
        self.assertEqual(self.archive_problems(cond="        if: github.ref != 'refs/heads/trunk'\n"), [])
        # A condition that can hold on trunk keeps nothing off it.
        self.assertEqual(len(self.archive_problems(cond="        if: github.ref != 'refs/heads/trunk' || always()\n")), 1)

    def test_the_archive_command_is_found_however_the_script_is_laid_out(self):
        for command in (
            "cargo nextest run --archive-file tests.tar.zst",
            "cargo nextest run -E 'test(a) & test(b)' --archive-file tests.tar.zst",
            "ARCHIVE=(--archive-file tests.tar.zst)\n          cargo nextest run \"${ARCHIVE[@]}\"",
            "INSTA_UPDATE=no cargo  nextest   run --archive-file=tests.tar.zst | tee log",
            "cargo nextest \\\n            run --archive-file tests.tar.zst",
            "cargo nextest run \\\n            --workspace-remap . \\\n            --archive-file \\\n            tests.tar.zst",
        ):
            with self.subTest(command=command):
                self.assertEqual(len(self.archive_problems(command=command)), 1)

    def test_a_token_that_can_write_is_read_from_the_job_then_the_workflow_then_the_default(self):
        read_all, write_all = "permissions: read-all\n", "permissions: write-all\n"
        workflow_write, workflow_read = "permissions:\n  contents: write\n", "permissions:\n  contents: read\n"
        for permissions, workflow, reported in (
            (self.WRITE, workflow_read, 1),
            ("    permissions: write-all\n", workflow_read, 1),
            ("", workflow_write, 1),
            ("", write_all, 1),
            # Neither says: the repository's default, which may be write.
            ("", "", 1),
            (self.READ, workflow_write, 0),
            (self.READ, "", 0),
            ("    permissions: read-all\n", write_all, 0),
            ("    permissions: {}\n", workflow_write, 0),
            ("    permissions:\n      id-token: write\n", workflow_write, 0),
            ("", workflow_read, 0),
            ("", read_all, 0),
        ):
            with self.subTest(permissions=permissions, workflow=workflow):
                self.assertEqual(len(self.archive_problems(permissions=permissions, workflow=workflow)), reported)

    def test_a_build_the_test_job_waits_for_through_another_job_is_covered_too(self):
        chained = self.ARCHIVE.replace(
            "  test:\n    needs: build\n",
            "  package:\n    needs: [build]\n    runs-on: ubuntu-24.04\n    steps:\n      - run: tar -cf out.tar tests.tar.zst\n"
            "  test:\n    needs: package\n",
        )
        found = self.archive_problems(text=chained)
        self.assertEqual(len(found), 1)
        self.assertIn("waits for job `build`", found[0])
        self.assertEqual(self.archive_problems(text=chained, cond="        if: github.ref != 'refs/heads/trunk'\n"), [])

    def test_every_job_the_test_job_waits_for_is_held_whether_or_not_it_builds_the_archive(self):
        # Which job's files a later job reads is not in the workflow's `needs`, so a job that
        # only gates the build is held as well: reported, never passed over.
        gated = self.ARCHIVE.replace(
            "jobs:\n  build:\n    runs-on: ubuntu-24.04\n",
            "jobs:\n  lint:\n    runs-on: ubuntu-24.04\n    steps:\n      - name: Set up the lint cache\n"
            "        uses: $/.github/actions/setup-sccache\n      - run: cargo clippy\n"
            "  build:\n    needs: lint\n    runs-on: ubuntu-24.04\n",
        )
        self.assertNotEqual(gated, self.ARCHIVE)
        found = self.archive_problems(text=gated, cond="        if: github.ref != 'refs/heads/trunk'\n")
        self.assertEqual(len(found), 1)
        self.assertIn("step `Set up the lint cache` of `lint`", found[0])

    def test_a_job_the_test_job_does_not_wait_for_is_not_held(self):
        unrelated = self.ARCHIVE.replace("  test:\n    needs: build\n", "  test:\n")
        self.assertNotEqual(unrelated, self.ARCHIVE)
        self.assertEqual(self.archive_problems(text=unrelated), [])

    def test_a_job_that_runs_no_archive_does_not_bind_the_build_it_needs(self):
        # pr.yml's push-snapshots: it pushes the snapshots a build wrote, and runs nothing of it.
        self.assertEqual(self.archive_problems(command="git push origin HEAD:snapshots"), [])
        self.assertEqual(self.archive_problems(command="cargo nextest archive --archive-file other.tar.zst"), [])
        self.assertEqual(self.archive_problems(command="cargo nextest run --workspace"), [])
        # A comment that names the option counts: the script is read as written.
        self.assertEqual(len(self.archive_problems(command="# --archive-file is for the next job\n          cargo nextest run")), 1)
        self.assertEqual(len(self.archive_problems(command="# the archive\n          cargo nextest run --archive-file x")), 1)

    def test_the_github_test_archive_is_built_without_the_cache_on_trunk(self):
        # trunk_tests.yml calls this file on trunk; its `integration` job then runs the archive
        # `build` made, with `contents: write` and the organization App token.
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "integration_github.yml"
        document = yaml.safe_load(workflow.read_text())
        jobs = document["jobs"]
        self.assertEqual(jobs["integration"]["needs"], "build")
        self.assertEqual(jobs["integration"]["permissions"]["contents"], "write")
        self.assertEqual(check_workflow_yaml.check_attested_builds(jobs, document.get("permissions")), [])
        cache = [step for step in jobs["build"]["steps"] if step.get("uses") == "$/.github/actions/setup-sccache"]
        self.assertEqual(len(cache), 1)
        self.assertEqual(cache[0]["if"], "github.ref != 'refs/heads/trunk'")
        # The rule is what holds it there: without the condition, the checker reports the step.
        del cache[0]["if"]
        found = check_workflow_yaml.check_attested_builds(jobs, document.get("permissions"))
        self.assertEqual(len(found), 1)
        self.assertIn("job `integration` runs a test archive with a token that can write the repository", found[0])
        self.assertIn("step `Set up sccache` of `build`", found[0])
        # The store credentials are the cache's alone, so trunk asks for none.
        readers = [step.get("name") for step in jobs["build"]["steps"] if "steps.rustfs.outputs." in str(step.get("with", "")) + str(step.get("env", "")) + str(step.get("run", ""))]
        self.assertEqual(readers, ["Set up sccache"])
        credentials = [step for step in jobs["build"]["steps"] if step.get("id") == "rustfs"]
        self.assertEqual([step.get("if") for step in credentials], ["github.ref != 'refs/heads/trunk'"])

    def test_a_script_that_names_an_archive_file_and_runs_nextest_runs_an_archive(self):
        doc = (
            "on: push\njobs:\n"
            "  build:\n    runs-on: ubuntu-24.04\n    steps:\n"
            "      - name: Set up sccache\n        uses: $/.github/actions/setup-sccache\n"
            "      - run: cargo build\n"
            "  test:\n    needs: build\n    runs-on: ubuntu-24.04\n    permissions:\n      contents: write\n    steps:\n"
            "      - run: |\n{script}"
        )

        def problems(*lines):
            text = doc.replace("{script}", "".join(f"          {line}\n" for line in lines))
            return [p for p in check_workflow_yaml.check_workflow(text) if "runs a test archive" in p]

        made = "cargo nextest archive --archive-file child.tar.zst"
        run = 'cargo nextest run "${args[@]}"'
        for script in (
            (f"{made} && cargo nextest run --archive-file child.tar.zst",),
            (made, "cargo nextest run --archive-file child.tar.zst"),
            ("args=(--archive-file child.tar.zst)", run),
            # The words `nextest archive` beside the file's name do not make it a file that is only made.
            ("args=(--archive-file child.tar.zst) # from cargo nextest archive", run),
            (": nextest archive; args=(--archive-file child.tar.zst)", run),
            # Nor does a script that makes one archive and runs other tests pass: the two are
            # not told apart, so such a job makes its archive in a step of its own.
            (made, "cargo nextest run --workspace"),
            # The script is read as written, a comment included.
            ("# --archive-file child.tar.zst is made by the build job", "cargo nextest run --workspace"),
            ("# the archive is run below \\", "cargo nextest run --archive-file child.tar.zst"),
        ):
            with self.subTest(script=script):
                self.assertEqual(len(problems(*script)), 1)
        self.assertEqual(problems(made), [])
        self.assertEqual(problems("cargo nextest run --workspace"), [])

    def test_the_archive_integration_yml_hands_to_the_github_tests_is_built_without_the_cache_on_trunk(self):
        # integration.yml's `test-github` calls integration_github.yml with `integration: caller`,
        # and its `integration` job then runs the archive integration.yml's `build` stored. The
        # rule follows no archive across a call, so this holds that build's condition in place
        # whether or not the build goes on attesting its own output.
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        jobs = yaml.safe_load((workflows / "integration.yml").read_text())["jobs"]
        call = jobs["test-github"]
        self.assertEqual(call["uses"], "./.github/workflows/integration_github.yml")
        self.assertEqual(call["with"]["integration"], "caller")
        self.assertIn("build", call["needs"])
        called = yaml.safe_load((workflows / "integration_github.yml").read_text())["jobs"]["integration"]
        self.assertEqual(called["permissions"]["contents"], "write")
        self.assertTrue(check_workflow_yaml._runs_a_test_archive(called))
        caches = [step for step in jobs["build"]["steps"] if str(step.get("uses", "")).startswith(check_workflow_yaml.SHARED_BUILD_CACHES)]
        self.assertEqual([step.get("name") for step in caches], ["Set up sccache"])
        for step in caches:
            self.assertTrue(check_workflow_yaml._requires(step.get("if", ""), "github.ref != 'refs/heads/trunk'"), step.get("if"))

    def test_integration_llms_signs_its_test_binary_in_a_job_that_builds_nothing(self):
        # Its build job compiles `ref`, which trunk_tests can set to a release branch's commit.
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "integration_llms.yml"
        jobs = yaml.safe_load(workflow.read_text())["jobs"]
        self.assertEqual(jobs["build"]["permissions"], {"contents": "read"})
        attest = jobs["attest"]
        self.assertEqual(attest["needs"], "build")
        self.assertEqual(attest["permissions"]["id-token"], "write")
        self.assertEqual(
            [str(step.get("uses", "")).split("@")[0] for step in attest["steps"]],
            ["actions/download-artifact", "actions/attest-build-provenance"],
        )
        self.assertFalse(any("run" in step for step in attest["steps"]))
        self.assertIn("attest", jobs["test"]["needs"])
        for name, job in jobs.items():
            with self.subTest(job=name):
                if name != "attest" and "steps" in job:
                    self.assertNotIn("id-token", job.get("permissions") or {})


class CheckStoreDownloadsWithAWriteTokenTest(unittest.TestCase):
    DOC = (
        "on: push\n{workflow}jobs:\n  test:\n    runs-on: ubuntu-24.04\n{permissions}    steps:\n"
        "      - name: Download\n{download_if}"
        "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst\" ./x.tar.zst\n"
        "{between}{verify}"
        "      - name: Run\n        run: cargo nextest run --archive-file ./x.tar.zst\n"
    )
    WRITE = "    permissions:\n      contents: write\n"
    READ = "    permissions:\n      contents: read\n      id-token: write\n"
    FALLBACK = "      - name: Fallback\n        uses: actions/download-artifact@v8\n"

    @staticmethod
    def verify(condition=None):
        gate = "" if condition is None else f"        if: {condition}\n"
        return (
            f"      - name: Verify\n{gate}        uses: {check_workflow_yaml.VERIFY_ACTION}\n"
            "        with:\n          file: ./x.tar.zst\n          signer-workflow: .github/workflows/build.yml\n"
        )

    def problems(self, permissions=WRITE, download_if="", between="", verify="", workflow="", text=None):
        text = (text or self.DOC).replace("{workflow}", workflow).replace("{permissions}", permissions)
        text = text.replace("{download_if}", download_if).replace("{between}", between).replace("{verify}", verify)
        return [p for p in check_workflow_yaml.check_workflow(text) if "store" in p]

    def test_a_store_download_is_verified_before_a_job_with_a_write_token_runs_it(self):
        found = self.problems()
        self.assertEqual(len(found), 1, found)
        self.assertIn("job `test` step `Download` downloads from the CI object store with a token that can write", found[0])
        for condition in (None, "github.ref == 'refs/heads/trunk'"):
            with self.subTest(condition=condition):
                self.assertEqual(self.problems(verify=self.verify(condition)), [])

    def test_the_verification_is_the_next_step_past_the_runs_own_artifact(self):
        self.assertEqual(self.problems(between=self.FALLBACK, verify=self.verify()), [])
        # After the file ran is too late, and so is after a step that could change it.
        late = self.DOC.replace("{between}{verify}", "").rstrip("\n") + "\n" + self.verify()
        self.assertEqual(len(self.problems(text=late)), 1)
        moved = "      - name: Rename\n        run: mv ./other.tar.zst ./x.tar.zst\n"
        self.assertEqual(len(self.problems(between=moved, verify=self.verify())), 1)

    def test_a_job_whose_token_cannot_write_is_not_held_to_it(self):
        self.assertEqual(self.problems(permissions=self.READ), [])

    def test_the_token_is_read_from_the_job_then_the_workflow_then_the_default(self):
        for workflow, expected in (
            ("", 1),
            ("permissions: write-all\n", 1),
            ("permissions:\n  contents: write\n", 1),
            ("permissions:\n  contents: read\n", 0),
            ("permissions: {}\n", 0),
        ):
            with self.subTest(workflow=workflow):
                self.assertEqual(len(self.problems(permissions="", workflow=workflow)), expected)
        # The job's own permissions win over the workflow's.
        self.assertEqual(self.problems(permissions=self.READ, workflow="permissions: write-all\n"), [])
        self.assertEqual(len(self.problems(workflow="permissions:\n  contents: read\n")), 1)

    def test_a_download_kept_off_trunk_needs_no_verification(self):
        off_trunk = "        if: steps.share.outputs.endpoint != '' && github.ref != 'refs/heads/trunk'\n"
        self.assertEqual(self.problems(download_if=off_trunk), [])
        for can_run_on_trunk in (
            "        if: steps.share.outputs.endpoint != ''\n",
            "        if: steps.share.outputs.endpoint != '' || github.ref != 'refs/heads/trunk'\n",
            "        if: github.ref == 'refs/heads/trunk'\n",
        ):
            with self.subTest(download_if=can_run_on_trunk):
                self.assertEqual(len(self.problems(download_if=can_run_on_trunk)), 1)

    def test_a_job_kept_off_trunk_needs_no_verification(self):
        for condition, expected in (
            ("github.ref != 'refs/heads/trunk'", 0),
            ("${{ !cancelled() && github.ref != 'refs/heads/trunk' }}", 0),
            # Neither keeps the job off trunk.
            ("github.ref != 'refs/heads/trunk' || inputs.force", 1),
            ("github.event_name == 'push'", 1),
        ):
            with self.subTest(condition=condition):
                kept = self.DOC.replace("    runs-on: ubuntu-24.04\n", f"    if: {condition}\n    runs-on: ubuntu-24.04\n")
                self.assertNotEqual(kept, self.DOC)
                self.assertEqual(len(self.problems(text=kept)), expected)

    def test_the_spiceio_action_requires_the_same_verification_as_a_store_copy(self):
        for uses in ("$/.github/actions/download-spiceio", "./.github/actions/download-spiceio",
                     "./.github/actions/download-spiceio/",
                     "SpiceAI/SpiceAI/.github/actions/download-spiceio@trunk",
                     "spiceai/spiceai/.github/actions/download-spiceio@trunk"):
            with self.subTest(uses=uses):
                action = (
                    f"uses: {uses}\n"
                    "        with:\n"
                    "          endpoint: http://127.0.0.1:8333\n"
                    "          source: s3://build/test_binaries/x.tar.zst\n"
                    "          destination: ./x.tar.zst"
                )
                text = re.sub(r"run: bash .github/scripts/mc_cp[^\n]*", action, self.DOC)
                self.assertIn(action, text)
                self.assertEqual(len(self.problems(text=text)), 1)
                self.assertEqual(self.problems(text=text, verify=self.verify()), [])
                gate = "github.ref == 'refs/heads/trunk' && steps.download.outputs.path != ''"
                self.assertEqual(len(self.problems(text=text, download_if="        id: download\n",
                                                   verify=self.verify(gate))), 1)
                consumer = "      - if: always()\n        uses: ./consume\n"
                self.assertEqual(len(self.problems(text=text + consumer, verify=self.verify())), 1)
                wrong = text.replace("destination: ./x.tar.zst", "destination: ./other.tar.zst")
                self.assertEqual(len(self.problems(text=wrong, verify=self.verify())), 1)

    def test_a_step_that_names_a_store_key_counts_as_a_download(self):
        download = 'bash .github/scripts/mc_cp.sh "spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst" ./x.tar.zst'
        self.assertIn(download, self.DOC)
        key = '"spice-minio/build/test_binaries/${CI_STORE_PREFIX?}${INTEGRATION_TESTS_ARCHIVE_S3_URI#s3://build/test_binaries/}"'
        for command in (
            # A copy into the store, and a line that only prints the name: not told apart from a download.
            f"bash .github/scripts/mc_cp.sh ./x.tar.zst {key}",
            f"mc cp --quiet ./x.tar.zst {key}",
            'echo "$INTEGRATION_TESTS_ARCHIVE_S3_URI"',
            # Downloads that a reading of the copy's arguments would take for a copy into the store.
            'archive_url="${ENDPOINT}/${AI_INTEGRATION_TEST_ARCHIVE_S3_URI#s3://}"',
            f"aws s3 cp \"$INTEGRATION_TESTS_ARCHIVE_S3_URI\" ./x.tar.zst; mc cp ./log.txt {key}",
            'mc cp "$SOURCE" "./bin/${TEST_BINARY_OBJECT_KEY##*/}"',
            'mc cp ./x.tar.zst "$(mc cp $INTEGRATION_TESTS_ARCHIVE_S3_URI ./t && ./t)"',
            f"mc cp ./x.tar.zst {key} && mc cp {key} ./y.tar.zst",
        ):
            with self.subTest(command=command):
                self.assertEqual(len(self.problems(text=self.DOC.replace(download, command))), 1)

    def test_a_verification_an_if_can_skip_on_trunk_is_reported(self):
        download_if = "        if: inputs.mode == 'caller' && env.HAS_STORE == 'true'\n"
        for condition in (
            "github.ref == 'refs/heads/trunk'",
            "github.ref == 'refs/heads/trunk' && inputs.mode == 'caller'",
        ):
            with self.subTest(accepted=condition):
                self.assertEqual(self.problems(download_if=download_if, verify=self.verify(condition)), [])
        # An output is a reason to skip only when it is the download step's own.
        produced = "github.ref == 'refs/heads/trunk' && steps.fetch.outputs.path != ''"
        self.assertEqual(self.problems(download_if="        id: fetch\n" + download_if, verify=self.verify(produced)), [])
        for other in ("", "        id: other\n"):
            with self.subTest(download_id=other):
                self.assertEqual(len(self.problems(download_if=other + download_if, verify=self.verify(produced))), 1)
        for condition in (
            # No gate on trunk first.
            "inputs.mode == 'caller'",
            "inputs.mode == 'caller' && github.ref == 'refs/heads/trunk'",
            # A role step this job does not have: the condition is never true.
            "steps.ci-role.outputs.full == 'true'",
            # A condition the download does not have, an `env` value, and a way around the gate.
            "github.ref == 'refs/heads/trunk' && inputs.verify == 'true'",
            "github.ref == 'refs/heads/trunk' && env.HAS_STORE == 'true'",
            "github.ref == 'refs/heads/trunk' || inputs.mode == 'caller'",
            "github.ref != 'refs/heads/trunk'",
        ):
            with self.subTest(reported=condition):
                found = self.problems(download_if=download_if, verify=self.verify(condition))
                self.assertEqual(len(found), 1, found)
                self.assertIn("job `test` step `Verify` verifies a store download only", found[0])

    def test_the_verification_names_the_downloaded_file_and_stops_the_job(self):
        self.assertEqual(self.problems(verify=self.verify()), [])
        other = self.verify().replace("file: ./x.tar.zst", "file: ./README.md")
        found = self.problems(verify=other)
        self.assertEqual(len(found), 1, found)
        self.assertIn("its `file:` (`./README.md`) is not a file that step `Download` names", found[0])
        self.assertEqual(len(self.problems(verify=self.verify().replace("          file: ./x.tar.zst\n", ""))), 1)
        # A name that is only part of a word of the script is another file: of the local name, or of the key.
        for part in ("./x", "./x.tar", "x.tar.zst", "tar.zst"):
            with self.subTest(file=part):
                self.assertEqual(len(self.problems(verify=self.verify().replace("file: ./x.tar.zst", f"file: {part}"))), 1)
        # Two downloads and one verification: the first file would run unverified.
        second = (
            "      - name: Download another\n"
            "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/test_binaries/y.tar.zst\" ./y.tar.zst\n"
        )
        found = self.problems(between=second, verify=self.verify().replace("file: ./x.tar.zst", "file: ./y.tar.zst"))
        self.assertEqual(len(found), 1, found)
        self.assertIn("is not a file that step `Download` names", found[0])
        # A verification that cannot stop the job.
        for value in ("true", "${{ inputs.lenient }}"):
            with self.subTest(continue_on_error=value):
                lenient = self.verify().replace("        with:\n", f"        continue-on-error: {value}\n        with:\n")
                found = self.problems(verify=lenient)
                self.assertEqual(len(found), 1, found)
                self.assertIn("with `continue-on-error`", found[0])
        self.assertEqual(self.problems(verify=self.verify().replace("        with:\n", "        continue-on-error: false\n        with:\n")), [])
        run = "      - name: Run\n        run: cargo nextest run --archive-file ./x.tar.zst\n"
        self.assertIn(run, self.DOC)
        prepare = "      - name: Prepare\n        run: mkdir -p out\n"
        for condition in (
            "always()", "${{ !cancelled() }}", "failure() || success()", "inputs.mode == 'caller' && !cancelled()",
            "Always()", "${{ !Cancelled() }}", "${{ !success() }}", "${{ success() || inputs.force }}",
        ):
            # Right after the verification, and with a step between them.
            for before in ("", prepare):
                with self.subTest(run_if=condition, before=before):
                    regardless = self.DOC.replace(run, before + run.replace("        run:", f"        if: {condition}\n        run:"))
                    found = self.problems(text=regardless, verify=self.verify())
                    self.assertEqual(len(found), 1, found)
                    self.assertIn("step `Run` runs `if:", found[0])
                    self.assertIn("also when that verification failed", found[0])
        # A step that has to go on after another step's failure requires the verification's own success.
        identified = self.verify().replace("      - name: Verify\n", "      - name: Verify\n        id: verify\n")
        for condition, expected in (
            ("${{ !cancelled() && steps.verify.outcome == 'success' }}", 0),
            ("${{ !cancelled() && steps.other.outcome == 'success' }}", 1),
            ("${{ !cancelled() || steps.verify.outcome == 'success' }}", 1),
            ("${{ !cancelled() && steps.verify.outcome != 'failure' }}", 1),
            ("${{ !cancelled() && (steps.verify.outcome == 'success' || inputs.force) }}", 1),
            # Text around the braces makes the whole a string, which is true whatever the expression gives.
            ("${{ !cancelled() }} && steps.verify.outcome == 'success'", 1),
            ("${{ always() }} && ${{ steps.verify.outcome == 'success' }}", 1),
            # `success()` required is what every `if:` implies, and a function's name in a string is no call.
            ("${{ success() && inputs.mode == 'caller' }}", 0),
            ("success()", 0),
            ("env.MODE == 'Always()'", 0),
        ):
            with self.subTest(run_if=condition):
                gated = self.DOC.replace(run, run.replace("        run:", f"        if: {condition}\n        run:"))
                self.assertEqual(len(self.problems(text=gated, verify=identified)), expected)
        self.assertEqual(
            len(self.problems(text=self.DOC.replace(run, run.replace("        run:", "        if: ${{ !cancelled() && steps.verify.outcome == 'success' }}\n        run:")), verify=self.verify())),
            1,
        )
        self.assertEqual(
            len(self.problems(text=self.DOC.replace(run, run.replace("        run:", "        if: ${{ !cancelled() && steps.None.outcome == 'success' }}\n        run:")), verify=self.verify())),
            1,
        )

        # A later step that runs nothing of the job's own may report regardless, and a `run:` step may hold another condition.
        report = "      - name: Report\n        if: always()\n        uses: actions/upload-artifact@v7\n"
        self.assertEqual(self.problems(text=self.DOC + report, verify=self.verify()), [])
        self.assertEqual(self.problems(text=self.DOC.replace(run, run.replace("        run:", "        if: inputs.mode == 'caller'\n        run:")), verify=self.verify()), [])

    def test_a_condition_with_text_around_its_braces_requires_nothing(self):
        self.assertEqual(check_workflow_yaml._conjuncts("${{ a && b }}"), ["a", "b"])
        self.assertIsNone(check_workflow_yaml._conjuncts("${{ a }} && b"))
        self.assertIsNone(check_workflow_yaml._conjuncts("a && ${{ b }}"))
        # So such an `if:` keeps no download off trunk.
        for condition, expected in (
            ("${{ inputs.fast && github.ref != 'refs/heads/trunk' }}", 0),
            ("${{ inputs.fast }} && github.ref != 'refs/heads/trunk'", 1),
        ):
            with self.subTest(download_if=condition):
                self.assertEqual(len(self.problems(download_if=f"        if: {condition}\n")), expected)

    def test_a_download_after_a_line_that_ends_in_a_backslash_and_continues_nothing_is_a_download(self):
        one_line = '        run: bash .github/scripts/mc_cp.sh "spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst" ./x.tar.zst\n'
        for before in ("# the mirror of C:\\ci\\bin\\", "cd C:\\tools\\"):
            after_a_backslash = (
                f"        run: |\n          {before}\n"
                '          mc cp "spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst" ./x.tar.zst\n'
            )
            with self.subTest(before=before):
                text = self.DOC.replace(one_line, after_a_backslash)
                self.assertIn(before.replace("\\\\", "\\") + "\n", text)
                found = self.problems(text=text)
                self.assertEqual(len(found), 1, found)
                self.assertIn("step `Download` downloads from the CI object store", found[0])
                self.assertEqual(self.problems(text=text, verify=self.verify()), [])

    def test_a_download_written_over_continued_lines_is_a_download(self):
        one_line = '        run: bash .github/scripts/mc_cp.sh "spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst" ./x.tar.zst\n'
        self.assertIn(one_line, self.DOC)
        for first in ("mc cp", "bash .github/scripts/mc_cp.sh", "mc cp --quiet"):
            continued = (
                f"        run: |\n          {first} \\\n"
                '            "spice-minio/build/test_binaries/${CI_STORE_PREFIX?}x.tar.zst" \\\n            ./x.tar.zst\n'
            )
            with self.subTest(first=first):
                text = self.DOC.replace(one_line, continued)
                found = self.problems(text=text)
                self.assertEqual(len(found), 1, found)
                self.assertIn("step `Download` downloads from the CI object store", found[0])
                # The verification after it is found, and its file is still a word of the joined script.
                self.assertEqual(self.problems(text=text, verify=self.verify()), [])
                # A second download written that way is passed over like any other, and the verification after it counts.
                again = "      - name: Again\n" + continued
                self.assertEqual(self.problems(text=text, between=again, verify=self.verify()), [])

    def test_a_scheduled_jobs_second_suite_can_satisfy_this_rule_and_suite_visibility(self):
        """A scheduled job's later suite has to survive an earlier suite's failure, and not the verification's."""
        scheduled = self.DOC.replace("on: push\n", "on:\n  schedule:\n    - cron: '0 0 * * *'\n")
        self.assertNotEqual(scheduled, self.DOC)
        identified = self.verify().replace("      - name: Verify\n", "      - name: Verify\n        id: verify\n")

        def found(condition):
            gate = "" if condition is None else f"        if: {condition}\n"
            second = f"      - name: Second suite\n{gate}        run: cargo nextest run --archive-file ./x.tar.zst -E 'test(second)'\n"
            text = (scheduled + second).replace("{workflow}", "").replace("{permissions}", self.WRITE)
            text = text.replace("{download_if}", "").replace("{between}", "").replace("{verify}", identified)
            problems = check_workflow_yaml.check_workflow(text)
            return (
                len([p for p in problems if "also when that verification failed" in p]),
                len([p for p in problems if "lets an earlier suite's failure skip `Second suite`" in p]),
            )

        self.assertEqual(found(None), (0, 1))
        self.assertEqual(found("${{ !cancelled() }}"), (1, 0))
        self.assertEqual(found("${{ !cancelled() && steps.verify.outcome == 'success' }}"), (0, 0))

    TOOL = (
        "on: push\n{workflow}jobs:\n  bench:\n    runs-on: ubuntu-24.04\n{permissions}    steps:\n"
        "      - name: Build testoperator\n{condition}        uses: {action}\n{given}"
        "      - run: testoperator run bench\n"
    )

    def tool_problems(self, action="$/.github/actions/build-testoperator", given="", condition="", permissions=WRITE):
        text = self.TOOL.replace("{workflow}", "").replace("{permissions}", permissions).replace("{action}", action)
        return [p for p in check_workflow_yaml.check_workflow(text.replace("{given}", given).replace("{condition}", condition)) if "store" in p]

    def test_an_action_that_takes_its_tool_from_the_store_stays_off_trunk_for_a_write_token(self):
        for action in check_workflow_yaml.STORE_TOOL_ACTIONS:
            for given in ("", "        with:\n          install_to_system_path: 'true'\n", "        with:\n          download_from_minio: 'true'\n"):
                with self.subTest(action=action, given=given):
                    found = self.tool_problems(action=action, given=given)
                    self.assertEqual(len(found), 1, found)
                    self.assertIn(f"job `bench` step `Build testoperator` uses `{action}` with a token that can write", found[0])
            with self.subTest(action=action, case="kept off trunk"):
                self.assertEqual(self.tool_problems(action=action, condition="        if: github.ref != 'refs/heads/trunk'\n"), [])
                self.assertEqual(len(self.tool_problems(action=action, condition="        if: github.ref == 'refs/heads/trunk'\n")), 1)
            with self.subTest(action=action, case="a token that cannot write"):
                self.assertEqual(self.tool_problems(action=action, permissions=self.READ), [])
        # Its inputs that build the tool from the checkout are no answer: that build sets up the
        # shared compiler cache when it is given the store's endpoint.
        for action in check_workflow_yaml.STORE_TOOL_ACTIONS:
            for given in (
                "        with:\n          download_from_minio: ${{ github.ref != 'refs/heads/trunk' }}\n",
                "        with:\n          download_from_minio: 'false'\n",
                "        with:\n          force_rebuild: 'true'\n",
            ):
                with self.subTest(action=action, reported=given):
                    self.assertEqual(len(self.tool_problems(action=action, given=given)), 1)
        # The same action named another way.
        name = "build-testoperator"
        for spelling in (f"./.github/actions/{name}", f"spiceai/spiceai/.github/actions/{name}@trunk"):
            with self.subTest(spelling=spelling):
                self.assertEqual(len(self.tool_problems(action=spelling)), 1)
        # An action that reads no tool there, or verifies it, is not held.
        self.assertEqual(self.tool_problems(action=check_workflow_yaml.SETUP_SPICED), [])
        self.assertEqual(self.tool_problems(action="$/.github/actions/setup-rust"), [])

    def test_every_action_that_names_the_stores_binaries_is_one_the_rule_knows(self):
        actions = Path(__file__).resolve().parents[1] / "actions"
        texts = {path.parent.name: path.read_text() for path in actions.glob("*/action.yml")}
        # Named there: an action whose file holds a key of the artifacts or build bucket.
        named = {name for name, text in texts.items() if re.search(r"spice-minio/(?:build|artifacts)/", text)}
        through = set(named)
        while True:
            more = {
                name for name, text in texts.items()
                if name not in through and any(re.search(rf"uses:\s*\$/\.github/actions/{re.escape(n)}\s*$", text, re.M) for n in through)
            }
            if not more:
                break
            through |= more
        readers = {action.rsplit("/", 1)[1] for action in check_workflow_yaml.STORE_TOOL_ACTIONS}
        # setup-spiced verifies what it reads at trunk's keys; build-release-binaries only writes.
        self.assertEqual(through, readers | {"setup-spiced", "build-release-binaries"})
        self.assertNotRegex(texts["build-release-binaries"], r"\bmc\s+cp\s+(?:-\S+\s+)*[\"']?spice-minio/")
        spiced = yaml.safe_load(texts["setup-spiced"])["runs"]["steps"]
        verify = [step.get("if") for step in spiced if step.get("uses") == check_workflow_yaml.VERIFY_ACTION]
        self.assertEqual(verify, ["steps.locate.outputs.trunk == 'true' || inputs.verify == 'true'"])
        # None of the readers verifies; with the full CI roles each builds from the checkout.
        # Three also do when their inputs say so, and that build sets up the compiler cache.
        for name in readers:
            self.assertNotIn("verify-attestation", texts[name], name)
        for name in ("build-spicepod-validator", "build-spidapter", "build-testoperator"):
            self.assertIn(
                "if: inputs.download_from_minio == 'true' && inputs.force_rebuild != 'true' && env.CI_ROLE_FULL != 'true'\n",
                texts[name],
                name,
            )
            self.assertIn("uses: $/.github/actions/setup-sccache\n", texts[name], name)
        self.assertIn("      if: env.CI_ROLE_FULL != 'true'\n", texts["build-tool"])

        self.assertRegex(texts["setup-spicescript"], r"uses: \$/\.github/actions/build-tool\n")

    def test_a_full_role_job_compiles_its_tools_from_the_checkout_through_no_shared_cache(self):
        """The ground on which the rule leaves a CI role job that chooses its role by builds alone."""
        root = Path(__file__).resolve().parents[1]
        not_full = "env.CI_ROLE_FULL != 'true'"
        for name in ("build-spicepod-validator", "build-spidapter", "build-testoperator"):
            steps = yaml.safe_load((root / "actions" / name / "action.yml").read_text())["runs"]["steps"]
            # Whatever another run made is not taken with the full roles: the store's copy, the
            # Actions cache's, and what the compiler cache holds.
            from_elsewhere = [
                step for step in steps
                if "Download" in str(step.get("name"))
                or str(step.get("uses", "")).startswith("actions/cache/restore@")
                or check_workflow_yaml._local_action(step.get("uses")) in check_workflow_yaml.SHARED_BUILD_CACHES
            ]
            with self.subTest(action=name):
                self.assertEqual(
                    [str(step.get("uses", "run")).split("@")[0] for step in from_elsewhere],
                    ["run", "actions/cache/restore", "$/.github/actions/setup-sccache"],
                )
                for step in from_elsewhere:
                    self.assertTrue(check_workflow_yaml._requires(step.get("if", ""), not_full), (name, step.get("name"), step.get("if")))
        # build-tool compiles through the compiler cache only without the full roles and off trunk, with
        # credentials of its own for that cache alone.
        steps = yaml.safe_load((root / "actions" / "build-tool" / "action.yml").read_text())["runs"]["steps"]
        [cache] = [
            step for step in steps
            if check_workflow_yaml._local_action(step.get("uses")) in check_workflow_yaml.SHARED_BUILD_CACHES
        ]
        [exchange] = [step for step in steps if step.get("uses") == "$/.github/actions/rustfs-credentials"]
        for required in (not_full, "github.ref != 'refs/heads/trunk'", "env.SCCACHE_SETUP != 'true'"):
            self.assertTrue(check_workflow_yaml._requires(exchange["if"], required), (required, exchange["if"]))
        self.assertIs(exchange["continue-on-error"], True)
        self.assertEqual(exchange["with"], {
            "endpoint": "${{ inputs.minio_endpoint }}", "session-policy": "compiler-cache", "export-env": "false",
        })
        self.assertLess(steps.index(exchange), steps.index(cache))
        # Nor does the build see the OIDC request variables or the credentials setup-minio exports.
        [build] = [step for step in steps if step.get("name") == "Build"]
        self.assertIn("unset ACTIONS_ID_TOKEN_REQUEST_TOKEN ACTIONS_ID_TOKEN_REQUEST_URL\n", build["run"])
        self.assertIn("\nenv -u MC_HOST_spice-minio cargo build --locked ", build["run"])
        self.assertIn("MC_HOST_spice-minio", (root / "actions" / "setup-minio" / "action.yml").read_text())
        self.assertEqual(cache["if"], "steps.compiler-cache.outputs.session-token != ''")
        self.assertEqual(cache["with"], {
            "minio_endpoint": "${{ inputs.minio_endpoint }}",
            "minio_access_key": "${{ steps.compiler-cache.outputs.access-key-id }}",
            "minio_secret_key": "${{ steps.compiler-cache.outputs.secret-access-key }}",
            "minio_session_token": "${{ steps.compiler-cache.outputs.session-token }}",
        })
        self.assertNotIn("setup-sccache", (root / "actions" / "setup-spicescript" / "action.yml").read_text())
        # testoperator_run_schema_aws.yml's job has the full roles and a write token on trunk. The rule
        # leaves it alone on that ground alone: without it, its two tool builds are what it reports.
        document = yaml.safe_load((root / "workflows" / "testoperator_run_schema_aws.yml").read_text())
        job = document["jobs"]["run-schema"]
        self.assertTrue(check_workflow_yaml._chooses_a_role_for_builds_only(job))
        self.assertTrue(check_workflow_yaml._token_can_write_the_repository(job, document.get("permissions")))
        self.assertEqual(check_workflow_yaml.check_store_downloads_with_a_write_token(document), [])
        chooses = check_workflow_yaml._chooses_a_role_for_builds_only
        check_workflow_yaml._chooses_a_role_for_builds_only = lambda job: False
        try:
            reported = check_workflow_yaml.check_store_downloads_with_a_write_token(document)
        finally:
            check_workflow_yaml._chooses_a_role_for_builds_only = chooses
        self.assertEqual(len(reported), 2, reported)
        self.assertIn("job `run-schema` step `Build spicepod validator` uses `$/.github/actions/build-spicepod-validator`", reported[0])
        self.assertIn("job `run-schema` step `Build Testoperator` uses `$/.github/actions/build-testoperator`", reported[1])

    def test_a_ci_role_job_that_runs_an_image_is_held_like_any_other(self):
        # Such a job has the read-only role on every ref, so on trunk the build actions give
        # it the store's tools unverified: testoperator_run_cluster_bench_aws.yml's shape.
        tool = "      - name: Build Testoperator\n        uses: $/.github/actions/build-testoperator\n"
        with_images = CHOOSE + "          images: |\n            channel=${{ inputs.channel || 'nightly' }}\n"

        def found(choose, permissions):
            document = REUSABLE_CI_ROLE.replace("    permissions:\n      id-token: write\n", permissions, 1)
            self.assertNotEqual(document, REUSABLE_CI_ROLE)
            steps = choose + ASSUME.format(role=CHOSEN) + tool
            return [p for p in check_workflow_yaml.check_workflow(document.replace("{steps}", steps)) if "took from the CI object store" in p]

        write = "    permissions:\n      contents: write\n      id-token: write\n"
        read = "    permissions:\n      contents: read\n      id-token: write\n"
        reported = found(with_images, write)
        self.assertEqual(len(reported), 1, reported)
        self.assertIn("job `bench` step `Build Testoperator` uses", reported[0])
        self.assertEqual(found(with_images, read), [])
        # A job that chooses its role by builds alone has the full roles on trunk and builds the tool there.
        self.assertEqual(found(CHOOSE, write), [])
        # The cluster benchmark is such a job, and holds no token that can write the repository.
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "testoperator_run_cluster_bench_aws.yml"
        job = yaml.safe_load(workflow.read_text())["jobs"]["run-cluster-bench"]
        self.assertTrue((job["steps"][0].get("with") or {}).get("images"))
        self.assertEqual(job["permissions"], {"contents": "read", "packages": "read", "id-token": "write"})
        # Its caller grants the call the same, so the called job cannot get a write scope back alone.
        caller = yaml.safe_load(workflow.with_name("testoperator_run_cluster_bench.yml").read_text())["jobs"]["run-cluster-bench"]
        self.assertEqual(caller["uses"], "spiceai/spiceai/.github/workflows/testoperator_run_cluster_bench_aws.yml@trunk")
        self.assertEqual(caller["permissions"], job["permissions"])

    def test_a_ci_role_job_is_held_by_its_own_rule_alone(self):
        download = (
            "      - name: Download\n"
            "        run: bash .github/scripts/mc_cp.sh \"spice-minio/build/${CI_STORE_PREFIX?}x.tar.zst\" ./x.tar.zst\n"
        )
        document = REUSABLE_CI_ROLE.replace("      id-token: write\n", "      contents: write\n      id-token: write\n", 1)
        self.assertNotEqual(document, REUSABLE_CI_ROLE)
        self.assertEqual(document.count("    permissions:\n"), 1)
        found = [
            p for p in check_workflow_yaml.check_workflow(document.replace("{steps}", CHOOSE + ASSUME.format(role=CHOSEN) + download))
            if "downloads from the CI object store" in p
        ]
        self.assertEqual(len(found), 1, found)
        self.assertIn("so a full-role job would run a file", found[0])

    def test_the_github_tests_verify_the_callers_archive_on_trunk(self):
        # integration.yml's `test-github` hands its build's archive to integration_github.yml
        # through the store. On trunk that key is one any trunk run can write, and the job that runs
        # the archive holds `contents: write`, the organization App token and an OIDC token.
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        text = (workflows / "integration_github.yml").read_text()
        steps = yaml.safe_load(text)["jobs"]["integration"]["steps"]
        names = [step.get("name") for step in steps]
        download = names.index("Download the caller's test archive from local MinIO")
        verify = steps[download + 1]
        self.assertEqual(verify.get("uses"), check_workflow_yaml.VERIFY_ACTION)
        self.assertEqual(verify.get("if"), "github.ref == 'refs/heads/trunk' && inputs.integration == 'caller'")
        archive = "./integration_tests/github_integration_tests.tar.zst"
        self.assertEqual(
            verify.get("with"),
            {"file": archive, "signer-workflow": ".github/workflows/integration.yml", "source-commit": "${{ github.sha }}"},
        )
        # The file it verifies is the one the download writes and the one the tests run from.
        self.assertTrue(steps[download]["run"].rstrip().endswith(" " + archive))
        runs = [step["run"] for step in steps if "nextest run" in str(step.get("run", ""))]
        self.assertEqual(len(runs), 1)
        self.assertIn(f"--archive-file {archive}", runs[0])
        # Nothing between the verification and the run writes that file again on trunk: the
        # artifact fallback is the only later download, and `Name the archive` moves only its file.
        later = steps[download + 2 : names.index("Run every GitHub connector integration test")]
        writers = [s.get("name") for s in later if "integration_tests" in str(s.get("run", "")) + str(s.get("with", ""))]
        self.assertEqual(writers, ["Download the caller's test archive", "Name the archive"])
        self.assertEqual(later[0].get("if"), "inputs.integration == 'caller' && env.HAS_RUSTFS_ACCESS != 'true'")
        # The build attests that archive under the conditions it stores it at trunk's key.
        build = yaml.safe_load((workflows / "integration.yml").read_text())["jobs"]["build"]["steps"]
        attest = [s for s in build if str(s.get("uses", "")).startswith("actions/attest-build-provenance@")]
        self.assertEqual([s.get("with") for s in attest], [{"subject-path": "./integration_tests.tar.zst"}])
        self.assertTrue(check_workflow_yaml._requires(attest[0].get("if"), "env.CI_STORE_PREFIX == ''"))
        upload = build[build.index(attest[0]) + 1]
        self.assertIn("mc_cp.sh ./integration_tests.tar.zst ", upload["run"])
        # It attests the archive whenever it stores it there: the upload's conditions, on trunk's prefix.
        self.assertEqual(
            sorted(check_workflow_yaml._conjuncts(attest[0].get("if"))),
            sorted([*check_workflow_yaml._conjuncts(upload.get("if")), "env.CI_STORE_PREFIX == ''"]),
        )
        # Without the step the rule reports the download.
        start = text.index("      - name: Verify the caller's test archive's build attestation\n")
        end = text.index("      - name: Download the caller's test archive\n")
        removed = text[:start] + text[end:]
        found = [p for p in check_workflow_yaml.check_workflow(removed) if "store" in p]
        self.assertEqual(len(found), 1, found)
        self.assertIn(
            "job `integration` step `Download the caller's test archive from local MinIO` downloads from the CI object store",
            found[0],
        )
        self.assertEqual([p for p in check_workflow_yaml.check_workflow(text) if "store" in p], [])


class CheckShareOffTrunkTest(unittest.TestCase):
    DOC = (
        "on: push\njobs:\n  build:\n    runs-on: spiceai-macos\n    steps:\n"
        "      - name: Set up spiceio\n{cond}        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
        "      - run: cargo build\n"
    )

    ROLE = "      - uses: $/.github/actions/ci-role\n        id: ci-role\n{images}"

    def problems(self, cond, role=None):
        text = self.DOC.replace("{cond}", cond)
        if role is not None:
            text = text.replace("    steps:\n", "    steps:\n" + self.ROLE.replace("{images}", role), 1)
        return [p for p in check_workflow_yaml.check_workflow(text) if "macOS share" in p]

    def test_the_share_is_kept_off_trunk(self):
        for cond in ("", "        if: env.HAS_SPICEIO_SECRET == 'true'\n"):
            with self.subTest(cond=cond):
                self.assertEqual(len(self.problems(cond)), 1)
        for cond in ("        if: env.HAS_SPICEIO_SECRET == 'true' && github.ref != 'refs/heads/trunk'\n",
                     "        if: ${{ github.ref != 'refs/heads/trunk' && (runner.os == 'macOS' || false) }}\n"):
            with self.subTest(cond=cond):
                self.assertEqual(self.problems(cond), [])

    def test_the_guard_must_hold_whatever_else_the_condition_says(self):
        quoted = "steps.x.outputs.y == 'github.ref != ''refs/heads/trunk'''"
        for cond in ("        if: always() || github.ref != 'refs/heads/trunk'\n",
                     "        if: github.ref != 'refs/heads/trunk' || true\n",
                     "        if: (github.ref != 'refs/heads/trunk' || always())\n",
                     "        if: github.ref != 'refs/heads/trunk-x'\n",
                     f'        if: "{quoted}"\n'):
            with self.subTest(cond=cond):
                self.assertEqual(len(self.problems(cond)), 1)

    def test_a_role_choice_keeps_it_off_trunk_only_when_it_chooses_for_builds(self):
        cond = "        if: steps.ci-role.outputs.full != 'true'\n"
        self.assertEqual(len(self.problems(cond)), 1)
        self.assertEqual(self.problems(cond, role="        with:\n          builds: x\n"), [])
        self.assertEqual(len(self.problems(cond, role="        with:\n          images: x\n")), 1)
        other = self.DOC.replace("{cond}", cond).replace(
            "    steps:\n", "    steps:\n      - uses: $/.github/actions/ci-role\n        id: role\n", 1
        )
        self.assertEqual(len([p for p in check_workflow_yaml.check_workflow(other) if "macOS share" in p]), 1)


class CheckAppStoreCredentialsTest(unittest.TestCase):
    DOC = (
        "on: workflow_dispatch\njobs:\n  bench:\n    runs-on: ubuntu-24.04\n    steps:\n"
        "      - id: rustfs\n        uses: $/.github/actions/rustfs-credentials\n"
        "        with:\n          endpoint: e\n"
        "      - id: rustfs-app\n        uses: $/.github/actions/rustfs-credentials\n"
        "        with:\n          endpoint: e\n{policy}"
        "      - name: Run\n        env:\n"
        "          S3_KEY: ${{{{ steps.{key}.outputs.access-key-id }}}}\n"
        "          S3_SECRET: ${{{{ steps.rustfs-app.outputs.secret-access-key }}}}\n"
        "          S3_SESSION_TOKEN: ${{{{ steps.rustfs-app.outputs.session-token }}}}\n"
        "        run: testoperator run bench --system-adapter-stdio-cmd spidapter\n"
    )
    POLICY = "          session-policy: benchmark-data-read-only\n"

    def problems(self, policy="", key="rustfs-app"):
        text = self.DOC.format(policy=policy, key=key)
        return [p for p in check_workflow_yaml.check_workflow(text) if "runs spidapter" in p]

    def test_only_credentials_from_the_read_only_exchange_reach_the_app(self):
        self.assertEqual(self.problems(policy=self.POLICY), [])
        self.assertEqual(len(self.problems()), 3)
        (problem,) = self.problems(policy=self.POLICY, key="rustfs")
        self.assertIn("hands S3_KEY to a Spice Cloud app, but takes it from `${{ steps.rustfs.outputs.access-key-id }}`", problem)

    def test_credentials_from_anywhere_else_are_reported(self):
        text = self.DOC.format(policy=self.POLICY, key="rustfs-app").replace(
            "${{ steps.rustfs-app.outputs.secret-access-key }}", "${{ secrets.S3_SECRET }}")
        found = [p for p in check_workflow_yaml.check_workflow(text) if "runs spidapter" in p]
        self.assertEqual(len(found), 1)
        self.assertIn("S3_SECRET", found[0])

    def test_a_step_that_only_builds_spidapter_is_not_checked(self):
        text = ("on: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n"
                "      - run: cargo build -p spidapter && ./target/release/spidapter --version\n")
        self.assertEqual([p for p in check_workflow_yaml.check_workflow(text) if "runs spidapter" in p], [])

    def test_the_policy_file_must_be_the_read_only_policy(self):
        self.assertEqual(check_workflow_yaml.check_store_policies(Path(__file__).resolve().parents[1]), [])
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = Path(tmp)
            self.assertEqual(check_workflow_yaml.check_store_policies(github_dir), [])
            (github_dir / "workflows").mkdir()
            (github_dir / "workflows" / "bench.yml").write_text(self.DOC.format(policy=self.POLICY, key="rustfs-app"))
            self.assertIn("missing, and a workflow names it", check_workflow_yaml.check_store_policies(github_dir)[0])
            (github_dir / "store-policies").mkdir()
            policy = github_dir / "store-policies" / "benchmark-data-read-only.json"
            policy.write_text(check_workflow_yaml.READ_ONLY_POLICY_JSON + "\n")
            self.assertEqual(check_workflow_yaml.check_store_policies(github_dir), [])
            policy.write_text(check_workflow_yaml.READ_ONLY_POLICY_JSON.replace('"s3:GetObject"', '"s3:*"') + "\n")
            self.assertIn("is not the benchmark-data-read-only session policy",
                          check_workflow_yaml.check_store_policies(github_dir)[0])
            nas = github_dir / "store-policies" / "nas-bench-read-only.json"
            nas.write_text(check_workflow_yaml.NAS_READ_ONLY_POLICY_JSON.replace('"s3:GetObject"', '"s3:PutObject"') + "\n")
            self.assertIn("is not the nas-bench-read-only session policy",
                          check_workflow_yaml.check_store_policies(github_dir)[-1])

    def test_the_compiler_cache_policy_reaches_the_compiler_cache_alone(self):
        import json as _json

        policy = _json.loads(check_workflow_yaml.COMPILER_CACHE_POLICY_JSON)
        # Objects under `untrusted/` alone: not trunk's shared keys, and no other bucket.
        objects = {"s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"}
        for statement in policy["Statement"]:
            self.assertEqual(statement["Effect"], "Allow")
            if set(statement["Action"]) & objects:
                self.assertLessEqual(set(statement["Action"]), objects)
                self.assertEqual(statement["Resource"], ["arn:aws:s3:::sccache/untrusted/*"])
            else:
                self.assertEqual(set(statement["Action"]), {"s3:GetBucketLocation", "s3:ListBucket"})
                self.assertEqual(statement["Resource"], ["arn:aws:s3:::sccache"])
        actions = {a for s in policy["Statement"] for a in s["Action"]}
        self.assertLessEqual({"s3:GetObject", "s3:PutObject"}, actions)
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = Path(tmp)
            (github_dir / "workflows").mkdir()
            (github_dir / "workflows" / "build.yml").write_text(
                "on: push\njobs:\n  b:\n    runs-on: ubuntu-24.04\n    steps:\n"
                "      - uses: $/.github/actions/rustfs-credentials\n        with:\n          session-policy: compiler-cache\n")
            self.assertIn("compiler-cache.json: missing, and a workflow names it",
                          check_workflow_yaml.check_store_policies(github_dir)[0])
            (github_dir / "store-policies").mkdir()
            policy_file = github_dir / "store-policies" / "compiler-cache.json"
            policy_file.write_text(check_workflow_yaml.COMPILER_CACHE_POLICY_JSON + "\n")
            self.assertEqual(check_workflow_yaml.check_store_policies(github_dir), [])
            policy_file.write_text(check_workflow_yaml.COMPILER_CACHE_POLICY_JSON.replace("sccache/untrusted/*", "sccache/*") + "\n")
            self.assertIn("is not the compiler-cache session policy", check_workflow_yaml.check_store_policies(github_dir)[0])

    def test_the_nas_policy_only_reads(self):
        import json as _json

        policy = _json.loads(check_workflow_yaml.NAS_READ_ONLY_POLICY_JSON)
        actions = {a for s in policy["Statement"] for a in s["Action"]}
        self.assertEqual(actions, {"s3:GetBucketLocation", "s3:ListBucket", "s3:GetObject"})
        self.assertTrue(all(s["Effect"] == "Allow" for s in policy["Statement"]))
        self.assertLessEqual(len(check_workflow_yaml.NAS_READ_ONLY_POLICY_JSON), 2048)


class CheckMacWorkspaceTest(unittest.TestCase):
    def problems(self, runs_on, steps, matrix=""):
        text = (f"on: push\njobs:\n  j:\n    runs-on: {runs_on}\n{matrix}    steps:\n{steps}")
        return [p for p in check_workflow_yaml.check_workflow(text) if "self-hosted Mac and checks out" in p]

    CHECKOUT = "      - uses: actions/checkout@v7\n"
    CLEAN = "      - name: Empty\n        uses: $/.github/actions/clean-mac-workspace\n"

    def test_a_self_hosted_mac_job_empties_its_workspace_before_checking_out(self):
        self.assertEqual(len(self.problems("spiceai-macos", self.CHECKOUT)), 1)
        self.assertEqual(len(self.problems("spiceai-macos-large", self.CHECKOUT + self.CLEAN)), 1)
        self.assertEqual(self.problems("spiceai-macos", self.CLEAN + self.CHECKOUT), [])
        matrix = "    strategy:\n      matrix:\n        runner: [spiceai-dev-runners, spiceai-macos]\n"
        self.assertEqual(len(self.problems("${{ matrix.runner }}", self.CHECKOUT, matrix)), 1)

    def test_a_runner_an_expression_or_a_label_list_chooses_may_be_a_mac(self):
        for runner in ("${{ inputs.runner_type }}", "${{ matrix.target.runner }}", "[self-hosted, macOS, ARM64]", "self-hosted"):
            with self.subTest(runner=runner):
                self.assertEqual(len(self.problems(runner, self.CHECKOUT)), 1)
                self.assertEqual(self.problems(runner, self.CLEAN + self.CHECKOUT), [])

    def test_a_runs_on_mapping_is_read_by_its_labels_and_group(self):
        for runner in ("{labels: [self-hosted, macOS]}", "{labels: macOS}", "{group: anything}",
                       "{group: g, labels: [linux]}", "{labels: [spiceai-macos-large]}"):
            with self.subTest(runner=runner):
                self.assertEqual(len(self.problems(runner, self.CHECKOUT)), 1)
                self.assertEqual(self.problems(runner, self.CLEAN + self.CHECKOUT), [])
        self.assertEqual(self.problems("{labels: [ubuntu-24.04]}", self.CHECKOUT), [])

    def test_other_runners_need_nothing(self):
        for runner in ("ubuntu-24.04", "macos-14", "spiceai-dev-runners", "[ubuntu-24.04]"):
            with self.subTest(runner=runner):
                self.assertEqual(self.problems(runner, self.CHECKOUT), [])


class CheckMacStoreCredentialsTest(unittest.TestCase):
    DOC = (
        "on: workflow_dispatch\njobs:\n  nas:\n    runs-on: {runner}\n    steps:\n"
        "      - id: rustfs\n        uses: $/.github/actions/rustfs-credentials\n"
        "        with:\n          endpoint: e\n{policy}"
        "      - name: Build\n        uses: $/.github/actions/build-testoperator\n"
        "        with:\n          minio_access_key: ${{{{ steps.{key}.outputs.access-key-id }}}}\n"
    )

    def problems(self, runner="spiceai-macos", policy="          session-policy: nas-bench-read-only\n", key="rustfs"):
        text = self.DOC.format(runner=runner, policy=policy, key=key)
        return [p for p in check_workflow_yaml.check_workflow(text) if "self-hosted Mac" in p]

    def test_a_mac_job_takes_only_read_only_store_credentials(self):
        self.assertEqual(self.problems(), [])
        self.assertEqual(len(self.problems(policy="")), 1)
        self.assertEqual(len(self.problems(policy="          session-policy: something-else\n")), 1)
        self.assertIn("is not a read-only exchange's credential", self.problems(key="other")[0])
        self.assertEqual(self.problems(runner="spiceai-dev-runners", policy=""), [])

    def test_the_nas_workflow_passes(self):
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "testoperator_run_nas.yml"
        self.assertEqual([p for p in check_workflow_yaml.check_workflow(workflow.read_text()) if "self-hosted Mac" in p], [])

    def test_the_cluster_bench_passes(self):
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "testoperator_run_cluster_bench_aws.yml"
        found = [p for p in check_workflow_yaml.check_workflow(workflow.read_text()) if "runs spidapter" in p]
        self.assertEqual(found, [])
        self.assertEqual(len(check_workflow_yaml.READ_ONLY_POLICY_JSON), 486)


class CheckCiRoleCallsTest(unittest.TestCase):
    REUSABLE = yaml.safe_load(REUSABLE_CI_ROLE.replace("{steps}", CHOOSE + ASSUME.format(role=CHOSEN)))

    def caller(self, uses, with_="      runner_type: x\n"):
        return yaml.safe_load(
            "on:\n  workflow_dispatch:\njobs:\n  call:\n"
            f"    uses: {uses}\n" + ("    with:\n" + with_ if with_ else "")
        )

    def problems(self, workflows):
        return check_workflow_yaml.check_ci_role_calls(workflows)

    def test_a_call_at_trunk_is_accepted(self):
        calls = {"x_aws.yml": self.REUSABLE, "x.yml": self.caller("spiceai/spiceai/.github/workflows/x_aws.yml@trunk")}
        self.assertEqual(self.problems(calls), [])

    def test_a_call_at_any_other_ref_or_from_the_working_tree_is_reported(self):
        for uses in ("./.github/workflows/x_aws.yml", "spiceai/spiceai/.github/workflows/x_aws.yml@main"):
            with self.subTest(uses=uses):
                problems = self.problems({"x_aws.yml": self.REUSABLE, "x.yml": self.caller(uses)})
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("spiceai/spiceai/.github/workflows/x_aws.yml@trunk`", problems[0])

    def test_the_merge_queue_callers_use_their_local_file(self):
        local = {"integration_aws.yml": self.REUSABLE}
        ok = dict(local, **{"integration.yml": self.caller("./.github/workflows/integration_aws.yml")})
        self.assertEqual(self.problems(ok), [])
        at_trunk = dict(local, **{"integration.yml": self.caller("spiceai/spiceai/.github/workflows/integration_aws.yml@trunk")})
        problems = self.problems(at_trunk)
        self.assertEqual(len(problems), 1)
        self.assertIn("is a required merge-queue check", problems[0])

    def test_inputs_are_checked_against_the_called_file(self):
        uses = "spiceai/spiceai/.github/workflows/x_aws.yml@trunk"
        problems = self.problems({"x_aws.yml": self.REUSABLE, "x.yml": self.caller(uses, "      typo: y\n")})
        self.assertEqual(
            sorted(p.split(": ", 1)[1] for p in problems),
            ["job `call` does not pass `runner_type`, which x_aws.yml requires",
             "job `call` passes input `typo`, which x_aws.yml does not declare"],
        )

    def test_a_role_workflow_nothing_calls_is_reported(self):
        # Left behind when its caller's job went away, it still holds a role.
        problems = self.problems({"x_aws.yml": self.REUSABLE})
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("x_aws.yml assumes a CI AWS role and only a call can start it, but no workflow here calls it",
                      problems[0])
        # However its `on:` is written.
        for written in ("workflow_call", ["workflow_call"]):
            with self.subTest(on=written):
                document = yaml.safe_load(yaml.safe_dump(self.REUSABLE))
                document[True] = written
                self.assertEqual(len(self.problems({"x_aws.yml": document})), 1)
        # One that can also be started some other way is not.
        dispatchable = yaml.safe_load(yaml.safe_dump(self.REUSABLE))
        dispatchable[True]["workflow_dispatch"] = None
        self.assertEqual(self.problems({"x_aws.yml": dispatchable}), [])

    def test_a_call_at_trunk_to_a_missing_file_is_reported(self):
        problems = self.problems({"x.yml": self.caller("spiceai/spiceai/.github/workflows/gone.yml@trunk")})
        self.assertEqual(len(problems), 1)
        self.assertIn("there is no .github/workflows/gone.yml", problems[0])


class CheckReusableSecretsTest(unittest.TestCase):
    """A call to a reusable workflow passes every secret it reads (by name for a CI role one)."""

    NEEDED = ("CI_AWS_DYNAMODB_ROLE_ARN", "CI_AWS_PULL_REQUEST_ROLE_ARN")

    def role_workflow(self, declared=NEEDED, required=True):
        document = yaml.safe_load(REUSABLE_CI_ROLE.replace("{steps}", CHOOSE + ASSUME.format(role=CHOSEN)))
        call = document[True]["workflow_call"]
        if declared:
            call["secrets"] = {name: {"required": required} for name in declared}
        return document

    def caller(self, target="x_aws.yml", secrets=None):
        job = {"uses": f"spiceai/spiceai/.github/workflows/{target}@trunk", "with": {"runner_type": "x"}}
        if secrets is not None:
            job["secrets"] = secrets
        return {True: {"workflow_dispatch": None}, "jobs": {"call": job}}

    def by_name(self, names=NEEDED):
        return {name: f"${{{{ secrets.{name} }}}}" for name in names}

    def problems(self, workflows):
        return check_workflow_yaml.check_reusable_secrets(workflows)

    def test_a_call_that_passes_every_secret_by_name_is_accepted(self):
        workflows = {"x_aws.yml": self.role_workflow(), "x.yml": self.caller(secrets=self.by_name())}
        self.assertEqual(self.problems(workflows), [])

    def test_a_call_that_passes_no_secrets_is_reported_for_each(self):
        problems = self.problems({"x_aws.yml": self.role_workflow(), "x.yml": self.caller()})
        self.assertEqual(len(problems), 2, problems)
        self.assertIn("does not pass secret `CI_AWS_DYNAMODB_ROLE_ARN`, which x_aws.yml reads", problems[0])
        self.assertIn("would read as empty with no error", problems[0])

    def test_a_secret_read_but_not_declared_is_reported(self):
        workflows = {
            "x_aws.yml": self.role_workflow(declared=("CI_AWS_PULL_REQUEST_ROLE_ARN",)),
            "x.yml": self.caller(secrets=self.by_name()),
        }
        problems = self.problems(workflows)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("passes secret `CI_AWS_DYNAMODB_ROLE_ARN`, which x_aws.yml does not declare", problems[0])

    def test_a_ci_role_workflow_declares_each_secret_required(self):
        workflows = {"x_aws.yml": self.role_workflow(required=False), "x.yml": self.caller(secrets=self.by_name())}
        problems = self.problems(workflows)
        self.assertEqual(len(problems), 2, problems)
        self.assertIn("is not declared `required: true`", problems[0])

    def test_a_ci_role_workflow_gets_each_secret_under_its_own_name(self):
        swapped = self.by_name()
        swapped["CI_AWS_PULL_REQUEST_ROLE_ARN"] = "${{ secrets.CI_AWS_DYNAMODB_ROLE_ARN }}"
        problems = self.problems({"x_aws.yml": self.role_workflow(), "x.yml": self.caller(secrets=swapped)})
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("passes `CI_AWS_PULL_REQUEST_ROLE_ARN: ${{ secrets.CI_AWS_DYNAMODB_ROLE_ARN }}`", problems[0])

    def test_a_ci_role_workflow_never_inherits_every_secret(self):
        problems = self.problems({"x_aws.yml": self.role_workflow(), "x.yml": self.caller(secrets="inherit")})
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("passes `secrets: inherit` to the CI AWS role workflow x_aws.yml", problems[0])

    def test_another_reusable_workflow_may_inherit_but_not_go_without(self):
        other = yaml.safe_load(
            "on:\n  workflow_call:\njobs:\n  test:\n    runs-on: x\n    environment: ci\n"
            "    steps:\n      - run: echo \"$K\"\n        env:\n          K: ${{ secrets.SMB_PASSWORD }}\n"
        )
        inherit = self.caller("llms.yml", "inherit")
        self.assertEqual(self.problems({"llms.yml": other, "t.yml": inherit}), [])
        problems = self.problems({"llms.yml": other, "t.yml": self.caller("llms.yml")})
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("does not pass secret `SMB_PASSWORD`", problems[0])

    def test_the_repository_passes_every_secret(self):
        github_dir = Path(__file__).resolve().parents[1]
        self.assertEqual([f for f in check_workflow_yaml.check_definitions(github_dir) if "secret" in f], [])


class IntegrationAwsCallsTest(unittest.TestCase):
    """integration.yml calls integration_aws.yml once per job; each call must run only its own,
    or every call would run all three jobs side by side against the same AWS resources."""

    def test_each_call_runs_exactly_one_job(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        caller = yaml.safe_load((workflows / "integration.yml").read_text())
        called = yaml.safe_load((workflows / "integration_aws.yml").read_text())
        calls = {
            name: (job.get("with") or {}).get("job")
            for name, job in caller["jobs"].items()
            if str(job.get("uses", "")).endswith("integration_aws.yml")
        }
        self.assertEqual(calls, {name: name for name in calls})
        self.assertEqual(sorted(calls), sorted(called["jobs"]))
        for name, job in called["jobs"].items():
            self.assertEqual(job.get("if"), f"inputs.job == '{name}'", name)


class OwnPrefixSpicedReadTest(unittest.TestCase):
    """A spiced build is read where the ref that built it stored it, not under the reader's prefix."""

    def problems(self, script):
        text = (
            "name: Setup\ndescription: Sets up a thing\nruns:\n  using: composite\n  steps:\n"
            "    - name: Find\n      shell: bash\n      run: |\n"
            + "".join(f"        {line}\n" for line in script.splitlines())
        )
        return [p for p in check_workflow_yaml.check_action(text) if "own CI store prefix" in p]

    def test_a_read_under_the_readers_prefix_is_reported(self):
        for script in (
            'mc stat "spice-minio/artifacts/${CI_STORE_PREFIX}spiced/linux-x86_64/$h/spiced.tar.gz"',
            'mc cp "spice-minio/artifacts/$CI_STORE_PREFIX?spiced/x" ./spiced.tar.gz',
            "mc cp spice-minio/artifacts/${{ env.CI_STORE_PREFIX }}spiced/x .",
            'mc cp -q --limit-download=1M "spice-minio/artifacts/${CI_STORE_PREFIX:-}spiced/x" .',
            'mc ls "spice-minio/artifacts/${CI_STORE_PREFIX}spiced/linux-x86_64/"',
        ):
            with self.subTest(script=script):
                self.assertEqual(len(self.problems(script)), 1)

    def test_a_write_or_a_read_from_the_builds_ref_is_accepted(self):
        script = (
            'mc stat "spice-minio/artifacts/${SOURCE_PREFIX}spiced/linux-x86_64/$h/spiced.tar.gz"\n'
            'mc cp ./spiced.tar.gz "spice-minio/artifacts/${CI_STORE_PREFIX}spiced/linux-x86_64/$h/"\n'
            'mc cp -q ./spiced.tar.gz "spice-minio/artifacts/${CI_STORE_PREFIX}spiced/linux-x86_64/$h/"\n'
            '# not this: mc stat "spice-minio/artifacts/${CI_STORE_PREFIX}spiced/x"'
        )
        self.assertEqual(self.problems(script), [])

    def test_e1515817d5s_setup_spiced_is_reported(self):
        old = subprocess.run(
            ["git", "show", "e1515817d5:.github/actions/setup-spiced/action.yml"],
            cwd=Path(__file__).resolve().parents[2], capture_output=True, text=True,
        )
        if old.returncode != 0:
            self.skipTest("e1515817d5 is not in this clone")
        problems = [p for p in check_workflow_yaml.check_action(old.stdout) if "own CI store prefix" in p]
        self.assertEqual(len(problems), 2, problems)


class CheckActionExpansionsTest(unittest.TestCase):
    ACTION = """\
name: Setup
description: Sets up a thing
inputs:
  ref:
    description: The ref
runs:
  using: composite
  steps:
{steps}
"""

    def problems(self, steps):
        problems = check_workflow_yaml.check_action(self.ACTION.format(steps=steps))
        return [p for p in problems if "expands" in p]

    def test_an_input_in_an_action_script_is_reported(self):
        problems = self.problems("    - shell: bash\n      run: git fetch origin ${{ inputs.ref }}")
        self.assertEqual(len(problems), 1)
        self.assertIn("a caller's value", problems[0])

    def test_an_input_through_env_is_accepted(self):
        steps = (
            "    - shell: bash\n"
            "      env:\n"
            "        REF: ${{ inputs.ref }}\n"
            "      run: git fetch origin \"$REF\""
        )
        self.assertEqual(self.problems(steps), [])

    def test_the_repository_actions_are_clean(self):
        github_dir = Path(__file__).resolve().parent.parent
        for action in check_workflow_yaml.action_files(github_dir):
            with self.subTest(action=action.name):
                problems = [p for p in check_workflow_yaml.check_action(action.read_text()) if "expands" in p]
                self.assertEqual(problems, [])


class CheckSuiteVisibilityTest(unittest.TestCase):
    """#12625: a nightly's first failing suite skips every suite behind it."""

    def test_the_first_suite_needs_no_condition(self):
        """Nothing precedes it, so nothing can hide it."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(_nightly_with_suites(("Run A", ""))), []
        )

    def test_a_later_suite_with_no_condition_is_reported(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(("Run A", ""), ("Run B", ""))
            ),
            [_hidden("Run B")],
        )

    def test_a_later_suite_gated_only_on_a_secret_is_reported(self):
        """The shape the nightly actually had: a condition that `success()` still gates."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(("Run A", ""), ("Run B", "env.HAS_KEY == 'true'"))
            ),
            [_hidden("Run B")],
        )

    def test_every_hidden_suite_is_reported(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(("Run A", ""), ("Run B", ""), ("Run C", ""))
            ),
            [_hidden("Run B"), _hidden("Run C")],
        )

    def test_a_not_cancelled_guard_is_accepted(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(
                    ("Run A", ""),
                    ("Run B", "${{ !cancelled() && env.HAS_KEY == 'true' }}"),
                )
            ),
            [],
        )

    def test_an_always_guard_is_accepted(self):
        """Weaker than `!cancelled()` — it also survives cancellation — but sufficient."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(("Run A", ""), ("Run B", "${{ always() }}"))
            ),
            [],
        )

    def test_a_status_function_inside_a_quoted_literal_does_not_count(self):
        """Comparing against the text `'always()'` is not a call to it."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(
                    ("Run A", ""), ("Run B", "${{ env.MODE == 'always()' }}")
                )
            ),
            [_hidden("Run B")],
        )

    def test_a_real_status_function_beside_a_quoted_literal_is_accepted(self):
        """Dropping the literal must not take the genuine call out with it."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(
                    ("Run A", ""),
                    ("Run B", "${{ !cancelled() && env.MODE == 'always()' }}"),
                )
            ),
            [],
        )

    def test_a_pr_gate_is_left_alone(self):
        """Stopping at the first failure is the point of a gate; this only covers nightlies."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _nightly_with_suites(("Run A", ""), ("Run B", ""), trigger="dispatch")
            ),
            [],
        )

    def test_a_step_that_runs_no_suite_is_left_alone(self):
        """Setup and teardown steps are not results the run exists to report."""
        workflow = (
            "---\non:\n  schedule:\n    - cron: '0 0 * * *'\n\njobs:\n  nightly:\n"
            "    runs-on: ubuntu-24.04\n    steps:\n"
            "      - name: Run A\n        run: cargo nextest run -- suite\n"
            "      - name: Tidy up\n        run: rm -rf ./scratch\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [])

    def test_a_snapshot_push_behind_a_suite_is_reported(self):
        """The refresh is what a nightly exists to produce, so a red suite must not skip it."""
        workflow = (
            "---\non:\n  schedule:\n    - cron: '0 0 * * *'\n\njobs:\n  nightly:\n"
            "    runs-on: ubuntu-24.04\n    steps:\n"
            "      - name: Run A\n        run: cargo nextest run -- suite\n"
            "      - name: Push snapshots to branch\n"
            "        if: github.event_name == 'schedule'\n"
            "        uses: ./.github/actions/push-snap-changes\n"
        )
        self.assertEqual(
            check_workflow_yaml.check_workflow(workflow),
            [_hidden("Push snapshots to branch")],
        )

    def test_an_unnamed_suite_is_reported_by_position(self):
        workflow = (
            "---\non:\n  schedule:\n    - cron: '0 0 * * *'\n\njobs:\n  nightly:\n"
            "    runs-on: ubuntu-24.04\n    steps:\n"
            "      - run: cargo test --workspace\n"
            "      - run: cargo test -p spice\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [_hidden("step 2")])


def _workflow_with_conditions(job_if: str = "", step_if: str = "") -> str:
    """A one-step workflow, with each `if:` line omitted when passed empty."""
    return "".join(
        [
            "---\non:\n  workflow_dispatch:\n\njobs:\n  gate:\n    runs-on: ubuntu-24.04\n",
            f"    if: {job_if}\n" if job_if else "",
            "    steps:\n      - name: Run the checks\n        run: echo hello\n",
            f"        if: {step_if}\n" if step_if else "",
        ]
    )


class CheckConditionContextTest(unittest.TestCase):
    """#12396: an `if:` naming an unavailable context makes the file unschedulable."""

    def test_secrets_in_a_step_condition_is_reported_with_the_remedy(self):
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(step_if="${{ secrets.SPICE_SECRET_HF_TOKEN != '' }}")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("job `gate` step `Run the checks`", problems[0])
        self.assertIn("naming `secrets`", problems[0])
        self.assertIn("hoist the test into a job-level `env:`", problems[0])

    def test_secrets_in_a_job_condition_is_reported(self):
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(job_if="${{ secrets.A != '' }}")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("job `gate` has an `if:`", problems[0])

    def test_bracket_property_access_is_reported_like_dotted_access(self):
        """`secrets['A']` is the same unschedulable definition as `secrets.A`."""
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(job_if="${{ secrets['A'] != '' }}")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("naming `secrets`", problems[0])

    def test_bracket_access_in_a_step_condition_is_reported_with_the_remedy(self):
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(step_if="${{ secrets['SPICE_SECRET_HF_TOKEN'] != '' }}")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("job `gate` step `Run the checks`", problems[0])
        self.assertIn("hoist the test into a job-level `env:`", problems[0])

    def test_bracket_access_on_an_available_context_is_accepted(self):
        """The lookbehind must still keep `needs['x'].outputs` from reading as a use."""
        self.assertEqual(
            check_workflow_yaml.unavailable_contexts(
                "needs['setup'].outputs.matrix != ''",
                check_workflow_yaml.JOB_IF_CONTEXTS,
            ),
            [],
        )

    def test_a_context_name_inside_a_quoted_literal_is_not_a_reference(self):
        """A literal compared against is text, not property access on a context."""
        for condition in (
            "github.event.head_commit.message == 'env.READY'",
            "contains(github.ref, 'secrets.A')",
            "github.ref == 'matrix[0]'",
        ):
            with self.subTest(condition=condition):
                self.assertEqual(
                    check_workflow_yaml.unavailable_contexts(
                        condition, check_workflow_yaml.JOB_IF_CONTEXTS
                    ),
                    [],
                )

    def test_a_real_reference_beside_a_quoted_literal_is_still_reported(self):
        """Dropping literals must not swallow the reference next to them."""
        self.assertEqual(
            check_workflow_yaml.unavailable_contexts(
                "github.ref == 'env.READY' && secrets.A != ''",
                check_workflow_yaml.JOB_IF_CONTEXTS,
            ),
            ["secrets"],
        )

    def test_the_env_indirection_trunk_uses_is_accepted(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_with_conditions(step_if="env.HAS_HF_SECRET == 'true'")
            ),
            [],
        )

    def test_env_is_rejected_in_a_job_condition_but_allowed_in_a_step_condition(self):
        """A job's `if:` is evaluated before the job has an environment."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_with_conditions(step_if="env.READY == 'true'")
            ),
            [],
        )
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(job_if="env.READY == 'true'")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("naming `env`", problems[0])

    def test_steps_matrix_and_runner_are_rejected_in_a_job_condition(self):
        for context, condition in (
            ("steps", "steps.probe.outputs.ok == 'true'"),
            ("matrix", "matrix.target == 'linux'"),
            ("runner", "runner.os == 'macOS'"),
        ):
            with self.subTest(context=context):
                problems = check_workflow_yaml.check_workflow(
                    _workflow_with_conditions(job_if=condition)
                )
                self.assertEqual(len(problems), 1, problems)
                self.assertIn(f"naming `{context}`", problems[0])

    def test_contexts_every_condition_may_name_are_accepted(self):
        for condition in (
            "github.event_name == 'push'",
            "needs.build.result == 'success'",
            "inputs.run_all_tests == 'true'",
            "vars.FLAG == '1'",
        ):
            with self.subTest(condition=condition):
                self.assertEqual(
                    check_workflow_yaml.check_workflow(
                        _workflow_with_conditions(job_if=condition, step_if=condition)
                    ),
                    [],
                )

    def test_a_hyphenated_job_name_is_not_read_as_a_context(self):
        """`e2e_test_ci.yml` has exactly this: `needs.setup-model-matrix.outputs.matrix`."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_with_conditions(
                    job_if="${{ needs.setup-model-matrix.outputs.matrix != '[]' }}"
                )
            ),
            [],
        )

    def test_a_dotted_path_after_an_allowed_context_is_not_read_as_a_context(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_with_conditions(
                    step_if="github.event.pull_request.user.login == 'dependabot[bot]'"
                )
            ),
            [],
        )

    def test_every_unavailable_context_in_one_condition_is_named_once(self):
        problems = check_workflow_yaml.check_workflow(
            _workflow_with_conditions(job_if="env.A == 'x' && secrets.B != '' && env.C == 'y'")
        )
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("naming `env`, `secrets`", problems[0])

    def test_an_unknown_dotted_word_is_left_alone(self):
        """Only real GitHub context names are reported, so a stray string cannot fail CI."""
        self.assertEqual(
            check_workflow_yaml.unavailable_contexts(
                "contains(github.ref, 'refs/heads/release.candidate')",
                check_workflow_yaml.JOB_IF_CONTEXTS,
            ),
            [],
        )

    def test_a_condition_without_any_if_key_is_not_invented(self):
        self.assertEqual(check_workflow_yaml.check_workflow(_workflow_with_conditions()), [])

    def test_a_condition_with_text_around_its_braces_is_reported_wherever_it_is(self):
        """GitHub reads such an `if:` as a string that is not empty, so it is always true."""
        around = (
            "${{ inputs.fast }} && github.ref != 'refs/heads/trunk'",
            "github.ref != 'refs/heads/trunk' && ${{ inputs.fast }}",
            "${{ always() }} && ${{ inputs.fast }}",
            "'${{ !cancelled() }}' == 'true'",
            "it's ${{ always() }} here's",
        )
        for condition in around:
            quoted = '"' + condition + '"'
            for where, text in (
                ("job `gate` step `Run the checks`", _workflow_with_conditions(step_if=quoted)),
                ("job `gate`", _workflow_with_conditions(job_if=quoted)),
            ):
                with self.subTest(condition=condition, where=where):
                    problems = check_workflow_yaml.check_workflow(text)
                    self.assertEqual(len(problems), 1, problems)
                    self.assertIn(f"{where} has an `if:` with text around a `${{{{ }}}}` (`{condition}`)", problems[0])
            action = (
                "name: Set up thing\ndescription: d\n\nruns:\n  using: composite\n  steps:\n"
                f"    - name: Configure\n      shell: bash\n      if: {quoted}\n      run: echo hello\n"
            )
            with self.subTest(condition=condition, where="action"):
                problems = check_workflow_yaml.check_action(action)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("step `Configure` has an `if:` with text around", problems[0])
        for condition in ("${{ inputs.fast && github.ref != 'refs/heads/trunk' }}", "inputs.fast && always()", "${{ format('{0}', inputs.a) == 'x' }}"):
            with self.subTest(condition=condition):
                self.assertEqual(check_workflow_yaml.check_workflow(_workflow_with_conditions(step_if='"' + condition + '"')), [])

    def test_whitespace_outside_the_braces_of_a_condition_is_text_too(self):
        one = "${{ github.ref != 'refs/heads/trunk' }}"
        block = "\n          " + one
        for written, reported in (
            ("|" + block, True),  # a block scalar ends in a newline
            (">" + block, True),
            ('"' + one + ' "', True),
            ('" ' + one + '"', True),
            ('"' + one + '\\n"', True),
            # The first `}}` ends the expression, so the rest is text.
            ("\"${{ inputs.fast }} && github.ref != 'refs/heads/trunk' }}\"", True),
            ("|-" + block, False),
            (">-" + block, False),
            (one + "  # only on a branch", False),
            ("\"${{ inputs.note != '${{' && inputs.note != '}}' }}\"", False),
        ):
            for where, text in (
                ("job `gate` step `Run the checks`", _workflow_with_conditions(step_if=written)),
                ("job `gate`", _workflow_with_conditions(job_if=written)),
            ):
                with self.subTest(written=written, where=where):
                    problems = check_workflow_yaml.check_workflow(text)
                    self.assertEqual(len(problems), 1 if reported else 0, problems)
                    if reported:
                        self.assertIn(f"{where} has an `if:` with text around a `${{{{ }}}}` (`", problems[0])
            action = (
                "name: Set up thing\ndescription: d\n\nruns:\n  using: composite\n  steps:\n"
                f"    - name: Configure\n      shell: bash\n      run: echo hello\n      if: {written}\n"
            )
            with self.subTest(written=written, where="action"):
                self.assertEqual(len(check_workflow_yaml.check_action(action)), 1 if reported else 0)

    def test_secrets_in_a_composite_action_step_condition_is_reported(self):
        action = (
            "name: Set up thing\ndescription: d\n\nruns:\n  using: composite\n  steps:\n"
            "    - name: Configure\n      shell: bash\n      if: secrets.TOKEN != ''\n"
            "      run: echo hello\n"
        )
        problems = check_workflow_yaml.check_action(action)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("step `Configure`", problems[0])
        self.assertIn("naming `secrets`", problems[0])

    def test_an_expression_in_an_input_description_is_reported(self):
        # Every job that used install-spice failed in `Set up job` with "Unrecognized
        # named-value: 'runner'" when an input's description showed `${{ runner.temp }}`.
        action = VALID_ACTION.replace(
            "runs:",
            "inputs:\n  install-dir:\n    description: 'such as ${{ runner.temp }}/spice/bin'\nruns:",
            1,
        )
        problems = check_workflow_yaml.check_action(action)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("the description of input `install-dir` contains `${{`", problems[0])

    def test_expressions_in_output_values_are_allowed(self):
        action = VALID_ACTION.replace(
            "runs:",
            "outputs:\n  path:\n    description: 'Where it went'\n    value: ${{ steps.x.outputs.path }}\nruns:",
            1,
        )
        self.assertEqual(check_workflow_yaml.check_action(action), [])

    def test_a_composite_action_step_may_name_inputs_steps_and_runner(self):
        action = (
            "name: Set up thing\ndescription: d\n\nruns:\n  using: composite\n  steps:\n"
            "    - name: Configure\n      shell: bash\n"
            "      if: runner.os == 'macOS' && inputs.enabled == 'true' && "
            "steps.probe.outputs.ok == '1'\n      run: echo hello\n"
        )
        self.assertEqual(check_workflow_yaml.check_action(action), [])


def _workflow_running_the_runtime(
    command: str = "cargo nextest run --archive-file ./integration.tar.zst -- openai_test",
    prelude: str = "",
    with_cache_setup: bool = True,
) -> str:
    """A job that sets up the compiler cache and then runs the Spice runtime."""
    return "".join(
        [
            "---\non:\n  workflow_dispatch:\n\njobs:\n  test-models:\n",
            "    runs-on: spiceai-macos\n    steps:\n",
            (
                "      - name: Set up spiceio\n"
                "        if: github.ref != 'refs/heads/trunk'\n"
                "        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
                if with_cache_setup
                else ""
            ),
            "      - name: Run OpenAI integration test\n        run: |\n",
            f"          {prelude}\n" if prelude else "",
            f"          {command}\n",
        ]
    )


class CheckCacheEndpointIsolationTest(unittest.TestCase):
    """#12624: the cache's `AWS_ENDPOINT_URL` redirects the runtime's S3 traffic."""

    EXPECTED = (
        "job `test-models` step `Run OpenAI integration test` runs the Spice runtime after "
        "`spiceio/.github/actions/setup` has exported `AWS_ENDPOINT_URL`, which sends every "
        "`s3://` dataset to the compiler cache — start the step with `unset AWS_ENDPOINT_URL`"
    )

    def test_a_test_run_after_the_cache_setup_is_reported(self):
        """The shape trunk shipped on 2026-08-05, before the guard existed."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(_workflow_running_the_runtime()),
            [self.EXPECTED],
        )

    def test_dropping_the_endpoint_first_is_accepted(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(prelude="unset AWS_ENDPOINT_URL")
            ),
            [],
        )

    def test_a_spice_run_is_covered_too(self):
        """The CLI reads the same environment as the archived test binary."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(command="spice run &")
            ),
            [self.EXPECTED],
        )

    def test_a_job_without_the_cache_setup_is_left_alone(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(with_cache_setup=False)
            ),
            [],
        )

    def test_building_the_archive_still_gets_the_cache(self):
        """`nextest archive` compiles — that is exactly what the endpoint is for."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(
                    command="cargo nextest archive -p runtime --archive-file integration.tar.zst"
                )
            ),
            [],
        )

    def test_a_downloaded_test_binary_is_covered_too(self):
        """`integration_llms.yml` runs a binary it downloaded, with env prefixes."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(
                    command='CARGO_MANIFEST_DIR="${PWD}" ./integration_test/llms_integration_test'
                )
            ),
            [self.EXPECTED],
        )

    def test_the_variable_named_only_in_a_comment_does_not_count(self):
        """A mention is not a drop; the guard must read the command, not the prose."""
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(prelude="# unset AWS_ENDPOINT_URL one day")
            ),
            [self.EXPECTED],
        )

    def test_a_runtime_named_only_in_a_comment_is_not_an_invocation(self):
        """The converse false positive: prose about the command must not fail a step."""
        workflow = (
            "---\non:\n  workflow_dispatch:\n\njobs:\n  test-models:\n"
            "    runs-on: spiceai-macos\n    steps:\n"
            "      - name: Set up spiceio\n"
            "        if: github.ref != 'refs/heads/trunk'\n"
            "        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
            "      - name: Note\n        run: |\n"
            "          # cargo nextest run happens in the next job\n"
            "          echo noted\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [])

    def test_dropping_it_after_the_runtime_has_started_is_reported(self):
        """Order matters: the child process is already gone by then."""
        workflow = (
            "---\non:\n  workflow_dispatch:\n\njobs:\n  test-models:\n"
            "    runs-on: spiceai-macos\n    steps:\n"
            "      - name: Set up spiceio\n"
            "        if: github.ref != 'refs/heads/trunk'\n"
            "        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
            "      - name: Run OpenAI integration test\n        run: |\n"
            "          cargo nextest run -- openai_test\n"
            "          unset AWS_ENDPOINT_URL\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [self.EXPECTED])

    def test_a_drop_inside_a_conditional_is_reported(self):
        """Indented means it is inside an `if` or a function and may not run."""
        workflow = (
            "---\non:\n  workflow_dispatch:\n\njobs:\n  test-models:\n"
            "    runs-on: spiceai-macos\n    steps:\n"
            "      - name: Set up spiceio\n"
            "        if: github.ref != 'refs/heads/trunk'\n"
            "        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
            "      - name: Run OpenAI integration test\n        run: |\n"
            '          if [ "$CI" = "false" ]; then\n'
            "            unset AWS_ENDPOINT_URL\n"
            "          fi\n"
            "          cargo nextest run -- openai_test\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [self.EXPECTED])

    def test_unset_f_removes_a_function_not_the_variable(self):
        self.assertEqual(
            check_workflow_yaml.check_workflow(
                _workflow_running_the_runtime(prelude="unset -f AWS_ENDPOINT_URL")
            ),
            [self.EXPECTED],
        )

    def test_a_runtime_step_before_the_cache_setup_is_left_alone(self):
        """The export does not exist yet, so there is nothing to inherit."""
        workflow = (
            "---\non:\n  workflow_dispatch:\n\njobs:\n  test-models:\n"
            "    runs-on: spiceai-macos\n    steps:\n"
            "      - name: Run OpenAI integration test\n        run: |\n"
            "          cargo nextest run -- openai_test\n"
            "      - name: Set up spiceio\n"
            "        if: github.ref != 'refs/heads/trunk'\n"
            "        uses: spiceai/spiceio/.github/actions/setup@0870da5\n"
        )
        self.assertEqual(check_workflow_yaml.check_workflow(workflow), [])


class CheckActionTest(unittest.TestCase):
    def test_valid_action_has_no_problems(self):
        self.assertEqual(check_workflow_yaml.check_action(VALID_ACTION), [])

    def test_missing_runs_block_is_reported(self):
        problems = check_workflow_yaml.check_action("name: x\ndescription: y\n")
        self.assertEqual(problems, ["has no `runs:` block"])

    def test_invalid_yaml_is_reported(self):
        problems = check_workflow_yaml.check_action("runs:\n  using: composite\n bad\n")
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("is not valid YAML", problems[0])

    def test_an_action_is_not_required_to_declare_triggers_or_jobs(self):
        """A composite action legitimately has neither `on:` nor `jobs:`."""
        self.assertEqual(check_workflow_yaml.check_action(VALID_ACTION), [])
        self.assertNotEqual(check_workflow_yaml.check_workflow(VALID_ACTION), [])


class DiscoveryTest(unittest.TestCase):
    def _github_dir(self, tmp: str) -> Path:
        github_dir = Path(tmp) / ".github"
        (github_dir / "workflows").mkdir(parents=True)
        (github_dir / "actions" / "setup-make").mkdir(parents=True)
        (github_dir / "actions" / "notes").mkdir(parents=True)
        return github_dir

    def test_discovery_finds_workflows_and_actions_but_not_other_yaml(self):
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = self._github_dir(tmp)
            (github_dir / "workflows" / "pr.yml").write_text(VALID_WORKFLOW)
            (github_dir / "workflows" / "release.yaml").write_text(VALID_WORKFLOW)
            (github_dir / "workflows" / "notes.md").write_text("not yaml")
            (github_dir / "actions" / "setup-make" / "action.yml").write_text(VALID_ACTION)
            # A stray YAML file beside a composite action is not a definition.
            (github_dir / "actions" / "notes" / "data.yml").write_text("a: 1\n")

            self.assertEqual(
                [p.name for p in check_workflow_yaml.workflow_files(github_dir)],
                ["pr.yml", "release.yaml"],
            )
            self.assertEqual(
                [p.parent.name for p in check_workflow_yaml.action_files(github_dir)],
                ["setup-make"],
            )
            self.assertEqual(check_workflow_yaml.check_definitions(github_dir), [])

    def test_a_broken_workflow_is_reported_with_its_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = self._github_dir(tmp)
            (github_dir / "workflows" / "ok.yml").write_text(VALID_WORKFLOW)
            broken = github_dir / "workflows" / "broken.yml"
            broken.write_text(DEDENTED_BLOCK_SCALAR_WORKFLOW)

            failures = check_workflow_yaml.check_definitions(github_dir)
            self.assertEqual(len(failures), 1, failures)
            self.assertTrue(failures[0].startswith(f"{broken}: "), failures[0])

    def test_main_returns_1_for_a_broken_definition_and_0_when_clean(self):
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = self._github_dir(tmp)
            workflow = github_dir / "workflows" / "pr.yml"
            workflow.write_text(DEDENTED_BLOCK_SCALAR_WORKFLOW)
            self.assertEqual(
                check_workflow_yaml.main(["--github-dir", str(github_dir)]), 1
            )

            workflow.write_text(VALID_WORKFLOW)
            self.assertEqual(
                check_workflow_yaml.main(["--github-dir", str(github_dir)]), 0
            )

    def test_main_returns_2_when_it_finds_nothing_to_check(self):
        """An empty result means the path is wrong, not that the repo is clean."""
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = self._github_dir(tmp)
            self.assertEqual(
                check_workflow_yaml.main(["--github-dir", str(github_dir)]), 2
            )
            self.assertEqual(
                check_workflow_yaml.main(["--github-dir", str(Path(tmp) / "absent")]), 2
            )


class CheckDownloadExecutionTest(unittest.TestCase):
    WORKFLOW = """\
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - name: Install
        run: |
{script}
"""
    ACTION = """\
name: Setup
description: Sets up a thing
runs:
  using: composite
  steps:
    - name: Install
      shell: {shell}
      run: |
{script}
"""

    @staticmethod
    def _indent(script: str, by: int) -> str:
        return "\n".join(" " * by + line for line in script.splitlines())

    def workflow_problems(self, script):
        text = self.WORKFLOW.format(script=self._indent(script, 10))
        return [p for p in check_workflow_yaml.check_workflow(text) if "download as code" in p]

    def action_problems(self, script, shell="bash"):
        text = self.ACTION.format(shell=shell, script=self._indent(script, 8))
        return [p for p in check_workflow_yaml.check_action(text) if "download as code" in p]

    def test_a_download_piped_into_a_shell_is_reported(self):
        for script in (
            "curl -fsSL https://example.com/install.sh | sh",
            "curl -fsSL https://example.com/install.sh | sh -s -- -y",
            "wget -qO- https://example.com/install.sh | bash",
            "curl -fsSL https://example.com/install.sh | sudo -E bash -",
            'curl -sSL "https://example.com/install.sh" | /bin/bash',
            "curl -fsSL https://example.com/i | /usr/bin/env bash",
            "curl -fsSL https://example.com/i | env bash",
            "curl -fsSL https://example.com/i | sudo -u runner bash",
            'eval "$(curl -fsSL https://example.com/env.sh)"',
            "eval `curl -fsSL https://example.com/env.sh`",
            "curl -fsSL https://example.com/i | env -i bash",
            "curl -fsSL https://example.com/i | env FOO=1 bash",
            "curl -fsSL https://example.com/i |& bash",
            "bash <(curl -fsSL https://example.com/install.sh)",
            "source <(curl -fsSL https://example.com/env.sh)",
            'sh -c "$(curl -fsSL https://example.com/install.sh)"',
        ):
            with self.subTest(script=script):
                problems = self.workflow_problems(script)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("job `build` step `Install` runs a download as code", problems[0])
                self.assertIn("check it against a pinned SHA-256", problems[0])

    def test_the_unpinned_rustup_installers_are_reported_by_name(self):
        for script, shell in (
            ('curl --proto "=https" -fsSL https://sh.rustup.rs -o rustup.sh', "bash"),
            ('Invoke-WebRequest -Uri "https://win.rustup.rs" -OutFile "rustup-init.exe"', "pwsh"),
        ):
            with self.subTest(script=script):
                self.assertEqual(len(self.action_problems(script, shell)), 1)

    def test_powershell_running_a_download_is_reported(self):
        for script in (
            "iex ((New-Object System.Net.WebClient).DownloadString('https://example.com/install.ps1'))",
            "Invoke-WebRequest https://example.com/install.ps1 | Invoke-Expression",
            "irm https://example.com/install.ps1 | iex",
        ):
            with self.subTest(script=script):
                self.assertEqual(len(self.action_problems(script, "pwsh")), 1)

    def test_a_checked_download_and_other_pipes_are_accepted(self):
        script = (
            'curl -fsSL -o "$RUNNER_TEMP/get" https://example.com/install.sh\n'
            'echo "$SHA256  $RUNNER_TEMP/get" | sha256sum --check --status\n'
            'bash "$RUNNER_TEMP/get" --version 1\n'
            "/bin/bash < \"$RUNNER_TEMP/get\"\n"
            "curl -fsSL https://example.com/x.tar.gz | tar zxf - -C bin\n"
            "shasum -a 256 x | awk '{print $1}' | shellcheck -\n"
            "# Not this: curl https://example.com/install.sh | sh\n"
            'response=$(curl -sS "127.0.0.1:8090/v1/sql")\n'
            'flash <(curl -fsSL https://example.com/x)\n'
            "make lint || sh scripts/fallback.sh"
        )
        self.assertEqual(self.workflow_problems(script), [])
        self.assertEqual(self.action_problems(script), [])

    def test_a_shell_script_under_github_is_checked_too(self):
        with tempfile.TemporaryDirectory() as tmp:
            github_dir = Path(tmp) / ".github"
            (github_dir / "workflows").mkdir(parents=True)
            (github_dir / "workflows" / "pr.yml").write_text(VALID_WORKFLOW)
            script = github_dir / "scripts" / "install.sh"
            script.parent.mkdir()
            script.write_text("#!/usr/bin/env bash\n# curl x | sh in a comment is fine\ncurl -fsSL https://x | bash\n")
            failures = check_workflow_yaml.check_definitions(github_dir)
            self.assertEqual(len(failures), 1, failures)
            self.assertTrue(failures[0].startswith(f"{script}:3: runs a download as code"), failures[0])

    def test_the_repositorys_dockerfiles_are_checked_too(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            github_dir = root / ".github"
            (github_dir / "workflows").mkdir(parents=True)
            (github_dir / "workflows" / "pr.yml").write_text(VALID_WORKFLOW)
            (root / "Dockerfile-cuda").write_text(
                "FROM ubuntu\n# not this: curl x | sh\nRUN curl https://sh.rustup.rs -sSf | bash -s -- -y\n"
            )
            (root / "tools" / "x").mkdir(parents=True)
            (root / "tools" / "x" / "release.Dockerfile").write_text("FROM ubuntu\nRUN wget -qO- https://x | sh\n")
            (root / "tools" / "x" / "Dockerfile").write_text("FROM ubuntu\nRUN curl -fsSLo /tmp/x https://x\n")
            (root / "target" / "debug").mkdir(parents=True)
            (root / "target" / "debug" / "Dockerfile").write_text("RUN curl https://x | sh\n")
            (root / ".git" / "x").mkdir(parents=True)
            (root / ".git" / "x" / "Dockerfile").write_text("RUN curl https://x | sh\n")
            # Hidden directories and Containerfiles are checked too.
            (root / ".devcontainer").mkdir()
            (root / ".devcontainer" / "Dockerfile").write_text("FROM ubuntu\nRUN curl -fsSL https://x | bash\n")
            (root / "Containerfile").write_text("FROM ubuntu\nRUN curl -fsSL https://x | sh\n")
            (root / "tools" / "x" / "build.containerfile").write_text("FROM ubuntu\nRUN wget -qO- https://x | sh\n")
            (root / "Dockerfile.dev").write_text("FROM ubuntu\nRUN curl -fsSL https://x | sh -s -- -y\n")
            failures = check_workflow_yaml.check_definitions(github_dir)
            self.assertEqual(
                sorted(f.split(": runs a download as code")[0] for f in failures),
                sorted([
                    f"{root / 'Dockerfile-cuda'}:3",
                    f"{root / 'tools' / 'x' / 'release.Dockerfile'}:2",
                    f"{root / '.devcontainer' / 'Dockerfile'}:2",
                    f"{root / 'Containerfile'}:2",
                    f"{root / 'tools' / 'x' / 'build.containerfile'}:2",
                    f"{root / 'Dockerfile.dev'}:2",
                ]),
            )

    def test_the_repository_runs_no_download_as_code(self):
        github_dir = Path(__file__).resolve().parents[1]
        self.assertEqual(
            [f for f in check_workflow_yaml.check_definitions(github_dir) if "download as code" in f], []
        )


PINNED = "@sha256:" + "a" * 64


def _workflow_with_job(job_body: str, workflow_env: str = "") -> str:
    return (
        "on: workflow_dispatch\n" + workflow_env + "jobs:\n  test:\n    runs-on: ubuntu-24.04\n"
        + textwrap.indent(textwrap.dedent(job_body), "    ")
    )


def _workflow_running(script: str, step_env: str = "") -> str:
    step = "steps:\n  - name: Start it\n" + textwrap.indent(step_env, "    ") + "    run: |\n"
    return _workflow_with_job(step + textwrap.indent(textwrap.dedent(script), "      "))


def _image_problems(text: str) -> list[str]:
    return check_workflow_yaml.check_workflow(text)


def _workflow_with_service_image(image: str) -> str:
    job = {"runs-on": "ubuntu-24.04", "services": {"db": {"image": image}}, "steps": [{"run": "true"}]}
    return yaml.safe_dump({"on": "workflow_dispatch", "jobs": {"test": job}})


class CheckContainerImagesTest(unittest.TestCase):
    def test_a_service_image_by_tag_is_reported(self):
        problems = _image_problems(_workflow_with_job("services:\n  db:\n    image: postgres:16\nsteps:\n  - run: true\n"))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("service `db` runs `postgres:16`, which is not pinned by digest", problems[0])

    def test_a_service_image_pinned_by_digest_passes(self):
        for image in (f"postgres:16{PINNED}", f"ghcr.io/spiceai/x{PINNED}", ""):
            with self.subTest(image=image):
                self.assertEqual(_image_problems(_workflow_with_service_image(image)), [])

    def test_a_service_image_chosen_by_an_expression_is_read_through_its_literals(self):
        cases = {
            "${{ inputs.x && 'postgres:16' || '' }}": "`postgres:16`, which is not pinned",
            f"${{{{ inputs.x && 'postgres:16{PINNED}' || '' }}}}": None,
            "${{ inputs.x && format('postgres:{0}', inputs.v) || '' }}": "builds its image name with format()",
            "${{ matrix.image }}": "names its image only through an expression",
            f"${{{{ inputs.x && fromJSON('{{\"16\": \"postgres:16{PINNED}\"}}')[inputs.v || '16'] || '' }}}}": None,
            f"${{{{ fromJSON('{{\"16\": \"postgres:16{PINNED}\", \"17\": \"postgres:17\"}}')[inputs.v] }}}}": "`postgres:17`, which is not pinned",
        }
        for image, expected in cases.items():
            with self.subTest(image=image):
                problems = _image_problems(_workflow_with_service_image(image))
                if expected is None:
                    self.assertEqual(problems, [])
                else:
                    self.assertEqual(len(problems), 1, problems)
                    self.assertIn(expected, problems[0])

    def test_an_image_a_context_can_choose_is_reported_even_beside_a_pinned_literal(self):
        pinned = "postgres:16@sha256:" + "a" * 64
        for image, ok in ((f"${{{{ inputs.image || '{pinned}' }}}}", False),
                          (f"${{{{ inputs.on && '{pinned}' || inputs.image }}}}", False),
                          (f"${{{{ inputs.on && '{pinned}' || '' }}}}", True),
                          (f"${{{{ (inputs.on && '{pinned}') || '' }}}}", True)):
            with self.subTest(image=image):
                problems = _image_problems(_workflow_with_service_image(image))
                self.assertEqual(problems == [], ok, problems)
                if not ok:
                    self.assertIn("can take its image from `inputs.image`", problems[0])

    def test_docker_after_a_command_wrapper_is_read(self):
        for run in ("timeout 60 docker run --rm postgres:16 true", "env FOO=1 docker run postgres:16",
                    "sudo -E env A=b timeout -k 5 60 docker pull postgres:16", "nice -n 5 docker run postgres:16",
                    "sudo -u runner docker run postgres:16"):
            with self.subTest(run=run):
                problems = _image_problems(_workflow_with_job(f"steps:\n  - run: {run}\n"))
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("`postgres:16`, which is not pinned by digest", problems[0])

    def test_a_job_container_and_a_docker_step_are_read(self):
        problems = _image_problems(_workflow_with_job("container: node:20\nsteps:\n  - uses: docker://alpine:3.20\n"))
        self.assertEqual(len(problems), 2, problems)
        self.assertIn("container runs `node:20`", problems[0])
        self.assertIn("step `step 1` runs `alpine:3.20`", problems[1])
        text = _workflow_with_job(f"container:\n  image: node:20{PINNED}\nsteps:\n  - uses: docker://alpine:3.20{PINNED}\n")
        self.assertEqual(_image_problems(text), [])

    def test_the_image_of_docker_run_create_and_pull_is_read_past_their_options(self):
        scripts = [
            "docker run -d --name db -p 5432:5432 -e A=B --user 0:0 --shm-size=4g postgres:16 -c x=1",
            "docker run -dit --rm -v /a:/b postgres:16",
            "sudo docker pull --platform linux/amd64 postgres:16",
            "docker create --name db postgres:16",
            "docker container run --rm postgres:16",
            "docker image pull -q postgres:16",
            "if ! docker run -d \\\n  --name db \\\n  -p 1:2 \\\n  postgres:16 --flag; then\n  exit 1\nfi",
            "out=$(docker run --rm postgres:16 echo hi)",
            'id="$(docker run -d postgres:16)"',
            "true && docker run postgres:16",
        ]
        for script in scripts:
            with self.subTest(script=script):
                problems = _image_problems(_workflow_running(script))
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("runs `postgres:16`, which is not pinned by digest", problems[0])

    def test_docker_commands_that_start_no_image_and_text_that_only_names_one_pass(self):
        scripts = [
            "docker ps -a\ndocker exec db pg_isready\ndocker logs db\ndocker rm -f db",
            'echo "docker pull ghcr.io/spiceai/spiceai-dev:${IMAGE_TAG}" >> "$GITHUB_STEP_SUMMARY"',
            "# docker run postgres:16\ntrue",
            "docker run --rm localhost:5000/spiceai:dev-amd64 --version",
            f"docker run -d --restart=always --name registry registry:2.8.3{PINNED}",
        ]
        for script in scripts:
            with self.subTest(script=script):
                self.assertEqual(_image_problems(_workflow_running(script)), [])

    def test_an_image_in_a_variable_is_read_from_its_assignments_and_env(self):
        pinned_case = f"case \"$STORE\" in\n  a) image=minio{PINNED} ;;\n  b) image=rustfs/rustfs:1.0.1{PINNED} ;;\nesac\ndocker run -d \"$image\" server"
        self.assertEqual(_image_problems(_workflow_running(pinned_case)), [])
        one_unpinned = pinned_case.replace(f"rustfs/rustfs:1.0.1{PINNED}", "rustfs/rustfs:1.0.1")
        problems = _image_problems(_workflow_running(one_unpinned))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("`rustfs/rustfs:1.0.1`, which is not pinned", problems[0])
        self.assertEqual(_image_problems(_workflow_running('docker run -d "${IMAGE}"', f"env:\n  IMAGE: mysql:8.4{PINNED}\n")), [])
        problems = _image_problems(_workflow_running('docker run -d "${IMAGE}"', "env:\n  IMAGE: mysql:${{ inputs.version }}\n"))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("builds its image name around an expression", problems[0])
        problems = _image_problems(_workflow_running('docker run -d "$IMAGE"'))
        self.assertIn("the image in `$IMAGE`, which this check cannot resolve to a literal", problems[0])
        problems = _image_problems(_workflow_running('docker pull "${image}:${VERSION}"'))
        self.assertIn("built from shell variables", problems[0])

    def test_a_composite_action_script_is_read(self):
        action = "name: x\ndescription: x\nruns:\n  using: composite\n  steps:\n    - name: Start\n      shell: bash\n      run: docker run -d scylladb/scylla:2026.1.2 --smp 4\n"
        problems = check_workflow_yaml.check_action(action)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("step `Start` runs `scylladb/scylla:2026.1.2`, which is not pinned by digest", problems[0])

    def test_every_listed_source_version_has_a_pinned_image(self):
        """The PostgreSQL and MySQL lines test/source_versions.json lists are the versions the
        CH-benCH actions and the bench's postgres service accept, so each needs a pinned image."""
        root = Path(__file__).resolve().parents[2]
        listed = json.loads((root / "test/source_versions.json").read_text())
        places = {
            "postgres": [
                root / ".github/actions/setup-chbench-postgres/action.yml",
                root / ".github/workflows/testoperator_run_bench_aws.yml",
            ],
            "mysql": [root / ".github/actions/setup-chbench-mysql/action.yml"],
        }
        for source, paths in places.items():
            for version in (entry["version"] for entry in listed[source]["versions"]):
                for path in paths:
                    with self.subTest(source=source, version=version, path=path.name):
                        self.assertRegex(
                            path.read_text(),
                            rf"(?:{re.escape(version)}\) image=|\"{re.escape(version)}\":\"){source}:{re.escape(version)}@sha256:[0-9a-f]{{64}}",
                        )


class CheckHashedPythonInstallsTest(unittest.TestCase):
    """A job that holds a credential, and every composite action, installs only hashed requirements."""

    WORKFLOW = (
        "on:\n  push:\n{top}jobs:\n  j:\n    runs-on: ubuntu-24.04\n{job}    steps:\n"
        "      - name: Install\n        run: |\n          {run}\n"
    )

    def problems(self, run, job="", top=""):
        text = self.WORKFLOW.format(run=run, job=job, top=top)
        return [p for p in check_workflow_yaml.check_workflow(text) if "--require-hashes" in p]

    def test_an_unhashed_install_in_a_credentialed_job_is_reported(self):
        for job, why in (
            ("    environment: ci\n    permissions:\n      contents: read\n", "runs in the `ci` environment"),
            ("    environment: secret-free\n    permissions:\n      contents: write\n", "has `contents: write`"),
            ("    environment: secret-free\n    permissions:\n      id-token: write\n", "has `id-token: write`"),
            ("    environment: secret-free\n    permissions: write-all\n", "has `permissions: write-all`"),
            (
                "    environment: secret-free\n    permissions:\n      contents: read\n"
                "    env:\n      KEY: ${{ secrets.API_KEY }}\n",
                "reads a secret",
            ),
            ("    environment: secret-free\n", "has no job-level `permissions:`"),
        ):
            with self.subTest(job=job):
                (problem,) = self.problems("python -m pip install duckdb", job)
                self.assertIn("job `j` step `Install` runs `python -m pip install duckdb`", problem)
                self.assertIn(why, problem)

    def test_each_command_of_a_line_is_read(self):
        job = "    environment: ci\n    permissions:\n      contents: read\n"
        self.assertEqual(len(self.problems("pip install --require-hashes -r a.txt && pip3 install b", job)), 1)
        self.assertEqual(len(self.problems("pip install \\\n            b", job)), 1)
        self.assertEqual(self.problems("# pip install b", job), [])
        for run in ("pip -q install b", "python -m pip --disable-pip-version-check install b",
                    "pip3.12 install b", "pip install b  # --require-hashes",
                    "pip install --index-url=https://x/--require-hashes b",
                    "pip --index-url https://pypi.example/simple install b",
                    '"$RUNNER_TEMP/venv/bin/pip" install b', "'/opt/venv/bin/pip3' -q install b",
                    '"$RUNNER_TEMP/venv/bin/pip"\'\' install b', '"$v/bin/pip"\'\' -q install b',
                    "python -m pip ''install b", "pip -q'' install b", 'pi""p install b',
                    "FOO=' --require-\"\"hashes ' pip install -r a.txt"):
            with self.subTest(run=run):
                self.assertEqual(len(self.problems(run, job)), 1, run)
        self.assertEqual(
            len(self.problems("pip install b", "    permissions: read-all\n    env:\n      K: ${{ secrets.API_KEY }}\n")), 1
        )

    def test_a_hashed_install_or_a_read_only_job_is_accepted(self):
        self.assertEqual(
            self.problems("pip install --require-hashes --only-binary=:all: -r r.txt", "    environment: ci\n"), []
        )
        read_only = "    environment: secret-free\n    permissions:\n      contents: read\n"
        self.assertEqual(self.problems("pip install pyyaml", read_only), [])
        self.assertEqual(
            self.problems(
                "pip install pyyaml",
                "    environment: secret-free\n    env:\n      T: ${{ secrets.GITHUB_TOKEN }}\n",
                "permissions:\n  contents: read\n",
            ),
            [],
        )

    def test_a_composite_action_must_install_hashed_requirements(self):
        action = (
            "name: a\ndescription: d\nruns:\n  using: composite\n  steps:\n"
            "    - name: Install\n      shell: bash\n      run: {run}\n"
        )
        (problem,) = [
            p for p in check_workflow_yaml.check_action(action.format(run="pip install x")) if "--require-hashes" in p
        ]
        self.assertIn("step `Install` runs `pip install x`", problem)
        self.assertEqual(
            [
                p
                for p in check_workflow_yaml.check_action(action.format(run="pip install --require-hashes -r r.txt"))
                if "--require-hashes" in p
            ],
            [],
        )

    def test_the_schema_workflows_unhashed_install_was_reported(self):
        old = subprocess.run(
            ["git", "show", "b250c8199e:.github/workflows/generate_json_schema.yml"],
            capture_output=True,
            text=True,
            cwd=Path(__file__).resolve().parents[2],
        )
        if old.returncode != 0:
            self.skipTest("the commit before the change is not in this checkout")
        problems = [p for p in check_workflow_yaml.check_workflow(old.stdout) if "--require-hashes" in p]
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("`contents: write`", problems[0])


class RepositoryTest(unittest.TestCase):
    def test_merge_queue_builds_testoperator_once_on_macos(self):
        """The E2E smoke binary also checks that all testoperator features link."""
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        pr = yaml.safe_load((workflows / "pr.yml").read_text())
        e2e = yaml.safe_load((workflows / "e2e_test_ci.yml").read_text())
        # PyYAML reads the unquoted "on" key as True.
        self.assertEqual(pr[True]["merge_group"], e2e[True]["merge_group"])
        mac = e2e["jobs"]["build_macos"]
        self.assertEqual(mac["if"], "${{ needs.check_changes.outputs.relevant_changes == 'true' }}")
        self.assertFalse(mac.get("continue-on-error"))
        self.assertIn("build_macos", e2e["jobs"]["e2e-gate"]["needs"])

        def builds(job):
            return [
                (step, shlex.split(line))
                for step in job["steps"]
                for line in step.get("run", "").splitlines()
                if line.strip().startswith("cargo build ") and "testoperator" in line
            ]

        [(manual, dev_command)] = builds(pr["jobs"]["build-test"])
        self.assertEqual(dev_command, ["cargo", "build", "-p", "testoperator", "--all-features", "--locked"])
        self.assertEqual(
            manual["if"],
            "${{ github.event_name == 'workflow_dispatch' && needs.check_changes.outputs.relevant_changes == 'true' }}",
        )
        [(build, command)] = builds(mac)
        self.assertNotIn("if", build)
        self.assertFalse(build.get("continue-on-error"))
        self.assertEqual(
            command, ["cargo", "build", "--locked", "--release", "-p", "testoperator", "--all-features"]
        )

    def test_queue_transfer_requires_the_build_jobs_digest(self):
        import gzip
        import hashlib

        transfer = Path(__file__).resolve().parents[1] / "actions/queue-binaries/transfer.sh"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = b"queue runtime"
            digest = hashlib.sha256(data).hexdigest()
            prefix = "untrusted/42/refs/heads/gh-readonly-queue/trunk/pr-1/"
            obj = root / "artifacts" / prefix / "e2e/123/macOS" / digest / "spiced.gz"
            obj.parent.mkdir(parents=True)
            obj.write_bytes(gzip.compress(data))

            # Emulate the S3 endpoint in a local tree. Only an unsigned copy
            # from the exact run key can deliver the bytes to the digest check.
            aws = root / "aws"
            aws.write_text("""#!/bin/bash
set -eu
[[ "$AWS_RETRY_MODE" == standard && "$AWS_MAX_ATTEMPTS" == 4 ]] || exit 1
[[ -z "${AWS_PROFILE:-}${AWS_ACCESS_KEY_ID:-}${AWS_SECRET_ACCESS_KEY:-}${AWS_SESSION_TOKEN:-}" ]] || exit 1
[[ "$AWS_CONFIG_FILE" == /dev/null && "$AWS_SHARED_CREDENTIALS_FILE" == /dev/null ]] || exit 1
[[ "$1" == s3 && "$2" == cp && "$3" == "s3://$EXPECTED_KEY" ]] || exit 1
[[ "$5" == --endpoint-url && "$6" == "$ENDPOINT" && "$7" == --no-sign-request ]] || exit 1
cp "$EXPECTED_KEY" "$4"
""")
            aws.chmod(0o700)

            def fetch(**overrides):
                env = dict(os.environ, RUNNER_OS="macOS", GITHUB_EVENT_NAME="merge_group", GITHUB_RUN_ID="123",
                           CI_STORE_PREFIX=prefix, ENDPOINT="http://127.0.0.1:8333", GITHUB_ACTION_PATH=str(transfer.parent),
                           AWS_CLI=str(aws), EXPECTED_KEY=str(obj.relative_to(root)),
                           AWS_PROFILE="other", AWS_ACCESS_KEY_ID="other", AWS_SECRET_ACCESS_KEY="other",
                           AWS_SESSION_TOKEN="other",
                           RUNNER_TEMP=tmp, BINARIES="spiced", OPERATION="get", SPICED_SHA=digest)
                return subprocess.run(["/bin/bash", str(transfer)], cwd=root, env={**env, **overrides},
                                      text=True, capture_output=True, timeout=15)

            for override in ({"GITHUB_EVENT_NAME": "push"}, {"CI_STORE_PREFIX": ""},
                             {"OPERATION": "unknown"}, {"ENDPOINT": ""}, {"SPICED_SHA": ""},
                             {"ENDPOINT": "http://127.0.0.1:8333@remote"}):
                result = fetch(**override)
                self.assertNotEqual(result.returncode, 0, override)
                self.assertIn("::error::", result.stdout)
                self.assertFalse((root / "build/spiced").exists())
            result = fetch()
            self.assertEqual((result.returncode, (root / "build/spiced").read_bytes()), (0, data))
            result = fetch(AWS_CLI="/usr/bin/false")
            self.assertEqual(result.returncode, 1)
            self.assertEqual((root / "build/spiced").read_bytes(), data)
            obj.write_bytes(gzip.compress(b"replacement"))
            result = fetch()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("SHA-256 mismatch for spiced", result.stdout)
            self.assertEqual((root / "build/spiced").read_bytes(), data)

    def test_the_merge_queue_reaper_starts_with_every_merge_group(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        reaper = yaml.safe_load((workflows / "merge_queue_reaper.yml").read_text())
        # Exactly this: a `branches` filter would match the merge group's own branch.
        started_by = reaper[True]["workflow_run"]
        self.assertEqual(started_by, {"workflows": ["Workflow Environment Check"], "types": ["requested"]})
        # And a schedule, for what no new batch announces.
        self.assertEqual(reaper[True]["schedule"], [{"cron": "7,17,27,37,47,57 * * * *"}])
        # The workflow it names starts for every merge group of trunk and of the release branches,
        # whatever the group changes.
        [watched] = [w for w in (yaml.safe_load(f.read_text()) for f in sorted(workflows.glob("*.yml")))
                     if w.get("name") == started_by["workflows"][0]]
        merge_group = watched[True]["merge_group"] or {}
        self.assertEqual(set(merge_group) - {"branches", "types"}, set(), merge_group)
        bases = {"trunk", "release-*", "release/*"}
        self.assertEqual(bases - set(merge_group.get("branches", bases)), set())
        self.assertEqual(merge_group.get("types", ["checks_requested"]), ["checks_requested"])
        for job in watched["jobs"].values():
            self.assertNotIn("merge_group", str(job.get("if", "")), job.get("name"))
        # Only a merge group's run starts a pass, passes share one group, and nothing cancels one.
        reap = reaper["jobs"]["reap"]
        self.assertEqual(
            " ".join(reap["if"].split()),
            "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' || "
            "(github.event_name == 'workflow_run' && github.event.workflow_run.event == 'merge_group')",
        )
        self.assertEqual(reaper["concurrency"], {
            "group": "${{ github.workflow }}-${{ (github.event_name == 'schedule' "
                     "|| (github.event_name == 'workflow_dispatch' && !inputs.dry_run) "
                     "|| github.event.workflow_run.event == 'merge_group') && 'pass' "
                     "|| format('{0}-{1}', github.event_name, github.ref_name) }}",
            "cancel-in-progress": "${{ github.event_name == 'pull_request' || github.event_name == 'push' }}",
        })
        self.assertEqual(reap["permissions"], {"actions": "write", "contents": "read", "pull-requests": "read"})
        self.assertEqual(reap["environment"], "secret-free")
        [step] = [step for step in reap["steps"] if "run" in step]
        self.assertEqual(
            step["run"].strip(), "python .github/scripts/reap_superseded_merge_queue_runs.py --wait ${DRY_RUN}"
        )
        self.assertEqual(step["env"]["DRY_RUN"], "${{ inputs.dry_run && '--dry-run' || '' }}")

    # Any command of a tool that can compile, whichever one it is.
    BUILD_COMMAND = re.compile(r"(?:^|[\s;&|(`'\"/])(?:cargo|make|rustc|\$[({]?MAKE[)}]?)(?:[\s;&|)`'\"]|$)")

    def build_lines(self, step):
        lines = [re.sub(r'\becho\s+"[^"$`]*"', "", line).strip() for line in str(step.get("run", "")).splitlines()]
        return [i for i, line in enumerate(lines) if not line.startswith("#") and self.BUILD_COMMAND.search(line)]

    def test_build_lines_sees_every_way_to_start_a_compile(self):
        for line in ("cargo build", "cargo +stable test --no-run", "  env A=1 cargo rustc -p spice", "cargo \\", "make", "make -C . install",
                     "$(MAKE) install", "$MAKE install", "${MAKE} install", 'echo "x"; cargo check', 'echo "$(cargo build)"',
                     'echo "$(make)"', 'echo "`make`"', "cd x&&make&&cd ..", '"$HOME/.cargo/bin/cargo" build', "rustc x.rs"):
            self.assertEqual(self.build_lines({"run": "set -e\n" + line}), [1], line)
        for line in ("# cargo build", 'echo "run cargo build yourself"', 'cp "$HOME/.cargo/config" x', "makedir x", "cmake-version", "ls target"):
            self.assertEqual(self.build_lines({"run": line}), [], line)

    def test_merge_queue_binary_handoffs(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        jobs = yaml.safe_load((workflows / "e2e_test_ci.yml").read_text())["jobs"]
        live = yaml.safe_load((workflows / "integration_github.yml").read_text())["jobs"]
        for job in jobs.values():
            for step in job.get("steps", []):
                if step.get("uses") == "$/.github/actions/build-spiced":
                    self.assertEqual(step["with"]["upload_artifact"], "${{ github.event_name != 'merge_group' }}")
                if step.get("uses", "").startswith("actions/upload-artifact@"):
                    self.assertIn("github.event_name != 'merge_group'", step.get("if", ""), step["name"])

        def transfers(job):
            return [s for s in job["steps"] if s.get("uses") == "$/.github/actions/queue-binaries"]

        unset = "unset ACTIONS_ID_TOKEN_REQUEST_TOKEN ACTIONS_ID_TOKEN_REQUEST_URL"

        def unset_before(step):
            lines = [line.strip() for line in step["run"].splitlines()]
            self.assertIn(unset, lines, step["name"])
            self.assertLess(lines.index(unset), self.build_lines(step)[0], step["name"])

        for build in ("linux", "linux_cli"):
            push = jobs["build_" + build]
            self.assertNotIn("id-token", push.get("permissions", {}))
            self.assertTrue(check_workflow_yaml._requires(push["if"], "github.event_name != 'merge_group'"), push["if"])
            queue = jobs["queue_" + build]
            self.assertEqual(queue["permissions"], {"contents": "read", "id-token": "write"})
            self.assertEqual(queue["environment"], "secret-free")
            self.assertTrue(check_workflow_yaml._requires(queue["if"], "github.event_name == 'merge_group'"), queue["if"])
            self.assertEqual(queue["needs"], "check_changes")
            self.assertIn("queue_" + build, jobs["e2e-gate"]["needs"])
            self.assertEqual(queue["steps"], push["steps"])
            [publish] = transfers(queue)
            self.assertEqual(publish["with"]["operation"], "put")
            self.assertTrue(check_workflow_yaml._requires(publish["if"], "github.event_name == 'merge_group'"), publish["if"])
            # The queue copy compiles through the compiler cache, and runs every dependency's build
            # script: its store credentials reach the compiler cache alone, go to no step, and a
            # store that does not answer costs the cache and not the merge group. The push copy has
            # the same steps and no token, and each of these steps requires a merge group.
            steps = queue["steps"]
            [exchange] = [s for s in steps if s.get("uses") == "$/.github/actions/rustfs-credentials"]
            self.assertEqual(exchange["id"], "compiler-cache")
            self.assertEqual(exchange["if"], "github.event_name == 'merge_group' && vars.TEST_MINIO_ENDPOINT != ''")
            self.assertIs(exchange["continue-on-error"], True)
            self.assertEqual(exchange["with"], {
                "endpoint": "${{ vars.TEST_MINIO_ENDPOINT }}", "duration-seconds": "15600",
                "session-policy": "compiler-cache", "export-env": "false",
            })
            self.assertGreaterEqual(int(exchange["with"]["duration-seconds"]), queue["timeout-minutes"] * 60)
            # Room for a compile without the cache, cut by the step before the job's own bound.
            [compile_step] = [s for s in steps if s.get("id") == "build"]
            self.assertEqual(
                (compile_step["timeout-minutes"], queue["timeout-minutes"], push["timeout-minutes"]), (210, 260, 260)
            )
            [cache] = [s for s in steps if s.get("uses") == "$/.github/actions/setup-sccache"]
            self.assertEqual(cache["if"], "github.event_name == 'merge_group' && steps.compiler-cache.outcome == 'success'")
            self.assertEqual(cache["with"], {
                "minio_endpoint": "${{ vars.TEST_MINIO_ENDPOINT }}",
                "minio_access_key": "${{ steps.compiler-cache.outputs.access-key-id }}",
                "minio_secret_key": "${{ steps.compiler-cache.outputs.secret-access-key }}",
                "minio_session_token": "${{ steps.compiler-cache.outputs.session-token }}",
            })
            self.assertLess(steps.index(exchange), steps.index(cache))
            # Every step that compiles comes after the cache, and drops the token's request
            # variables before its first compile.
            compiles = [s for s in steps if self.build_lines(s)]
            self.assertEqual(len(compiles), 1, [s.get("name") for s in compiles])
            actions = [s for s in steps if s.get("uses") == "$/.github/actions/build-spiced"]
            self.assertEqual(len(actions), build == "linux")
            for step in compiles + actions:
                self.assertLess(steps.index(cache), steps.index(step), step.get("name"))
            for step in compiles:
                unset_before(step)
            self.assertFalse([s for s in steps if "rust-cache" in str(s.get("uses", ""))])
        action = yaml.safe_load((workflows.parent / "actions" / "build-spiced" / "action.yml").read_text())
        compiles = [s for s in action["runs"]["steps"] if self.build_lines(s)]
        self.assertEqual(len(compiles), 3, [s.get("name") for s in compiles])
        for step in compiles:
            unset_before(step)
            # Nothing pins the wrapper: each inherits what setup-sccache's pre-flight decided.
            self.assertNotIn("RUSTC_WRAPPER", step.get("env", {}))
        for name in ("test_openai_model", "test_cold_start_unkeyed_append", "test_spicescript",
                     "queue_gh_connector", "queue_cloud_connect", "gh_connector_live"):
            job = jobs[name]
            self.assertIn("queue_linux", job["needs"])
            self.assertIn(name, jobs["e2e-gate"]["needs"])
            if name != "queue_cloud_connect":
                self.assertIn("queue_linux_cli", job["needs"])
            src = job["with"] if name == "gh_connector_live" else transfers(job)[0]["with"]
            if name.startswith("queue_"):
                self.assertEqual(src["spiced"], "${{ env.QUEUE_SPICED }}")
                if name == "queue_gh_connector":
                    self.assertEqual(src["spice"], "${{ env.QUEUE_SPICE }}")
                src = {key.removeprefix("QUEUE_").lower(): value for key, value in job["env"].items()}
            self.assertEqual(src["spiced"], "${{ needs.queue_linux.outputs.spiced }}")
            if name != "queue_cloud_connect":
                self.assertEqual(src["spice"], "${{ needs.queue_linux_cli.outputs.spice }}")
        [smoke] = transfers(live["queue_live"])
        self.assertEqual(smoke["with"]["spiced"], "${{ inputs.spiced }}")
        self.assertEqual(smoke["with"]["spice"], "${{ inputs.spice }}")
        [put] = transfers(jobs["build_macos"])
        [get, cleanup] = transfers(jobs["test_macos"])
        self.assertEqual(cleanup["with"], {**get["with"], "operation": "delete"})
        self.assertEqual((put["with"]["operation"], get["with"]["operation"]), ("put", "get"))
        for binary in ("spiced", "spice", "testoperator"):
            self.assertEqual(get["with"][binary], "${{ needs.build_macos.outputs." + binary + " }}")

    def test_gemma_smoke_covers_both_model_endpoints(self):
        """A valid workflow can still drop a model or run only the offline suite."""
        root = Path(__file__).resolve().parents[2]
        workflow = yaml.safe_load((root / ".github/workflows/e2e_test_ci.yml").read_text())
        scenario = "test/spicescript/live/gemma.yaml"
        steps = workflow["jobs"]["test_macos"]["steps"]
        gemma = next((step for step in steps if step.get("id") == "gemma"), None)
        self.assertIsNotNone(gemma, f"The macOS E2E job must run {scenario}")
        self.assertFalse(gemma.get("continue-on-error"))
        self.assertEqual(gemma["if"], "${{ !cancelled() && steps.spicescript.outcome == 'success' }}")
        commands = gemma["run"].replace("\\\n", " ").splitlines()
        # Only this step has this shape. Check the invocation, not a path
        # printed by echo or a comment, and require the result check.
        program = "$RUNNER_TEMP/spicescript-bin/testoperator"
        self.assertEqual(shlex.split(commands[0]), ["chmod", "+x", program])
        run = shlex.split(commands[1])
        self.assertEqual(run[:2], [program, "script"])
        self.assertEqual(run[-1], scenario)
        self.assertIn("--require-all-env", run)
        self.assertFalse(any(arg.startswith(("--only-tag", "--exclude-tag")) for arg in run))
        result = next(line for line in commands[2:] if not line.strip().startswith("#"))
        self.assertTrue(result.startswith("jq -e "))
        script = yaml.safe_load((root / scenario).read_text())
        self.assertNotIn("manual", script.get("tags", []))
        self.assertTrue(any("query" in step for step in script["steps"]))
        requests = {
            step["http"]["path"]: step
            for step in script["steps"]
            if "http" in step
        }
        for endpoint, component, repo, pointer in [
            ("/v1/chat/completions", "models", "google/gemma-4-", "/choices/0/message/content"),
            ("/v1/embeddings", "embeddings", "google/embeddinggemma-2:", "/data/0/embedding/0"),
        ]:
            with self.subTest(endpoint=endpoint):
                model = script["spicepod"][component][0]
                request = requests[endpoint]
                self.assertEqual(request["http"]["method"], "POST")
                self.assertEqual(json.loads(request["http"]["body"])["model"], model["name"])
                self.assertEqual(request["expect"]["status"], 200)
                self.assertIn(repo, model["from"])
                checks = {item["pointer"]: item for item in request["expect"]["json"]}
                if component == "models":
                    self.assertEqual(checks[pointer]["matches"], r"^\s*703\s*$")
                    self.assertEqual(checks["/choices/0/finish_reason"]["equals"], "stop")
                else:
                    # Sentence Transformers, first component of the Tokyo document.
                    lower, upper = checks[pointer]["above"], checks[pointer]["below"]
                    self.assertLess(lower, 0.029026862)
                    self.assertGreater(upper, 0.029026862)
                    self.assertLessEqual(upper - lower, 4.01e-6)
                    self.assertEqual(checks["/data/0/embedding"]["length"], 768)

    def test_this_repositorys_definitions_are_all_well_formed(self):
        """Regression test for #12181: cargo_deny_advisories.yml must parse."""
        github_dir = Path(__file__).resolve().parents[1]
        self.assertEqual(check_workflow_yaml.check_definitions(github_dir), [])


if __name__ == "__main__":
    unittest.main()
