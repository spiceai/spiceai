"""Unit tests for check_nextest_config.py."""
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_nextest_config  # noqa: E402

# The config as it stood before #12336 was fixed: the convergence binaries carry
# `retries = 0` but no ceiling of their own, so they inherit the global 360s.
PRE_FIX_CONFIG = """\
[profile.default]
retries = { backoff = "exponential", count = 5, delay = "2s", max-delay = "30s", jitter = true }
slow-timeout = { period = "120s", terminate-after = 3 }

[test-groups]
cayenne-property-tests = { max-threads = 2 }

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^mutation_property_test::/)) | (binary_id(=cayenne::integration) & test(/^cdc_compaction_delete_race_test::/)) | (binary_id(=cayenne::integration) & test(/^maintained_aggregate_filter_test::/))'
test-group = 'cayenne-property-tests'
retries = 0
"""

# The ceilings for three Cayenne tests that sat inside the contention band of the
# global 360s: one unit test of the `cayenne` library named exactly, and two
# integration-test modules.
SMALL_TIER_TEST = (
    "provider::table::tests::small_tier_merge_runs_while_large_tier_merge_is_in_flight"
)
FILE_MODE_TEST = (
    "lookup_index_widening_test::file_mode_widened_keys_return_the_rows_of_an_unindexed_table"
)
SLOW_SIGN_OFF_TESTS = f"""
[[profile.default.overrides]]
filter = '(binary_id(=cayenne) & test(={SMALL_TIER_TEST}))'
slow-timeout = {{ period = "120s", terminate-after = 6 }}

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^lookup_index_widening_test::/))'
slow-timeout = {{ period = "120s", terminate-after = 7 }}

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^bulk_load_index_coverage_test::/))'
slow-timeout = {{ period = "120s", terminate-after = 5 }}
"""

# The ceiling for the Hugging Face NSQL test, one test of the
# `runtime-http::integration_models` binary named exactly.
HF_NSQL_TEST = "models::hf::nsql::huggingface_test_nsql"
HF_NSQL_OVERRIDE = f"""
[[profile.default.overrides]]
filter = '(binary_id(=runtime-http::integration_models) & test(={HF_NSQL_TEST}))'
slow-timeout = {{ period = "120s", terminate-after = 16 }}
"""

# The fix: the same overrides, plus an explicit ceiling for the slow binaries.
# `mutation_model_test` is split out at a lower ceiling, mirroring the real
# config: its baseline is a third of the others', so 960s already clears the
# required factor and the retries it keeps would pay for anything above that.
FIXED_CONFIG = PRE_FIX_CONFIG + """\
slow-timeout = { period = "120s", terminate-after = 12 }

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^partition_chunking_test::/))'
slow-timeout = { period = "120s", terminate-after = 12 }

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^mutation_model_test::/))'
slow-timeout = { period = "120s", terminate-after = 8 }

[[profile.default.overrides]]
filter = '(binary_id(=cayenne::integration) & test(/^result_correctness_vs_duckdb_test::/)) | (binary_id(=cayenne::integration) & test(/^result_correctness_vs_sqlite_test::/)) | (binary_id(=runtime-http::integration) & test(/^result_correctness::/))'
retries = 0
slow-timeout = { period = "120s", terminate-after = 12 }
""" + SLOW_SIGN_OFF_TESTS + HF_NSQL_OVERRIDE

# The ceiling sized against the 3.7x contention factor measured for #12336: high
# enough to clear every baseline at that factor, and still reached once the pool
# got busier (#12811). Only the 12s drop to 8 — `mutation_model_test` is already
# there, which is the point of it being separate.
UNDERSIZED_CONFIG = FIXED_CONFIG.replace("terminate-after = 12", "terminate-after = 8")


# The override that gives `retention_oom` a budget its step can hold: three
# attempts at the global 360s ceiling, plus startup, inside a 25-minute step.
RETENTION_OVERRIDE = """\

[[profile.default.overrides]]
filter = 'binary(=retention_oom)'
retries = { backoff = "exponential", count = 2, delay = "2s", max-delay = "30s", jitter = true }
"""

# The config as #12336's fix left it, before #13512: every ceiling right, and
# `retention_oom` still on the default six attempts.
PRE_13512_CONFIG = FIXED_CONFIG
FIXED_CONFIG += RETENTION_OVERRIDE
UNDERSIZED_CONFIG += RETENTION_OVERRIDE


def workflow_with_step_bound(minutes: int | None) -> str:
    """A cut-down integration_aws.yml whose retention step carries the given bound."""
    bound = f"        timeout-minutes: {minutes}\n" if minutes is not None else ""
    return (
        "jobs:\n"
        "  test-partitions:\n"
        "    timeout-minutes: 90\n"
        "    steps:\n"
        "      - name: Run integration test\n"
        "        timeout-minutes: 40\n"
        "        run: cargo nextest run\n"
        "      - name: Run retention OOM regression test\n"
        "        if: matrix.partition == 'count:1/3'\n"
        f"{bound}"
        "        run: cargo nextest run -E 'binary_id(=runtime::retention_oom)'\n"
        "      - name: Upload integration snapshots artifact\n"
        "        timeout-minutes: 10\n"
    )


def write(tmp: str, text: str, step_bound: int | None = 25, workflow: str | None = None) -> Path:
    """Write the config, and the workflow STEP_BUDGETS reads, under `tmp`.

    The config goes to `<tmp>/.config/nextest.toml` so the default repo-root
    derivation in `check_config` finds the workflow beside it.
    """
    root = Path(tmp)
    (root / ".config").mkdir(exist_ok=True)
    path = root / ".config" / "nextest.toml"
    path.write_text(text, encoding="utf-8")
    workflow_path = root / ".github" / "workflows" / "integration_aws.yml"
    workflow_path.parent.mkdir(parents=True, exist_ok=True)
    workflow_path.write_text(
        workflow if workflow is not None else workflow_with_step_bound(step_bound),
        encoding="utf-8",
    )
    return path


class DurationTest(unittest.TestCase):
    def test_parses_each_supported_unit(self):
        self.assertEqual(check_nextest_config.parse_duration("120s"), 120.0)
        self.assertEqual(check_nextest_config.parse_duration("2m"), 120.0)
        self.assertEqual(check_nextest_config.parse_duration("1h"), 3600.0)
        self.assertEqual(check_nextest_config.parse_duration("500ms"), 0.5)
        self.assertEqual(check_nextest_config.parse_duration("1.5m"), 90.0)

    def test_rejects_an_unparseable_duration(self):
        for text in ("120", "s", "", "120 s", "2days"):
            with self.assertRaises(ValueError):
                check_nextest_config.parse_duration(text)


class RetryCountTest(unittest.TestCase):
    def test_reads_a_table_and_a_bare_count(self):
        self.assertEqual(check_nextest_config.retry_count({"count": 5, "backoff": "exponential"}), 5)
        self.assertEqual(check_nextest_config.retry_count(3), 3)
        self.assertEqual(check_nextest_config.retry_count(None), 0)

    def test_rejects_a_count_it_cannot_read(self):
        for value in (True, {"backoff": "fixed"}, {"count": "5"}, "5", -1, {"count": -3}):
            with self.assertRaises(ValueError):
                check_nextest_config.retry_count(value)


class CeilingTest(unittest.TestCase):
    def test_period_times_terminate_after(self):
        self.assertEqual(
            check_nextest_config.ceiling_seconds({"period": "120s", "terminate-after": 8}), 960.0
        )

    def test_a_bare_duration_sets_no_ceiling(self):
        """Without `terminate-after` nextest only marks the test SLOW; it never kills it."""
        self.assertIsNone(check_nextest_config.ceiling_seconds("120s"))

    def test_a_period_without_terminate_after_sets_no_ceiling(self):
        self.assertIsNone(check_nextest_config.ceiling_seconds({"period": "120s"}))

    def test_nothing_configured_sets_no_ceiling(self):
        """A config with no slow-timeout at all cannot kill a test."""
        self.assertIsNone(check_nextest_config.ceiling_seconds(None))


class BinaryFilterTest(unittest.TestCase):
    def test_matches_each_disjunct(self):
        self.assertEqual(
            check_nextest_config.selectors_matched("binary(=a_test) | binary(=b_test)"),
            {"a_test", "b_test"},
        )

    def test_a_test_name_filter_matches_no_binary(self):
        """A `test(=…)` filter cannot be resolved to a binary, and must not be guessed at."""
        self.assertEqual(
            check_nextest_config.selectors_matched("test(=mysql::replication_e2e::foo)"), set()
        )

    def test_rejects_binary_filter_spellings_it_cannot_resolve(self):
        for expr in (
            "binary(~mutation)",
            "binary(/mutation.*/)",
            "binary-id(cayenne::foo)",
            # A module of a binary named without its package: cayenne and
            # runtime both have an `integration` binary, so this cannot be
            # resolved.
            "binary(=integration) & test(/^mutation_property_test::/)",
            "(binary_id(=cayenne::integration) & test(/mutation/))",
            "binary_id(=cayenne::integration)",
        ):
            with self.assertRaises(ValueError, msg=expr):
                check_nextest_config.selectors_matched(expr)

    def test_matches_a_module_of_a_binary(self):
        self.assertEqual(
            check_nextest_config.selectors_matched(
                "(binary_id(=cayenne::integration) & test(/^a_test::/))"
                " | (binary_id(=cayenne::integration) & test(/^b_test::/))"
                " | binary(=retention_oom)"
            ),
            {
                "cayenne::integration::a_test",
                "cayenne::integration::b_test",
                "retention_oom",
            },
        )

    def test_matches_one_test_of_a_library_or_an_integration_binary(self):
        self.assertEqual(
            check_nextest_config.selectors_matched(
                f"(binary_id(=cayenne) & test(={SMALL_TIER_TEST}))"
                " | (binary_id(=cayenne::integration) & test(=a_test::one))"
            ),
            {f"cayenne#{SMALL_TIER_TEST}", "cayenne::integration#a_test::one"},
        )

    def test_a_test_selector_matches_only_that_test(self):
        expr = f"(binary_id(=cayenne) & test(={SMALL_TIER_TEST}))"
        self.assertTrue(check_nextest_config.selected(f"cayenne#{SMALL_TIER_TEST}", expr))
        self.assertFalse(
            check_nextest_config.selected(f"cayenne#{SMALL_TIER_TEST}_sibling", expr)
        )
        # The same test path in another binary is a different test.
        self.assertFalse(
            check_nextest_config.selected(f"cayenne::integration#{SMALL_TIER_TEST}", expr)
        )
        # And it does not stand in for the library's other tests.
        self.assertFalse(check_nextest_config.selected("cayenne", expr))

    def test_a_test_key_is_selected_by_its_module_or_its_binary(self):
        """nextest applies a module or whole-binary override to every test in it."""
        key = "cayenne::integration#lookup_index_widening_test::file_mode"
        self.assertTrue(
            check_nextest_config.selected(
                key, "(binary_id(=cayenne::integration) & test(/^lookup_index_widening_test::/))"
            )
        )
        # A module whose name is a prefix of the test's module is a different module.
        self.assertFalse(
            check_nextest_config.selected(
                key, "(binary_id(=cayenne::integration) & test(/^lookup_index_widening::/))"
            )
        )
        # A module of a different binary with the same name does not match.
        self.assertFalse(
            check_nextest_config.selected(
                key, "(binary_id(=runtime::integration) & test(/^lookup_index_widening_test::/))"
            )
        )
        self.assertTrue(check_nextest_config.selected(key, "binary(=integration)"))
        self.assertTrue(check_nextest_config.selected(f"cayenne#{SMALL_TIER_TEST}", "binary(=cayenne)"))
        self.assertFalse(check_nextest_config.selected(f"cayenne#{SMALL_TIER_TEST}", "binary(=runtime)"))

    def test_refuses_operators_that_could_exclude_the_named_tests(self):
        """A negated or intersected term does not select its tests; refuse to read it so."""
        exact = f"(binary_id(=cayenne) & test(={SMALL_TIER_TEST}))"
        module = "(binary_id(=cayenne::integration) & test(/^a_test::/))"
        for expr in (
            f"not {exact}",
            f"!{exact}",
            f"{exact} & none()",
            f"{exact} and test(/x/)",
            f"all() - {module}",
            f"not {module}",
            "not binary(=retention_oom)",
        ):
            with self.subTest(expr=expr):
                with self.assertRaisesRegex(ValueError, "unsupported"):
                    check_nextest_config.selectors_matched(expr)

    def test_a_union_of_terms_is_still_read(self):
        """The negative case: unions, in every spelling nextest accepts, resolve."""
        exact = f"(binary_id(=cayenne) & test(={SMALL_TIER_TEST}))"
        module = "(binary_id(=cayenne::integration) & test(/^a_test::/))"
        for expr in (f"{exact} | {module}", f"{exact} or {module}", f"{exact} + {module}"):
            with self.subTest(expr=expr):
                self.assertEqual(
                    check_nextest_config.selectors_matched(expr),
                    {f"cayenne#{SMALL_TIER_TEST}", "cayenne::integration::a_test"},
                )
        # A filter on test names alone still resolves to no test set at all.
        self.assertEqual(check_nextest_config.selectors_matched("not test(/^github::/)"), set())

    def test_a_module_selector_does_not_match_the_whole_binary(self):
        """Selecting one module must not stand in for the binary, or its siblings."""
        matched = check_nextest_config.selectors_matched(
            "(binary_id(=cayenne::integration) & test(/^a_test::/))"
        )
        self.assertNotIn("integration", matched)
        self.assertNotIn("cayenne::integration::b_test", matched)


class ContainedInTest(unittest.TestCase):
    def test_an_exact_test_is_in_its_module_and_its_binary(self):
        exact = f"cayenne::integration#{FILE_MODE_TEST}"
        contained = check_nextest_config.contained_in
        self.assertTrue(contained(exact, "cayenne::integration::lookup_index_widening_test"))
        self.assertTrue(contained(exact, "integration"))
        self.assertTrue(contained(f"cayenne#{SMALL_TIER_TEST}", "cayenne"))

    def test_a_module_is_in_its_binary(self):
        contained = check_nextest_config.contained_in
        self.assertTrue(contained("cayenne::integration::lookup_index_widening_test", "integration"))

    def test_unrelated_and_identical_sets_are_not_contained(self):
        contained = check_nextest_config.contained_in
        module = "cayenne::integration::lookup_index_widening_test"
        # A same-prefix module, another binary, and the set itself.
        self.assertFalse(
            contained(
                "cayenne::integration#lookup_index_widening_test_extra::t",
                module,
            )
        )
        self.assertFalse(contained(f"runtime::integration#{FILE_MODE_TEST}", module))
        self.assertFalse(contained(module, module))
        self.assertFalse(contained(module, f"cayenne#{SMALL_TIER_TEST}"))


class ResolveTest(unittest.TestCase):
    def test_first_matching_override_wins_per_setting(self):
        """nextest evaluates precedence separately for each setting."""
        config = {
            "profile": {
                "default": {
                    "retries": 5,
                    "slow-timeout": {"period": "120s", "terminate-after": 3},
                    "overrides": [
                        {"filter": "binary(=a_test)", "retries": 0},
                        {
                            "filter": "binary(=a_test)",
                            "retries": 9,
                            "slow-timeout": {"period": "60s", "terminate-after": 2},
                        },
                    ],
                }
            }
        }
        self.assertEqual(check_nextest_config.resolve(config, "a_test", "retries"), 0)
        # The second block still supplies the setting the first one omits.
        self.assertEqual(
            check_nextest_config.resolve(config, "a_test", "slow-timeout"),
            {"period": "60s", "terminate-after": 2},
        )

    def test_a_whole_binary_override_applies_to_its_modules_in_order(self):
        """nextest takes the first override a test matches, and a module of a
        binary matches a filter that selects the whole binary."""
        module = "cayenne::integration::mutation_property_test"
        config = {
            "profile": {
                "default": {
                    "retries": 3,
                    "overrides": [
                        {"filter": "binary(=integration)", "retries": 5},
                        {
                            "filter": "(binary_id(=cayenne::integration) & test(/^mutation_property_test::/))",
                            "retries": 0,
                        },
                    ],
                }
            }
        }
        self.assertEqual(check_nextest_config.resolve(config, module, "retries"), 5)
        # With only the whole-binary override left, it alone has to count as an
        # override that supplies the setting.
        whole_binary_only = {
            "profile": {
                "default": {
                    "retries": 3,
                    "overrides": [{"filter": "binary(=integration)", "retries": 5}],
                }
            }
        }
        self.assertTrue(
            check_nextest_config.has_override_setting(whole_binary_only, module, "retries")
        )
        # A whole-binary filter for a different binary does not match.
        config["profile"]["default"]["overrides"][0]["filter"] = "binary(=retention_oom)"
        self.assertEqual(check_nextest_config.resolve(config, module, "retries"), 0)

    def test_falls_back_to_the_profile_default(self):
        config = {"profile": {"default": {"retries": 5, "overrides": []}}}
        self.assertEqual(check_nextest_config.resolve(config, "z_test", "retries"), 5)


class CheckConfigTest(unittest.TestCase):
    def test_the_pre_fix_config_is_rejected(self):
        """Regression test for #12336: this is the exact config that failed sign-off."""
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, PRE_FIX_CONFIG))
        self.assertTrue(problems)
        joined = "\n".join(problems)
        # The 360s ceiling is below every recorded baseline x 3.7.
        self.assertIn("mutation_property_test is killed after 360s", joined)
        self.assertIn("partition_chunking_test is killed after 360s", joined)
        # And retries = 0 on top of an inherited ceiling is the unrecoverable case.
        self.assertIn("inherits the global slow-timeout", joined)

    def test_the_fixed_config_is_accepted(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, FIXED_CONFIG)), [])

    def test_a_binary_keeps_the_ceiling_its_own_baseline_asks_for(self):
        """960s is enough for mutation_model_test, so the guard must not ask for more.

        Its 107.1s baseline needs 616s at 4.6 x 1.25, which the 960s in
        FIXED_CONFIG clears — while partition_chunking_test needs 1425s and so
        sits at 1440s. Without this, raising the whole block to match the
        slowest member would read as required rather than as a choice, and this
        binary keeps the default retries: every second above what it needs is
        spent once per attempt when a genuine hang is caught.
        """
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, FIXED_CONFIG))
        self.assertNotIn("mutation_model_test", "\n".join(problems))

    def test_rejects_the_lower_ceiling_for_a_binary_that_needs_more(self):
        """The split is per-baseline, not a licence to move any binary down to 960s.

        Demotes partition_chunking_test into the lower block — it needs 1425s, so
        960s no longer clears it. Its 1440s block has to go as well as its name
        joining the 960s one: nextest takes the first override a binary matches,
        which is what makes the earlier block win otherwise.
        """
        config = FIXED_CONFIG.replace(
            "[[profile.default.overrides]]\n"
            "filter = '(binary_id(=cayenne::integration) & test(/^partition_chunking_test::/))'\n"
            'slow-timeout = { period = "120s", terminate-after = 12 }\n\n',
            "",
        ).replace(
            "filter = '(binary_id(=cayenne::integration) & test(/^mutation_model_test::/))'",
            "filter = '(binary_id(=cayenne::integration) & test(/^mutation_model_test::/)) | (binary_id(=cayenne::integration) & test(/^partition_chunking_test::/))'",
        )
        self.assertNotIn("test(/^partition_chunking_test::/))'\nslow-timeout = { period = \"120s\", terminate-after = 12 }", config)
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertIn("partition_chunking_test is killed after 960s", "\n".join(problems))

    def test_rejects_a_ceiling_that_clears_the_baseline_but_not_contention(self):
        """600s clears the 247.9s baseline but not 247.9 x 4.6 x 1.25."""
        config = PRE_FIX_CONFIG.replace(
            'slow-timeout = { period = "120s", terminate-after = 3 }',
            'slow-timeout = { period = "120s", terminate-after = 5 }',
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertTrue(any("needs at least 1425s" in p for p in problems))

    def test_rejects_a_ceiling_sized_to_the_contention_measured_for_12336(self):
        """Regression test for #12811: 960s cleared 3.7x, and the pool reached 4.6x.

        A ceiling sized to the worst contention measured at the time is correct
        only until the pool gets busier. This is the config that was in the tree
        when a sign-off was hard-failed by a wall-clock kill on a diff that could
        not reach `crates/cayenne`, so the guard has to reject it — both for the
        binaries whose baseline it no longer clears at all, and because a ceiling
        with no headroom is one busy day from the same failure.
        """
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, UNDERSIZED_CONFIG))
        joined = "\n".join(problems)
        self.assertIn("mutation_property_test is killed after 960s", joined)
        self.assertIn("partition_chunking_test is killed after 960s", joined)
        # `retries = 0` and an explicit ceiling both survive the resizing, so the
        # rejection must be about the size alone and not about either of those.
        self.assertNotIn("no longer has retries = 0", joined)
        self.assertNotIn("inherits the global slow-timeout", joined)

    def test_the_headroom_is_what_rejects_a_ceiling_that_only_matches_the_measurement(self):
        """A ceiling at exactly baseline x factor still fails, by design.

        `CONTENTION_FACTOR` is the worst slowdown seen so far, not a bound, so
        matching it exactly is the sizing that keeps having to be redone (#12811).
        1200s clears every baseline x 4.6 in the 1440s Cayenne blocks and is still
        rejected for the widest of them.
        """
        config = FIXED_CONFIG.replace("terminate-after = 12", "terminate-after = 10")
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        widest = max(
            baseline
            for key, baseline in check_nextest_config.QUIET_BASELINE_SECONDS.items()
            if key.startswith("cayenne::integration::")
        )
        self.assertGreater(1200, widest * check_nextest_config.CONTENTION_FACTOR)
        self.assertTrue(any("partition_chunking_test is killed after 1200s" in p for p in problems))

    def test_rejects_the_global_ceiling_for_the_slow_sign_off_tests(self):
        """Without their overrides, all three are killed at 360s again."""
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(
                write(tmp, FIXED_CONFIG.replace(SLOW_SIGN_OFF_TESTS, ""))
            )
        self.assertEqual(len(problems), 3, problems)
        for needle in (
            f"cayenne#{SMALL_TIER_TEST} is killed after 360s",
            "lookup_index_widening_test is killed after 360s",
            "bulk_load_index_coverage_test is killed after 360s",
        ):
            self.assertTrue(any(needle in p for p in problems), (needle, problems))

    def test_rejects_the_global_ceiling_for_the_hf_nsql_test(self):
        """Without its override, the NSQL test is killed at 360s again."""
        without = FIXED_CONFIG.replace(HF_NSQL_OVERRIDE, "")
        self.assertNotEqual(without, FIXED_CONFIG)
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, without))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            f"runtime-http::integration_models#{HF_NSQL_TEST} is killed after 360s", problems[0]
        )

    def test_rejects_an_hf_nsql_ceiling_one_period_short(self):
        """1800s is short of 326.8 x 5.75 = 1879s, so 15 periods is rejected."""
        undersized = FIXED_CONFIG.replace(
            HF_NSQL_OVERRIDE, HF_NSQL_OVERRIDE.replace("terminate-after = 16", "terminate-after = 15")
        )
        self.assertNotEqual(undersized, FIXED_CONFIG)
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, undersized))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            f"runtime-http::integration_models#{HF_NSQL_TEST} is killed after 1800s", problems[0]
        )
        self.assertIn("needs at least 1879s", problems[0])

    def test_rejects_a_test_ceiling_one_period_short(self):
        """The exact-test ceiling is held to its own baseline: 600s < 122.5 x 5.75."""
        line = f"test(={SMALL_TIER_TEST}))'\nslow-timeout = {{ period = \"120s\", terminate-after = %d }}"
        undersized = FIXED_CONFIG.replace(line % 6, line % 5)
        self.assertNotEqual(undersized, FIXED_CONFIG)
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, undersized))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(f"cayenne#{SMALL_TIER_TEST} is killed after 600s", problems[0])

    def test_rejects_a_narrower_override_that_lowers_a_measured_test(self):
        """An exact test placed ahead of its measured module's override is held to it.

        nextest gives `file_mode_widened_keys…` the first override it matches, so
        a 120s exact-test override ahead of the module's 840s one kills the
        module's slowest test at 120s, while the module key still resolves to
        840s. The same holds for a module of a measured binary.
        """
        narrower = (
            "\n[[profile.default.overrides]]\n"
            f"filter = '(binary_id(=cayenne::integration) & test(={FILE_MODE_TEST}))'\n"
            'slow-timeout = { period = "120s", terminate-after = 1 }\n'
        )
        head, _, tail = FIXED_CONFIG.partition("[[profile.default.overrides]]")
        config = head + narrower.lstrip("\n") + "\n[[profile.default.overrides]]" + tail
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            f"cayenne::integration#{FILE_MODE_TEST} is killed after 120s", problems[0]
        )
        self.assertIn("the slowest test measured in the test set holding it", problems[0])
        self.assertIn("needs 140.9s", problems[0])

    def test_accepts_a_narrower_override_that_clears_its_set(self):
        """The negative case: a narrower override sized for the set passes."""
        narrower = (
            "\n[[profile.default.overrides]]\n"
            f"filter = '(binary_id(=cayenne::integration) & test(={FILE_MODE_TEST}))'\n"
            'slow-timeout = { period = "120s", terminate-after = 7 }\n'
        )
        head, _, tail = FIXED_CONFIG.partition("[[profile.default.overrides]]")
        config = head + narrower.lstrip("\n") + "\n[[profile.default.overrides]]" + tail
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, config)), [])

    def test_rejects_raising_the_global_ceiling_instead(self):
        """The tempting one-line 'fix' hides slowness across the whole workspace."""
        config = FIXED_CONFIG.replace(
            'slow-timeout = { period = "120s", terminate-after = 3 }',
            'slow-timeout = { period = "120s", terminate-after = 12 }',
            1,
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertTrue(any("global [profile.default] slow-timeout" in p for p in problems))

    def test_rejects_dropping_retries_zero(self):
        """Buying headroom by allowing retries would mask the races these tests exist to catch."""
        config = FIXED_CONFIG.replace("retries = 0", "retries = 3")
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertTrue(any("no longer has retries = 0" in p for p in problems))

    def test_rejects_dropping_a_module_from_the_parity_override(self):
        """Each zero-retry module is guarded on its own, not only through its block-mates.

        Deleting one clause from the shared filter leaves the others intact, so
        the module silently falls back to the default retries and a parity
        mismatch is retried until a run happens to pass.
        """
        config = FIXED_CONFIG.replace(
            " | (binary_id(=runtime-http::integration) & test(/^result_correctness::/))", ""
        )
        self.assertNotEqual(config, FIXED_CONFIG)
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertEqual(
            [p for p in problems if "no longer has retries = 0" in p],
            [
                "nextest.toml: runtime-http::integration::result_correctness no longer has "
                "retries = 0. These tests assert the accelerated table converges to a "
                "reference model; a retry that passes hides a real race instead of "
                "working around flakiness."
            ],
        )

    def test_rejects_removing_the_ceiling_from_a_zero_retry_binary(self):
        """A bare period cannot kill a test — including a genuinely hung one.

        Dropping `terminate-after` is the other way to make a timeout stop
        failing, and it satisfies the baseline check by removing the ceiling
        rather than sizing it. The convergence binaries must keep a real one.
        """
        config = FIXED_CONFIG.replace(
            'slow-timeout = { period = "120s", terminate-after = 12 }',
            'slow-timeout = "120s"',
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        never_terminates = [p for p in problems if "never terminates" in p]
        self.assertEqual(len(never_terminates), len(check_nextest_config.ZERO_RETRY_BINARIES))
        self.assertTrue(all("Set terminate-after" in p for p in never_terminates))

    def _with_override_first(self, override: str) -> str:
        head, _, tail = FIXED_CONFIG.partition("[[profile.default.overrides]]")
        return head + override.lstrip("\n") + "\n[[profile.default.overrides]]" + tail

    def test_rejects_an_exact_test_override_that_retries_a_zero_retry_test(self):
        """An exact test ahead of its zero-retry module's override is held to retries = 0.

        nextest gives the test the first override that sets `retries`, so a
        `retries = 1` exact-test override placed first retries that test while
        the module key still resolves to the module's `retries = 0`.
        """
        config = self._with_override_first(
            "[[profile.default.overrides]]\n"
            "filter = '(binary_id(=cayenne::integration) & "
            "test(=mutation_property_test::prop_concurrent_mixed_position_sqlite))'\n"
            "retries = 1\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            "cayenne::integration#mutation_property_test::prop_concurrent_mixed_position_sqlite "
            "no longer has retries = 0",
            problems[0],
        )

    def test_rejects_an_exact_test_override_that_drops_a_zero_retry_ceiling(self):
        """An exact test ahead of its zero-retry module's override keeps a real ceiling."""
        config = self._with_override_first(
            "[[profile.default.overrides]]\n"
            "filter = '(binary_id(=cayenne::integration) & "
            "test(=mutation_property_test::prop_concurrent_mixed_position_sqlite))'\n"
            'slow-timeout = "120s"\n'
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn(
            "cayenne::integration#mutation_property_test::prop_concurrent_mixed_position_sqlite "
            "has retries = 0 and a slow-timeout that never terminates",
            problems[0],
        )

    def test_accepts_an_exact_test_override_that_keeps_the_zero_retry_rules(self):
        """The negative case: an exact override with no retries and a real ceiling passes."""
        config = self._with_override_first(
            "[[profile.default.overrides]]\n"
            "filter = '(binary_id(=cayenne::integration) & "
            "test(=mutation_property_test::prop_concurrent_mixed_position_sqlite))'\n"
            "retries = 0\n"
            'slow-timeout = { period = "120s", terminate-after = 12 }\n'
        )
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, config)), [])

    def test_an_exact_test_outside_the_zero_retry_modules_may_retry(self):
        """The sibling that must not match: retries on a test of another module are allowed."""
        config = self._with_override_first(
            "[[profile.default.overrides]]\n"
            "filter = '(binary_id(=cayenne::integration) & "
            "test(=some_other_module::a_test))'\n"
            "retries = 2\n"
        )
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, config)), [])

    def test_reports_a_slow_timeout_missing_its_period(self):
        """A `terminate-after` with no `period` is a config problem, not a crash."""
        config = FIXED_CONFIG.replace(
            'slow-timeout = { period = "120s", terminate-after = 12 }',
            "slow-timeout = { terminate-after = 12 }",
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertTrue(any("no string period" in p for p in problems), problems)

    def test_reports_an_unresolvable_binary_filter(self):
        config = FIXED_CONFIG + """
[[profile.default.overrides]]
filter = 'binary(~mutation)'
retries = 0
"""
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config))
        self.assertTrue(any("unsupported binary filter spelling" in p for p in problems))

    def test_reports_malformed_toml(self):
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, "[profile.default\n"))
        self.assertTrue(any("does not parse as TOML" in p for p in problems))

    def test_reports_a_missing_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(Path(tmp) / "absent.toml")
        self.assertTrue(any("not found" in p for p in problems))


class MainTest(unittest.TestCase):
    def test_the_pre_13512_budget_is_rejected(self):
        # The default six attempts at 360s inside a 20-minute step: 36 minutes of
        # budget that the step could never hold, which is what timed the step out
        # fifteen times in the merge queue.
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(
                write(tmp, PRE_13512_CONFIG, step_bound=20)
            )
        self.assertTrue(any("retention_oom" in p and "no verdict" in p for p in problems), problems)
        (problem,) = [p for p in problems if "retention_oom" in p]
        self.assertIn("6 attempt(s) x 360s", problem)
        self.assertIn("20 min (1200s)", problem)

    def test_the_fixed_budget_fits_its_step(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, FIXED_CONFIG, step_bound=25)), [])

    def test_the_fixed_budget_does_not_fit_the_old_step_bound(self):
        # Three attempts x 360s + 240s startup = 1320s, over a 20-minute step: the
        # override alone is not enough, the step bound has to move with it.
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, FIXED_CONFIG, step_bound=20))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("1320s", problems[0])
        self.assertIn("3 attempt(s)", problems[0])

    def test_a_bare_retry_count_is_read(self):
        config = FIXED_CONFIG.replace(
            'retries = { backoff = "exponential", count = 2, delay = "2s", max-delay = "30s", jitter = true }',
            "retries = 2",
        )
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.check_config(write(tmp, config, step_bound=25)), [])

    def test_a_step_without_a_bound_is_reported(self):
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, FIXED_CONFIG, step_bound=None))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("has no timeout-minutes", problems[0])

    def test_a_renamed_step_is_reported_rather_than_skipped(self):
        workflow = workflow_with_step_bound(25).replace(
            "Run retention OOM regression test", "Run the retention OOM test"
        )
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, FIXED_CONFIG, workflow=workflow))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("not found in the workflow", problems[0])

    def test_a_missing_workflow_is_reported(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = write(tmp, FIXED_CONFIG)
            (Path(tmp) / ".github" / "workflows" / "integration_aws.yml").unlink()
            problems = check_nextest_config.check_config(path)
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("integration_aws.yml", problems[0])

    def test_a_budget_binary_without_a_ceiling_is_reported(self):
        config = FIXED_CONFIG + """\

[[profile.default.overrides]]
filter = 'binary(=retention_oom)'
slow-timeout = "120s"
"""
        with tempfile.TemporaryDirectory() as tmp:
            problems = check_nextest_config.check_config(write(tmp, config, step_bound=25))
        self.assertEqual(len(problems), 1, problems)
        self.assertIn("no slow-timeout ceiling", problems[0])

    def test_the_step_bound_is_read_from_the_named_step_only(self):
        # The neighbouring steps carry bounds of their own (40 and 10); the
        # scan must stop at the next step rather than read past it.
        self.assertEqual(
            check_nextest_config.step_timeout_minutes(
                workflow_with_step_bound(25), "Run retention OOM regression test"
            ),
            25,
        )
        self.assertIsNone(
            check_nextest_config.step_timeout_minutes(
                workflow_with_step_bound(None), "Run retention OOM regression test"
            )
        )

    def test_the_step_scan_stops_at_a_step_without_a_name(self):
        # The step after the target starts with `- uses:` rather than `- name:`,
        # and carries a bound of its own; the target has none.
        workflow = (
            "jobs:\n"
            "  test:\n"
            "    steps:\n"
            "      - name: Run retention OOM regression test\n"
            "        run: cargo nextest run\n"
            "      - uses: actions/upload-artifact@v4\n"
            "        timeout-minutes: 9\n"
        )
        self.assertIsNone(
            check_nextest_config.step_timeout_minutes(workflow, "Run retention OOM regression test")
        )

    def test_the_step_scan_stops_at_the_end_of_the_job(self):
        # The target is the last step; the next job's own bound is not its.
        workflow = (
            "jobs:\n"
            "  test:\n"
            "    steps:\n"
            "      - name: Run retention OOM regression test\n"
            "        run: cargo nextest run\n"
            "  aggregate:\n"
            "    timeout-minutes: 5\n"
            "    steps:\n"
            "      - run: true\n"
        )
        self.assertIsNone(
            check_nextest_config.step_timeout_minutes(workflow, "Run retention OOM regression test")
        )

    def test_a_nested_timeout_minutes_is_not_the_steps_bound(self):
        workflow = (
            "jobs:\n"
            "  test:\n"
            "    steps:\n"
            "      - name: Run retention OOM regression test\n"
            "        uses: some/action@v1\n"
            "        with:\n"
            "          timeout-minutes: 11\n"
            "        timeout-minutes: 25\n"
        )
        self.assertEqual(
            check_nextest_config.step_timeout_minutes(workflow, "Run retention OOM regression test"),
            25,
        )

    def test_a_duplicated_step_name_is_refused(self):
        workflow = workflow_with_step_bound(25) + (
            "  other:\n"
            "    steps:\n"
            "      - name: Run retention OOM regression test\n"
            "        timeout-minutes: 5\n"
        )
        with self.assertRaises(ValueError):
            check_nextest_config.step_timeout_minutes(workflow, "Run retention OOM regression test")

    def test_exit_codes(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(check_nextest_config.main(["--config", str(write(tmp, FIXED_CONFIG))]), 0)
            self.assertEqual(
                check_nextest_config.main(["--config", str(write(tmp, PRE_FIX_CONFIG))]), 1
            )


class RepositoryTest(unittest.TestCase):
    def test_the_guard_workflow_triggers_on_every_step_budget_workflow(self):
        # The guard reads each STEP_BUDGETS workflow, so a change to one of them
        # alone — a step's timeout-minutes going back down — has to run it. A
        # budget whose workflow is missing from the trigger paths is a check that
        # cannot fire when it matters.
        guard = (
            Path(__file__).resolve().parents[1] / "workflows" / "nextest_config_check.yml"
        ).read_text(encoding="utf-8")
        # Each trigger's own `paths:` list, so a workflow listed twice under one
        # trigger and not at all under the other cannot pass.
        triggers = {
            name: block
            for name, block in re.findall(
                r"^  (pull_request|push):\n((?:    .*\n|\n)*)", guard, re.M
            )
        }
        self.assertEqual(set(triggers), {"pull_request", "push"}, guard)
        # ...and only the `paths:` list inside it, not `paths-ignore:` or
        # `branches:`, which would carry the same spelling and mean the opposite.
        path_lists = {}
        for trigger, block in triggers.items():
            match = re.search(r"^    paths:\n((?:      .*\n)*)", block, re.M)
            self.assertIsNotNone(match, f"{trigger} has no paths: list:\n{block}")
            path_lists[trigger] = match.group(1)
        for binary, (workflow, _step) in check_nextest_config.STEP_BUDGETS.items():
            for trigger, paths in sorted(path_lists.items()):
                with self.subTest(binary=binary, trigger=trigger):
                    self.assertEqual(
                        paths.count(f"      - '{workflow}'\n"),
                        1,
                        f"{workflow} must be listed exactly once under the {trigger} "
                        "path filter of nextest_config_check.yml",
                    )

    def test_this_repositorys_nextest_config_holds(self):
        """Regression test for #12336 / #12434 against the real .config/nextest.toml."""
        config_path = Path(__file__).resolve().parents[2] / ".config" / "nextest.toml"
        self.assertEqual(check_nextest_config.check_config(config_path), [])


if __name__ == "__main__":
    unittest.main()
