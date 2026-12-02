from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from jobs.crontab import imp_lineage_edge as job
from shared.lineage.materialization_sqlite import SQLiteMaterializationStore
from shared.lineage.scoped_coverage import observe_run
from tests.fixtures.lineage.phase8_coverage_profiles import COVERAGE_PROFILE_SOURCES
from tools.integrations.export_dap_coverage import export_report

WHEN = datetime(2026, 1, 5, tzinfo=timezone.utc)


class CoverageExportTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = SQLiteMaterializationStore(Path(tmp.name) / "material.sqlite")
        base, dynamic = COVERAGE_PROFILE_SOURCES[:2]
        self.sources = [
            replace(s, source_profile="fixture", source_hash=f"stable-{i}")
            for i, s in enumerate((base, dynamic))
        ]

    def observe(self, sources, batch, complete=True):
        return observe_run(
            sources,
            environment="ENV_A",
            source_profile="fixture",
            store=self.store,
            batch_id=batch,
            observed_at=WHEN,
            generated_at=WHEN,
            complete_snapshot=complete,
        )

    def export(self, report):
        return export_report(
            report,
            environment="ENV_A",
            source_profile="fixture",
            publication="fixture-id",
        )

    def test_only_rebuilt_programs_feed_every_counter(self):
        changed = [self.sources[0], replace(self.sources[1], source_hash="modified")]
        with patch.object(
            job, "_build_program_audit", wraps=job._build_program_audit
        ) as build:
            full = self.observe(self.sources, "full")
            rebuilt = self.observe(changed, "rebuilt")
            unchanged = self.observe(changed, "unchanged")
            for report, scope, parsed, formal in (
                (full, "ALL_PROGRAMS", 2, 1),
                (rebuilt, "REBUILT_PROGRAMS", 1, 0),
                (unchanged, "REBUILT_PROGRAMS", 0, 0),
            ):
                p = self.export(report)["package"]
                self.assertEqual(
                    (scope, 2), (p["coverage_scope"], p["source_program_count"])
                )
                m = p["metrics"]
                self.assertEqual(
                    (parsed, parsed, formal, formal),
                    tuple(
                        m[k]
                        for k in (
                            "total_programs",
                            "parsed_programs",
                            "programs_with_lineage_edges",
                            "lineage_edge_count",
                        )
                    ),
                )
                self.assertEqual(m["target_resolved"] + m["target_unresolved"], parsed)
            self.assertEqual(build.call_count, 3)
            self.assertEqual(self.export(full), self.export(deepcopy(full)))
        self.assertEqual(
            rebuilt["profiles"][0]["failure_reasons"]["SQL_ARGUMENT_DYNAMIC"], 1
        )
        self.assertNotIn(self.sources[0].program_name, json.dumps(full))

    def test_empty_missing_partial_and_legacy(self):
        full = self.observe([], "empty")
        self.assertEqual(self.export(full)["package"]["metrics"]["parsed_programs"], 0)
        del full["profiles"][0]["parsed_programs"]
        self.assertEqual(
            self.export(full)["package"]["unavailable_reason"], "MISSING_DENOMINATOR"
        )
        partial = self.observe(self.sources, "partial", complete=False)
        self.assertEqual(
            self.export(partial)["package"]["unavailable_reason"],
            "INCOMPLETE_OBSERVATION",
        )
        self.assertEqual(
            self.export(partial)["package"]["coverage_scope"], "UNVERIFIED"
        )
        del partial["observation_version"]
        legacy = self.export(partial)["package"]
        self.assertEqual(
            (legacy["coverage_scope"], legacy["metrics"], legacy["batch_id"]),
            ("UNVERIFIED", {}, None),
        )

    def test_duplicate_scope_and_unsafe_diagnostics(self):
        with self.assertRaises(ValueError):
            self.observe([self.sources[0]] * 2, "duplicate")
        with self.assertRaises(ValueError):
            self.observe(COVERAGE_PROFILE_SOURCES, "mixed")
        report = self.observe(self.sources, "full")
        report["profiles"][0]["failure_reasons"]["arbitrary text"] = 1
        with self.assertRaises(ValueError):
            self.export(report)

    def test_preflight_does_not_advance_store_on_bad_inputs(self):
        with patch.object(job, "materialize_sources") as materialize:
            for override in (
                dict(store=None),
                dict(complete_snapshot="false"),
                dict(batch_id="bad id"),
                dict(generated_at=WHEN.replace(year=2025)),
            ):
                args = dict(
                    environment="ENV_A",
                    source_profile="fixture",
                    store=self.store,
                    batch_id="test",
                    observed_at=WHEN,
                    generated_at=WHEN,
                    complete_snapshot=True,
                )
                with self.assertRaises(ValueError):
                    observe_run(self.sources, **(args | override))
            materialize.assert_not_called()

    def test_profile_normalization_and_corrupt_counters(self):
        source = replace(self.sources[0], source_profile=" fixture ")
        report = self.observe([source], "padded")
        self.assertEqual(len(report["profiles"]), 1)
        self.assertEqual(
            self.export(report)["package"]["metrics"]["programs_with_lineage_edges"], 1
        )
        report["profiles"][0]["programs_with_lineage_edges"] = 2
        with self.assertRaises(ValueError):
            self.export(report)
