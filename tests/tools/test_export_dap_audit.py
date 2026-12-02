import json
from dataclasses import replace
from datetime import datetime, timezone
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock

from shared.lineage import AuditPolicy, ProgramSource, audit_program_physical_dag, materialize_batch
from shared.lineage.materialization_dws import DWSActiveSnapshotMetadata
from shared.lineage.materialization_sqlite import SQLiteMaterializationStore
from shared.lineage.physical_dag import build_program_physical_dag
from tests.fixtures.lineage.audit_golden_programs import SYNTHETIC_PROGRAMS
from tools.integrations.export_dap_audit import export_active, project_issue, program_identity

AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


class AuditExportTests(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = SQLiteMaterializationStore(Path(temp.name) / "audit.sqlite")
        self.reader = Mock(read_issues=self.store.read_issues)
        self.audits = [
            audit_program_physical_dag(
                build_program_physical_dag(
                    ProgramSource("DEV", "fixture", name, script, expected_target="DWA.DEMO_RESULT")
                ),
                observed_at=AT,
            )
            for name, script in SYNTHETIC_PROGRAMS.items()
        ]

    def publish(self, batch_id, audits, policy=None):
        self.store.publish(materialize_batch(audits, batch_id=batch_id, observed_at=AT, policy=policy))
        self.reader.get_active_snapshot_metadata.return_value = DWSActiveSnapshotMetadata(
            batch_id, (("DEV", "fixture"),), AT, complete_snapshot=True, snapshot_mode="FULL"
        )

    def export(self, **options):
        return export_active(
            self.reader,
            environment="DEV",
            source_profile="fixture",
            publication="test-release",
            generated_at=AT,
            **options,
        )

    def test_canonical_svn_identity_survives_active_export_and_program_filter(self):
        from shared.lineage.svn_provider import svn_program_name_from_relative_path

        name = svn_program_name_from_relative_path("Demo/零售/Build_Order.py")
        source = ProgramSource("DEV", "fixture", name, "INSERT INTO DWD.DEMO SELECT * FROM DWD.DEMO")
        result = audit_program_physical_dag(build_program_physical_dag(source), observed_at=AT)
        self.publish("svn-snapshot", [result])
        package = self.export(program=name)
        self.assertEqual(package["rows"][0]["program"], name)
        self.assertEqual(package["rows"][0]["stable_key"], result.facts[0].stable_key)
        for unsafe in (
            "/workspace/private.py",
            "SVN/../escape.py",
            "SVN//home/user.py",
            "SVN/c:/work/job.py",
            "SVN/https://host/job.py",
            "SVN/jobs/noncanonical.PY",
        ):
            with self.subTest(unsafe=unsafe), self.assertRaises(ValueError):
                program_identity(unsafe)

    def test_stable_identity_policy_disposition_and_active_boundary(self):
        self.publish("first", self.audits)
        first = self.export()
        self.assertEqual(first, self.export())
        self.assertTrue(first["rows"])
        self.publish(
            "second",
            self.audits,
            AuditPolicy(severity_by_issue_type={"ORPHAN_BRANCH": "LOW"}, policy_version="test-second"),
        )
        second = self.export()
        self.assertEqual(
            [r["stable_key"] for r in first["rows"]], [r["stable_key"] for r in second["rows"]]
        )
        orphan = next(r for r in second["rows"] if r["issue_type"] == "ORPHAN_BRANCH")
        self.assertEqual(
            (orphan["severity"], orphan["confidence"], orphan["policy_version"]),
            ("LOW", "HIGH", "test-second"),
        )
        self.publish("third", [])
        empty = self.export()
        self.assertEqual(
            (empty["row_count"], empty["history"], empty["lifecycle"]),
            (0, "NOT_PROVIDED", "NOT_PROVIDED"),
        )
        self.assertTrue(self.store.read_issues(batch_id="third"))
        self.assertFalse(any(r.is_active for r in self.store.read_issues(batch_id="third")))

    def test_only_structured_fields_leave_the_store(self):
        self.publish("first", self.audits)
        issue = next(
            i
            for i in self.store.read_issues(active_only=True)
            if i.issue_type.value == "STATIC_EMPTY_QUERY"
        )
        payload = project_issue(
            replace(
                issue,
                message="private-operator",
                disposition_updated_by="private-operator",
                evidence={
                    "raw": "private-operator",
                    "statement_index": 3,
                    "target_table": "file:///private",
                },
            )
        )
        self.assertNotIn("private", json.dumps(payload))
        self.assertEqual(payload["evidence"], {"statement_index": 3})
        self.assertIsNone(payload["target_table"])
        with self.assertRaises(ValueError):
            project_issue(replace(issue, stable_key="f" * 64))
        subset = self.export(program=issue.program_name)
        self.assertEqual({r["program"] for r in subset["rows"]}, {issue.program_name})

    def test_missing_or_changing_active_manifest_never_claims_zero_issues(self):
        self.reader.get_active_snapshot_metadata.return_value = None
        self.assertEqual(self.export()["error"], "ACTIVE_NOT_FOUND")
        self.publish("complete", self.audits)
        meta = self.reader.get_active_snapshot_metadata.return_value
        self.reader.get_active_snapshot_metadata.return_value = replace(meta, complete_snapshot=False)
        self.assertEqual(self.export()["error"], "SCOPE_UNVERIFIED")
        self.reader.get_active_snapshot_metadata.side_effect = [meta, replace(meta, batch_id="other")]
        package = self.export()
        self.assertEqual(
            (package["error"], package["snapshot"], package["rows"]), ("SNAPSHOT_CHANGED", None, [])
        )
