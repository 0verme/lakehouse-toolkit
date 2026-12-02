from datetime import datetime, timezone
from dataclasses import replace
import json
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory
import os
import unittest
from unittest.mock import patch

from shared.lineage.reconciliation import ActiveSnapshotNotFoundError, apply_reconciliation_suppressions
from tests.shared.test_lineage_reconciliation_suppression import (
    make_sql_snapshot, make_schedule_snapshot, sql_edge, schedule_edge, ENVIRONMENT, SQL_PROFILE, SCHEDULE_PROFILE,
)
from shared.lineage.reconciliation import reconcile_lineage_snapshots
from tools.integrations.export_dap_reconciliation import cli, confirm_inputs, export_result, serialize, SnapshotVerificationError

WHEN = datetime(2026, 10, 1, tzinfo=timezone.utc)


class DapReconciliationTests(unittest.TestCase):
    def test_export_formal_summary_identity_and_evidence_priority(self):
        dest = "DWF.TMP_DEST"
        sql = make_sql_snapshot(sql_edge(dest, dest), sql_edge("DWS_DWF.A", dest), sql_edge("DWF.B", dest))
        schedule = make_schedule_snapshot(schedule_edge("DWF.A", dest), schedule_edge("OTHER.A", dest))
        raw = reconcile_lineage_snapshots(sql, schedule, environment=ENVIRONMENT, sql_source_profile=SQL_PROFILE,
                                          schedule_source_profile=SCHEDULE_PROFILE)
        final = apply_reconciliation_suppressions(raw, [(dest, dest), ("DWF.B", dest)])
        package = export_result(final, publication="demo", generated_at=WHEN)
        rows = {r["source_table"]: r for r in package["rows"]}
        self.assertEqual(("SELF_REFERENCE", "SUPPRESSED", "SQL_ONLY"),
                         tuple(rows[dest][k] for k in ("category", "final_status", "raw_status")))
        self.assertEqual(rows["DWF.B"]["suppression_reason"], "NO_INTERNAL_PROGRAM")
        summary = package["target_summaries"][0]
        self.assertEqual([summary[k] for k in ("match_count","sql_only_count","schedule_only_count")], [1,0,1])
        self.assertEqual(len({r["relation_id"] for r in rows.values()}), 4)
        self.assertEqual(serialize(package), serialize(export_result(replace(final, rows=final.rows[::-1]),
                                                                     publication="demo", generated_at=WHEN)))

    def test_final_read_rejects_partial_or_replaced_snapshot(self):
        raw = reconcile_lineage_snapshots(make_sql_snapshot(sql_edge("DWF.A", "DWF.B")),
            make_schedule_snapshot(schedule_edge("DWF.A", "DWF.B")), environment=ENVIRONMENT,
            sql_source_profile=SQL_PROFILE, schedule_source_profile=SCHEDULE_PROFILE)
        sql = SimpleNamespace(batch_id=raw.sql_batch_id, observed_at=raw.sql_observed_at,
                              snapshot_scope=((ENVIRONMENT,SQL_PROFILE),), complete_snapshot=True, snapshot_mode="FULL")
        schedule = SimpleNamespace(batch_id=raw.schedule_batch_id, observed_at=raw.schedule_observed_at,
                                   snapshot_scope=((ENVIRONMENT,SCHEDULE_PROFILE),))
        stores = [SimpleNamespace(get_active_snapshot_metadata=lambda:sql),
                  SimpleNamespace(get_active_snapshot_metadata=lambda:schedule)]
        confirm_inputs(raw,*stores)
        sql.complete_snapshot = False
        with self.assertRaisesRegex(SnapshotVerificationError,"SQL_SNAPSHOT_INCOMPLETE"):
            confirm_inputs(raw,*stores)
        sql.complete_snapshot = True
        schedule.batch_id = "changed"
        with self.assertRaisesRegex(SnapshotVerificationError,"RECONCILIATION_SNAPSHOT_CHANGED"):
            confirm_inputs(raw,*stores)

    def test_missing_active_snapshot_exports_only_safe_failure(self):
        cwd = Path.cwd()
        with TemporaryDirectory() as tmp:
            try:
                os.chdir(tmp)
                for code in ("SQL_ACTIVE_SNAPSHOT_NOT_FOUND", "SCHEDULE_ACTIVE_SNAPSHOT_NOT_FOUND"):
                    with patch("tools.integrations.export_dap_reconciliation.run", side_effect=ActiveSnapshotNotFoundError(code)):
                        self.assertEqual(cli(["--environment","DEMO","--dws-profile","demo","--sql-profile","s",
                            "--schedule-profile","c","--publication","id","--generated-at",WHEN.isoformat(),
                            "--output",code]), 2)
                    package = json.loads(Path(code).read_text())
                    self.assertEqual((package["error"], package["rows"], package["sql_snapshot"]), (code, [], None))
            finally:
                os.chdir(cwd)
