"""Export one verified SQL/configured-schedule comparison for offline DAP import."""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys

from shared.lineage.materialization_dws import DWSMaterializationStore
from shared.lineage.schedule_materialization import DWSScheduleLineageStore
from shared.lineage.reconciliation import (
    ActiveSnapshotNotFoundError, LineageReconciliationResult, ReconciliationStatus,
    normalize_lineage_comparison_target_tables,
)
from shared.lineage.reconciliation_suppression import DWSReconciliationSuppressionStore, SUPPRESSION_CLASSIFIER_VERSION
from tools.integrations.export_dap_lineage import _safe_output_path, _write_payload
from tools.lineage.reconcile_sql_schedule import run
from tools.lineage.reconcile_sql_schedule_web import build_reconciliation_view_model

IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
TABLE = re.compile(r"[A-Z0-9_$#]+\.[A-Z0-9_$#]+")
MAX_ROWS = 50_000
MAX_BYTES = 24 * 1024 * 1024


def serialize(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _timestamp(value: datetime | None) -> str:
    if value is None or value.utcoffset() is None:
        raise ValueError("verified observation with explicit timezone required")
    return value.astimezone(timezone.utc).isoformat()


def envelope(*, environment: str, sql_profile: str, schedule_profile: str, publication: str,
             generated_at: datetime, targets: tuple[str, ...] = ()) -> dict:
    for token in (environment, sql_profile, schedule_profile, publication):
        if not IDENTIFIER.fullmatch(token):
            raise ValueError("unsupported scope or publication identifier")
    scope = sorted(normalize_lineage_comparison_target_tables(targets)) if targets else []
    if len(scope) > MAX_ROWS or any(not TABLE.fullmatch(t) or len(t) > 250 for t in scope):
        raise ValueError("unsupported target scope")
    return dict(contract_version="1", collector="lakehouse-toolkit", producer_version="1",
                publication_id=publication, generated_at=_timestamp(generated_at),
                environment=environment, sql_source_profile=sql_profile,
                schedule_source_profile=schedule_profile, coverage="TARGETS" if scope else "FULL",
                targets=scope, sql_snapshot=None, schedule_snapshot=None, classifier_version=None,
                error=None, row_count=0, rows_sha256=hashlib.sha256(b"[]").hexdigest(),
                rows=[], target_summaries=[])


def export_result(result: LineageReconciliationResult, *, publication: str,
                  generated_at: datetime, targets: tuple[str, ...] = ()) -> dict:
    payload = envelope(environment=result.environment, sql_profile=result.sql_source_profile,
                       schedule_profile=result.schedule_source_profile, publication=publication,
                       generated_at=generated_at, targets=targets)
    if len(result.rows) > MAX_ROWS:
        raise ValueError("reconciliation capacity exceeded")
    for side in ("sql", "schedule"):
        batch = getattr(result, f"{side}_batch_id")
        if not IDENTIFIER.fullmatch(batch):
            raise ValueError("unsupported snapshot identifier")
        payload[f"{side}_snapshot"] = dict(batch_id=batch, state="ACTIVE",
                                            observed_at=_timestamp(getattr(result, f"{side}_observed_at")))
    # Partition once. The official web model performs its own per-target scan.
    grouped = defaultdict(list)
    for row in result.rows:
        for table in (row.source_table, row.target_table):
            if not TABLE.fullmatch(table) or len(table) > 250:
                raise ValueError("unsupported qualified table identity")
        grouped[row.target_table].append(row)
    summaries = {item.target_table: item for item in result.target_summaries}
    names = set(grouped) | set(summaries)
    if targets and not names.issubset(payload["targets"]):
        raise ValueError("result outside requested scope")
    for target in sorted(names | set(payload["targets"])):
        rows = grouped[target]
        subset = replace(result, rows=tuple(rows),
                         target_summaries=(summaries[target],) if target in summaries else (),
                         sql_edge_count=sum(row.sql_fact_count for row in rows),
                         schedule_edge_count=sum(row.schedule_fact_count for row in rows))
        view = build_reconciliation_view_model(subset, target_table=target)
        payload["target_summaries"].append(dict(target_table=target, status=view.status.value,
                                                **asdict(view.summary)))
        domain = {row.source_table: row for row in rows}
        for item in sorted(view.rows, key=lambda item: item.source_table):
            row = domain[item.source_table]
            suppressed = item.status is ReconciliationStatus.SUPPRESSED
            if suppressed and (not row.sql_present or row.schedule_present):
                raise ValueError("unsupported suppression provenance")
            raw = "SQL_ONLY" if suppressed else item.status.value
            if suppressed:
                payload["classifier_version"] = SUPPRESSION_CLASSIFIER_VERSION
            relation_id = hashlib.sha256(serialize([result.environment, row.source_table, target]).encode()).hexdigest()
            payload["rows"].append(dict(
                relation_id=relation_id, source_table=row.source_table, target_table=target,
                sql_present=row.sql_present, schedule_present=row.schedule_present,
                raw_status=raw, final_status=item.status.value, category=item.kind.value,
                suppression_reason="NO_INTERNAL_PROGRAM" if suppressed else None,
                sql_fact_count=row.sql_fact_count, schedule_fact_count=row.schedule_fact_count,
                sql_program_count=row.sql_program_count, schedule_process_count=row.schedule_process_count,
            ))
    payload["row_count"] = len(payload["rows"])
    ordered = sorted(payload["rows"], key=lambda item: item["relation_id"])
    payload["rows_sha256"] = hashlib.sha256(serialize(ordered).encode()).hexdigest()
    if len(serialize(payload).encode()) > MAX_BYTES:
        raise ValueError("reconciliation payload exceeds byte capacity")
    return payload


class SnapshotVerificationError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def confirm_inputs(result, sql_store, schedule_store):
    """Recheck ACTIVE after reading facts, boundary programs, and suppression."""
    for side, store in (("sql", sql_store), ("schedule", schedule_store)):
        current = store.get_active_snapshot_metadata()
        if current is None:
            raise ActiveSnapshotNotFoundError(f"{side.upper()}_ACTIVE_SNAPSHOT_NOT_FOUND")
        if (current.batch_id != getattr(result, f"{side}_batch_id")
                or current.observed_at != getattr(result, f"{side}_observed_at")
                or (result.environment, getattr(result, f"{side}_source_profile")) not in current.snapshot_scope):
            raise SnapshotVerificationError("RECONCILIATION_SNAPSHOT_CHANGED")
        if side == "sql" and (not current.complete_snapshot or current.snapshot_mode != "FULL"):
            raise SnapshotVerificationError("SQL_SNAPSHOT_INCOMPLETE")


def cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("environment", "dws-profile", "sql-profile", "schedule-profile", "publication", "generated-at"):
        default = os.getenv("DAP_RECON_" + name.upper().replace("-", "_"))
        parser.add_argument("--" + name, default=default, required=not default)
    parser.add_argument("--target", action="append", default=[])
    output_default = os.getenv("DAP_RECON_OUTPUT")
    parser.add_argument("--output", type=Path, default=output_default, required=not output_default)
    args = parser.parse_args(argv)
    try:
        output = _safe_output_path(args.output)
        assert output is not None
        generated = datetime.fromisoformat(args.generated_at)
        targets = tuple(args.target)
        try:
            sql_store = DWSMaterializationStore(profile=args.dws_profile)
            schedule_store = DWSScheduleLineageStore(profile=args.dws_profile)
            result = run(sql_store=sql_store, schedule_store=schedule_store,
                         suppression_store=DWSReconciliationSuppressionStore(profile=args.dws_profile),
                         dws_profile=args.dws_profile, environment=args.environment,
                         sql_source_profile=args.sql_profile, schedule_source_profile=args.schedule_profile,
                         target_tables=targets or None)
            confirm_inputs(result, sql_store, schedule_store)
        except (ActiveSnapshotNotFoundError, SnapshotVerificationError) as error:
            payload = envelope(environment=args.environment, sql_profile=args.sql_profile,
                               schedule_profile=args.schedule_profile, publication=args.publication,
                               generated_at=generated, targets=targets)
            payload["error"] = error.code
            _write_payload(output, serialize(payload) + "\n")
            return 2
        payload = export_result(result, publication=args.publication, generated_at=generated, targets=targets)
        _write_payload(output, serialize(payload) + "\n")
        return 0
    except Exception as error:
        print(f"Export failed ({type(error).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(cli())
