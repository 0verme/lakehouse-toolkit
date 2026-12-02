"""Project verified ACTIVE lineage_issue records for offline DAP ingestion."""

from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import os
import re
import sys
from pathlib import Path

from shared.lineage.audit import compute_lineage_issue_stable_key
from shared.lineage.domain import IssueType
from shared.lineage.materialization_dws import DWSMaterializationStore
from shared.lineage.svn_provider import svn_program_name_from_relative_path
from tools.integrations.export_dap_lineage import _safe_output_path, _write_payload
from tools.integrations.dap_offline import IDENTIFIER, MAX_BYTES, MAX_ROWS, TABLE, _timestamp, serialize

NODE = re.compile(r"(?:[A-Za-z0-9_$#]+(?:\.[A-Za-z0-9_$#]+)?|statement:[0-9]+(?:/query_block:[0-9]+)?)")
COUNTERS = ("statement_index", "query_block_index", "sink_count", "in_degree", "out_degree")


def token(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError("unsafe identity or policy token")
    return value


def program_identity(value):
    """Preserve reviewed provider identities, including canonical SVN relative names."""
    if isinstance(value, str) and len(value) <= 512:
        if re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.:-]*", value):
            return value
        if value.startswith("SVN/"):
            relative = value[4:]
            if (
                all(re.fullmatch(r"[\w .()-]+", part) for part in relative.split("/"))
                and svn_program_name_from_relative_path(relative) == value
            ):
                return value
    raise ValueError("unsupported program identity")


def location(value):
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 250 or not NODE.fullmatch(value):
        raise ValueError("unsupported fact locator")
    return value


def project_issue(issue):
    ev = issue.evidence if isinstance(issue.evidence, dict) else {}
    cycle = ev.get("cycle_nodes", []) if issue.issue_type == IssueType.CYCLE_DETECTED else []
    if not isinstance(cycle, (tuple, list)) or len(cycle) > 512:
        raise ValueError("unsupported cycle identity")
    nodes = sorted(set(location(n) for n in cycle))
    if sum(map(len, nodes)) > 32768:
        raise ValueError("cycle identity exceeds portable evidence capacity")
    node, branch = location(issue.node_key), location(issue.branch_sink)
    identity = compute_lineage_issue_stable_key(
        issue.environment,
        issue.source_profile,
        issue.program_name,
        issue.issue_type,
        node_key=node,
        branch_sink=branch,
        cycle_nodes=nodes,
    )
    if identity != issue.stable_key:
        raise ValueError("unverified lineage_issue identity")
    # Only typed counters and the fact locator cross the evidence boundary.
    evidence = {k: ev[k] for k in COUNTERS if type(ev.get(k)) is int and 0 <= ev[k] <= 2147483647}
    for key in ("cycle_nodes", "branch_nodes", "actual_business_sinks", "written_targets"):
        if isinstance(ev.get(key), (tuple, list)):
            evidence[key + "_count"] = len(ev[key])
    target = ev.get("target_table") or ev.get("expected_target") or ev.get("target")
    if not isinstance(target, str) or not TABLE.fullmatch(target) or len(target) > 250:
        target = None
    return dict(
        stable_key=identity,
        issue_type=issue.issue_type.value,
        program=program_identity(issue.program_name),
        confidence=issue.confidence.value,
        severity=token(issue.severity),
        rule_version=token(issue.rule_version),
        policy_version=token(issue.policy_version),
        disposition=issue.disposition.value,
        node_key=node,
        branch_sink=branch,
        cycle_nodes=nodes,
        target_table=target,
        evidence=evidence,
    )


def export_active(store, *, environment, source_profile, publication, generated_at, program=None):
    """Read a pinned batch, then recheck the ACTIVE manifest. Never infer history."""
    package = dict(
        contract_version="1",
        collector="lakehouse-toolkit",
        publication_id=token(publication),
        environment=token(environment),
        source_profile=token(source_profile),
        generated_at=_timestamp(generated_at),
        program_scope=program_identity(program) if program else None,
        history="NOT_PROVIDED",
        lifecycle="NOT_PROVIDED",
        snapshot=None,
        error=None,
        rows=[],
        row_count=0,
        rows_sha256=hashlib.sha256(b"[]").hexdigest(),
    )
    try:
        snapshot = store.get_active_snapshot_metadata()
    except Exception:
        return dict(package, error="COLLECTION_FAILED")
    if snapshot is None:
        package["error"] = "ACTIVE_NOT_FOUND"
    elif (
        not snapshot.is_active
        or not snapshot.complete_snapshot
        or snapshot.snapshot_mode != "FULL"
        or (environment, source_profile) not in snapshot.snapshot_scope
    ):
        package["error"] = "SCOPE_UNVERIFIED"
    else:
        try:
            issues = store.read_issues(
                batch_id=snapshot.batch_id,
                active_only=True,
                environment=environment,
                source_profile=source_profile,
                program_name=program,
                limit=MAX_ROWS + 1,
            )
            confirmed = store.get_active_snapshot_metadata()
        except Exception:
            return dict(package, error="COLLECTION_FAILED")
        if len(issues) > MAX_ROWS:
            raise ValueError("audit capacity exceeded")
        if confirmed != snapshot:
            package["error"] = "SNAPSHOT_CHANGED"
            return package
        rows = []
        for issue in issues:
            if issue.batch_id != snapshot.batch_id or not issue.is_active:
                raise ValueError("reader returned a different batch or inactive issue")
            if (issue.environment, issue.source_profile) != (environment, source_profile):
                raise ValueError("reader returned a different scope")
            if program and issue.program_name != program:
                raise ValueError("reader returned a different program")
            rows.append(project_issue(issue))
        rows.sort(key=lambda r: r["stable_key"])
        if len({r["stable_key"] for r in rows}) != len(rows):
            raise ValueError("duplicate issue identity")
        package.update(
            snapshot=dict(
                batch_id=token(snapshot.batch_id),
                observed_at=_timestamp(snapshot.observed_at),
                state="ACTIVE",
            ),
            rows=rows,
            row_count=len(rows),
            rows_sha256=hashlib.sha256(serialize(rows).encode()).hexdigest(),
        )
    if len(serialize(package).encode()) > MAX_BYTES:
        raise ValueError("audit byte capacity exceeded")
    return package


def cli(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("environment", "source-profile", "publication", "generated-at", "dws-profile"):
        default = os.environ.get("DAP_AUDIT_" + name.upper().replace("-", "_"))
        parser.add_argument("--" + name, default=default, required=not default)
    parser.add_argument("--program", default=os.environ.get("DAP_AUDIT_PROGRAM"))
    output_default = os.environ.get("DAP_AUDIT_OUTPUT")
    parser.add_argument("--output", type=Path, default=output_default, required=not output_default)
    args = parser.parse_args(argv)
    try:
        output = _safe_output_path(args.output)
        package = export_active(
            DWSMaterializationStore(profile=args.dws_profile),
            environment=args.environment,
            source_profile=args.source_profile,
            publication=args.publication,
            generated_at=datetime.fromisoformat(args.generated_at),
            program=args.program,
        )
        _write_payload(
            output, serialize(dict(package=package, catalog_visible=False, public_facts=[])) + "\n"
        )
        return 2 if package["error"] else 0
    except Exception as error:
        print(f"Audit export failed ({type(error).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(cli())
