"""Convert one sanitized coverage report to a DAP publication. No parser or store access."""

from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import os
import sys

from shared.lineage.scoped_coverage import publication_token
from tools.integrations.export_dap_lineage import _safe_output_path, _write_payload

MAX_BYTES = 64 * 1024
# Freeze the V1 whitelist even when Toolkit adds new counters or profile fields.
METRICS = (
    "total_programs",
    "parsed_programs",
    "programs_with_sql_candidates",
    "programs_with_sql_steps",
    "programs_with_write_target",
    "programs_with_physical_nodes",
    "programs_with_physical_edges",
    "programs_with_lineage_edges",
    "programs_with_business_boundary_only",
    "sql_candidate_count",
    "sql_step_count",
    "write_target_count",
    "physical_node_count",
    "physical_edge_count",
    "lineage_edge_count",
    "target_resolved",
    "target_unresolved",
    "step_resolved",
    "step_missing",
    "step_invalid",
    "custom_suffix",
    "multi_step_target_count",
    "max_steps_per_target",
    "non_contiguous_step_groups",
)
PHYSICAL_REASONS = {
    "EMPTY_SCRIPT",
    "PYTHON_PARSE_FAILED",
    "PYTHON_PARSE_RECOVERED",
    "NO_SQL_CANDIDATE",
    "SQL_CALL_NOT_RECOGNIZED",
    "SQL_ARGUMENT_DYNAMIC",
    "SQL_ARGUMENT_MISSING",
    "SQL_ARGUMENT_NOT_SQL",
    "SQL_RETURN_DYNAMIC",
    "SQL_RETURN_NOT_SQL",
    "NO_SQL_STEP",
    "READ_ONLY_SQL",
    "WRITE_TARGET_NOT_FOUND",
    "TARGET_WITHOUT_SOURCE",
    "UNSUPPORTED_STATEMENT",
    "NO_PHYSICAL_EDGE",
}


def timestamp(value):
    if (
        not isinstance(value, str)
        or len(value) > 40
        or datetime.fromisoformat(value.replace("Z", "+00:00")).utcoffset() is None
    ):
        raise ValueError("timestamp requires a timezone")
    return value


def count(value):
    if type(value) is not int or not 0 <= value <= 2147483647:
        raise ValueError("invalid aggregate count")
    return value


def check_cohort(metrics, failure_reasons, lineage_reasons, denominator, complete):
    stages = (
        ("sql_candidates", "sql_candidate_count"),
        ("sql_steps", "sql_step_count"),
        ("write_target", "write_target_count"),
        ("physical_nodes", "physical_node_count"),
        ("physical_edges", "physical_edge_count"),
        ("lineage_edges", "lineage_edge_count"),
    )
    for stage, output in stages:
        programs = metrics.get("programs_with_" + stage)
        count = metrics.get(output)
        if programs is not None and (
            (denominator is not None and programs > denominator)
            or (
                count is not None
                and (programs > count or bool(programs) != bool(count))
            )
        ):
            raise ValueError("inconsistent stage counts")
    if complete:
        physical = metrics["programs_with_physical_edges"]
        if (
            metrics["target_resolved"] + metrics["target_unresolved"] != denominator
            or sum(
                metrics[k] for k in ("step_resolved", "step_invalid", "step_missing")
            )
            != denominator
            or sum(failure_reasons.values()) + physical != denominator
            or metrics["programs_with_business_boundary_only"]
            + metrics["programs_with_lineage_edges"]
            + lineage_reasons["NO_LINEAGE_EDGE"]
            != physical
            or metrics["custom_suffix"] > denominator
            or metrics["multi_step_target_count"] > metrics["target_resolved"]
            or metrics["max_steps_per_target"] > metrics["step_resolved"]
            or metrics["non_contiguous_step_groups"]
            > metrics["multi_step_target_count"]
        ):
            raise ValueError("coverage classifications do not reconcile")


def export_report(report, *, environment, source_profile, publication):
    if not isinstance(report, dict):
        raise ValueError("expected a coverage report")
    if type(report.get("schema_version")) is not int or report["schema_version"] != 1:
        raise ValueError("unsupported report schema")
    selected = [
        p
        for p in report["profiles"]
        if (p["environment"], p["source_profile"]) == (environment, source_profile)
    ]
    if len(selected) != 1:
        raise ValueError("expected one matching profile")
    profile = selected[0]
    package = dict(
        contract_version="1",
        collector="lakehouse-toolkit",
        publication_id=publication_token(publication),
        environment=publication_token(environment),
        source_profile=publication_token(source_profile),
        generated_at=timestamp(report["generated_at"]),
        coverage_scope="UNVERIFIED",
        complete=False,
        batch_id=None,
        pipeline_version=None,
        observed_at=None,
        source_program_count=None,
        metrics={},
        failure_reasons={},
        lineage_failure_reasons={},
        unavailable_reason="LEGACY_SCOPE_UNVERIFIED",
    )
    if "observation_version" in report:
        if (
            type(report["observation_version"]) is not int
            or report["observation_version"] != 1
            or len(report["profiles"]) != 1
        ):
            raise ValueError("unsupported scoped observation")
        scope = report["coverage_scope"]
        if (
            scope not in ("ALL_PROGRAMS", "REBUILT_PROGRAMS", "UNVERIFIED")
            or type(report["complete"]) is not bool
        ):
            raise ValueError("invalid observation scope")
        complete = (
            report["complete"]
            and report.get("sample_only") is False
            and report.get("sample_limit") is None
        )
        if complete and scope == "UNVERIFIED":
            raise ValueError("complete provider observation needs a verified scope")
        metrics = {k: count(profile[k]) for k in METRICS if profile.get(k) is not None}
        inventory = (
            count(report["source_program_count"])
            if report.get("source_program_count") is not None
            else None
        )
        denominator = metrics.get("parsed_programs")
        for key, allowed in (
            ("failure_reasons", PHYSICAL_REASONS),
            ("lineage_failure_reasons", {"NO_LINEAGE_EDGE"}),
        ):
            reasons = profile.get(key, {})
            if not set(reasons) <= allowed:
                raise ValueError("unknown coverage reason")
            package[key] = {k: count(v) for k, v in reasons.items()}
        issue = None
        if denominator is None or inventory is None:
            issue = "MISSING_DENOMINATOR"
        elif (
            ("total_programs" in metrics and metrics["total_programs"] != denominator)
            or denominator > inventory
            or (complete and (scope == "ALL_PROGRAMS") != (inventory == denominator))
        ):
            raise ValueError("observation and inventory disagree")
        elif not complete:
            issue = "INCOMPLETE_OBSERVATION"
        elif (
            len(metrics) != len(METRICS)
            or set(package["failure_reasons"]) != PHYSICAL_REASONS
            or not package["lineage_failure_reasons"]
        ):
            issue = "MISSING_METRICS"
        observed = timestamp(report["observed_at"])
        if datetime.fromisoformat(
            observed.replace("Z", "+00:00")
        ) > datetime.fromisoformat(package["generated_at"].replace("Z", "+00:00")):
            raise ValueError("report predates observation")
        check_cohort(
            metrics,
            package["failure_reasons"],
            package["lineage_failure_reasons"],
            denominator,
            issue is None,
        )
        package.update(
            coverage_scope=scope
            if complete and denominator is not None and inventory is not None
            else "UNVERIFIED",
            complete=complete and issue is None,
            batch_id=publication_token(report["batch_id"]),
            pipeline_version=publication_token(report["pipeline_version"]),
            observed_at=observed,
            metrics=metrics,
            source_program_count=inventory,
            unavailable_reason=issue,
        )
    content = json.dumps(
        package, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()
    return {
        "package": package,
        "package_sha256": hashlib.sha256(content).hexdigest(),
        "catalog_visible": False,
    }


def cli(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("report", "publication", "environment", "source-profile", "output"):
        default = os.getenv("DAP_COVERAGE_" + key.upper().replace("-", "_"))
        parser.add_argument("--" + key, default=default, required=not default)
    args = parser.parse_args(argv)
    try:
        with Path(args.report).open("rb") as stream:
            raw = stream.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("report too large")
        payload = export_report(
            json.loads(raw),
            environment=args.environment,
            source_profile=args.source_profile,
            publication=args.publication,
        )
        _write_payload(
            _safe_output_path(Path(args.output)), json.dumps(payload, indent=2) + "\n"
        )
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(f"Coverage export failed ({type(exc).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(cli())
