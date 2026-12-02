"""Single-profile observer for a verified run of the incremental materializer.

The legacy observer intentionally also counts retained edges and provider names.
This opt-in observer feeds the same aggregate implementation only rebuilt DAGs
and their published edges. Source text and identifiers never leave the observer.
"""

from __future__ import annotations

from datetime import datetime
import re

from .coverage import LineageCoverageAccumulator
from .domain import ProgramIdentity
from .evolution import SnapshotScope
from .version import LINEAGE_PIPELINE_VERSION


def publication_token(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}", value
    ):
        raise ValueError("invalid coverage identifier")
    return value


class _RunCoverage(LineageCoverageAccumulator):
    def __init__(self, environment, source_profile):
        super().__init__()
        self.scope = (environment, source_profile)
        self.inventory = set()
        self.rebuilt = set()
        # An explicitly requested, empty provider profile has measured zeroes.
        self._profile(*self.scope)

    def _profile(self, environment, source_profile):
        # ProgramIdentity trims surrounding whitespace before the planner groups sources.
        return super()._profile(environment.strip(), source_profile.strip())

    def observe_sources(self, sources):
        for source in sources:
            identity = source.identity
            if (identity.environment, identity.source_profile) != self.scope:
                raise ValueError("source outside requested coverage scope")
            if identity in self.inventory:
                raise ValueError("duplicate provider program identity")
            self.inventory.add(identity)

    def observe_dag(self, dag, *, count_program=True):
        identity = dag.program_source.identity
        if identity not in self.inventory or identity in self.rebuilt:
            raise ValueError("unexpected or repeated program observation")
        self.rebuilt.add(identity)
        super().observe_dag(dag, count_program=True)

    def observe_materialized_edges(self, edges):
        # The incrementally assembled candidate also contains retained edges.
        super().observe_materialized_edges(
            edge
            for edge in edges
            if edge.program_name is not None
            and ProgramIdentity(
                edge.environment, edge.source_profile, edge.program_name
            )
            in self.rebuilt
        )


def observe_run(
    sources,
    *,
    environment: str,
    source_profile: str,
    store,
    batch_id: str,
    observed_at: datetime,
    complete_snapshot: bool,
    generated_at: datetime,
) -> dict:
    """Run the existing materializer once, returning aggregates only after publish succeeds.

    Supply a disposable or operator-selected store with the desired prior state.
    Callers must explicitly attest whether the provider scan completed.
    """
    from jobs.crontab.imp_lineage_edge import materialize_sources

    if store is None or type(complete_snapshot) is not bool:
        raise ValueError(
            "explicit materialization store and boolean completeness required"
        )
    for value in (batch_id, environment, source_profile):
        publication_token(value)
    for stamp in (observed_at, generated_at):
        if stamp.utcoffset() is None:
            raise ValueError("coverage timestamps require a timezone")
    if observed_at > generated_at:
        raise ValueError("report predates observation")
    observer = _RunCoverage(environment, source_profile)
    result = materialize_sources(
        sources,
        store=store,
        coverage=observer,
        batch_id=batch_id,
        observed_at=observed_at,
        complete_snapshot=complete_snapshot,
        snapshot_scopes=[SnapshotScope(environment, source_profile)],
    )
    report = observer.report(generated_at=generated_at.isoformat()).to_dict()
    # Prove membership by identity. Equal counts alone cannot prove the scope.
    scope = (
        "ALL_PROGRAMS" if observer.inventory == observer.rebuilt else "REBUILT_PROGRAMS"
    )
    report.update(
        coverage_scope=scope if complete_snapshot else "UNVERIFIED",
        observation_version=1,
        complete=complete_snapshot,
        batch_id=result.batch_id,
        observed_at=observed_at.isoformat(),
        pipeline_version=LINEAGE_PIPELINE_VERSION,
        source_program_count=len(observer.inventory),
    )
    return report
