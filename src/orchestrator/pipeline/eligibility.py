"""Initial job eligibility for a validated pipeline."""

from dataclasses import dataclass
from enum import StrEnum

from .parser import ValidatedPipeline


class TriggerKind(StrEnum):
    PUSH = "push"


@dataclass(frozen=True, slots=True)
class JobEligibility:
    skipped: frozenset[str]
    ready: frozenset[str]
    pending: frozenset[str]

    @property
    def all_skipped(self) -> bool:
        return not self.ready and not self.pending


def evaluate_eligibility(
    pipeline: ValidatedPipeline, trigger: TriggerKind
) -> JobEligibility:
    """Classify jobs after all their prerequisites have been classified."""
    skipped: set[str] = set()
    ready: set[str] = set()
    pending: set[str] = set()

    for name in pipeline.graph.topological_order:
        job = pipeline.config.jobs[name]
        parents = pipeline.graph.predecessors[name]
        if trigger not in job.triggers or any(
            parent in skipped for parent in parents
        ):
            skipped.add(name)
        elif parents:
            pending.add(name)
        else:
            ready.add(name)

    return JobEligibility(
        skipped=frozenset(skipped),
        ready=frozenset(ready),
        pending=frozenset(pending),
    )
