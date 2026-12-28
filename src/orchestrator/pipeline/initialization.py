"""In-memory pipeline state before persistence or execution."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Literal

from .dag import DependencyGraph
from .eligibility import TriggerKind


class InitialPipelineStatus(StrEnum):
    QUEUED = "Queued"
    FAILED = "Failed"


# Shared lifecycle enum will be preferable in the future (after addition of
# other runtime state).
class InitialJobStatus(StrEnum):
    PENDING = "Pending"
    QUEUED = "Queued"
    SKIPPED = "Skipped"


@dataclass(frozen=True, slots=True)
class TriggerRevision:
    repository_url: str
    commit_sha: str
    ref: str
    trigger_kind: TriggerKind


@dataclass(frozen=True, slots=True, repr=False)
class InitialArtifacts:
    paths: tuple[str, ...]
    expire_in: str
    expire_in_seconds: int


@dataclass(frozen=True, slots=True, kw_only=True)
class InitialJob:
    name: str
    status: InitialJobStatus
    image: str = field(repr=False)
    commands: tuple[str, ...] = field(repr=False)
    triggers: tuple[Literal["push"], ...] = field(repr=False)
    needs: tuple[str, ...] = field(repr=False)
    tags: tuple[str, ...] = field(repr=False)
    env: tuple[str, ...] = field(repr=False)
    artifacts: InitialArtifacts | None = field(repr=False)
    timeout_seconds: int
    queued_at: int | None
    finished_at: int | None


@dataclass(frozen=True, slots=True, kw_only=True)
class InitialPipeline:
    revision: TriggerRevision
    source: str = field(repr=False)
    status: InitialPipelineStatus
    validation_error: str | None
    created_at: int
    timeout_seconds: int
    deadline: int
    finished_at: int | None
    jobs: Mapping[str, InitialJob]
    graph: DependencyGraph

    def __post_init__(self) -> None:
        object.__setattr__(self, "jobs", MappingProxyType(dict(self.jobs)))


def initialize_pipeline(
    revision: TriggerRevision,
    source: str,
    *,
    created_at: int,
    default_timeout_seconds: int,
) -> InitialPipeline:
    """Prepare a retrieved pipeline using Unix seconds for all timestamps."""
    raise NotImplementedError("Pipeline initialization contract only")
