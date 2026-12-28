"""Strict validation of decoded pipeline and job fields."""

from pathlib import PurePosixPath
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PositiveInt,
    PrivateAttr,
)

from .loader import QuotedInteger

_MAX_DURATION_SECONDS = 2**32 - 1


def _reject_quoted_timeout(value: object) -> object:
    if isinstance(value, QuotedInteger):
        raise ValueError("Expected an unquoted integer timeout")
    return value


type Timeout = Annotated[
    PositiveInt,
    Field(le=_MAX_DURATION_SECONDS),
    BeforeValidator(_reject_quoted_timeout),
]

type JobName = Annotated[
    str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")
]
type EnvironmentEntry = Annotated[
    str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*(=\S*)?$")
]


class _PipelineModel(BaseModel):
    model_config = ConfigDict(
        strict=True, extra="forbid", frozen=True, hide_input_in_errors=True
    )


def _validate_artifact_path(value: str) -> str:
    path = PurePosixPath(value)
    if not value or "\x00" in value or path.is_absolute():
        raise ValueError("Expected a nonempty relative UNIX path")
    if any(char in value for char in "*?["):
        raise ValueError("Artifact paths cannot contain globs")

    # Check every prefix, preserving the original path for the runner.
    depth = 0
    for part in path.parts:
        depth += -1 if part == ".." else 1
        if depth < 0:
            raise ValueError("Artifact path escapes the workspace")
    return value


type ArtifactPath = Annotated[str, AfterValidator(_validate_artifact_path)]

_SECONDS_PER_UNIT = {
    "h": 3600,
    "d": 86400,
    "w": 604800,
    "m": 2592000,
    "y": 31536000,
}


class ArtifactConfig(_PipelineModel):
    paths: list[ArtifactPath] = Field(min_length=1)
    expire_in: str = Field(default="7d", pattern=r"^0*[1-9][0-9]*[hdwmy]?$")
    _seconds: int = PrivateAttr()

    def model_post_init(self, context: object) -> None:
        unit = self.expire_in[-1]
        digits = (
            self.expire_in[:-1] if unit in _SECONDS_PER_UNIT else self.expire_in
        )
        digits = digits.lstrip("0")
        # Bound conversion even for inputs beyond Python's integer digit limit.
        if len(digits) > len(str(_MAX_DURATION_SECONDS)):
            raise ValueError("Artifact retention exceeds the maximum duration")
        seconds = int(digits) * _SECONDS_PER_UNIT.get(unit, 1)
        if seconds > _MAX_DURATION_SECONDS:
            raise ValueError("Artifact retention exceeds the maximum duration")
        self._seconds = seconds

    @property
    def expire_in_seconds(self) -> int:
        return self._seconds


class JobDefinition(_PipelineModel):
    image: str
    commands: list[str]
    triggers: list[Literal["push"]]
    needs: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    env: list[EnvironmentEntry] = Field(default_factory=list)
    timeout: Timeout = 600
    artifacts: ArtifactConfig | None = None


class PipelineConfig(_PipelineModel):
    jobs: dict[JobName, JobDefinition] = Field(min_length=1)
    timeout: Timeout = 10800
