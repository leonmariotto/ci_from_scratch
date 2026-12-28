"""Strict validation of decoded pipeline and job fields."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, PositiveInt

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


class JobDefinition(_PipelineModel):
    image: str
    commands: list[str]
    triggers: list[Literal["push"]]
    needs: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    env: list[EnvironmentEntry] = Field(default_factory=list)
    timeout: PositiveInt = 600


class PipelineConfig(_PipelineModel):
    jobs: dict[JobName, JobDefinition] = Field(min_length=1)
    timeout: PositiveInt = 10800
