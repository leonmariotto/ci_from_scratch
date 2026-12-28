"""Public interface for pipeline validation and initial eligibility."""

from .dag import DependencyGraph
from .eligibility import JobEligibility, TriggerKind, evaluate_eligibility
from .errors import (
    DuplicateKeyError,
    PipelineGraphError,
    PipelineSchemaError,
    PipelineSyntaxError,
    PipelineValidationError,
)
from .parser import ValidatedPipeline, parse_pipeline
from .schema import ArtifactConfig, JobDefinition, PipelineConfig

__all__ = [
    "ArtifactConfig",
    "DependencyGraph",
    "DuplicateKeyError",
    "JobDefinition",
    "JobEligibility",
    "PipelineConfig",
    "PipelineGraphError",
    "PipelineSchemaError",
    "PipelineSyntaxError",
    "PipelineValidationError",
    "TriggerKind",
    "ValidatedPipeline",
    "evaluate_eligibility",
    "parse_pipeline",
]
