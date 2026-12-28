"""Parse an existing pipeline file entirely in memory."""

from dataclasses import dataclass

from pydantic import ValidationError

from .dag import DependencyGraph, build_dependency_graph
from .errors import PipelineSchemaError
from .loader import load_pipeline
from .schema import PipelineConfig


@dataclass(frozen=True, slots=True)
class ValidatedPipeline:
    config: PipelineConfig
    graph: DependencyGraph


def parse_pipeline(source: str) -> ValidatedPipeline:
    """Validate YAML, fields and all dependencies before returning a result."""
    return validate_document(load_pipeline(source))


def validate_document(data: object) -> ValidatedPipeline:
    try:
        config = PipelineConfig.model_validate(data)
    except ValidationError as exc:
        # Keep raw inputs, including environment values, out of diagnostics.
        error = exc.errors(
            include_input=False, include_url=False, include_context=False
        )[0]
        path = ".".join(map(str, error["loc"])) or "pipeline"
        raise PipelineSchemaError(f"{path}: {error['msg']}") from None

    return ValidatedPipeline(config, build_dependency_graph(config))
