"""Decode pipeline YAML without exposing source excerpts in diagnostics."""

import yaml
from yaml.error import Mark, MarkedYAMLError
from yaml.nodes import MappingNode

from .errors import DuplicateKeyError, PipelineSyntaxError


def _duplicate(mark: Mark) -> DuplicateKeyError:
    return DuplicateKeyError(
        "Duplicate YAML key", line=mark.line + 1, column=mark.column + 1
    )


class _PipelineLoader(yaml.SafeLoader):
    def flatten_mapping(self, node: MappingNode) -> None:
        # SafeLoader removes merge keys during expansion.
        merged = False
        for key, _ in node.value:
            if key.tag == "tag:yaml.org,2002:merge":
                if merged:
                    raise _duplicate(key.start_mark)
                merged = True

        super().flatten_mapping(node)
        seen: set[object] = set()
        for key, _ in node.value:
            # types-pyyaml leaves the node parameter untyped.
            value: object = self.construct_object(key)  # pyright: ignore[reportUnknownMemberType]
            if value in seen:
                raise _duplicate(key.start_mark)
            seen.add(value)


def load_pipeline(source: str) -> object:
    """Return decoded data for subsequent schema validation."""
    try:
        data: object = yaml.load(source, Loader=_PipelineLoader)
    except DuplicateKeyError:
        raise
    except MarkedYAMLError as exc:
        mark = exc.problem_mark or exc.context_mark
        raise PipelineSyntaxError(
            "Invalid pipeline YAML",
            line=mark.line + 1 if mark else None,
            column=mark.column + 1 if mark else None,
        ) from None
    except (
        yaml.YAMLError,
        ValueError,
        TypeError,
        IndexError,
        OverflowError,
        RecursionError,
    ):
        raise PipelineSyntaxError("Invalid pipeline YAML") from None

    if data is None:
        raise PipelineSyntaxError("Empty pipeline document")
    return data
