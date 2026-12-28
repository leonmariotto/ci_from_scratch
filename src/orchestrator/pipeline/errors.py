"""Domain errors for pipeline validation."""


class PipelineValidationError(ValueError):
    """The supplied pipeline cannot be used."""


class PipelineSyntaxError(PipelineValidationError):
    """The source cannot be decoded as one nonempty YAML document."""

    def __init__(
        self,
        message: str,
        *,
        line: int | None = None,
        column: int | None = None,
    ) -> None:
        self.line = line
        self.column = column
        if line is not None:
            message += f" at line {line}, column {column}"
        super().__init__(message)


class DuplicateKeyError(PipelineSyntaxError):
    """A YAML mapping contains a repeated key."""


class PipelineSchemaError(PipelineValidationError):
    """A pipeline field violates the configuration schema."""


class PipelineGraphError(PipelineValidationError):
    """Job dependencies do not form a valid graph."""
