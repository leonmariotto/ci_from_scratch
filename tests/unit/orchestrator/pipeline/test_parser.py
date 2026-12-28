import traceback

import pytest

from orchestrator.pipeline import (
    DuplicateKeyError,
    PipelineGraphError,
    PipelineSchemaError,
    PipelineSyntaxError,
    PipelineValidationError,
    ValidatedPipeline,
    parse_pipeline,
)

MINIMAL = "jobs:\n  A: {image: alpine, commands: [], triggers: [push]}"
JOB = """jobs:
  A:
    image: alpine
    commands: []
    triggers: [push]
"""
SECOND_JOB = "  B: {image: alpine, commands: [], triggers: [push]}"


def test_minimal_pipeline():
    pipeline = parse_pipeline(MINIMAL)
    assert isinstance(pipeline, ValidatedPipeline)
    assert pipeline.config.timeout == 10800
    assert pipeline.config.jobs["A"].timeout == 600
    assert pipeline.graph.topological_order == ("A",)


def test_documented_sample():
    pipeline = parse_pipeline("""
timeout: 10800
jobs:
  build:
    image: alpine:latest
    triggers: [push]
    timeout: 600
    tags: [docker]
    env:
      - "DEBUG=1"
    commands:
      - make build
    artifacts:
      paths:
        - build/bin.elf
        - build/bin.map
      expire_in: 7d

  tests:
    image: alpine:latest
    triggers: [push]
    needs: [build]
    tags: [docker]
    timeout: 600
    commands:
      - run_tests.sh "$CI_ARTIFACTS_DIR/build/build/bin.elf"
""")
    build = pipeline.config.jobs["build"]
    assert build.env == ["DEBUG=1"]
    assert build.artifacts is not None
    assert build.artifacts.paths == ["build/bin.elf", "build/bin.map"]
    assert build.artifacts.expire_in_seconds == 604800
    assert pipeline.config.jobs["tests"].commands == [
        'run_tests.sh "$CI_ARTIFACTS_DIR/build/build/bin.elf"'
    ]
    assert pipeline.graph.topological_order == ("build", "tests")
    assert pipeline.graph.predecessors["tests"] == ("build",)
    assert pipeline.graph.dependents["build"] == ("tests",)


# Parser inputs from VAL-003. Pipeline persistence and claims are out of scope.
@pytest.mark.parametrize(
    ("source", "category", "context"),
    [
        ("", PipelineSyntaxError, "Empty"),
        (JOB + "    tags: [", PipelineSyntaxError, "line"),
        (
            JOB.replace("    image: alpine\n", ""),
            PipelineSchemaError,
            "jobs.A.image",
        ),
        (JOB.replace("[]", "make"), PipelineSchemaError, "jobs.A.commands"),
        (JOB + "    unknown: 1", PipelineSchemaError, "jobs.A.unknown"),
        (
            """jobs:
  A: {image: alpine, commands: [], triggers: [push]}
  A: {image: alpine, commands: [], triggers: [push]}
""",
            DuplicateKeyError,
            "line 3",
        ),
        ("jobs: {}", PipelineSchemaError, "jobs"),
        ("[]", PipelineSchemaError, "pipeline"),
        (
            JOB.replace("    triggers: [push]\n", ""),
            PipelineSchemaError,
            "jobs.A.triggers",
        ),
        (JOB.replace("[push]", "null"), PipelineSchemaError, "jobs.A.triggers"),
        (JOB.replace("[push]", "push"), PipelineSchemaError, "jobs.A.triggers"),
        (
            JOB.replace("[push]", "[unknown]"),
            PipelineSchemaError,
            "jobs.A.triggers",
        ),
        (
            JOB + "    needs: [B, B]\n" + SECOND_JOB,
            PipelineGraphError,
            "jobs.A.needs[1]",
        ),
        (JOB + "    needs: [missing]", PipelineGraphError, "jobs.A.needs[0]"),
        (JOB + "    needs: [A]", PipelineGraphError, "A -> A"),
        (
            JOB
            + "    needs: [B]\n"
            + SECOND_JOB.replace("image:", "needs: [A], image:"),
            PipelineGraphError,
            "cycle",
        ),
    ],
)
def test_invalid_pipeline(source, category, context):
    with pytest.raises(PipelineValidationError) as error:
        parse_pipeline(source)
    assert type(error.value) is category
    assert context in str(error.value)


@pytest.mark.parametrize(
    "value", ["0", '!!int "5"', "!!int '5'", '"600"', "3h", "1.5", "true", "-1"]
)
@pytest.mark.parametrize(
    ("indent", "path"), [("", "timeout"), ("    ", "jobs.A.timeout")]
)
def test_invalid_timeout(value, indent, path):
    with pytest.raises(PipelineSchemaError) as error:
        parse_pipeline(f"{JOB}{indent}timeout: {value}")
    assert str(error.value).startswith(f"{path}:")


def test_schema_error_precedes_graph_validation_and_hides_values():
    with pytest.raises(PipelineSchemaError) as error:
        parse_pipeline(
            JOB + "    needs: [missing]\n    env: ['TOKEN=private value']"
        )
    assert "jobs.A.env.0" in str(error.value)
    assert "private" not in str(error.value)


def test_independent_calls():
    first = parse_pipeline(MINIMAL)
    first.config.jobs["A"].commands.append("changed")
    first.config.jobs["A"].needs.append("missing")
    with pytest.raises(PipelineGraphError):
        parse_pipeline(JOB + "    needs: [A]")
    second = parse_pipeline(MINIMAL)
    assert second.config.jobs["A"].commands == []
    assert second.config.jobs["A"].needs == []
    assert second.graph.predecessors == {"A": ()}


@pytest.mark.parametrize("tag", ["bool", "timestamp"])
def test_invalid_tagged_scalar_hides_input(tag):
    source = f"{JOB}    timeout: !!{tag} private-sentinel"
    with pytest.raises(PipelineSyntaxError) as error:
        parse_pipeline(source)
    assert "private-sentinel" not in "".join(
        traceback.format_exception(error.value)
    )


@pytest.mark.parametrize("value", ["5", "!!int 5"])
def test_plain_integer_timeouts(value):
    config = parse_pipeline(
        f"timeout: {value}\n{JOB}    timeout: {value}"
    ).config
    assert config.timeout == config.jobs["A"].timeout == 5


@pytest.mark.parametrize(
    "field",
    [
        '<<: {timeout: !!int "5"}',
        'tags: [!!int "5"]',
    ],
)
def test_tagged_integer_in_job(field):
    with pytest.raises(PipelineSchemaError):
        parse_pipeline(JOB + "    " + field)


def test_long_retention():
    duration = "0" * 4300 + "1d"
    pipeline = parse_pipeline(
        JOB + f'    artifacts: {{paths: [out], expire_in: "{duration}"}}'
    )
    artifacts = pipeline.config.jobs["A"].artifacts
    assert artifacts is not None
    assert artifacts.expire_in_seconds == 86400


def test_aliased_timeout():
    source = JOB + '    timeout: &seconds !!int "5"\ntimeout: *seconds'
    with pytest.raises(PipelineSchemaError, match="jobs.A.timeout"):
        parse_pipeline(source)
