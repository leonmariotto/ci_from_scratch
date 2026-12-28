import pytest
from pydantic import ValidationError

from orchestrator.pipeline.loader import load_pipeline
from orchestrator.pipeline.schema import JobDefinition, PipelineConfig


def minimal_job() -> dict[str, object]:
    return {"image": "alpine", "commands": [], "triggers": []}


def test_defaults_and_empty_lists():
    config = PipelineConfig.model_validate({"jobs": {"build": minimal_job()}})
    assert config.timeout == 10800
    assert "timeout" not in config.model_fields_set
    job = config.jobs["build"]
    assert job.timeout == 600
    assert job.commands == job.triggers == []
    assert job.needs == job.tags == job.env == []


def test_order_and_case_sensitive_names():
    config = PipelineConfig.model_validate(
        load_pipeline("""\
jobs:
  Build: {image: alpine, commands: [], triggers: []}
  build:
    image: alpine
    commands: [prepare, compile, test]
    triggers: [push]
    needs: [Build]
    tags: [linux, docker]
    env: [HOME, _A1=, TOKEN=a=b]
""")
    )
    assert set(config.jobs) == {"Build", "build"}
    job = config.jobs["build"]
    assert job.commands == ["prepare", "compile", "test"]
    assert job.triggers == ["push"]
    assert job.needs == ["Build"]
    assert job.tags == ["linux", "docker"]
    assert job.env == ["HOME", "_A1=", "TOKEN=a=b"]


@pytest.mark.parametrize(
    "data",
    [
        {},
        None,
        [],
        {"jobs": None},
        {"jobs": []},
        {"jobs": {}},
        {"jobs": {"build": None}},
        {"jobs": {"build": []}},
        {"jobs": {"build": minimal_job()}, "unknown": True},
    ],
)
def test_invalid_pipeline(data):
    with pytest.raises(ValidationError):
        PipelineConfig.model_validate(data)


@pytest.mark.parametrize("field", ["image", "commands", "triggers"])
def test_missing_job_field(field):
    job = minimal_job()
    del job[field]
    with pytest.raises(ValidationError):
        JobDefinition.model_validate(job)


@pytest.mark.parametrize(
    "field", ["commands", "triggers", "needs", "tags", "env"]
)
@pytest.mark.parametrize(
    "value", [None, "push", {}, ("push",), [1], [None], [True], ["push", []]]
)
def test_strict_lists(field, value):
    with pytest.raises(ValidationError):
        JobDefinition.model_validate(minimal_job() | {field: value})


@pytest.mark.parametrize(
    "fields",
    [
        {"image": None},
        {"image": 12},
        {"image": []},
        {"unknown": 1},
        {"triggers": ["Push"]},
        {"triggers": ["push", "manual"]},
    ],
)
def test_invalid_job_fields(fields):
    with pytest.raises(ValidationError):
        JobDefinition.model_validate(minimal_job() | fields)


@pytest.mark.parametrize("name", ["0", "A", "9_.-", "z" * 128])
def test_valid_names(name):
    config = PipelineConfig.model_validate({"jobs": {name: minimal_job()}})
    assert name in config.jobs


@pytest.mark.parametrize(
    "name", ["", 1, True, "_x", "-x", ".x", "a b", "a/b", "a\n", "é", "a" * 129]
)
def test_invalid_names(name):
    with pytest.raises(ValidationError):
        PipelineConfig.model_validate({"jobs": {name: minimal_job()}})


@pytest.mark.parametrize(
    "entry", ["", "=x", "1A=x", "A-B=x", "A B", "A=two words", "A=\tx", "A=x\n"]
)
def test_invalid_environment(entry):
    with pytest.raises(ValidationError):
        JobDefinition.model_validate(minimal_job() | {"env": [entry]})


def test_invalid_environment_value_hidden():
    with pytest.raises(ValidationError) as error:
        JobDefinition.model_validate(
            minimal_job() | {"env": ["TOKEN=private value"]}
        )
    assert "private" not in str(error.value)


@pytest.mark.parametrize("scope", ["pipeline", "job"])
@pytest.mark.parametrize(
    "scalar",
    ["1", "1234", "0", "-1", "true", "false", "1.0", '"1"', "1h", "null"],
)
def test_timeout(scope, scalar):
    timeout = f"timeout: {scalar}"
    source = "jobs:\n  build:\n    image: alpine\n    commands: []\n    triggers: []\n"
    data = load_pipeline(source + ("    " if scope == "job" else "") + timeout)
    if scalar in {"1", "1234"}:
        config = PipelineConfig.model_validate(data)
        assert config.timeout == (int(scalar) if scope == "pipeline" else 10800)
        assert config.jobs["build"].timeout == (
            int(scalar) if scope == "job" else 600
        )
    else:
        with pytest.raises(ValidationError) as error:
            PipelineConfig.model_validate(data)
        path = (
            ("timeout",)
            if scope == "pipeline"
            else ("jobs", "build", "timeout")
        )
        assert error.value.errors()[0]["loc"] == path


def test_explicit_default_timeout_is_an_override():
    config = PipelineConfig.model_validate(
        {"jobs": {"build": minimal_job()}, "timeout": 10800}
    )
    assert config.timeout == 10800
    assert "timeout" in config.model_fields_set
