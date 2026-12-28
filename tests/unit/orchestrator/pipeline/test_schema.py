import pytest
from pydantic import ValidationError

from orchestrator.pipeline.loader import load_pipeline
from orchestrator.pipeline.schema import (
    ArtifactConfig,
    JobDefinition,
    PipelineConfig,
)


def minimal_job() -> dict[str, object]:
    return {"image": "alpine", "commands": [], "triggers": []}


def test_defaults_and_empty_lists():
    config = PipelineConfig.model_validate({"jobs": {"build": minimal_job()}})
    assert config.timeout == 10800
    assert "timeout" not in config.model_fields_set
    job = config.jobs["build"]
    assert job.timeout == 600
    assert job.artifacts is None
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
    [
        "1",
        "1234",
        "4294967295",
        "4294967296",
        "0",
        "-1",
        "true",
        "false",
        "1.0",
        '"1"',
        "1h",
        "null",
    ],
)
def test_timeout(scope, scalar):
    timeout = f"timeout: {scalar}"
    source = "jobs:\n  build:\n    image: alpine\n    commands: []\n    triggers: []\n"
    data = load_pipeline(source + ("    " if scope == "job" else "") + timeout)
    if scalar in {"1", "1234", "4294967295"}:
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


def test_artifact_defaults_and_overlapping_paths():
    paths = [
        "build",
        "build/bin",
        "build/bin",
        "./out//file",
        "tmp/../log",
        ".",
    ]
    job = JobDefinition.model_validate(
        minimal_job() | {"artifacts": {"paths": paths}}
    )
    assert job.artifacts is not None
    assert job.artifacts.paths == paths
    assert job.artifacts.expire_in == "7d"
    assert job.artifacts.expire_in_seconds == 604800


@pytest.mark.parametrize(
    "artifacts",
    [
        [],
        "out",
        {},
        {"paths": None},
        {"paths": []},
        {"paths": "out"},
        {"paths": [1]},
        {"paths": ["out"], "unknown": True},
    ],
)
def test_invalid_artifact_structure(artifacts):
    with pytest.raises(ValidationError):
        JobDefinition.model_validate(minimal_job() | {"artifacts": artifacts})


@pytest.mark.parametrize(
    "path",
    [
        "",
        "/out",
        "//host/out",
        "..",
        "../out",
        "a/../../out",
        "a/./..//../b",
        "a\x00b",
        "out/*",
        "**/log",
        "file?",
        "file[0-9]",
    ],
)
def test_invalid_artifact_path(path):
    with pytest.raises(ValidationError) as error:
        ArtifactConfig.model_validate({"paths": ["ok", path]})
    assert error.value.errors()[0]["loc"] == ("paths", 1)


@pytest.mark.parametrize(
    ("duration", "seconds"),
    [
        ("42", 42),
        ("1", 1),
        ("4294967295", 2**32 - 1),
        ("136y", 136 * 31536000),
        ("0001", 1),
        ("02h", 7200),
        ("3d", 259200),
        ("1w", 604800),
        ("1m", 2592000),
        ("1y", 31536000),
    ],
)
def test_artifact_retention(duration, seconds):
    data = load_pipeline(f'paths: [out]\nexpire_in: "{duration}"')
    artifacts = ArtifactConfig.model_validate(data)
    assert artifacts.expire_in_seconds == seconds
    assert artifacts.model_dump() == data


@pytest.mark.parametrize(
    "duration",
    [
        None,
        True,
        60,
        1.5,
        "",
        "0",
        "4294967296",
        "137y",
        "00h",
        "0d",
        "00w",
        "0m",
        "000y",
        "1.5d",
        "-1",
        "+1h",
        "1d2h",
        "1s",
        "1H",
        "1dd",
        "h",
        " 1",
        "1 ",
        "1\n",
        "１",
    ],
)
def test_invalid_artifact_retention(duration):
    with pytest.raises(ValidationError):
        ArtifactConfig.model_validate({"paths": ["out"], "expire_in": duration})


@pytest.mark.parametrize("digits", [8, 9, 10])
def test_long_retention_seconds(digits):
    duration = "1" + "0" * (digits - 1)
    artifacts = ArtifactConfig(paths=["out"], expire_in=duration)
    assert artifacts.expire_in_seconds == 10 ** (digits - 1)
    assert artifacts.model_dump() == {"paths": ["out"], "expire_in": duration}


def test_oversized_retention_rejected_before_integer_conversion():
    with pytest.raises(ValidationError, match="exceeds"):
        ArtifactConfig(paths=["out"], expire_in="1" + "0" * 4300)


@pytest.mark.parametrize(("suffix", "seconds"), [("", 1), ("d", 86400)])
def test_retention_with_many_leading_zeros(suffix, seconds):
    artifacts = ArtifactConfig(
        paths=["out"], expire_in="0" * 4300 + "1" + suffix
    )
    assert artifacts.expire_in_seconds == seconds
