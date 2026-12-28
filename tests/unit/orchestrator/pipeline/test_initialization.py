from dataclasses import FrozenInstanceError
from types import MappingProxyType
from unittest.mock import patch

import pytest
import yaml
from pydantic import ValidationError

from orchestrator.pipeline import (
    InitialArtifacts,
    JobEligibility,
    JobStatus,
    PipelineStatus,
    PipelineValidationError,
    TriggerKind,
    TriggerRevision,
    evaluate_eligibility,
    initialize_pipeline,
)

SOURCE = """
jobs:
  Build: {image: alpine, commands: [], triggers: [push], env: [KEY=sentinel]}
  build: {image: alpine, commands: [], triggers: [push], needs: [Build]}

"""


REVISION = TriggerRevision(
    "https://example.org/project", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)


def initialize(source=SOURCE, default=120):
    return initialize_pipeline(
        REVISION, source, created_at=1000, default_timeout_seconds=default
    )


def test_initial_records_preserve_inputs_and_isolate_job_state():
    first, second = initialize(), initialize()
    assert first == second
    assert first.revision == REVISION
    assert first.source == SOURCE
    assert first.graph.predecessors == {"Build": (), "build": ("Build",)}
    assert tuple(first.jobs) == ("Build", "build")
    job = first.jobs["Build"]
    assert job is not second.jobs["Build"]
    assert job.env == ("KEY=sentinel",)
    assert "sentinel" not in repr(job)
    assert "sentinel" not in repr(first)
    assert isinstance(first.jobs, MappingProxyType)
    with pytest.raises(FrozenInstanceError):
        job.__setattr__("queued_at", 42)


@pytest.mark.parametrize(
    ("prefix", "timeout"),
    [("", 120), ("timeout: 10800", 10800), ("timeout: 15", 15)],
)
def test_timeout(prefix, timeout):
    result = initialize(prefix + SOURCE)
    assert result.timeout_seconds == timeout
    assert result.deadline == 1000 + timeout
    assert result.jobs["Build"].timeout_seconds == 600


@pytest.mark.parametrize(
    "value",
    ['"15"', '!!int "15"', "15.0", "true", "0", "-1", "null", "4294967296"],
)
def test_invalid_override(value):
    result = initialize(f"timeout: {value}" + SOURCE)
    assert result.status is PipelineStatus.FAILED
    assert result.validation_error == "Invalid pipeline schema"
    assert not result.jobs
    assert result.timeout_seconds == 120
    assert result.deadline == 1120


@pytest.mark.parametrize("default", [1, 2**32 - 1])
def test_service_default_boundaries(default):
    result = initialize(default=default)
    assert result.status is PipelineStatus.QUEUED
    assert result.timeout_seconds == default
    assert result.deadline == 1000 + default


@pytest.mark.parametrize("default", [False, 0, -1, "15", 1.5, 2**32])
def test_bad_service_default(default):
    with pytest.raises(ValidationError):
        initialize("timeout: 15" + SOURCE, default)


@pytest.mark.parametrize(
    ("source", "diagnostic", "timeout"),
    [
        ("", "Invalid pipeline YAML", 120),
        (
            "timeout: 15\njobs: [",
            "Invalid pipeline YAML at line 2, column 8",
            120,
        ),
        (
            "timeout: 15\ntimeout: 30" + SOURCE,
            "Duplicate YAML key at line 2, column 1",
            120,
        ),
        (
            "timeout: 15" + SOURCE.replace("build:", "Build:"),
            "Duplicate YAML key at line 4, column 3",
            120,
        ),
        (
            "timeout: 15" + SOURCE.replace("commands: [], ", ""),
            "Invalid pipeline schema",
            15,
        ),
        (
            "timeout: 15" + SOURCE.replace("env:", "timeout: 4294967296, env:"),
            "Invalid pipeline schema",
            15,
        ),
        (
            "timeout: 15"
            + SOURCE.replace(
                "env:", "artifacts: {paths: [out], expire_in: 137y}, env:"
            ),
            "Invalid pipeline schema",
            15,
        ),
        (
            "timeout: 15" + SOURCE.replace("[Build]", "[missing]"),
            "Invalid dependency graph",
            15,
        ),
        (
            "timeout: 15"
            + SOURCE.replace("env:", "needs: [build], env:").replace(
                "[push]", "[]"
            ),
            "Invalid dependency graph",
            15,
        ),
        (
            SOURCE
            + "  loop: {image: alpine, commands: [], triggers: [push], needs: [loop]}",
            "Invalid dependency graph",
            120,
        ),
        (
            SOURCE.replace("KEY=sentinel", "&var sentinel").replace(
                "[Build]", "[*var]"
            ),
            "Invalid dependency graph",
            120,
        ),
    ],
)
def test_invalid_pipeline(source, diagnostic, timeout):
    with patch(
        "orchestrator.pipeline.initialization.evaluate_eligibility"
    ) as evaluate:
        result = initialize(source)
    evaluate.assert_not_called()
    assert result.revision == REVISION
    assert result.source == source
    assert result.status is PipelineStatus.FAILED
    assert result.validation_error == diagnostic
    assert "sentinel" not in repr(result)
    assert result.created_at == result.finished_at == 1000
    assert result.timeout_seconds == timeout
    assert result.deadline == 1000 + timeout
    assert not result.jobs
    assert not result.graph.predecessors
    assert not result.graph.dependents
    assert not result.graph.topological_order


def test_uncategorized_validation_error_does_not_expose_message():
    with patch(
        "orchestrator.pipeline.initialization.validate_document",
        side_effect=PipelineValidationError("KEY=sentinel"),
    ):
        result = initialize("timeout: 15" + SOURCE)
    assert result.validation_error == "Invalid pipeline configuration"
    assert result.status is PipelineStatus.FAILED
    assert result.deadline == 1015
    assert not result.jobs


def test_unexpected_error_propagates():
    with (
        patch(
            "orchestrator.pipeline.initialization.validate_document",
            side_effect=RuntimeError,
        ),
        pytest.raises(RuntimeError),
    ):
        initialize()


DIAMOND = """
jobs:
  A: {image: alpine, commands: [], triggers: [push]}
  B: {image: alpine, commands: [make], triggers: [push], needs: [A], timeout: 7, tags: [linux], artifacts: {paths: [out], expire_in: 1h}}
  C: {image: alpine, commands: [], triggers: [], needs: [A]}
  D: {image: alpine, commands: [], triggers: [push], needs: [B, C]}
"""


@pytest.mark.parametrize("excluded", [False, True])
def test_diamond(excluded):
    source = DIAMOND.replace("[push]", "[]", 1) if excluded else DIAMOND
    result = initialize(source)
    assert result.status is (
        PipelineStatus.FAILED if excluded else PipelineStatus.QUEUED
    )
    assert result.finished_at == (1000 if excluded else None)
    assert result.deadline == 1120
    assert result.validation_error is None
    assert result.graph.predecessors == {
        "A": (),
        "B": ("A",),
        "C": ("A",),
        "D": ("B", "C"),
    }
    assert tuple(result.jobs) == ("A", "B", "C", "D")
    for name, job in result.jobs.items():
        assert job.name == name
        assert job.needs == result.graph.predecessors[name]
        state = (job.status, job.queued_at, job.finished_at)
        if excluded or name in ("C", "D"):
            assert state == (JobStatus.SKIPPED, None, 1000)
        elif name == "A":
            assert state == (JobStatus.QUEUED, 1000, None)
            assert job.commands == ()
        else:
            assert state == (JobStatus.PENDING, None, None)
    job = result.jobs["B"]
    assert job.timeout_seconds == 7
    assert job.commands == ("make",)
    assert job.tags == ("linux",)
    assert job.triggers == ("push",)
    assert job.artifacts == InitialArtifacts(("out",), "1h", 3600)
    with pytest.raises(FrozenInstanceError):
        job.artifacts.__setattr__("paths", ())


@pytest.mark.parametrize(
    ("source", "status", "error"),
    [
        (DIAMOND, PipelineStatus.QUEUED, None),
        (
            DIAMOND.replace("[push]", "[]", 1),
            PipelineStatus.FAILED,
            None,
        ),
        (
            DIAMOND.replace("[B, C]", "[B, missing]"),
            PipelineStatus.FAILED,
            "Invalid dependency graph",
        ),
        (
            "jobs: [",
            PipelineStatus.FAILED,
            "Invalid pipeline YAML at line 1, column 8",
        ),
    ],
)
def test_repeatable_initialization(source, status, error):
    def snapshot():
        with patch("yaml.load", wraps=yaml.load) as decode:
            result = initialize(source)
        decode.assert_called_once()
        assert decode.call_args.args == (source,)
        return result

    first, second = snapshot(), snapshot()
    assert first == second
    assert first.status is status
    assert first.validation_error == error
    assert first.revision == REVISION
    assert first.source == source
    assert first.created_at == 1000
    assert first.timeout_seconds == 120
    assert first.deadline == 1120
    assert first.finished_at == (
        None if status is PipelineStatus.QUEUED else 1000
    )
    assert first.graph is not second.graph
    assert first.jobs is not second.jobs
    for name, job in first.jobs.items():
        assert job is not second.jobs[name]
        if job.artifacts is not None:
            assert job.artifacts is not second.jobs[name].artifacts


def test_independent_chain():
    source = (
        DIAMOND
        + SOURCE.split("jobs:")[1]
        + """
  publish: {image: alpine, commands: [], triggers: [push], needs: [build]}
"""
    )
    with patch(
        "orchestrator.pipeline.initialization.evaluate_eligibility",
        wraps=evaluate_eligibility,
    ) as evaluate:
        result = initialize(source)
    evaluate.assert_called_once()
    assert tuple(result.jobs) == (
        "A",
        "B",
        "C",
        "D",
        "Build",
        "build",
        "publish",
    )
    assert result.jobs["Build"].status is JobStatus.QUEUED
    assert result.jobs["build"].status is JobStatus.PENDING
    assert result.jobs["publish"].status is JobStatus.PENDING
    assert result.graph.predecessors["publish"] == ("build",)
    assert result.graph.dependents == {
        "A": ("B", "C"),
        "B": ("D",),
        "C": ("D",),
        "D": (),
        "Build": ("build",),
        "build": ("publish",),
        "publish": (),
    }


def test_missing_eligibility_is_an_internal_error():
    with (
        patch(
            "orchestrator.pipeline.initialization.evaluate_eligibility",
            return_value=JobEligibility(frozenset(), frozenset(), frozenset()),
        ),
        pytest.raises(ValueError, match="Missing eligibility"),
    ):
        initialize()


def test_acceptance_example():
    source = DIAMOND.replace("triggers: [], needs: [A]", "triggers: []")
    queued = initialize(source)
    assert queued.status is PipelineStatus.QUEUED
    assert queued.deadline == 1120
    assert [job.status for job in queued.jobs.values()] == [
        "Queued",
        "Pending",
        "Skipped",
        "Skipped",
    ]
    assert queued.graph.predecessors == {
        "A": (),
        "B": ("A",),
        "C": (),
        "D": ("B", "C"),
    }

    excluded = source.replace("[push]", "[]", 1)
    skipped = initialize(excluded)
    assert skipped.status is PipelineStatus.FAILED
    assert skipped.validation_error is None
    assert skipped.graph == queued.graph
    assert len(skipped.jobs) == 4
    assert all(job.status is JobStatus.SKIPPED for job in skipped.jobs.values())

    invalid = initialize(excluded.replace("[B, C]", "[B, missing]"))
    assert invalid.status is PipelineStatus.FAILED
    assert invalid.validation_error
    assert not invalid.jobs and not invalid.graph.predecessors
