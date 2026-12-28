from dataclasses import FrozenInstanceError
from types import MappingProxyType
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from orchestrator.pipeline import (
    InitialArtifacts,
    InitialJobStatus,
    InitialPipelineStatus,
    TriggerKind,
    TriggerRevision,
    initialize_pipeline,
)
from orchestrator.pipeline.loader import load_pipeline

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
    "value", ['"15"', '!!int "15"', "15.0", "true", "0", "-1", "null"]
)
def test_invalid_override(value):
    result = initialize(f"timeout: {value}" + SOURCE)
    assert result.status is InitialPipelineStatus.FAILED
    assert result.validation_error == "Invalid pipeline schema"
    assert result.deadline == 1120


@pytest.mark.parametrize("default", [False, 0, -1, "15", 1.5])
def test_bad_service_default(default):
    with pytest.raises(ValidationError):
        initialize("timeout: 15" + SOURCE, default)


@pytest.mark.parametrize(
    ("source", "category", "timeout"),
    [
        ("", "Invalid pipeline YAML", 120),
        ("timeout: 15\njobs: [", "Invalid pipeline YAML at line", 120),
        ("timeout: 15\ntimeout: 30" + SOURCE, "Duplicate YAML key", 120),
        (
            "timeout: 15" + SOURCE.replace("build:", "Build:"),
            "Duplicate YAML key",
            120,
        ),
        (
            "timeout: 15" + SOURCE.replace("commands: [], ", ""),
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
            SOURCE.replace("KEY=sentinel", "&var sentinel").replace(
                "[Build]", "[*var]"
            ),
            "Invalid dependency graph",
            120,
        ),
    ],
)
def test_invalid_pipeline(source, category, timeout):
    with patch(
        "orchestrator.pipeline.initialization.evaluate_eligibility"
    ) as evaluate:
        result = initialize(source)
    evaluate.assert_not_called()
    assert result.revision == REVISION
    assert result.source == source
    assert result.status is InitialPipelineStatus.FAILED
    assert result.validation_error and result.validation_error.startswith(
        category
    )
    assert "sentinel" not in repr(result)
    assert result.created_at == result.finished_at == 1000
    assert result.timeout_seconds == timeout
    assert result.deadline == 1000 + timeout
    assert not result.jobs
    assert not result.graph.predecessors
    assert not result.graph.dependents
    assert not result.graph.topological_order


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
        InitialPipelineStatus.FAILED
        if excluded
        else InitialPipelineStatus.QUEUED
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
            assert state == (InitialJobStatus.SKIPPED, None, 1000)
        elif name == "A":
            assert state == (InitialJobStatus.QUEUED, 1000, None)
            assert job.commands == ()
        else:
            assert state == (InitialJobStatus.PENDING, None, None)
    job = result.jobs["B"]
    assert job.timeout_seconds == 7
    assert job.commands == ("make",)
    assert job.tags == ("linux",)
    assert job.triggers == ("push",)
    assert job.artifacts == InitialArtifacts(("out",), "1h", 3600)
    with pytest.raises(FrozenInstanceError):
        job.artifacts.__setattr__("paths", ())


def test_independent_chain_and_single_decode():
    with patch(
        "orchestrator.pipeline.initialization.load_pipeline",
        wraps=load_pipeline,
    ) as decode:
        result = initialize(DIAMOND + SOURCE.split("jobs:")[1])
    decode.assert_called_once()
    assert result.jobs["Build"].status is InitialJobStatus.QUEUED
    assert result.jobs["build"].status is InitialJobStatus.PENDING


def test_acceptance_example():
    source = DIAMOND.replace("triggers: [], needs: [A]", "triggers: []")
    queued = initialize(source)
    assert queued.status is InitialPipelineStatus.QUEUED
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
    assert skipped.status is InitialPipelineStatus.FAILED
    assert skipped.validation_error is None
    assert skipped.graph == queued.graph
    assert len(skipped.jobs) == 4
    assert all(
        job.status is InitialJobStatus.SKIPPED for job in skipped.jobs.values()
    )

    invalid = initialize(excluded.replace("[B, C]", "[B, missing]"))
    assert invalid.status is InitialPipelineStatus.FAILED
    assert invalid.validation_error
    assert not invalid.jobs and not invalid.graph.predecessors
