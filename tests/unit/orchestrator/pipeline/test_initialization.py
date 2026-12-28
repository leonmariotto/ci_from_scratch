from dataclasses import FrozenInstanceError
from types import MappingProxyType

import pytest

from orchestrator.pipeline import TriggerKind, parse_pipeline
from orchestrator.pipeline.initialization import (
    InitialJob,
    InitialJobStatus,
    InitialPipeline,
    InitialPipelineStatus,
    TriggerRevision,
)

SOURCE = """
jobs:
  Build: {image: alpine, commands: [], triggers: [push], env: [KEY=sentinel]}
  build: {image: alpine, commands: [], triggers: [push], needs: [Build]}

"""


def test_initial_records_preserve_inputs_and_isolate_job_state():
    revision = TriggerRevision(
        "https://example.org/project",
        "a" * 40,
        "refs/heads/main",
        TriggerKind.PUSH,
    )

    def snapshot():
        parsed = parse_pipeline(SOURCE)
        jobs = {
            name: InitialJob(
                name=name,
                status=InitialJobStatus.PENDING
                if job.needs
                else InitialJobStatus.QUEUED,
                image=job.image,
                commands=tuple(job.commands),
                triggers=tuple(job.triggers),
                needs=tuple(job.needs),
                tags=tuple(job.tags),
                env=tuple(job.env),
                artifacts=None,
                timeout_seconds=job.timeout,
                queued_at=None if job.needs else 1000,
                finished_at=None,
            )
            for name, job in parsed.config.jobs.items()
        }
        pipeline = InitialPipeline(
            revision=revision,
            source=SOURCE,
            status=InitialPipelineStatus.QUEUED,
            validation_error=None,
            created_at=1000,
            timeout_seconds=120,
            deadline=1120,
            finished_at=None,
            jobs=jobs,
            graph=parsed.graph,
        )
        jobs.clear()
        return pipeline

    first, second = snapshot(), snapshot()
    assert first == second
    assert first.revision == revision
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
