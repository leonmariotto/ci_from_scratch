"""Simulated runner polls and competing operations on independent connections."""

import sqlite3
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier, Event

import pytest

from orchestrator.persistence import (
    ExecutionStore,
    RunnerRegistration,
    read_transaction,
    repository,
    write_transaction,
)
from orchestrator.pipeline import (
    CommandDecision,
    JobAssignment,
    JobResult,
    JobStatus,
    PipelineStatus,
    RunnerId,
    TriggerKind,
    TriggerRevision,
)

REVISION = TriggerRevision(
    "http://git/git/project.git", "a" * 40, "refs/heads/main", TriggerKind.PUSH
)
LINUX = RunnerRegistration(RunnerId(1), "linux", ("linux",))
GPU = RunnerRegistration(RunnerId(2), "gpu", ("gpu",))
SUCCESS = JobResult(outcome=JobStatus.SUCCESS, exit_code=0)
ROOTS = """jobs:
  build: {image: alpine, commands: [], triggers: [push], tags: [linux]}
  check: {image: alpine, commands: [], triggers: [push], tags: [gpu]}
"""


@pytest.fixture
def store(tmp_path: Path) -> ExecutionStore:
    db = ExecutionStore.open(tmp_path / "db", lambda: 100)
    db.register_runner(LINUX)
    db.register_runner(GPU)
    return db


def race[A, B](left: Callable[[], A], right: Callable[[], B]) -> tuple[A, B]:
    barrier = Barrier(2, timeout=5)

    def start[T](operation: Callable[[], T]) -> T:
        barrier.wait()
        return operation()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(start, left)
        second = pool.submit(start, right)
        return first.result(timeout=10), second.result(timeout=10)


def test_refresh_and_poll_observe_one_serial_order(store):
    run = store.create_pipeline(REVISION, ROOTS)
    refreshed = replace(LINUX, tags=GPU.tags)
    result, job = race(
        lambda: store.register_runner(refreshed),
        lambda: store.claim_next(LINUX.runner_id),
    )
    # If the poll won, the refresh must already see its assignment.
    assert job is not None
    if result.runner.current_jobs:
        (active,) = result.runner.current_jobs
        assert active.job_id == job.job_id == run.job_ids["build"]
    else:
        assert job.job_id == run.job_ids["check"]
    current = store.get_runner(LINUX.runner_id)
    assert current.tags == GPU.tags
    assert [item.job_id for item in current.current_jobs] == [job.job_id]


def test_poll_samples_time_after_waiting_for_writer(store, monkeypatch):
    expired = store.create_pipeline(REVISION, "timeout: 5\n" + ROOTS)
    ready = store.create_pipeline(REVISION, ROOTS)
    now = 104
    waiting = Event()
    connect = sqlite3.connect

    def traced_connect(*args, **kwargs):
        connection = connect(*args, **kwargs)

        def trace(statement):
            if statement == "BEGIN IMMEDIATE":
                waiting.set()

        connection.set_trace_callback(trace)
        return connection

    poller = replace(store, clock=lambda: now)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with write_transaction(store.path):
            monkeypatch.setattr(sqlite3, "connect", traced_connect)
            future = pool.submit(poller.claim_next, LINUX.runner_id)
            assert waiting.wait(timeout=3)
            assert not future.done()
            now = 105
        job = future.result(timeout=5)
    assert job is not None and job.job_id == ready.job_ids["build"]
    assert job.deadline == 705
    with read_transaction(store.path) as connection:
        state = repository.load(connection, expired.pipeline_id).execution
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.finished_at == 105


@pytest.mark.parametrize("operation", ["claim", "cancel", "result"])
def test_sweep_race_at_pipeline_deadline(store, operation):
    run = store.create_pipeline(REVISION, "timeout: 5\n" + ROOTS)
    job = store.claim_next(LINUX.runner_id)
    assert job is not None and job.deadline == 105
    due = replace(store, clock=lambda: 105)
    with write_transaction(store.path) as connection:
        connection.execute("""CREATE TRIGGER forbid_refinalization
            BEFORE UPDATE ON PIPELINE WHEN OLD.finished_at IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'pipeline finalized twice'); END""")
        connection.execute("""CREATE TRIGGER forbid_job_refinalization
            BEFORE UPDATE ON JOB WHEN OLD.finished_at IS NOT NULL
            BEGIN SELECT RAISE(ABORT, 'job finalized twice'); END""")

    def compete():
        if operation == "claim":
            assert due.claim_next(GPU.runner_id) is None
        elif operation == "cancel":
            assert (
                due.cancel_pipeline(run.pipeline_id).decision
                is CommandDecision.STATE_CONFLICT
            )
        else:
            result = due.report_result(
                job.job_id, LINUX.runner_id, SUCCESS, outputs_available=True
            )
            assert result.decision is CommandDecision.STATE_CONFLICT

    race(due.expire_due, compete)
    with read_transaction(store.path) as connection:
        state = repository.load(connection, run.pipeline_id).execution
        assert state.status is PipelineStatus.TIMED_OUT
        assert state.finished_at == 105
        assert state.cancel_requested_at is None
        assert state.jobs["build"].status is JobStatus.TIMED_OUT
        assert not state.jobs["build"].result_received
        assert state.jobs["check"].status is JobStatus.CANCELLED
        assert state.jobs["check"].assignment is None
        assert state.jobs["check"].error == "pipeline_timeout"


def test_runner_lifecycle_across_restart(store, monkeypatch):
    graph = store.create_pipeline(
        REVISION,
        ROOTS
        + """  publish:
    image: alpine
    commands: []
    tags: [linux]
    triggers: [push]
    needs: [build, check]
""",
    )
    lost = store.create_pipeline(
        REVISION,
        """jobs:
  unseen: {image: alpine, commands: [], triggers: [push], tags: [gpu], timeout: 5}
""",
    )
    build = store.claim_next(LINUX.runner_id)
    check = store.claim_next(GPU.runner_id)
    assert build is not None and build.job_id == graph.job_ids["build"]
    assert check is not None and check.job_id == graph.job_ids["check"]
    store.claim_next(GPU.runner_id)  # Simulate a lost response.

    def report(job_id, runner, outcome=SUCCESS, available=True):
        return store.report_result(
            job_id, runner, outcome, outputs_available=available
        ).decision

    assert report(build.job_id, GPU.runner_id) is CommandDecision.WRONG_RUNNER
    assert (
        report(build.job_id, LINUX.runner_id, available=False)
        is CommandDecision.MISSING_OUTPUTS
    )
    assert report(build.job_id, LINUX.runner_id) is CommandDecision.ACCEPTED
    assert store.claim_next(LINUX.runner_id) is None
    assert report(check.job_id, GPU.runner_id) is CommandDecision.ACCEPTED

    def forbidden(*args, **kwargs):
        pytest.fail("Recovery must use the persisted graph")

    monkeypatch.setattr(
        "orchestrator.persistence.store.initialize_pipeline", forbidden
    )
    store = ExecutionStore.open(store.path, lambda: 103)
    assert (
        report(check.job_id, GPU.runner_id) is CommandDecision.IDENTICAL_RETRY
    )
    assert (
        report(
            check.job_id, GPU.runner_id, JobResult(outcome=JobStatus.TIMED_OUT)
        )
        is CommandDecision.RESULT_CONFLICT
    )
    assert store.claim_next(GPU.runner_id) is None
    with read_transaction(store.path) as connection:
        state = repository.load(connection, lost.pipeline_id).execution
        assert state.jobs["unseen"].status is JobStatus.RUNNING
        assert state.jobs["unseen"].assignment == JobAssignment(
            runner_id=GPU.runner_id, claimed_at=100, deadline=105
        )
        graph_state = repository.load(connection, graph.pipeline_id).execution
        assert graph_state.jobs["publish"].queued_at == 100
    publish = store.claim_next(LINUX.runner_id)
    assert publish is not None and publish.job_id == graph.job_ids["publish"]
    assert [dep.job_id for dep in publish.dependencies] == [
        build.job_id,
        check.job_id,
    ]
    assert report(publish.job_id, LINUX.runner_id) is CommandDecision.ACCEPTED
    store = replace(store, clock=lambda: 105)
    store.expire_due()
    with read_transaction(store.path) as connection:
        unseen = repository.load(connection, lost.pipeline_id).execution.jobs[
            "unseen"
        ]
        assert unseen.status is JobStatus.TIMED_OUT
        assert unseen.finished_at == 105
        assert not unseen.result_received
    assert (
        store.get_pipeline(graph.pipeline_id).status is PipelineStatus.SUCCESS
    )
    assert store.get_pipeline(lost.pipeline_id).status is PipelineStatus.FAILED
    assert store.get_job(lost.job_ids["unseen"]).status is JobStatus.TIMED_OUT
    assert [runner.current_jobs for runner in store.list_runners()] == [(), ()]
