"""Version 1 of the orchestrator database. Execute each statement separately."""

SCHEMA = (
    # Group pipeline history by exact clone URL.
    """CREATE TABLE REPOSITORY (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        clone_url TEXT NOT NULL UNIQUE
    ) STRICT""",
    # Keep the original YAML, revision and lifecycle of each run.
    """CREATE TABLE PIPELINE (
        id INTEGER PRIMARY KEY,
        repository_id INTEGER NOT NULL REFERENCES REPOSITORY(id),
        commit_sha TEXT NOT NULL,
        ref TEXT NOT NULL,
        trigger_kind TEXT NOT NULL CHECK (trigger_kind = 'push'),
        config_yaml TEXT NOT NULL,
        validation_error TEXT,
        status TEXT NOT NULL CHECK (status IN (
            'Queued', 'Running', 'Cancelling', 'Failed', 'Cancelled',
            'TimedOut', 'Success'
        )),
        created_at INTEGER NOT NULL,
        timeout_seconds INTEGER NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 4294967295),
        deadline INTEGER NOT NULL,
        cancel_requested_at INTEGER,
        finished_at INTEGER
    ) STRICT""",
    # Require runners to supply their own IDs at registration.
    """CREATE TABLE RUNNER (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL,
        tags_json TEXT NOT NULL,
        last_seen_at INTEGER NOT NULL
    ) STRICT, WITHOUT ROWID""",
    # Track configuration, assignment and results per named job in a run.
    """CREATE TABLE JOB (
        id INTEGER PRIMARY KEY,
        pipeline_id INTEGER NOT NULL REFERENCES PIPELINE(id),
        name TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN (
            'Pending', 'Queued', 'Running', 'Success', 'Failed',
            'TimedOut', 'Skipped', 'Cancelled'
        )),
        config_json TEXT NOT NULL,
        timeout_seconds INTEGER NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 4294967295),
        runner_id INTEGER REFERENCES RUNNER(id),
        queued_at INTEGER,
        claimed_at INTEGER,
        deadline INTEGER,
        finished_at INTEGER,
        result_received INTEGER NOT NULL DEFAULT 0 CHECK (result_received IN (0, 1)),
        failure_reason TEXT CHECK (failure_reason IN (
            'EXECUTOR_FAILED', 'INTERNAL_ERROR', 'BACKEND_ERROR',
            'SOURCE_FETCH_ERROR', 'DEPENDENCY_ERROR', 'ARTIFACT_ERROR'
        )),
        exit_code INTEGER,
        error TEXT,
        UNIQUE (pipeline_id, name)
    ) STRICT""",
    # Record each direct prerequisite once per job.
    """CREATE TABLE JOB_DEPENDENCY (
        job_id INTEGER NOT NULL REFERENCES JOB(id),
        prerequisite_job_id INTEGER NOT NULL REFERENCES JOB(id),
        PRIMARY KEY (job_id, prerequisite_job_id)
    ) STRICT, WITHOUT ROWID""",
    # Reject dependencies between jobs in different pipelines.
    """CREATE TRIGGER dependency_same_pipeline
    BEFORE INSERT ON JOB_DEPENDENCY
    WHEN (SELECT pipeline_id FROM JOB WHERE id = NEW.job_id)
      <> (SELECT pipeline_id FROM JOB WHERE id = NEW.prerequisite_job_id)
    BEGIN
        SELECT RAISE(ABORT, 'cross-pipeline dependency');
    END""",
    # Prevent updates from redirecting an existing dependency.
    """CREATE TRIGGER dependency_immutable
    BEFORE UPDATE ON JOB_DEPENDENCY
    BEGIN
        SELECT RAISE(ABORT, 'job dependencies are immutable');
    END""",
    # Keep job IDs and pipeline membership fixed as job state changes.
    """CREATE TRIGGER job_identity_immutable
    BEFORE UPDATE ON JOB
    WHEN NEW.id <> OLD.id OR NEW.pipeline_id <> OLD.pipeline_id
    BEGIN
        SELECT RAISE(ABORT, 'job identity is immutable');
    END""",
    # Speed up lookups of jobs that depend on a given prerequisite.
    """CREATE INDEX dependency_by_prerequisite
    ON JOB_DEPENDENCY(prerequisite_job_id)""",
    # Block REPLACE on linked jobs because it bypasses UPDATE triggers.
    """CREATE TRIGGER prevent_linked_job_replacement
    AFTER INSERT ON JOB
    WHEN EXISTS (
        SELECT 1 FROM JOB_DEPENDENCY
        WHERE job_id = NEW.id OR prerequisite_job_id = NEW.id
    )
    BEGIN
        SELECT RAISE(ABORT, 'cannot replace a linked job');
    END""",
)
