# Orchestrator

Orchestrator runs pipelines. 
Pipelines can run asynchronously, however there is only a single orchestrator.
Implementation should make use of python coroutine.

PIPELINE_TIMEOUT maximum values can't exceed (2^32 - 1).

The following docker-compose snippet should allow other container in the ci 
network to resolv `orchestrator.ci.internal`:
```
  orchestrator:
    build: ./orchestrator
    volumes:
      - orchestrator-data:/data
    environment:
      PIPELINE_TIMEOUT: "${PIPELINE_TIMEOUT:-10800}"
      ARTIFACTS_MAX_SIZE: "${ARTIFACTS_MAX_SIZE:-268435456}"
      GIT_SERVER_URL: http://git.ci.internal:8080
    networks:
      ci:
        aliases:
          - orchestrator.ci.internal
```

## Storage

Mount `orchestrator-data` at `/data`. SQLite holds the authoritative pipeline
state. Only the orchestrator accesses this volume. Runners upload outputs
through the [orchestrator HTTP API](orchestrator-openapi.md).

| Path | Contents |
|---|---|
| `/data/orchestrator.db` | Pipeline and job state, dependencies, runner records, log chunks, published log and artifact metadata |
| `/data/artifacts/<pipeline_id>/<job_id>/artifacts.tar.gz` | Published job archive |
| `/data/logs/<pipeline_id>/<job_id>.logs` | Completed job log |

Archive must respects the following rules:
- must not exceed ARTIFACTS_MAX_SIZE (default to 256MB).
- no absolute path or path escaping the extraction directory.

### SQLite schema

When creating a pipeline, look up the repository by the trigger’s
`repository.url`. Store this URL in `clone_url` with a `UNIQUE NOT NULL`
constraint. If no row exists, insert one and let SQLite generate its
`INTEGER PRIMARY KEY`. Concurrent triggers for the same URL must reuse
the same row. The orchestrator uses this ID only internally as
`PIPELINE.repository_id`.

When accepting a job result, the orchestrator shall update the job outcome, 
completion timestamp, artifact expiration, dependent job states and pipeline 
status in a single SQLite transaction. Scheduling notifications shall occure 
only after commit. The same transaction semantics must be applied for 
cancellation and timeout processing. SQLite provide atomic operation, 
orchestrator should make a good use of it.

**Name reuse limitation.** If someone deletes `project` and creates a new
repository named `project` on the same server, both use the same clone URL.
The orchestrator groups their pipelines under one repository record.
Existing pipelines retain their commit SHAs, but those commits may no
longer be available from the reused URL.

Store durations in seconds and timestamps as Unix seconds.

```mermaid
erDiagram
    REPOSITORY {
        integer id PK
        text name
        text clone_url UK
    }
    PIPELINE {
        integer id PK
        integer repository_id FK
        text commit_sha
        text ref
        text trigger_kind
        text config_yaml
        text validation_error
        text status
        datetime created_at
        integer timeout_seconds
        datetime deadline
        datetime cancel_requested_at
        datetime finished_at
    }
    JOB {
        integer id PK
        integer pipeline_id FK
        text name
        text status
        text config_json
        integer timeout_seconds
        integer runner_id FK
        datetime queued_at
        datetime claimed_at
        datetime deadline
        datetime finished_at
        boolean result_received
        string failure_reason
        integer exit_code
        text error
    }
    JOB_DEPENDENCY {
        integer job_id PK, FK
        integer prerequisite_job_id PK, FK
    }
    RUNNER {
        integer id PK
        text name
        text tags_json
        datetime last_seen_at
    }
    ARTIFACT {
        integer id PK
        integer job_id FK, UK
        text storage_path
        text sha256
        integer size_bytes
        datetime published_at
        datetime expires_at "nullable until job finishes"
    }
    LOG {
        integer job_id PK, FK
        text storage_path
        integer size_bytes
        datetime published_at
        datetime expires_at
    }
    LOG_CHUNK {
        integer job_id PK, FK
        integer sequence_number PK
        text content
    }

    REPOSITORY ||--o{ PIPELINE : triggers
    PIPELINE ||--o{ JOB : contains
    JOB ||--o{ JOB_DEPENDENCY : requires
    JOB ||--o{ JOB_DEPENDENCY : "is prerequisite for"
    RUNNER o|--o{ JOB : executes
    JOB ||--o| ARTIFACT : produces
    JOB ||--o| LOG : produces
    JOB ||--o{ LOG_CHUNK : emits
```

### Logs and artifacts

A job may omit `artifacts` or declare one `ArtifactSpec`. Its `paths` list
must contain at least one path. The runner packages all selected files into
one archive with a single retention period (`expire_in`). The unique
`ARTIFACT.job_id` constraint allows at most one archive per job.

#### Log publication and retention

Stage chunks in `LOG_CHUNK`, deduplicating by job ID and sequence number.
When a job reaches `Success`, `Failed`, `Cancelled` or `TimedOut`, publish
one log if any chunks were received. Otherwise create no file or `LOG` row.

1. Concatenate available chunks in ascending sequence order, skipping gaps,
   into a temporary file beside the destination.
2. Atomically rename the file to its final path.
3. In one SQLite transaction, insert the `LOG` row with the final path, byte
   count, publication time and `expires_at = published_at + 604800` (seven days),
   then delete the job's staged chunks. The commit makes the log downloadable.

`GET /jobs/{id}/logs` returns `200` only if the `LOG` row and file exist and
`now < expires_at`. Otherwise return `404`. Periodically remove expired files
and their rows. Downloads and restarts never extend retention.

#### Artifact publication

SQLite and the filesystem cannot commit an artifact upload in one transaction.
Use this publication sequence so dependent jobs only see complete archives.

```mermaid
sequenceDiagram
    participant R as Runner
    participant O as Orchestrator
    participant F as Filesystem
    participant DB as SQLite
    R->>O: Upload artifact archive
    O->>F: Write temporary file beside destination
    O->>O: Validate size and compute SHA-256
    alt Invalid archive
        O->>F: Remove temporary file
        O-->>R: Reject upload
    else Valid archive
        O->>F: Atomically rename to final path
        O->>DB: Commit metadata with checksum, published_at and NULL expires_at
        O-->>R: Acknowledge upload
    end
```

Serialize publication with job terminalization. Once rename begins, finish
the metadata commit before processing cancellation or another terminal
transition. Accept success only when all required outputs are available.

#### Artifact retention

A committed artifact row records publication. Serve the archive immediately
when its file exists and `expires_at IS NULL OR now < expires_at`. While the
job is running, preserve the file and row regardless of publication age.

In the same transaction that first marks the producing job `Success`,
`Failed`, `Cancelled` or `TimedOut`, set any published archive's
`expires_at = job.finished_at + expire_in` using the validated duration in
seconds (default 604800). Apply this rule to runner results, cancellation,
deadline enforcement and recovery. Never change `published_at` or recompute
a stored expiry on retries, downloads or restarts.

Return 404 for unavailable or expired archives even before cleanup runs.
Periodically and at startup, delete expired files and their rows only when
`expires_at IS NOT NULL AND now >= expires_at`.

### Startup and failure recovery

Open or initialize the database. If initialization or recovery fails
irrecoverably, log the error and exit with a nonzero status so the service
supervisor can restart the orchestrator.

Before accepting requests, reconcile temporary files and published archives
with SQLite. Remove abandoned uploads and archives without committed metadata.
Treat a missing file as unavailable even if its metadata exists.

Remove temporary log files, final logs without committed metadata and expired
logs with their rows. Retry publication for terminal jobs with staged chunks
and no `LOG` row. Report missing files for unexpired rows as unavailable.
Preserve valid logs and their original expiry times.

SQLite rolls back incomplete creation transactions on recovery. Rebuild
scheduling state from committed jobs and dependencies even if the scheduler
was never notified. Do not fetch or validate the configuration again.
Expire overdue pipelines using persisted deadlines before processing overdue
claims, keep other running jobs assigned with their original deadlines, and
reevaluate pending jobs and pipeline outcomes. Never requeue a claimed job.

## Configuration retrieval

Before creating a pipeline, fetch the requested commit over HTTP once.
Return 404 for a missing repository or commit, 504 for retrieval timeout
and 502 for other upstream failures, including connection errors and Git
server errors. A successful lookup of a commit without `.ci.yml` returns
200. None of these outcomes creates a pipeline. If the file exists, create
a pipeline and return 201 after commit even if validation fails.
Do not retry retrieval or schedule background work for a rejected trigger.

## Atomic pipeline creation

After retrieving `.ci.yml`, capture `created_at` before parsing. Validate the
schema and dependency graph in memory, outside the SQLite write transaction.
Use a valid top-level `timeout` if present, otherwise `PIPELINE_TIMEOUT`.
Compute `deadline = created_at + timeout_seconds` once, including time spent
validating and waiting for the writer lock.

For a valid graph, mark excluded jobs and their descendants `Skipped`.
Queue eligible jobs with no prerequisites and leave the rest `Pending`.
Prepare the following initial state, applying the first matching row.

| Condition | Pipeline | Jobs and dependencies |
|---|---|---|
| Invalid configuration or DAG | `Failed` with a validation error | None |
| All jobs skipped | `Failed` without a validation error | Complete graph with every job skipped |
| Runnable work | `Queued` | Complete graph with initial job states |

In one SQLite transaction, resolve or insert the repository, insert the
pipeline with its revision, raw configuration, validation result and timing
data, then insert the jobs and dependency edges. Set `queued_at` for queued
jobs and `finished_at` for terminal records. Immediately before commit,
check the deadline again. If the pipeline is still `Queued` and already due,
apply the pipeline expiry rules in this transaction so it first appears as
`TimedOut`. Preserve terminal outcomes.

On a write failure, roll back the entire transaction and return 500 if the
request is still connected. Only after commit may readers see the pipeline,
the scheduler receive a notification, runners claim work or the trigger
receive 201. A crash before commit can lose the trigger. A crash after
commit can lose the response. Each repeated notification creates a distinct
pipeline even for the same revision.

## Pipeline timeout

`PIPELINE_TIMEOUT` must be a positive integer in seconds or startup fails.

Check deadlines periodically even without runner polls, and within each
transaction before changing state. At or after the deadline, atomically mark
the pipeline `TimedOut`, cancel pending and queued jobs with
`error = pipeline_timeout` and mark running jobs `TimedOut`. Preserve terminal
jobs. Never expire a cancelling or terminal pipeline. Reject new claims for
expired pipelines and apply the existing late result and upload rules.

Before taking a status snapshot for a job, pipeline or list, evaluate
deadlines for the affected pipelines and their jobs using one server
timestamp. Apply pipeline expiry first when deadlines coincide. Apply
due job expirations and recompute dependent jobs and pipeline outcomes
before returning the snapshot. A read at the deadline must already show
the transition, even if the periodic worker has not run.

## JobScheduler and JobDispatcher

A separate component JobScheduler is responsible of selecting jobs that are 
ready to run from the DAG. The component then send the job to the dispatcher.
Use FIFO ordering without priorities.

Register each runner under its supplied integer ID before accepting claims.
On restart, registration with the same ID and name refreshes tags without
changing existing assignments. Reject a different name for an existing ID.
Check the registered ID against the job assignment on every log upload,
artifact upload and result. The ID identifies the runner in this trusted
environment and does not authenticate it.

The dispatcher selects the first queued job matching the runner's tags using
`ORDER BY queued_at ASC, id ASC`. When timestamps match, the job with the
lower ID goes first. The dispatcher atomically records the runner ID, claim 
time and deadline and moves the job to `Running`. Set the job deadline to 
`min(claimed_at + job.timeout_seconds, pipeline.deadline)`.

## Job lifecycle

Each job runs at most once. A claimed job never returns to the queue.
If the runner crashes or job failed to complete, the orchestrator marks the job 
`TimedOut` at its deadline.

The specified timeout of the job (extracted from pipeline description) include 
runner processing (preparation, image pulling, artifacts retrieval, ...).

A job specifying runners tag that don't exist (not registered) will leave the 
job unclaimed and the pipeline stale until pipeline timeout.

Whole pipeline can be cancelled, and this have to be propagated to jobs states.
No mechanism exists for runners to know that the job has been cancelled, once 
a runner have started a job, it must run to completion, error or timeout.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Cancelled: Pipeline cancelled
    Pending --> Queued: Dependencies satisfied
    Pending --> Skipped: Unsuccessfull prerequisit
    Pending --> Skipped: Trigger excluded
    Queued --> Cancelled: Pipeline cancelled
    Queued --> Running: Runner receives job ID and deadline
    Running --> Cancelled: Pipeline cancelled
    Running --> Success: Exit code 0 and required outputs available
    Running --> Failed: Execution or infrastructure failure
    Running --> TimedOut: Runner reports timeout or deadline passes without a result
    Success --> [*]
    Failed --> [*]
    Skipped --> [*]
    Cancelled --> [*]
    TimedOut --> [*]
```

## HTTP retries and idempotency

Follow the [runner retry policy](runners.md#http-retry-policy). A lost
response can follow a committed write. Check registration and assignment
before acknowledging duplicates. Serialize conflicting writes per job so
overlapping attempts cannot both apply a change. Preserve the original
deadline across all requests.

### Claims

Each `POST /jobs/claim` is independent. Commit the assignment and deadline
atomically before responding. If the response is lost after commit, the job
remains assigned to that runner in `Running` state. The runner skips execution
of the unseen job and waits until its next poll, which may claim another job.
At the original deadline the orchestrator marks the unseen job `TimedOut`.
Never roll back or requeue an assignment because delivery failed.

### Repeatable operations

- **Registration.** Return 201 for a new runner. For the same ID and name,
  refresh tags, preserve assignments and return 200. A different name for
  the same ID returns 409.
- **Dependency downloads.** Each GET returns the complete available archive
  without changing retention. Return 404 if unavailable or expired.
- **Log chunks.** While running before the deadline, insert each
  `(job_id, sequence_number)` once. Return 204 for a new or identical chunk
  and 409 for conflicting content. Reject terminal or expired jobs with 409,
  even after staged chunks have been removed.
- **Artifact uploads.** While running before the deadline, compare the
  SHA-256 of the uploaded compressed bytes with the stored digest before
  publishing. Serialize the check through rename and metadata commit.
  Return 204 for the first publication or identical bytes. Discard duplicate
  temporary files without replacing the archive or changing publication metadata.
  Return 409 for different bytes or a terminal or expired job.
- **Results.** Validate the [failure reason](runners.md#failure-reasons) against the outcome.
  A non-null `exit_code` must be an integer from 0 through 4,294,967,295
  inclusive. Return 422 for invalid codes without accepting the result.
  Success requires zero and `EXECUTOR_FAILED` requires a positive code.
  Initialize `JOB.result_received` to false. On first acceptance,
  atomically set it to true and persist the outcome as job status,
  failure reason, exit code and error. Treat omitted optional fields as null.
  For an already accepted result, return 200 and the current job status
  if all fields match, even after the deadline. Return 409 for a conflicting 
  result. Neither case repeats finalization or dependency evaluation. An 
  orchestrator timeout or cancellation leaves the flag false and rejects late 
  results with 409, including a matching `TimedOut` outcome.

## Job execution protocol

Sequence of communication between runner and orchestrator.

```mermaid
sequenceDiagram
    participant R as Runner
    participant O as Orchestrator

    R->>O: POST /runners/register with runner ID, name and tags
    O-->>R: Runner status
    R->>O: POST /jobs/claim with runner ID and tags
    alt Assignment committed but response lost
        O--xR: Job specification lost
        R->>R: Wait for next independent poll
        O->>O: Expire unseen job at original deadline
    else Assignment received
        O-->>R: Job specification
        R->>R: Fetch the assigned commit into workspace/ and prepare inputs
        R->>R: Start backend with prepared workspace and job specification
        R->>O: POST /jobs/{id}/logs
        O-->>R: Logs received
        opt Job produces artifacts
            R->>O: POST /jobs/{id}/artifacts
            O-->>R: Artifacts available
        end
        R->>O: POST /jobs/{id}/result with outcome
        alt Identical previously accepted result
            O-->>R: Respond 200 without finalizing again
        else Conflicting, late or missing required outputs
            O-->>R: Reject with 409 and preserve state
        else Job still running before its deadline
            O->>O: Finalize job and evaluate dependent jobs
            O-->>R: Result acknowledged
        end
        R->>R: Cleanup even if delivery failed
    end
```

## Pipeline execution state

- A job that failed skip all the dependant subsequent jobs. Independent 
branch can continue execution.
- When all jobs are skipped the pipeline is failed.
- An invalid configuration led to a failed pipeline.
- The final pipeline state is computed after all jobs are terminal.
- Failure take precedence over cancellation.

```mermaid
stateDiagram-v2
    state Creation <<choice>>
    state Outcome <<choice>>
    [*] --> Creation
    Creation --> Failed: Invalid configuration or DAG
    Creation --> Failed: All jobs skipped
    Creation --> TimedOut: Runnable but already due
    Creation --> Queued: Runnable before deadline
    Queued --> TimedOut: Pipeline deadline
    Running --> TimedOut: Pipeline deadline
    TimedOut --> [*]
    Queued --> Running: First job claimed
    Queued --> Cancelling: Cancellation requested
    Running --> Cancelling: Cancellation requested
    Running --> Outcome: All jobs terminal
    Cancelling --> Outcome: All jobs terminal
    Outcome --> Failed: Any job failure or job timeout, or all jobs skipped
    Outcome --> Cancelled: Otherwise, cancellation requested
    Outcome --> Success: Otherwise
    Failed --> [*]
    Cancelled --> [*]
    Success --> [*]
```

## Internal runtime data structures

The orchestrator reconstructs these structures from SQLite after a restart.

| Structure             | Description |
|-----------------------|--------------------------------------------------|
| `PipelineConfig` | Maps job names to definitions parsed from the triggering commit's `.ci.yml`. |
| `JobDefinition` | Defines a job's execution environment, commands, dependencies and scheduling constraints. |
| `PipelineExecution`   | Tracks the execution and lifecycle of a pipeline. |
| `JobExecution`        | Tracks the execution and result of a job. |
| `JobAssignment`       | Associates a job with a runner and defines its execution deadline. |
| `DependencyGraph`     | Maintains job dependencies in both directions to facilitate scheduling. |
| `ArtifactMetadata`    | Tracks the location, size and expiration of a stored artifact. |

```mermaid
classDiagram
    class PipelineConfig {
        +Map jobs
    }
    class JobDefinition {
        +string image
        +string[] triggers
        +string[] needs
        +string[] tags
        +int timeout
        +string[] env
        +string[] commands
    }
    class PipelineExecution {
        +int pipeline_id
        +PipelineState state
        +TriggerKind trigger_kind
        +datetime created_at
        +int timeout_seconds
        +datetime deadline
        +datetime cancel_requested_at
        +datetime finished_at
    }
    class JobExecution {
        +int job_id
        +JobState state
        +datetime queued_at
        +datetime finished_at
        +string failure_reason
        +int exit_code
        +string error
    }
    class JobAssignment {
        +int runner_id
        +datetime claimed_at
        +datetime deadline
    }
    class DependencyGraph {
        +Map prerequisites
        +Map dependents
    }
    class ArtifactMetadata {
        +int artifact_id
        +string storage_path
        +int size_bytes
        +datetime published_at
        +datetime expires_at
    }

    PipelineExecution "1" *-- "0..1" PipelineConfig : validated configuration
    PipelineConfig "1" *-- "1..*" JobDefinition : jobs by name
    JobDefinition "1" *-- "0..1" ArtifactSpec : artifacts
    JobDefinition ..> JobSpecification : resolved for assignment
    PipelineExecution "1" *-- "0..*" JobExecution : jobs
    PipelineExecution "1" *-- "0..1" DependencyGraph : dependencies
    JobExecution "1" *-- "0..1" JobAssignment : assignment
    JobExecution "1" *-- "0..1" ArtifactMetadata : artifact
    JobExecution --> JobDefinition : configuration
    JobAssignment --> RunnerSummary : assigned runner
```

The API reference defines [ArtifactSpec](orchestrator-openapi.md#artifactspec),
[JobSpecification](orchestrator-openapi.md#jobspecification) and
[RunnerSummary](orchestrator-openapi.md#runnersummary).

When building a `JobSpecification`, the orchestrator includes each direct
dependency’s job ID and exact name from `.ci.yml` in `dependencies`.
