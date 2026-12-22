# Orchestrator

Orchestrator runs pipelines. 
Pipelines can run asynchronously, however there is only a single orchestrator.
Implementation should make use of python coroutine.

The following docker-compose snippet should allow other container in the ci 
network to resolv `orchestrator.ci.internal`:
```
  orchestrator:
    build: ./orchestrator
    volumes:
      - orchestrator-data:/data
    environment:
      GIT_SERVER_URL: http://git.ci.internal:8080
    networks:
      ci:
        aliases:
          - orchestrator.ci.internal
```

## Storage

Mount `orchestrator-data` at `/data`. SQLite holds the authoritative pipeline
state. Only the orchestrator accesses this volume. Runners upload outputs
through the [HTTP API](api.md).

| Path | Contents |
|---|---|
| `/data/orchestrator.db` | Pipeline and job state, dependencies, runner records, log chunks and artifact metadata |
| `/data/artifacts/<pipeline_id>/<job_id>/artifacts.tar.gz` | Published job archive |
| `/data/logs/<pipeline_id>/<job_id>.logs` | Completed job log |

### SQLite schema

Store durations in seconds and timestamps as Unix seconds.

```mermaid
erDiagram
    REPOSITORY {
        integer id PK
        text name
        text clone_url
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
        integer size_bytes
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
    JOB ||--o{ LOG_CHUNK : emits
```

### Logs and artifacts

A job may omit `artifacts` or declare one `ArtifactSpec`. Its `paths` list
must contain at least one path. The runner packages all selected files into
one archive with a single retention period (`expire_in`). The unique
`ARTIFACT.job_id` constraint allows at most one archive per job.

Runners forward numbered log chunks during execution. Stage them in
`LOG_CHUNK`, deduplicating by job ID and sequence number. After execution,
assemble the final log in sequence order and publish it by renaming a
temporary file. Delete staged chunks only after the final file is available.

Logs chunk are concatened regardless of missing chunk if any. If job timeout 
the recorded log must be saved. Log expiry are set to a default of 7d, this 
setting is fixed for now.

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
    O->>O: Validate size and optional checksum
    alt Invalid archive
        O->>F: Remove temporary file
        O-->>R: Reject upload
    else Valid archive
        O->>F: Atomically rename to final path
        O->>DB: Commit artifact metadata and expiry
        O-->>R: Acknowledge upload
    end
```

If a cancellation occure between renaming and metadata commit in SQLite the 
metadata write must happen anyway and ignore the cancelation temporarily.

Accept a successful result only when all required outputs are available.
Apply a retention period to every stored log and archive.

### Startup and failure recovery

Open or initialize the database. If initialization or recovery fails
irrecoverably, log the error and exit with a nonzero status so the service
supervisor can restart the orchestrator.

Before accepting requests, reconcile temporary files and published archives
with SQLite. Remove abandoned uploads and archives without committed metadata.
Treat a missing file as unavailable even if its metadata exists.

Rebuild scheduling state from persisted jobs and dependencies. Expire overdue
claims, keep other running jobs assigned with their original deadlines, and
reevaluate pending jobs and pipeline outcomes. Never requeue a claimed job.

## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

The `.ci.yml` need a syntax validation, and then a DAG validation. Syntax 
failure or DAG errors result in error, pipeline is failed and no job is 
launched.

A missing `.ci.yml` just don't generate a pipeline, but it gives no error.

Triggers list is strict, only listed events source can trigger the job.

The .ci.yml fetch is done just after the pipeline trigger. Orchestrator must 
fetch it using Git-based retrieval over HTTP.

```
# Sample

jobs:
  build:
    image: alpine:latest
    triggers: [push, nightly]
    timeout: 600
    tags: [docker]

    env:
      - DEBUG=1

    commands:
      - make build
    
    artifacts:
      paths:
        - build/bin.elf
        - build/bin.map
      expire_in: 7d

  tests:
    image: alpine:latest
    triggers: [push, nightly]
    needs: [build]
    tags: [docker]
    timeout: 600

    commands:
      - run_tests.sh build/bin.elf
```

| Key                  | Type                | Mandatory | Default   | Description                                              |
|----------------------|---------------------|-----------|-----------|----------------------------------------------------------|
| jobs                 | Map                 | Y         |           | Collection of jobs defined in the pipeline.              |
| jobs.<name>          | Map                 | Y         |           | Job definition, identified by a unique name.             |
| image                | String              | Y         |           | Container image used to execute the job.                 |
| triggers             | List[String]        | Y         |           | Trigger kinds for which the job is executed.             |
| needs                | List[String]        | Y         |           | Jobs that must complete successfully before execution.   |
| timeout              | Integer             | N         | 600s      | Maximum job execution duration, in seconds.              |
| tags                 | List[String]        | N         | []        | Tags required on a runner to execute the job.            |
| env                  | List[String]        | N         | []        | Environment variables defined as KEY=VALUE pairs.        |
| commands             | List[String]        | Y         |           | Ordered list of shell commands to execute.               |
| artifacts            | Map                 | N         | null      | Artifact collection and retention configuration.         |
| artifacts.paths      | List[String]        | Y         |           | Paths to files or directories collected as artifacts.    |
| artifacts.expire_in  | String              | N         | 7d        | Duration after which collected artifacts are deleted.    |

Only direct parent artifacts are accessible to a job. Glob pattern for 
artifact is not supported for now.

## JobScheduler and JobDispatcher

A separate component JobScheduler is responsible of selecting jobs that are 
ready to run from the DAG. The component then send the job to the dispatcher.
Use FIFO scheme internally, no priority.

Register each runner under its supplied integer ID before accepting claims.
On restart, registration with the same ID and name refreshes tags without
changing existing assignments. Reject a different name for an existing ID.
Check the registered ID against the job assignment on every log upload,
artifact upload and result. The ID identifies the runner in this trusted
environment and does not authenticate it.

The dispatcher selects a queued job matching the runner's tags. It atomically 
records the runner ID, claim time and deadline and moves the job to `Running`.

## Job lifecycle

Each job runs at most once. A claimed job never returns to the queue.
If the runner crashes or job failed to complete, the orchestrator marks the job 
`TimedOut` at its deadline.

Whole pipeline can be cancelled, and this have to be propagated to jobs states.
No mechanism exists for runners to know that the job has been cancelled, once 
a runner have started a job, it must run to completion, error or timeout.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Cancelled: Pipeline cancelled
    Pending --> Queued: Dependencies satisfied
    Pending --> Skipped: Dependency failed, timed out, was cancelled or skipped
    Queued --> Cancelled: Pipeline cancelled
    Queued --> Running: Runner receives job ID and deadline
    Running --> Cancelled: Pipeline cancelled
    Running --> Success: Exit code 0 and required outputs available
    Running --> Failed: Execution or required upload failed
    Running --> TimedOut: Runner reports timeout or deadline passes without a result
    Success --> [*]
    Failed --> [*]
    Skipped --> [*]
    Cancelled --> [*]
    TimedOut --> [*]
```

## Job execution protocol

Sequence of communication between runner and orchestrator.

```mermaid
sequenceDiagram
    participant R as Runner
    participant O as Orchestrator

    R->>O: POST /runners/register with runner ID, name and tags
    O-->>R: Runner status
    R->>O: POST /jobs/claim with runner ID and tags
    O-->>R: Job specification
    R->>R: Init backend, forward job specification
    R->>O: POST /jobs/{id}/logs
    O-->>R: Logs received
    opt Job produces artifacts
        R->>O: POST /jobs/{id}/artifacts
        O-->>R: Artifacts available
    end
    R->>O: POST /jobs/{id}/result with outcome
    alt Job already cancelled or timed out
        O-->>R: Reject late result and preserve terminal state
    else Job still running before its deadline
        O->>O: Finalize job and evaluate dependent jobs
        O-->>R: Result acknowledged
    end
    R->>R: Cleanup backend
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
    state Outcome <<choice>>
    [*] --> Created
    Created --> Validating
    Validating --> Failed: Invalid configuration or DAG
    Validating --> Queued: Runnable jobs available
    Validating --> Outcome: All jobs skipped
    Queued --> Running: First job claimed
    Queued --> Cancelling: Cancellation requested
    Running --> Cancelling: Cancellation requested
    Running --> Outcome: All jobs terminal
    Cancelling --> Outcome: All jobs terminal
    Outcome --> Failed: Any failure or timeout, or all jobs skipped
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
        +datetime cancel_requested_at
        +datetime finished_at
    }
    class JobExecution {
        +int job_id
        +JobState state
        +datetime queued_at
        +datetime finished_at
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
