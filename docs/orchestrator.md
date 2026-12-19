# Orchestrator

Orchestrator runs pipelines. 
Pipelines can run asynchronously, however there is only a single orchestrator.
Implementation should make use of python coroutine.

## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

The `.ci.yml` need a syntax validation, and then a DAG validation. Missing 
file, syntax failure or DAG errors result in error, pipeline is failed and 
no job is launched.

Example:
```
jobs:
  build:
    image: alpine:latest
    triggers: [push, nightly]
    timeout: 600

    env:
      - DEBUG=1

    commands:
      - make build
    
    artifacts:
      paths:
        - build/bin.elf
      expire_in: 7d

  hw_tests:
    needs: [build]
    tags: [hil, stm32]
    commands:
      - flash.sh
      - run_tests.sh
```

## Job schedulling

A separate component JobScheduller is responsible of selecting jobs that are 
ready to run from the DAG. The component then send the job to the dispatcher.
Use FIFO scheme internally, no priority.

## Job dispatcher

On `POST /jobs/claim`, the dispatcher selects a queued job matching the runner's
tags. It atomically records the runner ID, claim time and deadline and moves
the job to `Running`.

## Job lifecycle

Each job runs at most once. A claimed job never returns to the queue.
If the runner crashes, the orchestrator marks the job `TimedOut` at its deadline.

Whole pipeline can be cancelled, and this have to be propagated to jobs states.
No mechanism exists for runners to know that the job has been cancelled, once 
a runner is started, it must run to completion, error or timeout.

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Queued: Dependencies satisfied
    Pending --> Skipped: Dependency failed, timed out, was cancelled or skipped
    Pending --> Cancelled: Pipeline cancelled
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

    R->>O: POST /jobs/claim
    O-->>R: Job specification
    R->>R: Forward job spec to a job executor, collect output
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
    R->>R: Remove container and workspace
```

## Pipeline execution state

Decisions:
- a job that timeout is failed.
- a job that failed cancel all the dependant subsequent jobs. Independent 
branch can continue execution.
- when all jobs are skipped the pipeline is failed.
- an invalid configuration led to a failed pipeline.
- the final pipeline state is computed after all jobs are terminal.
- failure take precedence over cancellation.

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

## Failure recovery

When orchestrator crash the system become unusable.
