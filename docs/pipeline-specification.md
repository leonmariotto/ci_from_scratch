# Pipelines specification

## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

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

## Example pipeline DAG

```mermaid
flowchart LR
    A[Build] --> B[Unit tests]
    A --> C[Integration tests]
    B --> D[Deploy]
    C --> D
    E[Lint]
```

## Job lifecycle

Job management in pipeline need a state machine. When a runner claim a job, 
the orchestrator grant it. 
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
    Queued --> Running: Runner receives attempt ID and deadline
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
    O-->>R: Job, commit SHA, attempt ID and deadline
    R->>R: Check out the specified commit
    R->>R: Execute commands in an ephemeral container
    R->>O: POST /jobs/{id}/logs
    O-->>R: Logs received
    opt Job produces artifacts
        R->>O: POST /jobs/{id}/artifacts
        O-->>R: Artifacts available
    end
    R->>O: POST /jobs/{id}/result with attempt ID and outcome
    alt Job already cancelled or timed out
        O-->>R: Reject late result and preserve terminal state
    else Active attempt
        O->>O: Finalize job and evaluate dependent jobs
        O-->>R: Result acknowledged
    end
    R->>R: Remove container and workspace
```
