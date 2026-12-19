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

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Queued: Dependencies satisfied
    Pending --> Skipped: Dependency failed, timed out, was cancelled or skipped
    Queued --> Running: Runner claims job and receives attempt ID and deadline
    Running --> Success: Exit code 0
    Running --> Failed: Non-zero exit code
    Running --> TimedOut: Runner reports timeout or deadline passes without a result
    Running --> Cancelled: Cancellation
    Success --> [*]
    Failed --> [*]
    Skipped --> [*]
    Cancelled --> [*]
    TimedOut --> [*]
```
