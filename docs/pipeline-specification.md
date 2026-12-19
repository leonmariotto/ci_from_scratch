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
    triggers: [push, nightly]
    commands:
      - make build

  unit_tests:
    triggers: [push, nightly]
    needs: [build]
    commands:
      - make test

  formal_verification:
    triggers: [nightly]
    commands:
      - sby -f verification.sby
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

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Queued: Dependencies satisfied
    Pending --> Skipped: Dependency failed
    Queued --> Running: Runner claims job
    Running --> Success: Exit code 0
    Running --> Failed: Non-zero exit code
    Running --> TimedOut: Execution timeout
    Running --> Lost: Lease expired
    Lost --> Queued: Retry allowed
    Lost --> Failed: Retries exhausted
    Running --> Cancelled: Cancellation
    Success --> [*]
    Failed --> [*]
    Skipped --> [*]
    Cancelled --> [*]
    TimedOut --> [*]
```
