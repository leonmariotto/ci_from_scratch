# Architecture

## Key decision

- No support for untrusted code execution.
- Future support for HIL.
- Don't use 

## General architecture

```mermaid
flowchart LR
    Dev[Developer] -->|Git push| Git[Git server]
    Git -->|Post-receive hook| O[Orchestrator]
    O -->|Fetch .ci.yml| Git
    Git --> Repos[(Bare repositories)]
    O --> DB[(Pipeline SQLite and outputs)]
    R --> Local[(Runner SQLite)]
    R[Runner] -->|Claim jobs| O
    R -->|Logs and results| O
    R -->|Check out revision| Git
    R --> Docker[Docker Engine]
    Docker --> J1[Job container A]
    Docker --> J2[Job container B]
    UI[Dashboard] --> O
```

Each service owns its volume. See [Git server storage](git-server.md#storage),
[orchestrator storage](orchestrator.md#storage) and [runner storage](runners.md#storage)
for the data each service keeps across restarts. The dashboard reads from the
orchestrator API.

## Dependencies

- Using OpenSSH git-shell, and git hook to trigger pipeline.
- Use Docker compose for services deployment.
- Use python as the scripting language, with the following dependencies.

| Component             | Technology                        |
|-----------------------|-----------------------------------|
| REST API              | FastAPI                           |
| HTTP client           | httpx                             |
| Data validation       | Pydantic                          |
| Persistence           | `sqlite3` \(standard library)     |
| Concurrency           | `asyncio`                         |
| Process execution     | `asyncio.subprocess`              |
| Periodic scheduling   | APScheduler                       |
| DAG resolution        | `graphlib.TopologicalSorter`      |
| Pipeline parsing      | PyYAML                            |
| Container management  | Docker SDK or CLI                 |
| Testing               | pytest                            |
| Dashboard             | Jinja2 + HTML                     |
| Deployment            | Docker Compose                    |

## Services

First architecture only have the following services running in parallel:

- Git server
- Orchestrator (include persistent db)
- Runner
- Dashboard

## Failure recovery

| Failure               | Expected recovery                 |
|-----------------------|-----------------------------------|
| Runner crash          | Wait until job deadline           |
| Git checkout fail     | Report infra failure              |
| Artifact upload fail  | Retry upload within deadline      |
| Disk is full          | Fail operation and expose error   |
| Container survive     | Reconcil orphan container startup |


## Job execution sequence diagram

```mermaid
sequenceDiagram
    participant O as Orchestrator
    participant R as Runner Agent
    participant D as Docker Engine
    participant E as Job Executor
    participant G as Git Server

    R->>O: POST /jobs/claim (tags)
    O-->>R: Job specification
    R->>D: Create workspace volume
    R->>D: Create and start container
    D->>E: Send job.json specification
    E->>G: Clone repository
    G-->>E: Repository data
    E->>E: Checkout commit and execute scripts
    loop Execution
        R->>D: Read execution logs
        R->>O: Report logs
    end
    E-->>D: Exit code
    D-->>R: Execution result
    R->>D: Retrieve artifacts
    R->>O: Upload artifacts and report result
    R->>D: Remove container and volume
```

