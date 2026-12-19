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
    O --> DB[(SQLite)]
    R[Runner] -->|Claim jobs| O
    R -->|Logs and results| O
    R -->|Check out revision| Git
    R --> Docker[Docker Engine]
    Docker --> J1[Job container A]
    Docker --> J2[Job container B]
    UI[Dashboard] --> O
```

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
| Orcherstrator crash   | Reload persisted state            |
| Runner crash          | Wait until job deadline           |
| Git checkout fail     | Report infra failure              |
| Docker image unavail  | Report infra failure              |
| Command fail          | Report exec failure               |
| Artifact upload fail  | Retry upload within deadline      |
| Disk is full          | Fail operation and expose error   |
| Container survive     | Reconcil orphan container startup |
| Git hook cant reach   | Record event                      |


## Trust boundaries

- Use static service tokens for repository authentication.
- Use restricted workspace mounts.



