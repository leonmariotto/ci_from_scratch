# Architecture

## Key decision

At most, everything should be implemented from scratch. Educational project, 
no support for untrusted code execution.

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

- Using CGit as a git service, and git hook to trigger pipeline.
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

First architecture only have 3 services running in parallel:

- Git server
- Orchestrator
- Runner




