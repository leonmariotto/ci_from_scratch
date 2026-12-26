# Architecture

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
    R --> Docker[Docker Backend]
    Docker --> J1[Job container A]
    Docker --> J2[Job container B]
    UI[Dashboard] --> O
```

The [runner](runners.md) fetches each assigned commit and populates the
job's `workspace/` before starting the container. The container can use a
separate network because the runner handles all Git and orchestrator traffic.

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
