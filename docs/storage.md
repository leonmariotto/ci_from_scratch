# Artifacts and log management

- Use SQLite 
- Use a simple filesystem structure with 
    - `data/orchestrator.db`
    - `data/artifacts/<pipeline_id>/<job_id>/artifacts.tar.gz`
    - `data/logs/<pipeline_id>/<job_id>.logs`
- Fixed maximum artifact size.
- Setup log retention (per job, per repo?)
- Logs streamed or uploaded after execution ? Or both ?

Start with filesystem storage, object storage wait.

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
    JOB_ATTEMPT {
        text id PK
        integer job_id FK
        integer runner_id FK
        datetime claimed_at
        datetime deadline
        datetime finished_at
        text outcome
        integer exit_code
    }
    ARTIFACT {
        integer id PK
        text attempt_id FK
        text storage_path
        integer size_bytes
        datetime expires_at
    }
    LOG_CHUNK {
        text attempt_id PK, FK
        integer sequence_number PK
        text content
    }

    REPOSITORY ||--o{ PIPELINE : triggers
    PIPELINE ||--o{ JOB : contains
    JOB ||--o{ JOB_DEPENDENCY : requires
    JOB ||--o{ JOB_DEPENDENCY : "is prerequisite for"
    JOB ||--o{ JOB_ATTEMPT : executes
    RUNNER ||--o{ JOB_ATTEMPT : performs
    JOB_ATTEMPT ||--o{ ARTIFACT : produces
    JOB_ATTEMPT ||--o{ LOG_CHUNK : emits
```
