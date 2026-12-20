# Artifacts and log management

## Upload protocols

SQLite transation cannot atomically commit filesystem write. We need to define 
an upload protocol:
1. Receive archive in a temp file.
2. Validate size and checksum if any.
3. Publish it through an atomic filesystem rename.
4. Record artifact metadata in SQLite.
5. Accept job success only when required artifacts are available.
6. Reconsile orphan files during startup.

Because of this limitation, logs are only uploaded in persistent storage after 
execution. All objects must have a retention time.

## Storage model

### Filesystem

Use a simple filesystem structure with:
- `data/orchestrator.db`
- `data/artifacts/<pipeline_id>/<job_id>/artifacts.tar.gz`
- `data/logs/<pipeline_id>/<job_id>.logs`

### SQLite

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
        integer job_id FK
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
    JOB ||--o{ ARTIFACT : produces
    JOB ||--o{ LOG_CHUNK : emits
```

Time unit is second, and timestamp are UNIX timestamp.
