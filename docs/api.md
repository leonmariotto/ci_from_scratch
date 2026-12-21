# API

## Data Exchanges

Authoritative data structure specification.

| Structure | Description |
|---|---|
| `PipelineTrigger` | Identifies the repository revision for which a pipeline must be created. |
| `PipelineConfig` | Defines the jobs constituting a pipeline. |
| `JobDefinition` | Defines a job's execution environment, commands, dependencies and scheduling constraints. |
| `ArtifactSpec` | Defines which files must be collected and their retention period. |
| `RepositoryRevision` | Identifies a repository and a specific commit. |
| `ClaimRequest` | Requests an available job matching the runner's tags. |
| `JobSpecification` | Contains all the information required to execute a scheduled job. |
| `Dependency` | Identifies a prerequisite job. |
| `ExecutionReport` | Reports the raw execution result produced by the job executor. |
| `JobResult` | Reports the final job outcome determined by the runner. |
| `LogChunk` | Contains an ordered portion of the job's execution logs. |
| `ArtifactArchive` | Contains the archived files produced by a job. |
| `CancelPipeline` | Requests pipeline cancellation. |
| `PipelineStatus` | Exposes the current state of a pipeline. |
| `JobStatus` | Exposes the current state of a job. |
| `RunnerSummary` | Provides basic runner identification. |
| `RunnerStatus` | Exposes runner capabilities, last activity and current jobs. |
| `ActiveJob` | Identifies a job currently assigned to a runner. |

```mermaid
classDiagram
    direction TB
    class PipelineTrigger {
        +string ref
        +string trigger_kind
    }
    class PipelineConfig {
        +Map jobs
    }
    class JobDefinition {
        +string image
        +string[] triggers
        +string[] needs
        +string[] tags
        +int timeout
        +string[] env
        +string[] commands
    }
    class ArtifactSpec {
        +string[] paths
        +string expire_in
    }
    PipelineTrigger ..> PipelineConfig : selects revision
    PipelineConfig "1" *-- "1..*" JobDefinition : jobs by name
    JobDefinition "1" *-- "0..1" ArtifactSpec : artifacts

    class ClaimRequest {
        +int runner_id
        +string[] tags
    }
    class JobSpecification {
        +int job_id
        +int pipeline_id
        +string name
        +datetime deadline
        +string image
        +string[] commands
        +Map env
    }
    class RepositoryRevision {
        +string url
        +string commit
    }
    class Dependency {
        +int job_id
        +bool artifacts_required
    }
    ClaimRequest ..> JobSpecification : 200 response
    JobDefinition ..> JobSpecification : resolved by orchestrator
    PipelineTrigger "1" *-- "1" RepositoryRevision : repository
    PipelineStatus "1" *-- "1" RepositoryRevision : repository
    JobStatus "1" *-- "1" RepositoryRevision : repository
    JobSpecification "1" *-- "1" RepositoryRevision : repository
    JobSpecification "1" *-- "0..1" ArtifactSpec : artifacts
    JobSpecification "1" *-- "0..*" Dependency : dependencies

    class ExecutionReport {
        +int exit_code
        +string error
    }
    class LogChunk {
        +int job_id
        +int sequence_number
        +string content
    }
    class ArtifactArchive {
        +int job_id
        +bytes content
    }
    class JobResult {
        +int job_id
        +string outcome
        +int exit_code
        +string error
    }
    JobSpecification ..> ExecutionReport : executor produces
    ExecutionReport ..> JobResult : runner evaluates

    class CancelPipeline {
        +int pipeline_id
    }
    class PipelineStatus {
        +int pipeline_id
        +string ref
        +string status
        +string validation_error
    }
    class JobStatus {
        +int job_id
        +int pipeline_id
        +string name
        +string status
        +string ref
        +int exit_code
    }
    class RunnerSummary {
        +int runner_id
        +string name
    }
    class ActiveJob {
        +int job_id
        +int pipeline_id
        +string name
        +string repository_name
    }
    class RunnerStatus {
        +int runner_id
        +string name
        +string[] tags
        +datetime last_seen_at
    }
    PipelineTrigger ..> PipelineStatus : creates
    CancelPipeline ..> PipelineStatus : requests cancellation
    PipelineStatus "1" --> "0..*" JobStatus : jobs
    JobStatus "1" *-- "0..1" RunnerSummary : runner
    RunnerStatus "1" *-- "0..*" ActiveJob : current_jobs
    JobResult ..> JobStatus : finalizes
    JobStatus "1" --> "0..*" LogChunk : logs
    JobStatus "1" --> "0..1" ArtifactArchive : download
```

## Git Server API

No authentication is used for cloning repository using http.

## Orchestrator API

See the [generated API reference](orchestrator-openapi.md) and its
[OpenAPI source](orchestrator-openapi.yml).

No authentication mechanism is used.

| Endpoint                          | Purpose                               |
|-----------------------------------|---------------------------------------|
| `POST /pipelines`                 | Trigger a pipeline                    |
| `GET /pipelines`                  | List pipeline                         |
| `GET /pipelines/{id}`             | Retrieve pipeline status              |
| `GET /pipelines/{id}/jobs`        | List pipeline jobs                    |
| `POST /pipelines/{id}/cancel`     | Cancel the whole pipeline             |
| `GET /jobs/{id}`                  | Retrieve job infos                    |
| `POST /jobs/claim`                | Atomically claim an available job     |
| `POST /jobs/{id}/result`          | Report execution result               |
| `GET /jobs/{id}/logs`             | Download execution logs               |
| `POST /jobs/{id}/logs`            | Upload execution logs                 |
| `GET /jobs/{id}/artifacts`        | Download artifacts                    |
| `POST /jobs/{id}/artifacts`       | Upload artifacts                      |
| `GET /runners`                    | List registered runners               |
| `GET /runners/{id}`               | Get runner information                |

### POST /jobs/claim

`POST /jobs/claim` can accept:
```json
{
    "runner_id": 1,
    "tags": ["linux", "docker"]
}
```
and return
```json
{
    "name": "build",
    "job_id": 42,
    "pipeline_id": 42,
    "deadline": 42424242424242,
    "repository" : {
        "url": "ssh://git@server/project.git",
        "commit": "465751c09b08c8c8802f61d6abe714ded4654c40"
    },
    "image": "alpine:latest",
    "commands": [
        "pytest"
    ],
    "env": {},
    "artifacts": null,
    "dependencies": []
}
```

The claim response contains `"artifacts": null` when the job declares no
outputs. Otherwise, `artifacts` is a single object with one or more paths
and a shared retention period. For example, this job produces one archive.

```json
{
    "artifacts": {
        "paths": ["build/bin.elf", "build/bin.map"],
        "expire_in": "7d"
    }
}
```

The runner uses `job_id` as `{id}` for logs, artifacts and results. Only the
assigned runner can finalize a running job before its deadline. Late results
cannot change a terminal state.

Possible HTTP responses

| Status   | Meaning                           |
|----------|-----------------------------------|
| 200      | Job assigned                      |
| 204      | No compatible job available       |
| 401      | Invalid credentials               |
| 403      | Runner unauthorized               |
| 409      | Job already terminal or expired   |
| 422      | Invalid request                   |


