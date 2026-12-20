# API

## Orchestrator API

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

Example: git server hook trigger a pipeline through `POST /pipelines`, the 
orchestrator clone the repository at the specified revision, and parse it's 
`.ci.yml`, it construct a job list with respects to dependencies. Available 
runner send a `POST /jobs/claim` (free runner do that periodically), in 
response the orchestrator select a queued job in the list, and reserve it for 
this runner. Once runner is done it use `POST /jobs/{id}/result` and 
`POST /jobs/{id}/logs`, then the orchestrator can set the job complete, and 
proceed to next job if any.

## Orchestrator and runner API contracts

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


