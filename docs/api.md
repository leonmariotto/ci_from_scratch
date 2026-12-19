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
```
    "runner_id": "001",
    "tags": ["linux", "docker"]
```
and return
```
{
    "jobs_id": 42,
    "deadline": 42424242424242,
    "repository" : {
        "url": "ssh://git@server/project.git",
        "commit": "abc123.."
    }
    "image": "alpine:latest",
    "commands": [
        "pytest"
    ]
    "env": {},
    "artifacts": [],
    "dependencies": []
}
```

With this possible HTTP code:

| Status   | Meaning                           |
|----------|-----------------------------------|
| 200      | Job assigned                      |
| 204      | No compatible job available       |
| 401      | Invalid credentials               |
| 403      | Runner unauthorized               |
| 409      | Invalid state or stale attempt    |
| 422      | Invalid request                   |


