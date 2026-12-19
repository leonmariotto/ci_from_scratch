# API

## Orchestrator API

| Endpoint                  | Purpose                               |
|---------------------------|---------------------------------------|
| `POST /pipelines`         | Trigger a pipeline                    |
| `GET /pipelines/{id}`     | Retrieve pipeline status              |
| `POST /jobs/claim`        | Atomically claim an available job     |
| `POST /jobs/{id}/result`  | Report execution result               |
| `POST /jobs/{id}/logs`    | Upload execution logs                 |

Example: git server hook trigger a pipeline through `POST /pipelines`, the 
orchestrator clone the repository at the specified revision, and parse it's 
`.ci.yml`, it construct a job list with respects to dependencies. Available 
runner send a `POST /jobs/claim` (free runner do that periodically), in 
response the orchestrator select a queued job in the list, and reserve it for 
this runner. Once runner is done it use `POST /jobs/{id}/result` and 
`POST /jobs/{id}/logs`, then the orchestrator can set the job complete, and 
proceed to next job if any.

