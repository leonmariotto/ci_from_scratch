# CI Orchestrator API · 0.1.0

Generated from [orchestrator-openapi.yml](orchestrator-openapi.yml). Edit the YAML to make changes.

Trusted repositories. Timestamps are Unix seconds.

## Endpoints

### `POST /pipelines`

Trigger a pipeline at the supplied commit

Fetch the configuration once before creating a pipeline. A present but invalid configuration creates a failed pipeline. Source errors return an empty body and create no pipeline.

**Request body (required)** `application/json` · [PipelineTrigger](#pipelinetrigger)

| Status | Description | Response body |
| --- | --- | --- |
| 200 | No .ci.yml at this commit. No pipeline created. | — |
| 201 | Pipeline committed atomically with its jobs and dependencies. Invalid configurations return a failed pipeline with a validation error and no jobs. | `application/json` · [PipelineStatus](#pipelinestatus) |
| 404 | Repository or commit does not exist. | — |
| 500 | Pipeline creation rolled back. No pipeline created. | — |
| 502 | Upstream Git retrieval failed, including connection or server errors. | — |
| 504 | Git configuration retrieval timed out. | — |

### `GET /pipelines`

List pipelines

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Pipelines | `application/json` · array of [PipelineStatus](#pipelinestatus) |

### `GET /pipelines/{id}`

Get pipeline status

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Current pipeline status | `application/json` · [PipelineStatus](#pipelinestatus) |

### `GET /pipelines/{id}/jobs`

List jobs in a pipeline

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Pipeline jobs | `application/json` · array of [JobStatus](#jobstatus) |

### `POST /pipelines/{id}/cancel`

Cancel all nonterminal jobs in a queued or running pipeline

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Current pipeline status | `application/json` · [PipelineStatus](#pipelinestatus) |
| 409 | Pipeline cannot be cancelled in its current state | — |

### `GET /jobs/{id}`

Get job status

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Current job status | `application/json` · [JobStatus](#jobstatus) |

### `POST /jobs/claim`

Atomically assign the earliest queued job matching the runner's tags

Each poll is independent. Never retry a claim automatically. A committed assignment whose response is lost stays assigned until it times out at the original deadline.

**Request body (required)** `application/json` · [ClaimRequest](#claimrequest)

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Job assigned | `application/json` · [JobSpecification](#jobspecification) |
| 204 | No compatible job available | — |
| 403 | Runner ID is not registered | — |
| 422 | Invalid claim request | — |

### `POST /jobs/{id}/result`

Report a result before the job deadline

Only the assigned runner may finalize a running job. Success requires all required outputs. Repeating an accepted result with identical fields returns 200 without finalizing again, even after the deadline.

**Path parameter** `id` · `integer`

**Request body (required)** `application/json` · [JobResult](#jobresult)

| Status | Description | Response body |
| --- | --- | --- |
| 403 | Runner ID is unregistered or does not match the job assignment | — |
| 200 | Current job status | `application/json` · [JobStatus](#jobstatus) |
| 409 | Conflicting result, cancellation, orchestrator timeout, expired unreported job or missing required outputs for success | — |
| 422 | Inconsistent outcome, failure reason or exit code | — |

### `POST /jobs/{id}/logs`

Upload a log chunk, deduplicated by job ID and sequence number

Retry with the same sequence number and content. Identical chunks are acknowledged once per request while the job is running before its deadline.

**Path parameter** `id` · `integer`

**Request body (required)** `application/json` · [LogChunk](#logchunk)

| Status | Description | Response body |
| --- | --- | --- |
| 403 | Runner ID is unregistered or does not match the job assignment | — |
| 204 | New or identical chunk acknowledged | — |
| 409 | Conflicting chunk content or terminal or expired job | — |

### `GET /jobs/{id}/logs`

Download the assembled execution log

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Log in sequence order | `text/plain` · `string` |
| 404 | Log unavailable or expired | — |

### `POST /jobs/{id}/artifacts`

Upload the job's single tar.gz artifacts archive

The assigned runner must supply its registered ID in X-Runner-ID. Retry with the same compressed bytes. Publication makes the archive available immediately. Matching SHA-256 digests preserve the archive and publication time. Retention starts when the job becomes terminal.

**Path parameter** `id` · `integer`

**Header parameter** `X-Runner-ID` · `integer`

**Request body (required)** `application/gzip` · `binary`

| Status | Description | Response body |
| --- | --- | --- |
| 403 | Runner ID is unregistered or does not match the job assignment | — |
| 204 | Archive published or identical archive already stored | — |
| 409 | Different archive already published or terminal or expired job | — |

### `GET /jobs/{id}/artifacts`

Download the job's artifacts archive

Runners must supply their registered ID in X-Runner-ID when fetching dependencies. Dashboard downloads omit this header. Published archives remain available while the job runs and expire at job finish time plus expire_in. Restart interrupted downloads from byte zero. A 404 ends the operation.

**Path parameter** `id` · `integer`

**Header parameter** `X-Runner-ID` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Compressed tar archive | `application/gzip` · `binary` |
| 404 | Archive unavailable or expired | — |

### `POST /runners/register`

Register a runner with its chosen integer ID

Register before claiming jobs. Repeating registration with the same ID and name refreshes tags and preserves job assignments.

**Request body (required)** `application/json` · [RunnerRegistration](#runnerregistration)

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Current runner status | `application/json` · [RunnerStatus](#runnerstatus) |
| 201 | Current runner status | `application/json` · [RunnerStatus](#runnerstatus) |
| 409 | Runner ID already registered under another name | — |
| 422 | Invalid registration | — |

### `GET /runners`

List registered runners

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Registered runners | `application/json` · array of [RunnerStatus](#runnerstatus) |

### `GET /runners/{id}`

Get runner information

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Current runner status | `application/json` · [RunnerStatus](#runnerstatus) |
| 404 | Runner not found | — |

## Schemas

### RepositoryRevision

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `url` | `string` | Yes |  |
| `commit` | `string` | Yes | Git commit SHA |

### PipelineTrigger

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `repository` | [RepositoryRevision](#repositoryrevision) | Yes |  |
| `ref` | `string` | Yes |  |
| `trigger_kind` | `string` | Yes | Examples: `push` |

### PipelineStatus

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `pipeline_id` | `integer` | Yes |  |
| `repository` | [RepositoryRevision](#repositoryrevision) | Yes |  |
| `ref` | `string` | Yes |  |
| `status` | `string` | Yes | Allowed: `Queued`, `Running`, `Cancelling`, `Failed`, `Cancelled`, `TimedOut`, `Success` |
| `deadline` | `int64` | Yes | Pipeline deadline in Unix seconds |
| `validation_error` | `string` or `null` | No |  |
| `jobs` | array of [JobStatus](#jobstatus) | Yes |  |

### JobStatus

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `job_id` | `integer` | Yes |  |
| `pipeline_id` | `integer` | Yes |  |
| `repository` | [RepositoryRevision](#repositoryrevision) | Yes |  |
| `ref` | `string` | Yes |  |
| `name` | `string` | Yes |  |
| `status` | `string` | Yes | Allowed: `Pending`, `Queued`, `Running`, `Success`, `Failed`, `TimedOut`, `Skipped`, `Cancelled` |
| `failure_reason` | `string` or `null` | No | [Failure reason](runners.md#failure-reasons) required for Failed and null otherwise. Allowed: `EXECUTOR_FAILED`, `INTERNAL_ERROR`, `BACKEND_ERROR`, `SOURCE_FETCH_ERROR`, `DEPENDENCY_ERROR`, `ARTIFACT_ERROR`, `null` |
| `exit_code` | `integer` or `null` | No | Executor exit code from 0 through 4,294,967,295 inclusive when available |
| `runner` | [RunnerSummary](#runnersummary) | No |  |

### ClaimRequest

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes |  |

### JobSpecification

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `job_id` | `integer` | Yes |  |
| `pipeline_id` | `integer` | Yes |  |
| `name` | `string` | Yes |  |
| `deadline` | `int64` | Yes | Job deadline in Unix seconds capped at the pipeline deadline |
| `repository` | [RepositoryRevision](#repositoryrevision) | Yes |  |
| `image` | `string` | Yes |  |
| `commands` | array of `string` | Yes |  |
| `env` | array of `string` | Yes |  |
| `artifacts` | [ArtifactSpec](#artifactspec) or `null` | Yes |  |
| `dependencies` | array of [Dependency](#dependency) | Yes |  |

### ArtifactSpec

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `paths` | array of `string` | Yes | Minimum items: `1` |
| `expire_in` | `string` | No | Strictly positive duration from job terminalization. Bare digits denote seconds. Default: `7d` |

### Dependency

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `job_id` | `integer` | Yes |  |
| `name` | `string` | Yes | Producer job name as declared in .ci.yml |
| `artifacts_required` | `boolean` | Yes |  |

### JobResult

The orchestrator returns HTTP 422 unless the result matches one row below.
An omitted failure reason or exit code counts as null.

| Outcome | Failure reason | Exit code |
| --- | --- | --- |
| `Success` | null | 0 |
| `Failed` | `EXECUTOR_FAILED` | 1 through 4,294,967,295 |
| `Failed` | `INTERNAL_ERROR` | 0 through 4,294,967,295 or null |
| `Failed` | `BACKEND_ERROR` | 0 through 4,294,967,295 or null |
| `Failed` | `SOURCE_FETCH_ERROR` | null |
| `Failed` | `DEPENDENCY_ERROR` | null |
| `Failed` | `ARTIFACT_ERROR` | 0 through 4,294,967,295 or null |
| `TimedOut` | null | 0 through 4,294,967,295 or null |

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes | Registered ID of the assigned runner |
| `job_id` | `integer` | Yes | Must match the path ID |
| `outcome` | `string` | Yes | Allowed: `Success`, `Failed`, `TimedOut` |
| `failure_reason` | `string` or `null` | No | [Failure reason](runners.md#failure-reasons) required for Failed and null otherwise. Allowed: `EXECUTOR_FAILED`, `INTERNAL_ERROR`, `BACKEND_ERROR`, `SOURCE_FETCH_ERROR`, `DEPENDENCY_ERROR`, `ARTIFACT_ERROR`, `null` |
| `exit_code` | `integer` or `null` | No | Executor exit code from 0 through 4,294,967,295 inclusive when available |
| `error` | `string` or `null` | No |  |

### LogChunk

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes | Registered ID of the assigned runner |
| `job_id` | `integer` | Yes | Must match the path ID |
| `sequence_number` | `integer` | Yes |  |
| `content` | `string` | Yes |  |

### RunnerSummary

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes |  |
| `name` | `string` | Yes |  |

### RunnerRegistration

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes |  |
| `name` | `string` | Yes |  |
| `tags` | array of `string` | Yes |  |

### RunnerStatus

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `runner_id` | `integer` | Yes |  |
| `name` | `string` | Yes |  |
| `tags` | array of `string` | Yes |  |
| `last_seen_at` | `integer` or `null` | No |  |
| `current_jobs` | array of [ActiveJob](#activejob) | Yes |  |

### ActiveJob

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `job_id` | `integer` | Yes |  |
| `pipeline_id` | `integer` | Yes |  |
| `name` | `string` | Yes |  |
| `repository_name` | `string` | Yes |  |
