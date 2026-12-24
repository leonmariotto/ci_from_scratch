# Git Server API · 0.1.0

Generated from [git-server-openapi.yml](git-server-openapi.yml). Edit the YAML to make changes.

Manage bare repositories and serve anonymous Git clones and fetches over HTTP.

## Endpoints

### `POST /repositories`

Create a bare repository and install its post-receive hook

Reserve the repository name atomically before running `git init --bare`. A duplicate request leaves the existing repository and hooks unchanged. If initialization or hook installation fails, clean up only the files created by this request. Return the underlying Git or filesystem error with internal paths and sensitive details removed.

**Request body (required)** `application/json` · [CreateRepository](#createrepository)

| Status | Description | Response body |
| --- | --- | --- |
| 201 | Repository created. | `application/json` · [Repository](#repository) |
| 409 | A repository with this name already exists. | `application/json` · [RepositoryCreationError](#repositorycreationerror) |
| 507 | Insufficient storage to create the repository or install its hook. | `application/json` · [RepositoryCreationError](#repositorycreationerror) |
| 500 | Repository creation or hook installation failed for another reason. | `application/json` · [RepositoryCreationError](#repositorycreationerror) |

### `GET /repositories`

List repositories

| Status | Description | Response body |
| --- | --- | --- |
| 200 | All repositories. | `application/json` · array of [Repository](#repository) |

### `GET /repositories/{id}`

Retrieve repository metadata

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Repository metadata. | `application/json` · [Repository](#repository) |
| 404 | Repository not found. | — |

### `DELETE /repositories/{id}`

Delete a repository

**Path parameter** `id` · `integer`

| Status | Description | Response body |
| --- | --- | --- |
| 204 | Repository deleted. | — |
| 404 | Repository not found. | — |

### `GET /git/{repository}/info/refs`

Discover references and Git service capabilities

Git clients request `?service=git-upload-pack` before cloning or fetching.

**Path parameter** `repository` · `string`

**Query parameter** `service` · `string`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Git service advertisement. | `application/x-git-upload-pack-advertisement` · `binary` |

### `POST /git/{repository}/git-upload-pack`

Clone or fetch a repository

**Path parameter** `repository` · `string`

**Request body (required)** `application/x-git-upload-pack-request` · `binary`

| Status | Description | Response body |
| --- | --- | --- |
| 200 | Git upload-pack result. | `application/x-git-upload-pack-result` · `binary` |

## Schemas

### CreateRepository

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `name` | `string` | Yes | Repository name without the .git suffix. Examples: `project` |

### Repository

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `name` | `string` | Yes | Repository name without the .git suffix. Examples: `project` |
| `id` | `integer` | Yes | Examples: `42` |

### RepositoryCreationError

| Field | Type | Required | Details |
| --- | --- | --- | --- |
| `message` | `string` | Yes | Human-readable reason for the failure. Examples: `Repository already exists`, `No space left on device` |
