# Git Server

Use openSSH with git-shell and a `post-receive` hook to trigger pipelines using 
orchestrator API. Also include a HTTP server to manage higher level operation.

The following docker-compose snippet should allow other container in the ci 
network to resolve the domain `git.ci.internal`:
```
services:
  git-server:
    build: ./git-server
    networks:
      ci:
        aliases:
          - git.ci.internal
    volumes:
      - git-data:/data
```

## Storage

The Git server owns the `git-data` volume mounted at `/data`. Store each bare
repository under `/data/repositories/<name>.git`, including its hooks. Mount
the same volume when replacing the service container.

The management API identifies a repository by its unique name without the
`.git` suffix. For example, `GET /repositories/project` and
`DELETE /repositories/project` refer to `/data/repositories/project.git`.
After deletion, the name is available again. A request using the old name
will address the new repository if the name has been reused.

```mermaid
flowchart LR
    API[Repository management] -->|Create or delete| Repo[(Bare repositories)]
    SSH[git-shell] -->|Push or fetch| Repo
    Repo -->|Ref update| Hook[post-receive hook]
    Hook -->|POST /pipelines| O[Orchestrator]
```

The hook sends each notification once. A 404, 502 or 504 from
`POST /pipelines` leaves the accepted push and updated ref intact, as
does an unavailable orchestrator. The trigger can be lost. A future retry queue
would persist pending events on this volume until the orchestrator acknowledges them.

## Authorization

### SSH key at deployments

When building the instance, docker compose must provision it with a valid host 
developper public key. So host developper is able to authticate via ssh.

A provisioned admin token may be added to provisioning soon to authenticate 
repository level operation (`/repositories`).

### Anonymous read access

The FastAPI HTTP server forward `git-upload-pack` request to Git server 
directly. No access token required, nothing. Later we may introduce a 
token-based authentication.

The command :
```
git clone http://git.ci.internal/git/project.git
```
is therefore perfectly valid.

This is used for ephemeral container, orchestrator and runner.

## HTTP server

See the [Git Server API reference](git-server-openapi.md) for repository
management and Git HTTP endpoints. Edit the [OpenAPI specification](git-server-openapi.yml)
to update the reference.

The `/git/` endpoint forward command to git-http-backend which is a CGI 
executable, not another HTTP server.

```mermaid
flowchart TD
    C[Client]
    C -->|HTTP API| M[Repository management]
    C -->|SSH Git protocol| G[git-shell]
    M -->|git init --bare| R[(Repository)]
    G -->|Push / Fetch| R
```

### Repository creation and first push

Note that if no .ci.yml is present, the orchestrator don't start any pipeline. 
It return only HTTP OK 200. If the .ci.yml exist but is malformed, a pipeline 
failure is registered, and so a pipeline ID exist and is returned.

```mermaid
sequenceDiagram
    participant C as API client
    participant Git as Git client
    participant G as Git server
    participant O as Orchestrator

    C->>G: POST /repositories
    G->>G: Create bare repository and install post-receive hook
    G-->>C: Repository created
    Git->>G: Push commit containing .ci.yml over SSH
    G->>G: Update ref and run post-receive hook
    G->>O: POST /pipelines (repository, ref, commit SHA)
    O-->>G: Pipeline ID
    G-->>Git: Push complete
```

### Merge endpoints

(optional !)
In a future iteration, merge endpoint can be implemented, allowing pipeline to 
run before merge, and invalidate it if failed.

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Git Server API
    participant O as Orchestrator
    participant R as Runner

    C->>G: POST /repositories/project/merges
    G->>G: Resolve source and target SHA
    G->>G: Create candidate merge commit
    G->>O: POST /pipelines (candidate SHA)
    O-->>G: Pipeline ID
    G-->>C: 202 Accepted (merge ID)
    O->>R: Schedule jobs
    R-->>O: Job results
    G->>O: GET /pipelines/{id}
    O-->>G: SUCCESS
    G->>G: Atomically update target ref
    C->>G: GET merge status
    G-->>C: MERGED
```
