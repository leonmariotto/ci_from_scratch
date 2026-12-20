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
        git-data:/data
```

## Storage

Repository are stored in the mounted git-data volume. Some persistent state 
may be added later, to ensure consistent pipeline trigger.

## HTTP server

The git-server instance provide HTTP server endpoint to manipulate repository. 
Endpoint to create and delete repository exists.

| Endpoint                      | Responsibility                |
|-------------------------------|-------------------------------|
| `POST /repositories`          | Create a bare repository      |
| `GET /repositories`           | List repositories             |
| `GET /repositories/{id}`      | Retrieve repository metadata  |
| `DELETE /repositories/{id}`   | Delete a repository           |

```mermaid
flowchart TD
    C[Client]
    C -->|HTTP API| M[Repository management]
    C -->|SSH Git protocol| G[git-shell]
    M -->|git init --bare| R[(Repository)]
    G -->|Push / Fetch| R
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

    C->>G: POST /repositories/42/merges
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
