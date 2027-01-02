# Runners

## Storage

Each runner instance mounts its own persistent volume at `/data`. The Compose
example below shows one instance. Give additional instances distinct volumes
and stable runner IDs. The runner and its Docker job containers use the same 
absolute paths for shared files.

```text
/data/
├── runner.db
└── jobs/
    └── <job_id>/
        ├── artifacts/    Extracted dependency inputs
        ├── workspace/    Repository checkout and working files
        └── outputs/      Files selected for publication
```

Only the runner sees the entire volume. Each job container receives its own
`workspace/` and `artifacts/` mounts. The runner keeps `outputs/` private for
collection and upload.

The local SQLite database at `/data/runner.db` tracks job and container IDs
for cleanup. The runner derives each job directory from its ID. The
[orchestrator](orchestrator.md#storage) owns job status and deadlines.

```mermaid
erDiagram
    JOB_RESOURCES {
        integer job_id PK
        text container_id UK "Nullable until container creation"
    }
```

### Startup and cleanup

Open or initialize the local database before claiming jobs. Label containers
and volumes with the runner and job IDs so cleanup can find resources even
if the runner crashed before recording their IDs.

On startup, reconcile database records, labeled containers and directories
under `/data/jobs/`. Stop and remove this runner's leftover job containers
before deleting their directories. Remove any remaining orphaned job
directories and clear the corresponding records. Keep the runner volume
and database across restarts. Cleanup must be safe to repeat.

The runner does not replay interrupted jobs. The orchestrator expires any
claims still running at their original deadlines. 

Job containers have automatic restart disabled. A failure in job execution is 
propagated to runner, whose treat the job as failed.

## Docker outside of Docker

**Invariant:** The runner prepares all execution inputs. The execution
environment runs job commands without requiring access to the CI
infrastructure.

The runner uses Git to fetch source and the host Docker daemon to start
jobs. Install Git in the runner image. Mount `/var/run/docker.sock` only
in the runner container.

The runner joins the Compose `ci` network to reach Git and the orchestrator.
`RUNNER_NETWORK` selects the job container's network independently. The
example uses `none` for jobs that need no network. Operators can select a
different network for commands that need connectivity.

Set `RUNNER_VOLUME` to the Docker volume name used by Compose so the backend
can request [volume subdirectory mounts](https://docs.docker.com/engine/storage/volumes/#mount-a-volume-subdirectory).
The daemon resolves bind mounts on the host, where the runner's `/data`
path may refer to a different directory.

In `compose.yml`:
```
services:
  runner:
    build: ./runner
    restart: unless-stopped
    environment:
      ORCHESTRATOR_URL: http://orchestrator.ci.internal:8000
      RUNNER_ID: "1"
      RUNNER_CONCURRENCY: "${RUNNER_CONCURRENCY:-4}"
      RUNNER_VOLUME: ci-runner-1-data
      RUNNER_EXECUTOR: docker
      RUNNER_NETWORK: "none"
      DOCKER_HOST: unix:///var/run/docker.sock
    volumes:
      - runner-data:/data
      - /var/run/docker.sock:/var/run/docker.sock
    networks:
      - ci

volumes:
  runner-data:
    name: ci-runner-1-data
```

## Job specification

See [JobSpecification](orchestrator-openapi.md#jobspecification) in the API reference.

## Job artifacts

For each claimed job, the runner uses `JobSpecification.job_id` to create a
fresh directory under `/data/jobs/`. The `JobDirectory` dataclass exposes its
root and three subdirectories. The runner creates all three even when the
job has no dependencies or declared outputs.

```text
/data/jobs/<job_id>/
├── artifacts/    Extracted inputs from direct dependencies
├── workspace/    Repository checkout and working files
└── outputs/      Files selected for publication by the current job
```

The runner fetches the repository from `specification.repository.url` and
populates the fresh `workspace/` with the files from the exact commit SHA
in `specification.repository.commit`. A later branch update must never
change those files. Keep Git metadata and checkout credentials outside
the mounted workspace. The job starts with the repository root as its
working directory.

For each dependency with `artifacts_required: true`, the runner validates
`dependency.name` against the [job naming rules](pipeline-schema.md) before
using it as a directory name. Invalid names cause `DEPENDENCY_ERROR`. The
runner downloads the archive by `dependency.job_id`, validates it and extracts
it under `artifacts/<producer_job_name>/` before execution. Other dependencies
get no directory. For example, if job 57 depends on job 42 named `build-linux`
which exported `build/app`, the runner creates
`/data/jobs/57/artifacts/build-linux/build/app`. The backend makes these inputs
available in the execution environment and collects the files listed in
`specification.artifacts.paths` into `outputs/` when artifacts are declared.

The runner creates one backend instance per job and passes its `JobDirectory`
to the constructor so concurrent jobs keep their files and execution state 
separate.

```python
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class JobDirectory:
    root: Path

    @property
    def artifacts(self) -> Path:
        return self.root / "artifacts"

    @property
    def workspace(self) -> Path:
        return self.root / "workspace"

    @property
    def outputs(self) -> Path:
        return self.root / "outputs"
```

## Backend Interface

DockerBackend, NativeBackend and RemoteBackend implement the same asynchronous
interface. Construction only stores the job directory. Allocate resources in
`start()` and propagate allocation failures to the runner.

```python
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator


class ExecutionBackend(ABC):
    def __init__(self, job_dir: JobDirectory) -> None:
        self.job_dir = job_dir

    @abstractmethod
    async def start(self, specification: JobSpecification) -> None:
        """Start execution with the workspace and inputs prepared by the runner."""

    @abstractmethod
    async def stream_logs(self) -> AsyncIterator[str]:
        """Yield ordered text chunks until the executor closes its output."""
        # Mark the abstract method as an async generator for type checkers.
        if False:
            yield ""

    @abstractmethod
    async def poll(self) -> int | None:
        """Return the exit code or None while running."""

    @abstractmethod
    async def cancel(self) -> None:
        """Terminate execution."""

    @abstractmethod
    async def collect_outputs(self) -> ExecutionReport:
        """Collect artifacts in job_dir.outputs and return the execution report."""

    @abstractmethod
    async def cleanup(self) -> None:
        """Release execution resources."""
```

Run each execution slot as an independent asyncio task. Use nonblocking I/O
or offload blocking calls so one job cannot stall the other slots.

Await each operation except `stream_logs()`, which returns an async iterator
directly. Start one forwarding task per started job and consume the stream once
with `async for chunk in backend.stream_logs()`. Poll at intervals and enforce
the deadline independently so a quiet executor or a slow upload cannot delay
cancellation. On normal exit, drain the stream before reporting. At timeout,
await `backend.cancel()` for a running executor. Cancel and await any remaining
forwarding task before awaiting `backend.cleanup()` in a `finally` block.

### ExecutionReport

The backend returns an `ExecutionReport` alongside any artifacts from
`collect_outputs()`. It records the executor's exit code and error message.

```mermaid
classDiagram
    class ExecutionReport {
        +int exit_code
        +string error
    }
    JobSpecification ..> ExecutionReport : backend executes job
    ExecutionReport ..> JobResult : runner evaluates
```

The runner combines the report with timeout and upload outcomes to produce
the [JobResult](orchestrator-openapi.md#jobresult) sent to the orchestrator.

### Failure reasons

Preserve the executor's actual `exit_code` whenever available, even if
artifact handling fails. Report an integer from 0 through 4,294,967,295
inclusive when available. Use null if no exit code is available.
Set `failure_reason` to one of these strings for `Failed` and null otherwise.

| Failure reason | Meaning |
|---|---|
| `EXECUTOR_FAILED` | Executor exited with a positive code. |
| `INTERNAL_ERROR` | Unexpected runner error. |
| `BACKEND_ERROR` | Invalid job specification or backend startup or execution failure. |
| `SOURCE_FETCH_ERROR` | Repository fetch or checkout of the assigned commit failed. |
| `DEPENDENCY_ERROR` | Dependency download, validation or extraction failed. |
| `ARTIFACT_ERROR` | Output collection or required archive upload failed. |

If both execution and artifact handling fail, report `ARTIFACT_ERROR`
and log both failures.

The following rules apply for job execution status:
- Declared artifact missing produce a `Failed` job.
- Required artifact upload fail produce a `Failed` job.
- Log chunk upload fail should not produce a `Failed` job, continue execution.
- Commands fail but produce artifacts: publish available artifacts and report 
failure.
- Dependency artifacts expired produce a `Failed` job with `DEPENDENCY_ERROR`.

### Job preparation and execution

Before calling `backend.start()`, the runner agent populates `workspace/`
and prepares dependency artifacts. Both steps count against the job
deadline. If fetching or checking out the requested commit fails, skip
execution and output collection, report `Failed` with `SOURCE_FETCH_ERROR` and
a null exit code, then clean up the job directory. At deadline expiry,
stop preparation and follow the normal timeout and cleanup rules.

The runner passes the `JobSpecification`, including the image, to the backend.
The backend is a component of the runner. Its `start()` method parses the
specification, generates a POSIX shell script (`job.sh`), provisions the
execution environment, transfers the script and starts it there.

Script generation is internal to each backend so it can accommodate its own
workspace layout, environment setup and initialization requirements. The
execution environment runs `job.sh` without having to parse the specification.

```mermaid
sequenceDiagram
    participant O as Orchestrator
    box Runner
        participant R as Runner Agent
        participant B as Execution Backend
    end
    participant E as Execution Environment

    R->>O: POST /jobs/claim
    O-->>R: JobSpecification
    R->>R: Create fresh job directories
    R->>B: Construct backend with JobDirectory
    R->>R: Fetch repository and populate workspace/ at the specified SHA
    R->>R: Prepare dependency artifacts
    R->>B: await start(specification)
    B->>B: Parse specification and generate job.sh
    B->>E: Provision execution environment
    B->>E: Transfer job.sh
    B->>E: Execute job.sh
    E-->>B: Logs, exit status and outputs
    B-->>R: Logs, exit status and outputs
    R->>O: Upload outputs and report result
    R->>B: await cleanup()
```

### DockerBackend

For job 57, request these two mounts from the volume named by `RUNNER_VOLUME`.
Docker requires the source subdirectories to exist before container creation.

| Volume subpath | Path in both containers | Job access |
| --- | --- | --- |
| `jobs/57/workspace` | `/data/jobs/57/workspace` | Read-write |
| `jobs/57/artifacts` | `/data/jobs/57/artifacts` | Read-only |

Use Docker's `volume-subpath` and `volume-nocopy` options for both mounts.
Keep the Docker socket and the full runner volume private to the runner.

Set the job's working directory to `job_dir.workspace` and expose
`job_dir.artifacts` as `CI_ARTIFACTS_DIR`. Place the generated `job.sh`
outside the checkout and invoke it with the image's POSIX-compatible
shell from the populated workspace. The script runs the configured commands.
It performs no repository setup. The image only needs the shell and tools
used by those commands.

After the job stops, `collect_outputs()` copies declared paths from
`job_dir.workspace` to `job_dir.outputs`, preserving their relative paths.

**Current limitation.** DockerBackend supports only jobs running as root
(UID 0). Set the container user to UID 0 even if the image specifies a
different `USER`. The runner prepares the workspace as root, so a non-root
job may be unable to create or modify files even on a read-write mount.

Use the network selected by `RUNNER_NETWORK` and default CPU, memory and
disk limits.

## HTTP retry policy

The runner's HTTP client applies this policy to requests to the orchestrator.
Each claim gets **one attempt per poll**. All other operations below get
**three attempts total**, including the initial request. Set a 10-second
inactivity timeout on every attempt. Disable any additional library retries.

Retry connection failures, interrupted transfers, timeouts, HTTP 408, 429
and all 5xx responses. Wait one second between attempts. Return immediately
on success or any other error, including 403, 404 and 409. Validation and
extraction failures are local errors and do not trigger HTTP retries.

Keep the same headers, identifiers and payload across attempts. Preserve
each log chunk's sequence number and content. Rewind the same compressed
archive before each upload. Discard partial downloads and restart from byte
zero. HTTP retries never rerun the executor.

For job requests, the original deadline bounds both waits and transfers.
Check it before each attempt and interrupt outstanding work at expiry.
The orchestrator caps the assigned job deadline at the pipeline deadline.
Monitor the deadline independently of log delivery. At expiry, cancel any
running executor and proceed to cleanup. The orchestrator enforces the
timeout. An earlier timeout reported by the backend can still be submitted
before the deadline.

### Communication failures

Apply these outcomes immediately on a permanent error or after the last
failed attempt, subject to the deadline above.

| Operation | Attempts | Failure handling |
|---|---:|---|
| Register runner | 3 | Log the error and exit with nonzero status. |
| Claim job | 1 | Log the failure and wait for the next scheduled poll. |
| Download dependency | 3 | Report infrastructure failure. |
| Upload log chunk | 3 | Warn, discard this chunk and continue with the next sequence number. |
| Upload required archive | 3 | Report infrastructure failure. |
| Submit result | 3 | Log the failure, clean up and release the slot. |

For infrastructure failures, submit a single logical `Failed` result with
the appropriate [failure reason](#failure-reasons) and a descriptive `error`.
If result delivery is uncertain, preserve the submitted outcome across retries.
A committed result stands. Otherwise the orchestrator expires the job at its deadline.

## Runner

`RUNNER_CONCURRENCY` sets the number of execution slots per runner. Compose 
defaults to four slots. Each slot runs one job at a time. The runner must 
reject values that are not positive integers before registering.

Before starting its execution slots, the runner sends its stable integer
`RUNNER_ID`, name and capability tags to [POST /runners/register](orchestrator-openapi.md#post-runnersregister).
`RUNNER_ID` must be an integer from 0 to 4294967295 inclusive.
For example, send `{"runner_id": 1, "name": "docker-1", "tags": ["docker"]}`.
All slots use the same `runner_id` in claims, log chunks and results.
Send it as the `X-Runner-ID` header for artifact uploads and dependency
downloads.

Each free slot polls at a fixed interval. A 204 or failed claim ends that poll. 
The next poll is an independent claim. If a response was lost after assignment, 
the unseen job stays assigned and eventually times out under the 
[orchestrator contract](orchestrator.md#http-retries-and-idempotency).

Each configured execution slot follows this loop independently.
The runner handles all communication with the orchestrator. The backend starts
the Job Executor and exposes its logs, exit status and outputs to the runner.

```mermaid
flowchart TD
    Register[Register runner] -->|Failure| Abort[Exit with nonzero status]
    Register -->|Success| Free
    Free([Slot available]) --> Claim[POST /jobs/claim with runner ID]
    Claim -->|204 No compatible job| Wait[Wait until the next poll]
    Claim -->|Request failed| Wait
    Wait --> Claim
    Claim -->|200 Job assigned| Select[Create job directories and a backend for this job]
    Select --> Checkout[Runner fetches repository and populates workspace/ at the requested SHA]
    Checkout -->|Failure| Fail
    Checkout -->|Deadline reached| Cleanup
    Checkout -->|Success| Needs{Dependency artifacts required?}
    Needs -->|Yes| Download["GET /jobs/{id}/artifacts for each producer"]
    Download -->|Download failed| Fail
    Download --> Extract[Validate archives and extract by producer name]
    Extract -->|Failure| Fail
    Extract -->|Inputs ready| Start
    Needs -->|No| Start["await backend.start(specification)"]
    Start -->|Invalid specification or startup failed| Fail[Record infrastructure failure]
    Start -->|Started| Monitor["Start forwarding logs with async for chunk in backend.stream_logs()"]
    Start -->|Transfer and launch job.sh| Script

    subgraph Executor[Job Executor]
        Script[Run job.sh in the prepared workspace] --> Exit[Exit with status and leave outputs for collection]
    end

    Monitor -.->|Chunk delivery failed| Drop[Warn, discard chunk and continue forwarding]
    Monitor --> Poll{"await backend.poll()"}
    Exit -.->|Exit status| Poll
    Poll -->|Still running| Deadline{Deadline reached?}
    Deadline -->|No| Interval[Wait for next poll or deadline] --> Poll
    Deadline -->|Yes| Stop["await backend.cancel()"]
    Stop --> Cleanup
    Poll -->|Exited| Collect["await backend.collect_outputs()"]
    Collect -->|Collection failed| Fail
    Collect -->|Report and available artifacts| Upload[Finish log delivery and upload required archive]
    Upload -->|Required upload failed| Fail
    Upload -->|Complete| Report[Report outcome to orchestrator using job and runner IDs]
    Fail --> Report
    Report -->|Accepted, rejected or attempts exhausted| Cleanup["await backend.cleanup()"]
    Cleanup --> Remove[Remove this job directory and cleanup record]
    Remove --> Free
```

Failure branches include any allowed retries. The deadline applies to every
job phase, including preparation and reporting. Monitoring runs alongside
the executor. After reporting, the backend removes
the job container before the runner deletes its job directory and database
record. Run cleanup even if reporting fails. If container removal fails,
retain the directory and record for the next cleanup attempt.

