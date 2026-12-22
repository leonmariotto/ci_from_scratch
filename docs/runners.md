# Runners

## Storage

Each runner instance mounts its own persistent volume at `/data`. The Compose
example below shows one instance. Give additional instances distinct volumes
and stable runner IDs.

The local SQLite database at `/data/runner.db` tracks each job ID, container ID
and workspace volume name for cleanup. Docker owns the containers and workspace
contents. The [orchestrator](orchestrator.md#storage) owns job status and deadlines.

```mermaid
erDiagram
    JOB_RESOURCES {
        integer job_id PK
        text container_id UK "Nullable until container creation"
        text workspace_volume_name UK "Nullable until volume creation"
    }
```

### Startup and cleanup

Open or initialize the local database before claiming jobs. Label containers
and volumes with the runner and job IDs so cleanup can find resources even
if the runner crashed before recording their IDs.

On startup, compare the records with Docker resources owned by this runner.
Stop and remove leftover job containers, remove their workspace volumes,
then clear the corresponding records. Repeating cleanup after another crash
must be safe. 

The runner does not replay interrupted jobs. The orchestrator expires any
claims still running at their original deadlines. 

Job containers have automatic restart disabled. A failure in job execution is 
propagated to runner, whose treat the job as failed.

## Docker outside of Docker

Use a DooD architecture for runner (Docker outside of Docker), this allow 
a reproducible environment without having nested virtualization. We only need 
to expose the host's Docker daemon's UNIX socket to the runner container : 
`/var/run/docker.sock`, the docker network parameter should be passed via 
environment.

In `compose.yml`:
```
services:
  runner:
    build: ./runner
    restart: unless-stopped
    environment:
      ORCHESTRATOR_URL: http://orchestrator.ci.internal:8000
      RUNNER_ID: "1"
      RUNNER_EXECUTOR: docker
      RUNNER_NETWORK: ci
      DOCKER_HOST: unix:///var/run/docker.sock
    volumes:
      - runner-data:/data
      - /var/run/docker.sock:/var/run/docker.sock
    networks:
      - ci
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

For each entry in `specification.dependencies` with `artifacts_required` set
to `true`, the runner downloads and validates the archive, then extracts it
under `artifacts/<producer_job_id>/` before starting execution. For example,
if job 57 depends on job 42, which exported `build/app`, the runner creates
`/data/jobs/57/artifacts/42/build/app`. The backend makes these inputs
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

A runner can manage multiple backend interface : DockerBackend, 
NativeBackend, RemoteBackend. The interface is implemented like this :

```
from abc import ABC, abstractmethod

class ExecutionBackend(ABC):

    def __init__(self, job_dir: JobDirectory) -> None:
        self.job_dir = job_dir

    @abstractmethod
    def start(self, specification: JobSpecification) -> None:
        """Prepare the job and start its execution."""

    @abstractmethod
    def stream_logs(self):
        """Stream executor output."""

    @abstractmethod
    def poll(self):
        """Return exit status or None if running."""

    @abstractmethod
    def cancel(self):
        """Terminate execution."""

    @abstractmethod
    def collect_outputs(self):
        """Retrieve execution report and artifacts."""

    @abstractmethod
    def cleanup(self):
        """Release execution resources."""
```
Each backend implements these operations to their underlying infrastructure.
Resources allocation (docker image, ...) failure should propagate.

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
A zero exit code alone does not guarantee success.

### Job preparation and execution

The runner agent selects an execution backend and passes it the
backend-independent `JobSpecification`, which already includes the image.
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
    R->>R: Create job directories and prepare dependency artifacts
    R->>B: Construct backend with JobDirectory
    R->>B: start(specification)
    B->>B: Parse specification and generate job.sh
    B->>E: Provision execution environment
    B->>E: Transfer job.sh
    B->>E: Execute job.sh
    E-->>B: Logs, exit status and outputs
    B-->>R: Logs, exit status and outputs
    R->>O: Upload outputs and report result
    R->>B: cleanup()
```

### DockerBackend

- Should mount `/workspace` from a host tmpdir.
- Can work with `root` unless specified in the image.
- the `job.sh` will be responsible to clone the repository and cd into it 
before executing commands.
- Isolated network.
- `job.sh` can be left in the mounted workspace.
- Make the extracted inputs from `job_dir.artifacts` available to the container.
- Output files can be left in a known location of workspace by `job.sh`.
- Default CPU, memory and disk limits should be set.

## Runner

Before starting its execution slots, the runner sends its stable integer
`RUNNER_ID`, name and capability tags to [POST /runners/register](orchestrator-openapi.md#post-runnersregister).
For example, send `{"runner_id": 1, "name": "docker-1", "tags": ["docker"]}`.
All slots use the same `runner_id` in claims, log chunks and results.
Send it as the `X-Runner-ID` header for artifact uploads and dependency 
downloads.

When a runner have available executors, it send periodically a 
`POST /jobs/claim` to the orchestrator. It can use :
- a fixed frequency.
- a dynamic frequency.

After job executor completion and output collection, runner must forward it to 
orchestrator. See `orchestrator.md` for the protocol contract between 
orchestrator and runners.

Each of the runner's four execution slots follows this loop independently.
The runner handles all communication with the orchestrator. The backend starts
the Job Executor and exposes its logs, exit status and outputs to the runner.

Failure to download, validate or extract dependency artifacts is an 
infrastructure error. In this case, JobResult `exit_code` must be set to 
`0xDEAD` and error string should contain a meaningfull message.

Orchestrator deadline take precedence over runner report.

```mermaid
flowchart TD
    Free([Slot available]) --> Claim[POST /jobs/claim with runner ID and tags]
    Claim -->|204 No compatible job| Wait[Wait until the next poll]
    Wait --> Claim
    Claim -->|200 Job assigned| Select[Create job directories and a backend for this job]
    Select --> Needs{Dependency artifacts required?}
    Needs -->|Yes| Download["GET /jobs/{id}/artifacts for each producer"]
    Download -->|Download failed| Fail
    Download --> Extract[Validate and extract dependency archives]
    Extract -->|Failure| Fail
    Extract -->|Inputs ready| Start
    Needs -->|No| Start["backend.start(specification)"]
    Start -->|Invalid specification or startup failed| Fail[Record infrastructure failure]
    Start -->|Started| Monitor["Forward backend.stream_logs() to the orchestrator"]
    Start -->|Transfer and launch job.sh| Script

    subgraph Executor[Job Executor]
        Script[Execute job.sh] --> Checkout[Clone repository and check out the specified commit]
        Checkout -->|Success| Run[Execute job commands]
        Run --> Exit[Exit with status and leave outputs for collection]
        Checkout -->|Checkout failed| Exit
    end

    Monitor --> Poll{"backend.poll()"}
    Exit -.->|Exit status| Poll
    Poll -->|Still running| Deadline{Deadline reached?}
    Deadline -->|No| Monitor
    Deadline -->|Yes| Stop["Call backend.cancel() and record timeout"]
    Stop --> Collect
    Poll -->|Exited| Collect["backend.collect_outputs()"]
    Collect -->|Collection failed| Fail
    Collect -->|Report and available artifacts| Upload[Finish uploading logs and artifacts]
    Upload -->|Required upload failed| Fail
    Upload -->|Complete| Report[Report outcome to orchestrator using job and runner IDs]
    Fail --> Report
    Report -->|Accepted or rejected as late| Cleanup["backend.cleanup()"]
    Cleanup --> Free
```

Monitoring runs alongside the executor. The runner always releases backend
resources, even if reporting fails.

