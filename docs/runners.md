# Runners

## Architecture decision

### Docker outside of Docker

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
      RUNNER_EXECUTOR: docker
      RUNNER_NETWORK: ci-network
      DOCKER_HOST: unix:///var/run/docker.sock
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    networks:
      - ci
```

## Job specification

TODO job specification to specify

- Fixed maximum parallel jobs (4).
- Fixed CPU and memory limits options (1 cpu, 2G).
- Use posix shell (sh, yash, dash or fish).

## Job Executor

A separate component is responsible of job execution. It receive a job.json 
specification, parse it and use it to execute the job. **It's not implementing 
a whole HTTP server**, it's only parse the job specification and execute it.

### Failure

A failure in job execution is propagated to runner.

## Backend Interface

A runner can manage multiple backend interface : DockerInterface, 
NativeInterface, RemoteInterface. The interface is a python Protocol 
implemented like this :

```
from abc import ABC, abstractmethod

class ExecutionBackend(ABC):

    @abstractmethod
    def start(self, specification, image):
        """Provision and start the executor."""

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

The docker backend interface "start" must read part of the job specification 
and launch a container. Docker image not available must propagate error. 

## Runner

Runner is registered by the orchestrator. It can provide multiple Job Executor.
A runner have tags, allowing orchestrator to identify it's capabilities.

The runner read only some part of the job specification, and forward it to a 
job executor through a BackendInterface.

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

```mermaid
flowchart TD
    Free([Slot available]) --> Claim[POST /jobs/claim with runner tags]
    Claim -->|204 No compatible job| Wait[Wait until the next poll]
    Wait --> Claim
    Claim -->|200 Job assigned| Select[Select a compatible execution backend]
    Select --> Start["backend.start(specification, image)"]
    Start -->|Provisioning failed| Fail[Record infrastructure failure]
    Start -->|Started| Monitor["Forward backend.stream_logs() to the orchestrator"]
    Start -->|job.json| Parse

    subgraph Executor[Job Executor]
        Parse[Parse job.json] --> Checkout[Clone repository and check out the specified commit]
        Checkout --> Run[Execute job commands]
        Run --> Exit[Exit with status and leave outputs for collection]
        Parse -->|Invalid specification| Exit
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
    Upload -->|Complete| Report[Report outcome to orchestrator using job ID]
    Fail --> Report
    Report -->|Accepted or rejected as late| Cleanup["backend.cleanup()"]
    Cleanup --> Free
```

Monitoring runs alongside the executor. The runner always releases backend
resources, even if reporting fails. A timeout remains the outcome if the
executor leaves no report.

### Failure recovery

When a runner crash, it can be detected by orchestrator. Which then may be able 
to restart the runner instance.
