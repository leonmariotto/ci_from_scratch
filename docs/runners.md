# Runners

## Architecture decision

- Use a host runner that spwn ephemeral container for jobs.
- Spawn container using docker python lib.
- Non-root container.
- Use posix shell (sh, yash, dash or fish).
- Command failure stop the job.
- Fixed CPU and memory limits options (1 cpu, 2G).
- Fixed maximum parallel jobs (4).
- Container have host network (TODO to improve)

```mermaid
flowchart TD
    Start([Worker starts]) --> Claim[POST /jobs/claim]
    Claim -->|204 No compatible job| Wait[Wait before polling again]
    Wait --> Claim
    Claim -->|200 Job assigned| Prepare[Create workspace and check out the exact commit]
    Prepare --> Fetch[Download required dependency artifacts]
    Fetch --> Create[Create an ephemeral non-root container]
    Create --> Run[Run shell commands in order]
    Prepare -->|Error| Fail[Record failure]
    Fetch -->|Error| Fail
    Create -->|Error| Fail
    Run -->|First command fails| Fail
    Run -->|All commands succeed| Pass[Record successful execution]
    Run -->|Deadline reached| Timeout[Stop the container and record timeout]
    Fail --> Logs[Upload available logs]
    Timeout --> Logs
    Pass --> Logs
    Logs --> Outputs[Upload declared artifacts when available]
    Outputs -->|Required upload failed| FailedUpload[Mark successful execution as failed]
    FailedUpload --> Report[Report outcome using the job ID]
    Outputs -->|Uploads complete or none required| Report
    Report --> Cleanup[Remove container and workspace]
    Cleanup --> Claim
```
