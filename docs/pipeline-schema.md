## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

The `.ci.yml` need a syntax validation, and then a DAG validation. Syntax 
failure or DAG errors result in error, pipeline is failed and no job is 
launched.

A missing `.ci.yml` just don't generate a pipeline, but it gives no error.

`triggers` list is strict, only listed events source can trigger the job. For 
now (v1) only `push` is a valid trigger name.

The following rules apply:
- Unknow fields are treated as error.
- Duplicate job names, and duplicates YAML keys are treated as error.
- Job names are case-sensitive and must match `^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`.
- Empty command list is valid, it should produce a job, the runner should setup 
and cleanup the execution environment as usual.
- Pipeline and job timeouts must be positive integers in seconds.
- Optional top-level `timeout` overrides the orchestrator's `PIPELINE_TIMEOUT`
  (default 10800). It includes validation, queueing and execution. Each
  job's own timeout starts at claim and cannot extend the pipeline deadline.
- Environment variable must be a list of string of the form `ID[=VAL]` 
without space, otherwise, it is treated as error.
- Duration syntax support an integer followed by the following identifier : `h` 
for hours, `d` for days, `w` for weeks, `m` for month, `y` for years. When 
identifier is missing the value is in seconds. This apply to
artifacts.expire_in and timeouts fields. An invalid syntax is treated as error. 
- Path must be valid UNIX path, otherwise it is treated as error.
- Duplicate dependency in `needs` list must generate an error.
- Images must have **git** to clone repository and a valid POSIX shell, 
otherwise it will fail at runtime.

The commands list is executed in the same POSIX shell, with `set -e` enabled. 
So if a command file, subsequent commands are not executed.

The .ci.yml fetch is done just after the pipeline trigger. Orchestrator must 
fetch it using Git-based retrieval over HTTP.

A `.ci.yml` must specify at least one job, otherwise the configuration is 
rejected.

```
# Sample
timeout: 3h

jobs:
  build:
    image: alpine:latest
    triggers: [push]
    timeout: 600
    tags: [docker]

    env:
      - "DEBUG=1"

    commands:
      - make build
    
    artifacts:
      paths:
        - build/bin.elf
        - build/bin.map
      expire_in: 7d

  tests:
    image: alpine:latest
    triggers: [push]
    needs: [build]
    tags: [docker]
    timeout: 600

    commands:
      - run_tests.sh "$CI_ARTIFACTS_DIR/build/build/bin.elf"
```

| Key                  | Type                | Mandatory | Default   | Description                                              |
|----------------------|---------------------|-----------|-----------|----------------------------------------------------------|
| jobs                 | Map                 | Y         |           | Collection of jobs defined in the pipeline.              |
| jobs.<name>          | Map                 | Y         |           | Job definition, identified by a unique name.             |
| image                | String              | Y         |           | Container image used to execute the job.                 |
| triggers             | List[String]        | Y         |           | Trigger kinds for which the job is executed.             |
| needs                | List[String]        | N         | []        | Jobs that must complete successfully before execution.   |
| timeout              | Integer             | N         | 600s      | Maximum job execution duration, in seconds.              |
| tags                 | List[String]        | N         | []        | Tags required on a runner to execute the job.            |
| env                  | List[String]        | N         | []        | Environment variables defined as KEY=VALUE pairs.        |
| commands             | List[String]        | Y         |           | Ordered list of shell commands to execute.               |
| artifacts            | Map                 | N         | null      | Artifact collection and retention configuration.         |
| artifacts.paths      | List[String]        | Y         |           | Paths to files or directories collected as artifacts.    |
| artifacts.expire_in  | String              | N         | 7d        | Duration after which collected artifacts are deleted.    |

Only direct parent artifacts are accessible to a job. Each file is available
read-only at `$CI_ARTIFACTS_DIR/<job_name>/<relative_path>`, using the exact
parent name from `needs` and the original relative path. Globs are unsupported.

