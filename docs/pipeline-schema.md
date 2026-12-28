## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

The `.ci.yml` need a syntax validation, and then a DAG validation. Syntax 
failure or DAG errors result in error, pipeline is failed and no job is 
launched.

A missing `.ci.yml` just don't generate a pipeline, but it gives no error.

Each job requires a `triggers` list. Only `push` is a valid event name
in v1. An empty list (`triggers: []`) is valid and always skips the job.
Skip its direct and indirect dependents as well. If every job is skipped,
the pipeline ends in `Failed` without a validation error (SWE-018).
Missing, null or non-list values and unknown event names fail validation.

The following rules apply:
- Unknow fields are treated as error.
- Duplicate job names, and duplicates YAML keys are treated as error.
- Job names are case-sensitive and must match `^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`.
- Empty command list is valid, it should produce a job, the runner should setup 
and cleanup the execution environment as usual.
- Pipeline and job timeouts must be positive YAML integers in seconds.
  Reject quoted numbers, unit suffixes, floats and booleans.
- Optional top-level `timeout` overrides the orchestrator's `PIPELINE_TIMEOUT`
  (default 10800). It includes validation, queueing and execution. Each
  job's own timeout starts at claim and cannot extend the pipeline deadline.
- Environment variable must be a list of string of the form `ID[=VAL]` 
without space, otherwise, it is treated as error.
- Only `artifacts.expire_in` accepts duration strings. Use decimal digits
  followed by at most one listed suffix. The numeric value must be strictly
  positive. Reject zero in every form, including `0`, `00h` and `0d`, and
  reject invalid syntax. Durations use
  fixed units, independent of the calendar.

  | Suffix | Unit | Seconds |
  | --- | --- | ---: |
  | none | second | 1 |
  | `h` | hour | 3600 |
  | `d` | day | 86400 |
  | `w` | week | 604800 |
  | `m` | 30 days | 2592000 |
  | `y` | 365 days | 31536000 |

- Durations and timeout maximum values can't exceed (2^32 - 1).
- Path must be valid relative UNIX path without escape (contained). Overlapping 
  declaration produce duplicate archive entry. (thanks to artifacts separation 
  per jobs).
- Duplicate dependency in `needs` list must generate an error.
- Job images must provide a POSIX-compatible shell to run `job.sh` and
  any tools the configured commands use. The runner prepares the repository
  in [the job workspace](runners.md#job-artifacts), so checkout requires
  no Git installation in the job image.

The commands run in order in the same shell with `set -e` enabled.

The .ci.yml fetch is done just after the pipeline trigger. Orchestrator must 
fetch it using Git-based retrieval over HTTP.

A `.ci.yml` must specify at least one job, otherwise the configuration is 
rejected.

```
# Sample
timeout: 10800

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
| timeout              | Integer             | N         | 10800     | Maximum pipeline duration in seconds.                    |
| jobs                 | Map                 | Y         |           | Collection of jobs defined in the pipeline.              |
| jobs.<name>          | Map                 | Y         |           | Job definition, identified by a unique name.             |
| image                | String              | Y         |           | Container image used to execute the job.                 |
| triggers             | List[String]        | Y         |           | Trigger kinds for which the job is executed.             |
| needs                | List[String]        | N         | []        | Jobs that must complete successfully before execution.   |
| jobs.<name>.timeout  | Integer             | N         | 600       | Maximum job execution duration, in seconds.              |
| tags                 | List[String]        | N         | []        | Tags required on a runner to execute the job.            |
| env                  | List[String]        | N         | []        | Environment variables defined as KEY=VALUE pairs.        |
| commands             | List[String]        | Y         |           | Ordered list of shell commands to execute.               |
| artifacts            | Map                 | N         | null      | Artifact collection and retention configuration.         |
| artifacts.paths      | List[String]        | Y         |           | Paths to files or directories collected as artifacts.    |
| artifacts.expire_in  | String              | N         | 7d        | Positive retention duration starting when the job becomes terminal.    |

Only direct parent artifacts are accessible to a job. Each file is available
read-only at `$CI_ARTIFACTS_DIR/<job_name>/<relative_path>`, using the exact
parent name from `needs` and the original relative path. Globs are unsupported.

