## Pipeline description

When a pipeline is requested, a repository is always associated with it. The 
file `.ci.yml` is read and parsed by the orchestrator. From it, a DAG is 
extracted, and the orchestrator start executing jobs, with respects to 
dependencies.

The `.ci.yml` need a syntax validation, and then a DAG validation. Syntax 
failure or DAG errors result in error, pipeline is failed and no job is 
launched.

A missing `.ci.yml` just don't generate a pipeline, but it gives no error.

Triggers list is strict, only listed events source can trigger the job.

The .ci.yml fetch is done just after the pipeline trigger. Orchestrator must 
fetch it using Git-based retrieval over HTTP.

A `.ci.yml` must specify at least one job, otherwise the configuration is 
rejected.

```
# Sample

jobs:
  build:
    image: alpine:latest
    triggers: [push, nightly]
    timeout: 600
    tags: [docker]

    env:
      - DEBUG=1

    commands:
      - make build
    
    artifacts:
      paths:
        - build/bin.elf
        - build/bin.map
      expire_in: 7d

  tests:
    image: alpine:latest
    triggers: [push, nightly]
    needs: [build]
    tags: [docker]
    timeout: 600

    commands:
      - run_tests.sh build/bin.elf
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

Only direct parent artifacts are accessible to a job. Glob pattern for 
artifact is not supported for now.

