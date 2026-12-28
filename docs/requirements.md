# CI software requirements

This draft covers CI for trusted repositories. Each `SWE-xxx` identifier is
stable and can be referenced by one or more SWE.6 tests.

A **terminal** job has status `Success`, `Failed`, `TimedOut`, `Skipped`, or
`Cancelled`. A **ready** job matches the triggering event, and all its
prerequisites have succeeded. A job without prerequisites satisfies the
dependency condition immediately.

## Pipeline creation

- **SWE-001** For each push notification received for a commit containing
  `.ci.yml`, the software shall create a distinct pipeline for that repository
  and commit.
- **SWE-002** If the pushed commit has no `.ci.yml`, the software shall accept
  the push without creating a pipeline or reporting a configuration error.
- **SWE-003** The software shall use the triggering commit for both pipeline
  configuration and job source files, even if the branch advances before
  execution.
- **SWE-004** The software shall mark the pipeline `Failed`, expose a
  validation error, and start no jobs if its configuration violates the
  pipeline configuration schema or contains an invalid dependency graph.
- **SWE-005** The software shall mark a job `Skipped` when its trigger list
  excludes the pipeline event. An empty trigger list is valid and excludes
  every event.
- **SWE-052** The software shall distinguish an unavailable pipeline
  configuration source from a commit that does not contain a pipeline
  configuration. For `POST /pipelines`, it shall return 404 for a missing
  repository or commit, 502 for other upstream failures and 504 for source
  retrieval timeout. None of these errors shall create a pipeline.
- **SWE-056** The software shall commit each pipeline, its initial state,
  configuration, timing data, validation result, jobs and dependencies as
  one atomic operation. Readers and runners shall see only committed data.
  After a restart, the software shall recover committed pipelines without
  fetching or validating the configuration again. An interrupted creation
  before commit shall leave no pipeline, jobs or dependencies.

## Scheduling and execution

- **SWE-006** The software shall make a job available for assignment when it
  becomes ready and never before.
- **SWE-007** If a prerequisite fails, times out, or is skipped, the software
  shall skip its direct and indirect dependents while allowing independent
  branches to proceed.
- **SWE-008** For each claim, the software shall assign the earliest queued
  job whose required tags are all present on the runner, or return no
  assignment if none match.
- **SWE-009** The software shall assign each job at most once, including
  during simultaneous claims and after the loss of the assigned runner.
- **SWE-010** The software shall execute each job in a fresh workspace using
  its configured image, environment variables, and command order.
- **SWE-011** The software shall accept a job result only from the assigned
  runner while the job is `Running` and before its deadline.
- **SWE-012** The software shall mark a running job `TimedOut` when its
  assigned runner reports a timeout or when its deadline passes without an
  accepted result.
- **SWE-048** The software shall acknowledge an identical previously accepted
  job result without repeating job finalization or dependency evaluation.
- **SWE-049** The software shall reject a conflicting result for a job whose
  result has already been accepted.

## Outputs and status

- **SWE-013** The software shall mark a running job `Success` if it accepts a
  result before the deadline confirming that the executor exited with code `0`
  and all required outputs were published. It shall mark the job `Failed` if
  it accepts a result before the deadline reporting an execution error
  (including a nonzero exit code) or a definitive failure to upload a required
  output. A runner-reported timeout or a deadline reached without an accepted
  result shall take precedence over `Failed` and result in `TimedOut`
  (SWE-012). The software shall reject a result with a non-null exit code
  unless the code is an integer from 0 through 4,294,967,295 inclusive.
- **SWE-014** For each job that produced logs, the software shall keep the
  successfully received execution log available for download after the job
  reaches `Success`, `Failed`, `Cancelled`, or `TimedOut`. The log shall
  preserve output order without duplicating retried chunks.
- **SWE-015** The software shall make each published artifact archive
  downloadable by job ID from publication until the producing job becomes
  terminal and for the full, strictly positive retention duration thereafter.
  The software shall deny downloads at and after the job's finish time plus
  that duration. Retries, downloads and restarts shall never reset retention.
- **SWE-016** The software shall expose each pipeline's repository, commit,
  status, and job list, including each job's name and current status.
  Before reading pipeline or job status, including lists, the software
  shall apply deadlines at or before the read time and reflect the resulting
  job and pipeline transitions in that same response.

## Cancellation and pipeline outcome

- **SWE-017** On cancellation of a queued or running pipeline, the software
  shall mark all nonterminal jobs `Cancelled` and preserve every terminal
  job's outcome.
- **SWE-018** For a valid pipeline, the software shall determine its final
  status only after all jobs are terminal, using the first matching rule
  below.

  1. Pipeline deadline expired before completion or cancellation → `TimedOut`
  2. Any job failed or timed out, or all jobs were skipped → `Failed`
  3. Cancellation was requested → `Cancelled`
  4. Otherwise → `Success`

- **SWE-053** The software shall allow a pipeline to override the configurable
  default timeout, measured from pipeline creation. Pipeline and job
  timeout values in YAML shall be positive integers in seconds.
- **SWE-054** At pipeline expiry, the software shall cancel pending and queued
  jobs, mark running jobs `TimedOut`, and preserve terminal outcomes.
- **SWE-055** The software shall cap job deadlines at the pipeline deadline
  and preserve both deadlines across orchestrator restarts.

Cancellation concerns recorded status. Commands already executing may continue
until they exit or reach their deadline.

## Recovery

- **SWE-019** After an orchestrator restart, the software shall preserve
  terminal outcomes and existing assignments, enforce original deadlines, and
  resume scheduling eligible work.
- **SWE-020** On restart, a runner shall remove its abandoned job containers
  and workspaces before claiming new work, leaving other runners' resources
  intact.
- **SWE-021** If the CI service is unavailable during a push, the Git service
  shall preserve the accepted commit and updated ref.
- **SWE-037** Following an orchestrator restart, the software shall preserve
  access to previously published, unexpired logs and artifacts.
- **SWE-038** Following an interrupted artifact upload, the software shall not
  expose an incomplete archive as an available artifact.
- **SWE-046** For an assigned runner retrying an artifact upload while the job
  is running and before its deadline, the software shall acknowledge identical
  bytes and reject different bytes. Neither retry shall change the published
  archive, its publication time or its retention settings.

## Git server

- **SWE-022** The software shall allow clients to create, list, retrieve, and
  delete Git repositories through its management interface.
- **SWE-023** The software shall allow clients with a provisioned SSH key to
  push commits to existing repositories.
- **SWE-024** When the CI service is available, the Git server shall notify it
  of each accepted branch update, identifying the repository, ref, and
  resulting commit SHA.
- **SWE-025** The Git server shall preserve repositories and their refs across
  service restarts.
- **SWE-039** The Git server shall reject creation of a repository whose name
  already exists and preserve its contents and refs.
- **SWE-050** The software shall preserve existing repository contents and
  remove partially created resources when repository creation fails.

## Pipeline configuration

- **SWE-026** The software shall apply the documented default values to
  omitted optional pipeline configuration fields.
- **SWE-027** The software shall maintain independent job states,
  dependencies, and outputs for each pipeline execution, including concurrent
  executions of the same repository and commit.
- **SWE-040** The software shall treat any dependency entry naming an
  undefined job and any dependency cycle, including a self-dependency, as
  invalid under SWE-004.

## Runner management

- **SWE-057** The runner shall fetch the repository and populate a fresh
  job workspace with the assigned commit before starting execution. Job
  setup shall not require access to CI services from the execution environment. 
  If fetching or checking out the assigned commit fails before the deadline, 
  the runner shall skip execution and report `Failed` with `SOURCE_FETCH_ERROR`
  and a null exit code.
- **SWE-028** The software shall reject job claims from unregistered runners.
- **SWE-030** The software shall allow independent ready jobs to execute
  concurrently, up to the configured runner execution capacity.
- **SWE-031** While the assigned runner remains operational, the software shall 
  terminate the job's execution environment when its execution deadline is 
  reached.
- **SWE-032** The software shall release the resources allocated to a
  completed job, regardless of its outcome or the acceptance of its result by
  the orchestrator.
- **SWE-033** The software shall expose registered runners, their capability
  tags, and their current job assignments.
- **SWE-041** When a runner registers again with the same ID and name, the
  software shall replace its tags for future claims and preserve its current
  assignments.
- **SWE-042** The software shall reject registration under an existing runner
  ID with a different name and leave the existing registration unchanged.

## Artifacts and logs

- **SWE-035** The software shall make declared artifacts from direct
  prerequisites available in the dependent job's execution environment before
  execution.
- **SWE-036** The software shall make published execution logs downloadable
  for seven days after publication and deny subsequent downloads.
- **SWE-043** The software shall expose only direct prerequisites' artifacts
  as job inputs, in separate read-only directories keyed by producer job name
  so that identical relative paths cannot overwrite one another.
- **SWE-044** If a required input archive cannot be downloaded after retries,
  validated, or extracted, the runner shall report an error without starting
  the job's commands.
- **SWE-045** The software shall reject log and artifact uploads from any
  runner other than the one assigned to the job.
- **SWE-047** The software shall reject conflicting log chunks with the same
  job ID and sequence number while preserving the original content.
