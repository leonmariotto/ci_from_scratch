# CI software requirements

This draft covers CI for trusted repositories. Each `SWE-xxx` identifier is
stable and can be referenced by one or more SWE.6 tests.

A **terminal** job has status `Success`, `Failed`, `TimedOut`, `Skipped` or
`Cancelled`. A **ready** job matches the triggering event and all its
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
- **SWE-004** For malformed YAML, an undefined prerequisite or a dependency
  cycle, the software shall mark the pipeline `Failed`, expose a validation
  error and start no jobs.
- **SWE-005** The software shall mark a job `Skipped` when its trigger list
  excludes the pipeline event.

## Scheduling and execution

- **SWE-006** The software shall make a job available for assignment when it
  becomes ready, when all its dependency are `Success`, and never before.
- **SWE-007** If a prerequisite fails, times out or is skipped, the software
  shall skip its direct and indirect dependents while allowing independent
  branches to proceed.
- **SWE-008** For each claim, the software shall assign the earliest queued job
  whose required tags are all present on the runner, or return no assignment if
  none match.
- **SWE-009** The software shall assign each job at most once, including during
  simultaneous claims and after loss of the assigned runner.
- **SWE-010** The software shall execute each job in a fresh workspace using its
  configured image, environment variables and command order.
- **SWE-011** The software shall accept a job result only from the assigned
  runner while the job is `Running` and before its deadline.
- **SWE-012** The software shall mark a running job `TimedOut` when its assigned
  runner reports a timeout or when its deadline passes without an accepted
  result.

## Outputs and status

- **SWE-013** The software shall mark a running job `Success` only after
  successful execution and publication of all required outputs. Execution
  failure or a definitive required upload failure before the deadline shall
  result in `Failed`.
- **SWE-014** The software shall provide a downloadable execution log for each
  completed job that produced logs, preserving output order without duplicating
  retried chunks.
- **SWE-015** The software shall make each published artifact archive
  downloadable by job ID until its retention period expires, then deny further
  downloads.
- **SWE-016** The software shall expose each pipeline's repository, commit,
  status and job list, including each job's name and current status.

## Cancellation and pipeline outcome

- **SWE-017** On cancellation of a queued or running pipeline, the software
  shall mark all nonterminal jobs `Cancelled` and preserve every terminal job's
  outcome.
- **SWE-018** For a valid pipeline, the software shall determine its final
  status only after all jobs are terminal, using the first matching rule below.

  1. Any job failed or timed out, or all jobs were skipped → `Failed`
  2. Cancellation was requested → `Cancelled`
  3. Otherwise → `Success`

Cancellation concerns recorded status. Commands already executing may continue
until they exit or reach their deadline.

## Recovery

- **SWE-019** After an orchestrator restart, the software shall preserve
  terminal outcomes and existing assignments, enforce original deadlines and
  resume scheduling eligible work.
- **SWE-020** On restart, a runner shall remove its abandoned job containers and
  workspaces before claiming new work, leaving other runners' resources intact.
- **SWE-021** If the CI service is unavailable during a push, the Git service
  shall preserve the accepted commit and updated ref.
