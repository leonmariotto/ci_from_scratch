# CI from scratch

Build a CI/CD architecture from scratch. This is an educational project, the 
goal is to understand the components of CI/CD in depth, not only through 
existing tool configuration.

## Development

Install [uv](https://docs.astral.sh/uv/) and run these commands from the
repository root. GitHub Actions uses uv 0.14.0.

```sh
uv sync --locked
uv run ruff format --check
uv run ruff check
uv run pyright
uv run pytest tests/unit
```

Pyright checks `src/` and `docs/` in strict mode and `tests/` in standard mode.
Ruff allows tests to omit type annotations. Run `uv run ruff check --fix`
and `uv run ruff format` to apply automatic fixes locally.

GitHub Actions runs the checks on pushes. It also regenerates the API 
documentation and validation coverage matrix and fails on differences. 
The unit test job runs pytest, which reports statement and
branch coverage in the terminal and writes both `coverage.xml` and an HTML
report. Open `htmlcov/index.html` locally or download and extract the
`unit-coverage` artifact from a successful GitHub Actions test run and open
the same file inside it.

## Specifications

- [Architecture](docs/architecture.md) shows how the services interact from
  a Git push through job execution.
- [Software requirements](docs/requirements.md) define the expected CI
  behavior and assign each requirement a stable identifier.
- [Pipeline configuration](docs/pipeline-schema.md) explains how to define
  jobs and their dependencies in `.ci.yml`.
- [Git server](docs/git-server.md) covers repository storage, SSH access,
  HTTP cloning and the hook that triggers pipelines.
- [Orchestrator](docs/orchestrator.md) describes how pipelines and jobs
  are stored and scheduled.
- [Runner design](docs/runners.md) explains how runners prepare workspaces,
  execute jobs and collect outputs.
- [Git server API](docs/git-server-openapi.md) documents repository management
  and Git HTTP endpoints. The [OpenAPI source](docs/git-server-openapi.yml)
  defines their requests and responses.
- [Orchestrator API](docs/orchestrator-openapi.md) documents pipeline triggers,
  job claims and result reporting. The [OpenAPI source](docs/orchestrator-openapi.yml)
  defines the endpoints and data schemas.
- [Validation plan](docs/validations.md) lists test procedures and expected
  results for each validation case.
- [Validation coverage](docs/validation_coverage.md) maps requirements to
  planned cases and highlights gaps.
- [Implementation guidelines](docs/implementation-guidelines.md) specify 
  low-level implementation conventions.

### OpenAPI build

Each OpenAPI yaml can be build into a markdown file using 
`uv run docs/build_openapi_md.py`. Enable the pre-commit hook once per clone
with `git config core.hooksPath .githooks`. Each OpenAPI yaml must have an 
up-to-date markdown file associated.

### Validation

A validation plan with automated coverage matrix over defined requirements 
is implemented (SWE.6).

View the [coverage matrix](docs/validation_coverage.md) or rebuild it with
`uv run docs/build_validation_coverage.py`. Enable the pre-commit hook once
per clone with `git config core.hooksPath .githooks`. It regenerates and
stages the matrix and API documentation from the staged source files.

Also, unit testing (SWE.4) is implemented separately from validations tests. 
Some unit tests may overlap into small integrated tests (SWE.5) but must still 
remain fast, deterministic, independently executable and requires no running 
infrastructure.

## Wishlist

- Basic features : working git server with a pipeline triggered on commit 
push. DAG-based yaml configuration for orchestrator, runner using ephemeral 
job container.
- Artifacts management.
- Dashboard panels.
- HIL.
- AI agent job.

