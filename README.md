# CI from scratch

Build a CI/CD architecture from scratch. This is an educational project, the 
goal is to understand the components of CI/CD in depth, not only through 
existing tool configuration.

## Wishlist

- Basic features : working git server with a pipeline triggered on commit 
push. DAG-based yaml configuration for orchestrator, runner using ephemeral 
job container.
- Artifacts management.
- Dashboard panels.
- HIL.
- AI agent job.

## Specifications

See the `docs` folder for a complete specification.

### Validation coverage

View the [coverage matrix](docs/validation_coverage.md) or rebuild it with
`uv run docs/build_validation_coverage.py`. Enable the pre-commit hook once
per clone with `git config core.hooksPath .githooks`. It regenerates and
stages the matrix and API documentation from the staged source files.
