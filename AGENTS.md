# Development instructions

Before implementing changes, read:

- docs/architecture.md
- docs/implementation-guidelines.md
- The relevant component specification.

## Verification

Run the following checks before completing a change:

- uv run ruff format --check
- uv run ruff check
- uv run pyright
- uv run pytest tests/unit

## Constraints

- Preserve documented component boundaries.
- Do not silently modify software requirements.
- Do not weaken static analysis rules to resolve diagnostics.
- Do not introduce dependencies without justification.
- Never push commits.
