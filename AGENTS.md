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

## Layout

Repository layout would be something close to this:
```
ci_from_scratch/
├── docs/
├── src/
│   ├── orchestrator/
│   ├── runner/
│   │   ├── backends/
│   │   ├── settings.py
│   │   └── main.py
│   ├── git_server/
│   └── common/
├── tests/
│   ├── unit/
│   └── validation/
├── docker/
├── compose.yml
├── pyproject.toml
└── uv.lock
```

Keep `common` small, share protocol types and genuinely reusable utilities 
while preserving service independence.
