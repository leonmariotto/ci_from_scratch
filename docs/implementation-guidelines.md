# Implementation guidelines

## Purpose

This documents define software **conventions** applicable to all software 
components in this repository.

- MUST indicates a mandatory implementation rule.
- SHOULD indicates a recommended practice. Deviations are permitted
  when technically justified.
- MAY indicates an optional practice.

## Development environment

- Python versions and dependencies MUST be managed through uv.
- All dependencies MUST be declared in pyproject.toml.
- The uv.lock file MUST be tracked in version control.

## Coding standards

- Source code MUST be formatted using Ruff.
- Source code MUST pass Ruff lint checks.
- Source code MUST pass Pyright in strict mode.
- The same rules apply to production and test code.
- Tool configurations are defined in pyproject.toml.

## Type safety

- Public and private functions MUST have explicit type annotations.
- Domain identifiers SHOULD use distinct types through NewType.
- Finite sets of states SHOULD use enumerations.
- Explicit use of Any SHOULD be avoided.
- Type checking suppressions MUST include a justification.
- External data MUST be validated before entering domain logic.

## Software design

- Dependencies SHOULD be provided explicitly through constructors
  or function arguments.
- Domain logic SHOULD be independent of infrastructure.
- State transition logic SHOULD be deterministic and side-effect free (pure).
- Immutable data structures SHOULD be preferred where appropriate.
- Replaceable execution backends MUST implement a common interface (Protocol).

## Configuration

- Service configuration MUST be validated at startup.
- Configuration SHOULD be represented by typed objects.
- Environment variables SHOULD be accessed only during initialization.

## Time management

- Time-dependent domain logic MUST accept an explicit timestamp
  or an injectable clock.
- Persisted timestamps MUST use Unix time.
- Local elapsed-time measurements SHOULD use a monotonic clock.

## Persistence

- Transaction boundaries MUST be explicit.
- Repository methods MUST NOT independently commit transactions
  owned by their caller.
- Network operations MUST NOT occur inside SQLite transactions.
- Foreign key enforcement MUST be enabled on every SQLite connection.

## Asynchronous programming

- Blocking operations MUST NOT block the event loop.
- Background tasks MUST have an explicit owner.
- Cancellation MUST release allocated resources.
- CancelledError SHOULD be propagated after cleanup.
- Concurrent tasks SHOULD use structured concurrency where applicable.

## Error handling

- Expected domain errors SHOULD use dedicated exception types.
- Domain logic MUST NOT depend on HTTP-specific exceptions.
- Exceptions MUST NOT be silently discarded.

## Logging

- Services MUST use the standard logging infrastructure.
- Log records SHOULD include relevant pipeline, job and runner IDs.
- Credentials and sensitive configuration MUST NOT be logged.

## Testing

- Unit tests MUST be deterministic and independently executable.
- Unit tests MUST NOT require separately deployed CI services.
- Unit tests are independent of validations tests and export a code coverage 
metrics, while validations tests is checked against a requirements-validations 
coverage matrix.
- Temporary databases and filesystems MAY be used in unit tests.
- Time-dependent unit tests SHOULD use a controllable clock.
- Validation tests MUST reference their corresponding VAL identifiers.
