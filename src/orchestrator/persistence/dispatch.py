"""Read-only selection within the caller's claim transaction."""

from collections.abc import Iterable

from .repository import QueuedJob


def first_compatible(
    candidates: Iterable[QueuedJob], registered_tags: tuple[str, ...]
) -> QueuedJob | None:
    """Keep FIFO order and stop as soon as all required tags are present."""
    capabilities = frozenset(registered_tags)
    for candidate in candidates:
        if capabilities.issuperset(candidate.tags):
            return candidate
    return None
