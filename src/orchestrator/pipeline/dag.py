"""Validate all declared jobs before trigger eligibility is evaluated."""

from collections.abc import Mapping
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from types import MappingProxyType

from .errors import PipelineGraphError
from .schema import PipelineConfig


@dataclass(frozen=True, slots=True)
class DependencyGraph:
    predecessors: Mapping[str, tuple[str, ...]]
    dependents: Mapping[str, tuple[str, ...]]
    topological_order: tuple[str, ...]


def build_dependency_graph(config: PipelineConfig) -> DependencyGraph:
    predecessors: dict[str, tuple[str, ...]] = {}
    dependents: dict[str, list[str]] = {name: [] for name in config.jobs}

    # TopologicalSorter would silently add undeclared prerequisites as roots.
    for name, job in config.jobs.items():
        seen: set[str] = set()
        for index, parent in enumerate(job.needs):
            path = f"jobs.{name}.needs[{index}]"
            if parent not in config.jobs:
                raise PipelineGraphError(f"{path}: undefined job {parent!r}")
            if parent in seen:
                raise PipelineGraphError(
                    f"{path}: duplicate dependency {parent!r}"
                )
            seen.add(parent)
            dependents[parent].append(name)
        predecessors[name] = tuple(job.needs)

    try:
        order = tuple(TopologicalSorter(predecessors).static_order())
    except CycleError as exc:
        cycle = " -> ".join(exc.args[1])
        raise PipelineGraphError(f"Dependency cycle: {cycle}") from None

    return DependencyGraph(
        predecessors=MappingProxyType(predecessors),
        dependents=MappingProxyType(
            {name: tuple(children) for name, children in dependents.items()}
        ),
        topological_order=order,
    )
