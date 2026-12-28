import pytest

from orchestrator.pipeline.dag import build_dependency_graph
from orchestrator.pipeline.errors import PipelineGraphError
from orchestrator.pipeline.schema import PipelineConfig


def pipeline(
    needs: dict[str, list[str]], *, excluded: tuple[str, ...] = ()
) -> PipelineConfig:
    return PipelineConfig.model_validate(
        {
            "jobs": {
                name: {
                    "image": "alpine",
                    "commands": [],
                    "triggers": [] if name in excluded else ["push"],
                    "needs": parents,
                }
                for name, parents in needs.items()
            }
        }
    )


def chain(size: int) -> dict[str, list[str]]:
    return {str(i): [str(i + 1)] if i + 1 < size else [] for i in range(size)}


@pytest.mark.parametrize(
    "needs",
    [
        {"build": []},
        {"build": [], "lint": []},
        {"test": ["build"], "build": []},
        chain(4),
        {"release": ["a", "b"], "a": ["root"], "b": ["root"], "root": []},
        {"a": [], "b": ["a"], "c": [], "d": ["c"], "e": []},
        chain(3000),
    ],
    ids=[
        "single",
        "roots",
        "forward",
        "chain",
        "diamond",
        "disconnected",
        "long",
    ],
)
def test_graph(needs):
    graph = build_dependency_graph(pipeline(needs))
    order = graph.topological_order
    assert len(order) == len(needs)
    assert set(order) == set(needs)
    assert graph.predecessors.keys() == graph.dependents.keys() == needs.keys()
    positions = {name: i for i, name in enumerate(order)}
    for name, parents in needs.items():
        assert graph.predecessors[name] == tuple(parents)
        for parent in parents:
            assert positions[parent] < positions[name]
    assert sorted(
        (parent, child)
        for parent, children in graph.dependents.items()
        for child in children
    ) == sorted(
        (parent, child)
        for child, parents in needs.items()
        for parent in parents
    )


def test_graph_is_independent_of_model_lists():
    config = pipeline({"a": [], "b": ["a"]})
    graph = build_dependency_graph(config)
    config.jobs["b"].needs.clear()
    assert graph.predecessors["b"] == ("a",)
    assert graph.dependents["a"] == ("b",)


@pytest.mark.parametrize(
    ("parents", "index", "reason"),
    [
        (["missing"], 0, "undefined job"),
        (["Build"], 0, "undefined job"),
        (["build", "lint", "build"], 2, "duplicate dependency"),
    ],
)
def test_invalid_reference(parents, index, reason):
    config = pipeline({"test": parents, "build": [], "lint": []})
    with pytest.raises(PipelineGraphError) as error:
        build_dependency_graph(config)
    assert f"jobs.test.needs[{index}]" in str(error.value)
    assert reason in str(error.value)


@pytest.mark.parametrize("size", [1, 2, 3, 3000])
def test_cycle(size):
    needs = chain(size)
    needs[str(size - 1)] = ["0"]
    with pytest.raises(PipelineGraphError, match="cycle.*0"):
        build_dependency_graph(pipeline(needs))


@pytest.mark.parametrize("excluded", [(), ("a", "b")])
def test_disconnected_cycle(excluded):
    config = pipeline({"root": [], "a": ["b"], "b": ["a"]}, excluded=excluded)
    with pytest.raises(PipelineGraphError, match="cycle.*a"):
        build_dependency_graph(config)


def test_excluded_job_with_missing_dependency():
    config = pipeline({"root": [], "skip": ["missing"]}, excluded=("skip",))
    with pytest.raises(PipelineGraphError, match="undefined job"):
        build_dependency_graph(config)
