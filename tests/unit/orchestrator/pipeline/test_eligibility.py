import pytest

from orchestrator.pipeline import (
    PipelineGraphError,
    TriggerKind,
    evaluate_eligibility,
    parse_pipeline,
)


@pytest.mark.parametrize(
    ("excluded", "skipped", "ready", "pending"),
    [
        (
            set(),
            set(),
            {"build", "lint"},
            {"unit", "integration", "publish", "report"},
        ),
        (
            {"build"},
            {"build", "unit", "integration", "publish"},
            {"lint"},
            {"report"},
        ),
        (
            {"lint"},
            {"lint", "report"},
            {"build"},
            {"unit", "integration", "publish"},
        ),
        (
            {"unit"},
            {"unit", "publish"},
            {"build", "lint"},
            {"integration", "report"},
        ),
        (
            {"integration"},
            {"integration", "publish"},
            {"build", "lint"},
            {"unit", "report"},
        ),
    ],
    ids=[
        "all-match",
        "excluded-root",
        "independent-branch",
        "left-parent",
        "right-parent",
    ],
)
def test_diamond_and_independent_branch(excluded, skipped, ready, pending):
    # Declare children first to ensure propagation follows dependency order.
    needs = {
        "publish": "[unit, integration]",
        "unit": "[build]",
        "integration": "[build]",
        "build": "[]",
        "report": "[lint]",
        "lint": "[]",
    }
    source = "jobs:\n"
    for name, parents in needs.items():
        triggers = "[]" if name in excluded else "[push]"
        source += f"  {name}: {{image: alpine, commands: [], triggers: {triggers}, needs: {parents}}}\n"
    pipeline = parse_pipeline(source)
    result = evaluate_eligibility(pipeline, TriggerKind.PUSH)
    assert result.skipped == skipped
    assert result.ready == ready
    assert result.pending == pending
    assert not result.all_skipped
    assert pipeline == parse_pipeline(source)
    assert evaluate_eligibility(pipeline, TriggerKind.PUSH) == result


def test_all_skipped_through_deep_chain():
    size = 1100
    source = "jobs:\n  job0: {image: alpine, commands: [], triggers: []}\n"
    source += "".join(
        f"  job{i}: {{image: alpine, commands: [], triggers: [push], needs: [job{i - 1}]}}\n"
        for i in range(1, size)
    )
    result = evaluate_eligibility(parse_pipeline(source), TriggerKind.PUSH)
    assert result.all_skipped
    assert result.skipped == {f"job{i}" for i in range(size)}
    assert not result.ready
    assert not result.pending


@pytest.mark.parametrize("parent", ["missing", "excluded"])
def test_invalid_excluded_branch_fails_before_evaluation(parent):
    with pytest.raises(PipelineGraphError):
        parse_pipeline(f"""
jobs:
  ready: {{image: alpine, commands: [], triggers: [push]}}
  excluded: {{image: alpine, commands: [], triggers: [], needs: [{parent}]}}
""")
