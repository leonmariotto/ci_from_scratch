import traceback
from datetime import date

import pytest
import yaml

from orchestrator.pipeline.errors import (
    DuplicateKeyError,
    PipelineSyntaxError,
    PipelineValidationError,
)
from orchestrator.pipeline.loader import load_pipeline


def test_multiline_pipeline():
    source = """\
jobs:
  build:
    image: alpine
    triggers: [push]
    commands:
      - |
        make
        make test
"""
    assert load_pipeline(source) == {
        "jobs": {
            "build": {
                "image": "alpine",
                "triggers": ["push"],
                "commands": ["make\nmake test\n"],
            }
        }
    }


@pytest.mark.parametrize(
    "source",
    [
        "",
        "# comment",
        "---\n...",
        "jobs: [",
        "jobs: {}\n---\njobs: {}",
        "!!python/object/apply:builtins.str [unsafe]",
        "jobs: *missing",
        "jobs: {[a]: b}",
        "timeout: 2025-02-30",
        "timeout: !!int ''",
    ],
)
def test_invalid_document(source):
    with pytest.raises(PipelineSyntaxError):
        load_pipeline(source)


@pytest.mark.parametrize(
    ("source", "line", "column"),
    [
        ("jobs: {}\njobs: {}", 2, 1),
        ("jobs:\n  build: {}\n  'build': {}", 3, 3),
        ("jobs:\n  build:\n    image: a\n    image: b", 4, 5),
        (
            "jobs:\n  build:\n    artifacts:\n      paths: []\n      paths: []",
            5,
            7,
        ),
        ("on: a\nyes: b", 2, 1),
        ("<<: {image: alpine}\nimage: other", 2, 1),
        ("<<: {}\n<<: {}", 2, 1),
        ("<<: [{image: a}, {image: b}]", 1, 7),
    ],
)
def test_duplicate_keys(source, line, column):
    with pytest.raises(DuplicateKeyError) as error:
        load_pipeline(source)
    assert isinstance(error.value, PipelineValidationError)
    assert (error.value.line, error.value.column) == (line, column)


def test_aliases_and_distinct_merged_keys():
    assert load_pipeline("""\
build: &job {image: alpine}
test: *job
lint: {<<: *job, commands: []}
""") == {
        "build": {"image": "alpine"},
        "test": {"image": "alpine"},
        "lint": {"image": "alpine", "commands": []},
    }


def test_implicit_scalars():
    assert load_pipeline('tags: [on, yes, "on", "yes"]') == {
        "tags": [True, True, "on", "yes"]
    }


def test_default_loader_is_unchanged():
    assert yaml.safe_load("jobs: a\njobs: b") == {"jobs": "b"}


@pytest.mark.parametrize(
    "source",
    [
        "env: [TOKEN=secret, }",
        "env: []\nenv: [TOKEN=secret]",
    ],
)
def test_diagnostics_omit_source(source):
    with pytest.raises(PipelineSyntaxError) as error:
        load_pipeline(source)
    assert error.value.line is not None
    assert "secret" not in "".join(traceback.format_exception(error.value))


@pytest.mark.parametrize("tag", ["bool", "timestamp"])
def test_invalid_tagged_scalar(tag):
    with pytest.raises(PipelineSyntaxError) as error:
        load_pipeline(f"jobs:\n  A: !!{tag} invalid")
    assert (error.value.line, error.value.column) == (2, 6)


def test_valid_tagged_scalars():
    assert load_pipeline("[!!bool true, !!timestamp 2025-01-02]") == [
        True,
        date(2025, 1, 2),
    ]


def test_tagged_integer_key_identity():
    with pytest.raises(DuplicateKeyError):
        load_pipeline('1: a\n!!int "1": b')
