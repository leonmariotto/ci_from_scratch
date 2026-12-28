"""Render OpenAPI operations and schemas as Markdown."""

import argparse
import subprocess
from collections.abc import Iterator
from pathlib import Path

import yaml

DOCS = Path(__file__).parent


type Value = str | int | float | bool | None | list[Value] | Mapping
type Mapping = dict[str, Value]


def mapping(value: Value) -> Mapping:
    if not isinstance(value, dict):
        raise ValueError("Expected an OpenAPI mapping")
    return value


def sequence(value: Value) -> list[Value]:
    if not isinstance(value, list):
        raise ValueError("Expected an OpenAPI list")
    return value


def text(value: Value) -> str:
    if not isinstance(value, str):
        raise ValueError("Expected an OpenAPI string")
    return value


def type_label(value: Value) -> str:
    schema = mapping(value)
    if "$ref" in schema:
        name = text(schema["$ref"]).split("/")[-1]
        return f"[{name}](#{name.lower()})"
    if "oneOf" in schema:
        return " or ".join(map(type_label, sequence(schema["oneOf"])))
    kind = schema["type"]
    if kind == "array":
        return f"array of {type_label(schema['items'])}"
    if kind == "object" and "additionalProperties" in schema:
        return f"map of {type_label(schema['additionalProperties'])}"
    if isinstance(kind, list):
        return " or ".join(f"`{t}`" for t in kind)
    return f"`{schema.get('format', kind)}`"


def details(value: Value) -> str:
    schema = mapping(value)
    parts = [text(schema.get("description", ""))]
    for key, label in [
        ("enum", "Allowed"),
        ("examples", "Examples"),
        ("default", "Default"),
        ("minItems", "Minimum items"),
    ]:
        if key in schema:
            item = schema[key]
            values = item if isinstance(item, list) else [item]
            parts.append(
                label
                + ": "
                + ", ".join("`null`" if v is None else f"`{v}`" for v in values)
            )
    return " ".join(filter(None, parts))


def table(headers: list[str], rows: list[list[str]]) -> Iterator[str]:
    for row in [headers, ["---"] * len(headers), *rows]:
        cells = [
            str(cell).replace("|", r"\|").replace("\n", " ") for cell in row
        ]
        yield "| " + " | ".join(cells) + " |"
    yield ""


def content(message: Mapping) -> str:
    return (
        ", ".join(
            f"`{mime}` · {type_label(mapping(body)['schema'])}"
            for mime, body in mapping(message.get("content", {})).items()
        )
        or "—"
    )


def render(spec: Mapping, source_name: str) -> Iterator[str]:
    def resolve(value: Value) -> Mapping:
        obj = mapping(value)
        if "$ref" not in obj:
            return obj
        target = spec
        for key in text(obj["$ref"]).split("/")[1:]:
            target = mapping(target[key])
        return target

    info = mapping(spec["info"])
    yield f"# {info['title']} API · {info['version']}"
    yield ""
    yield f"Generated from [{source_name}]({source_name}). Edit the YAML to make changes."
    yield ""
    yield text(info["description"])
    yield ""
    yield "## Endpoints"
    yield ""
    for path, path_item in mapping(spec["paths"]).items():
        item = mapping(path_item)
        for method, operation in item.items():
            if method not in {
                "get",
                "post",
                "put",
                "patch",
                "delete",
                "head",
                "options",
                "trace",
            }:
                continue
            op = mapping(operation)
            yield f"### `{method.upper()} {path}`"
            yield ""
            yield text(op["summary"])
            yield ""
            if "description" in op:
                yield text(op["description"])
                yield ""
            for param in sequence(item.get("parameters", [])) + sequence(
                op.get("parameters", [])
            ):
                p = resolve(param)
                yield f"**{text(p['in']).title()} parameter** `{p['name']}` · {type_label(p['schema'])}"
                yield ""
            if "requestBody" in op:
                body = resolve(op["requestBody"])
                required = " (required)" if body.get("required") else ""
                yield f"**Request body{required}** {content(body)}"
                yield ""
            rows: list[list[str]] = []
            for code, response in mapping(op["responses"]).items():
                response = resolve(response)
                rows.append(
                    [code, text(response["description"]), content(response)]
                )
            yield from table(["Status", "Description", "Response body"], rows)

    yield "## Schemas"
    yield ""
    components = mapping(spec["components"])
    for name, definition in mapping(components["schemas"]).items():
        schema = mapping(definition)
        yield f"### {name}"
        yield ""
        if "description" in schema:
            yield text(schema["description"]).rstrip()
            yield ""
        rows = []
        for part in sequence(schema.get("allOf", [schema])):
            part = resolve(part)
            for field, prop in mapping(part["properties"]).items():
                required = (
                    "Yes"
                    if field in sequence(part.get("required", []))
                    else "No"
                )
                rows.append(
                    [f"`{field}`", type_label(prop), required, details(prop)]
                )
        yield from table(["Field", "Type", "Required", "Details"], rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--staged", action="store_true", help="Read the YAML from the Git index"
    )
    staged = parser.parse_args().staged
    for name in ("orchestrator-openapi.yml", "git-server-openapi.yml"):
        path = DOCS / name
        if staged:
            source = subprocess.check_output(
                ["git", "show", f":docs/{name}"], cwd=DOCS
            )
        else:
            source = path.read_bytes()
        markdown = "\n".join(render(mapping(yaml.safe_load(source)), name))
        path.with_suffix(".md").write_text(markdown, encoding="utf-8")
