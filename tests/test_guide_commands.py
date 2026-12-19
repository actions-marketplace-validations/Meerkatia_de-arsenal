"""The agent guides must only teach commands, options and specs the CLIs really have.

An agent follows a guide literally. A guide that names a renamed option or an invalid spec
field fails for every agent that reads it, and nothing else in the suite would notice.
"""

from __future__ import annotations

import importlib
import re
import shlex
from pathlib import Path
from typing import Any

import pytest
import typer
import typer.testing
import yaml

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = ROOT / "plugins" / "de-arsenal"
GUIDES = sorted([ROOT / "scripts" / "portable" / "SKILL.md", *PLUGIN.glob("skills/*/SKILL.md")])
CLI_MODULES = {
    "arsenal": "arsenal.cli",
    "pugio": "pugio.cli",
    "gladius": "gladius.cli",
    "hasta": "hasta.cli",
    "pilum": "pilum.cli",
    "censor": "censor.cli",
    "vigil": "vigil.cli",
    "libra": "libra.cli",
    "augur": "augur.cli",
    "aquila": "aquila.cli",
    "onager": "onager.cli",
    "ballista": "ballista.cli",
}
_NUMBER = re.compile(r"-?\d+(\.\d+)?")
_SEPARATORS = re.compile(r"\s*(?:&&|\|\||;|\|)\s*")


def _commands() -> dict[str, Any]:
    return {
        name: typer.main.get_command(importlib.import_module(module).app)
        for name, module in CLI_MODULES.items()
    }


def _options(command: Any) -> set[str]:
    return {
        flag
        for param in command.params
        for flag in (*param.opts, *getattr(param, "secondary_opts", ()))
        if flag.startswith("-")
    }


def _problems(tokens: list[str], commands: dict[str, Any]) -> list[str]:
    """Walk one command line: every subcommand and every option must exist."""
    current = commands[tokens[0]]
    path = [tokens[0]]
    found: list[str] = []
    for index, token in enumerate(tokens[1:], start=1):
        if token in {">", "2>", ">>", "2>&1"} or token.startswith("#"):
            break
        if token.startswith("-") and not _NUMBER.fullmatch(token):
            flag = token.split("=", 1)[0]
            passes_through = (current.context_settings or {}).get("ignore_unknown_options")
            if flag != "--help" and flag not in _options(current) and not passes_through:
                found.append(f"`{' '.join(path)}` has no option {flag}")
        elif hasattr(current, "commands"):
            if token in current.commands:
                current = current.commands[token]
                path.append(token)
            elif not tokens[index - 1].startswith("-"):
                found.append(f"`{' '.join(path)}` has no subcommand {token!r}")
                break
    return found


def _mentions(text: str) -> list[tuple[int, list[str]]]:
    """Command lines in fenced blocks and inline code that start with a DE Arsenal CLI."""
    spans: list[tuple[int, str]] = []
    fenced = False
    for number, line in enumerate(text.splitlines(), start=1):
        if line.strip().startswith("```"):
            fenced = not fenced
            continue
        if fenced:
            spans.append((number, line))
        spans.extend((number, match) for match in re.findall(r"`([^`\n]+)`", line))
    mentions: list[tuple[int, list[str]]] = []
    for number, span in spans:
        for segment in _SEPARATORS.split(span.strip().removeprefix("$ ")):
            try:
                tokens = shlex.split(segment.split(" #", 1)[0])
            except ValueError:
                continue
            if tokens[:2] == ["uv", "run"]:
                tokens = tokens[2:]
            if len(tokens) > 1 and tokens[0] in CLI_MODULES:
                mentions.append((number, tokens))
    return mentions


@pytest.mark.parametrize("guide", GUIDES, ids=lambda path: path.parent.name)
def test_every_command_in_a_guide_exists(guide: Path) -> None:
    commands = _commands()
    problems = [
        f"{guide.relative_to(ROOT)}:{number}: {problem}"
        for number, tokens in _mentions(guide.read_text(encoding="utf-8"))
        for problem in _problems(tokens, commands)
    ]
    assert not problems, "\n".join(problems)


def test_the_check_itself_catches_a_wrong_option_and_subcommand() -> None:
    commands = _commands()
    assert _problems(["arsenal", "init", "csv-cleanup", "--dest", "x"], commands) == []
    assert _problems(["arsenal", "init", "--no-such-option"], commands)
    assert _problems(["pugio", "no-such-command", "spec.yaml"], commands)


def _spec_model(document: dict[str, Any]) -> Any:
    """The spec model a complete YAML example claims to be, or None for a fragment."""
    keys = set(document)
    if keys & {"pipelines", "transforms", "streams"} and "name" in keys:
        from arsenal.project import ArsenalProject

        return ArsenalProject
    if "stream" in keys:
        from hasta.spec import StreamSpec

        return StreamSpec
    if "destination" in keys:
        from pilum.spec import DispatchSpec

        return DispatchSpec
    if "steps" in keys:
        from gladius.spec import TransformSpec

        return TransformSpec
    if {"source", "sink"} <= keys:
        from arsenal_core.spec.models import PipelineSpec

        return PipelineSpec
    if {"query", "tests"} <= keys:
        from vigil.rule import Rule

        return Rule
    return None


def _yaml_examples() -> list[tuple[str, dict[str, Any]]]:
    examples: list[tuple[str, dict[str, Any]]] = []
    for guide in GUIDES:
        text = guide.read_text(encoding="utf-8")
        for match in re.finditer(r"```ya?ml\n(.*?)```", text, re.DOTALL):
            document = yaml.safe_load(match.group(1))
            if isinstance(document, dict) and _spec_model(document) is not None:
                line = text[: match.start()].count("\n") + 2
                examples.append((f"{guide.parent.name}:{line}", document))
    return examples


def test_guides_have_complete_spec_examples() -> None:
    assert len(_yaml_examples()) >= 8


@pytest.mark.parametrize(("where", "document"), _yaml_examples(), ids=lambda v: str(v)[:40])
def test_every_complete_spec_example_validates(where: str, document: dict[str, Any]) -> None:
    del where
    _spec_model(document).model_validate(document)


def test_every_command_arsenal_guide_prints_exists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`arsenal guide` and the next-step hints are guides too: same check, every state."""
    from arsenal import guide

    monkeypatch.chdir(tmp_path)
    states = [guide.guide_lines(tmp_path)]
    (tmp_path / "arsenal.yaml").write_text("name: [broken", encoding="utf-8")
    states.append(guide.guide_lines(tmp_path))
    (tmp_path / "arsenal.yaml").unlink()
    arsenal_app = importlib.import_module("arsenal.cli").app
    typer.testing.CliRunner().invoke(arsenal_app, ["init", "csv-cleanup"])
    states.append(guide.guide_lines(tmp_path))
    typer.testing.CliRunner().invoke(arsenal_app, ["run"])
    states.append(guide.guide_lines(tmp_path))
    states.append([guide.COMPLETION_TIP, *guide.look_at_data_steps(["./data/x/*.parquet"])])

    commands = _commands()
    text = "```\n" + "\n".join(line for lines in states for line in lines) + "\n```"
    mentions = _mentions(text)
    assert len(mentions) >= 10
    problems = [p for _, tokens in mentions for p in _problems(tokens, commands)]
    assert not problems, "\n".join(problems)
