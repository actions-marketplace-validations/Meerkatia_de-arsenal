"""scripts/build_skill.py — every agent surface comes from the same guides, and the build
refuses to run when a guide, a package or a `## Done when` section is missing."""

from __future__ import annotations

import importlib.util
import re
import shutil
import sys
from pathlib import Path
from types import ModuleType
from zipfile import ZipFile

import pytest

REPO = Path(__file__).resolve().parents[1]


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("build_skill", REPO / "scripts/build_skill.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look the module up while building classes
    spec.loader.exec_module(module)
    return module


bs = _load_script()


@pytest.fixture
def fake_root(tmp_path: Path) -> Path:
    """A copy of the plugin, its manifest and helpers, the deploy examples and empty packages."""
    shutil.copytree(REPO / "plugins/de-arsenal", tmp_path / "plugins/de-arsenal")
    shutil.copytree(REPO / "examples/deploy", tmp_path / "examples/deploy")
    for pkg in (REPO / "packages").iterdir():
        if pkg.is_dir():
            (tmp_path / "packages" / pkg.name).mkdir(parents=True)
    for rel in (bs.MANIFEST_REL, bs.ENTRY_REL, *(Path(source) for source, _ in bs.HELPERS)):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(REPO / rel, tmp_path / rel)
    return tmp_path


def test_repository_guides_pass_every_check() -> None:
    assert bs.check(bs.load_sources(REPO)) == []


def test_build_writes_zip_agents_md_and_cursor_rules(tmp_path: Path) -> None:
    zip_path, agents = bs.build(REPO, tmp_path)

    src = bs.load_sources(REPO)
    with ZipFile(zip_path) as archive:
        zipped = {n.removeprefix("de-arsenal/"): archive.read(n) for n in archive.namelist()}
    unpacked = {
        p.relative_to(agents / bs.SKILL_DIR).as_posix(): p.read_bytes()
        for p in (agents / bs.SKILL_DIR).rglob("*")
        if p.is_file()
    }
    assert zipped == unpacked
    for guide in src.guides:
        body = guide.body.encode("utf-8")
        assert zipped[f"references/{guide.name}.md"] == body
        rule = (agents / f".cursor/rules/de-arsenal-{guide.name}.mdc").read_text(encoding="utf-8")
        assert rule.endswith(guide.body.rstrip() + "\n")
        assert f"description: {guide.description}\n" in rule
        assert "alwaysApply: false" in rule
    always = (agents / ".cursor/rules/de-arsenal.mdc").read_text(encoding="utf-8")
    assert "alwaysApply: true" in always


def test_agents_md_links_resolve_and_list_every_guide(tmp_path: Path) -> None:
    _, agents = bs.build(REPO, tmp_path)
    text = (agents / "AGENTS.md").read_text(encoding="utf-8")

    links = re.findall(r"\]\(([^)#]+)\)", text)
    local = [link for link in links if not link.startswith("http")]
    assert local, "AGENTS.md has no local links"
    for link in local:
        assert (agents / link).is_file(), link
    for guide in bs.load_sources(REPO).guides:
        assert f"[{guide.name}]({bs.SKILL_DIR}/references/{guide.name}.md)" in text
    assert text.count("\n") <= bs.MAX_ENTRY_LINES


def test_rebuild_removes_stale_files(tmp_path: Path) -> None:
    bs.build(REPO, tmp_path)
    stale = tmp_path / "agents/.cursor/rules/de-arsenal-removed.mdc"
    stale.write_text("old", encoding="utf-8")
    bs.build(REPO, tmp_path)
    assert not stale.exists()


def test_build_refuses_to_replace_a_directory_it_did_not_write(tmp_path: Path) -> None:
    own = tmp_path / "agents/notes.txt"
    own.parent.mkdir(parents=True)
    own.write_text("mine", encoding="utf-8")
    with pytest.raises(bs.BuildError, match="not written by this script"):
        bs.build(REPO, tmp_path)
    assert own.read_text(encoding="utf-8") == "mine"


def test_crlf_sources_build_the_same_skill(fake_root: Path, tmp_path: Path) -> None:
    for path in [*(fake_root / "plugins/de-arsenal").rglob("*.md"), fake_root / bs.ENTRY_REL]:
        path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
    lf_zip, _ = bs.build(REPO, tmp_path / "lf")
    crlf_zip, _ = bs.build(fake_root, tmp_path / "crlf")
    with ZipFile(lf_zip) as a, ZipFile(crlf_zip) as b:
        assert {n: a.read(n) for n in a.namelist()} == {n: b.read(n) for n in b.namelist()}


def test_check_reports_package_without_guide(fake_root: Path) -> None:
    (fake_root / "packages/newtool").mkdir()
    problems = bs.check(bs.load_sources(fake_root))
    assert "package 'newtool' has no guide and is not in guides.toml internal" in problems


def test_check_reports_guide_missing_done_when(fake_root: Path) -> None:
    path = fake_root / "plugins/de-arsenal/skills/ask/SKILL.md"
    path.write_text(
        path.read_text(encoding="utf-8").replace("## Done when", "### Done when"), encoding="utf-8"
    )
    problems = bs.check(bs.load_sources(fake_root))
    assert "guide 'ask' has no '## Done when' section" in problems


def test_check_reports_unlisted_skill_and_unlinked_entry(fake_root: Path) -> None:
    extra = fake_root / "plugins/de-arsenal/skills/extra"
    extra.mkdir()
    (extra / "SKILL.md").write_text(
        "---\nname: extra\ndescription: x\n---\nbody\n", encoding="utf-8"
    )
    problems = bs.check(bs.load_sources(fake_root))
    assert "skills/extra is not listed in guides.toml" in problems


def test_check_reports_entry_without_guide_link(fake_root: Path) -> None:
    entry = fake_root / bs.ENTRY_REL
    text = entry.read_text(encoding="utf-8").replace("(references/detect.md)", "(detect)")
    entry.write_text(text, encoding="utf-8")
    problems = bs.check(bs.load_sources(fake_root))
    assert "portable/SKILL.md does not link references/detect.md" in problems


def test_check_reports_description_cursor_cannot_parse(fake_root: Path) -> None:
    path = fake_root / "plugins/de-arsenal/skills/trust/SKILL.md"
    text = path.read_text(encoding="utf-8").replace("description: ", "description: Note: ", 1)
    path.write_text(text, encoding="utf-8")
    problems = bs.check(bs.load_sources(fake_root))
    assert "guide 'trust' description has ': ', ' #' or a leading quote" in problems


def test_check_reports_relative_link_in_guide(fake_root: Path) -> None:
    path = fake_root / "plugins/de-arsenal/skills/doctor/SKILL.md"
    path.write_text(path.read_text(encoding="utf-8") + "\nSee [x](../x.md).\n", encoding="utf-8")
    problems = bs.check(bs.load_sources(fake_root))
    assert "guide 'doctor' links '../x.md'; use an absolute URL" in problems


def test_check_reports_overlong_guide(fake_root: Path) -> None:
    path = fake_root / "plugins/de-arsenal/skills/doctor/SKILL.md"
    path.write_text(
        path.read_text(encoding="utf-8") + "line\n" * bs.MAX_GUIDE_LINES, encoding="utf-8"
    )
    problems = bs.check(bs.load_sources(fake_root))
    assert any(p.startswith("guide 'doctor' is ") for p in problems)


def test_manifest_guide_without_directory_is_an_error(fake_root: Path) -> None:
    manifest = fake_root / "scripts/guides.toml"
    manifest.write_text(
        manifest.read_text(encoding="utf-8")
        + '\n[[guide]]\nname = "ghost"\nstage = "operate"\npackages = []\n',
        encoding="utf-8",
    )
    with pytest.raises(bs.BuildError, match="ghost"):
        bs.load_sources(fake_root)


def test_frontmatter_name_must_match_directory(fake_root: Path) -> None:
    path = fake_root / "plugins/de-arsenal/skills/trust/SKILL.md"
    path.write_text(
        path.read_text(encoding="utf-8").replace("name: trust", "name: verify", 1), encoding="utf-8"
    )
    with pytest.raises(bs.BuildError, match="frontmatter name"):
        bs.load_sources(fake_root)


def test_main_check_exits_zero_on_repository(capsys: pytest.CaptureFixture[str]) -> None:
    assert bs.main(["--check"]) == 0
    assert capsys.readouterr().out.startswith("ok: ")


def test_main_check_exits_one_on_problems(
    fake_root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (fake_root / "packages/newtool").mkdir()
    monkeypatch.setattr(bs, "ROOT", fake_root)
    assert bs.main(["--check"]) == 1
    assert "newtool" in capsys.readouterr().err


def test_committed_portable_skill_matches_a_fresh_build() -> None:
    """skills/de-arsenal/ is what `$skill-installer` installs from GitHub; it must not drift."""
    assert bs.portable_drift(bs.load_sources(REPO)) == []


def test_portable_drift_reports_edited_missing_and_extra_files(fake_root: Path) -> None:
    src = bs.load_sources(fake_root)
    out = bs.write_portable(src)
    assert bs.portable_drift(src) == []
    (out / "SKILL.md").write_text("edited\n", encoding="utf-8")
    (out / "references/ask.md").unlink()
    (out / "notes.txt").write_text("x\n", encoding="utf-8")
    problems = bs.portable_drift(src)
    assert "skills/de-arsenal/SKILL.md is out of date" in problems
    assert "skills/de-arsenal/references/ask.md is missing" in problems
    assert "skills/de-arsenal/notes.txt is not part of the skill" in problems
