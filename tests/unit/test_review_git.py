"""Exercise the offline reader against real, temporary local repositories."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from streamt.review import ReviewError
from streamt.review import git as reader


def _git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", *args],
        cwd=repo,
        env={
            "PATH": os.environ["PATH"],
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_ALLOW_PROTOCOL": "file",
            "LC_ALL": "C",
        },
        text=True,
    ).strip()


def _commit(repo: Path) -> str:
    _git(repo, "add", "--all")
    _git(repo, "commit", "--quiet", "-m", "fixture")
    return _git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "test repository"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "review@example.org")
    _git(root, "config", "user.name", "Review Test")
    (root / "stream_project.yml").write_bytes(b"project: {}\n")
    _commit(root)
    return root


def test_exact_snapshots_with_literal_paths_and_dirty_tree(repo: Path) -> None:
    project = repo / "-jobs [*]" / "team 雪\n"
    project.mkdir(parents=True)
    inputs = {
        "stream_project.yaml": b"base",
        "models/-a name\t\n.sql": b"\n\0\xff\nblob\n",
        "models/empty.sql": b"",
        "models/.hidden.yml": b"models: []",
        "macros/helpers.txt": b"template",
        "macros/nested/a": b"helper",
        "query.j2": b"foo",
        "more.jinja": b"bar",
        "again.jinja2": b"baz",
    }
    for name, content in inputs.items():
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_bytes(content)
    for name in ("venv/b.yml", ".gitlab/settings.yaml", "build/output.yml", "unrelated.txt"):
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        (project / name).write_text("unrelated")
    (repo / "unrelated.yml").symlink_to("missing")
    base_id = _commit(repo)
    _git(repo, "branch", "feature/orders")
    declaration = project / "stream_project.yaml"
    declaration.write_bytes(b"head")
    head_id = _commit(repo)
    _git(repo, "replace", head_id, base_id)
    declaration.write_bytes(b"staged")
    _git(repo, "add", "--all")
    declaration.write_bytes(b"dirty")
    (project / "other.sql").write_bytes(b"untracked")
    index = repo / ".git" / "index"
    index_before = index.read_bytes()
    refs = _git(repo, "show-ref")

    before, after = reader.read_trees(project, "feature/orders", "HEAD")
    assert before == reader.GitTree(base_id, project.relative_to(repo).as_posix(), inputs)
    assert after == reader.GitTree(
        head_id, before.project_path, {**inputs, declaration.name: b"head"}
    )
    assert reader.read_trees(project, "HEAD~1", head_id) == (before, after)
    assert declaration.read_bytes() == b"dirty"
    assert index.read_bytes() == index_before
    assert _git(repo, "show-ref") == refs


def test_root_ignores_git_environment_and_does_not_run_filters(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = repo / "unexpected"
    (repo / ".gitattributes").write_text("*.yml filter=review diff=review\n")
    _commit(repo)
    for key in ("filter.review.smudge", "diff.review.textconv", "core.fsmonitor"):
        _git(repo, "config", key, "touch unexpected")
    for key in (
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_CONFIG_GLOBAL",
        "GIT_TRACE",
    ):
        monkeypatch.setenv(key, str(marker))
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.worktree")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", str(marker))
    before, after = reader.read_trees(repo, "HEAD^", "main")
    assert before.project_path == after.project_path == "."
    assert before.files == after.files == {"stream_project.yml": b"project: {}\n"}
    assert not marker.exists()


def test_project_absent_on_disk_can_be_added_and_removed(repo: Path) -> None:
    sub = repo / "deleted" / "project"
    sub.mkdir(parents=True)
    manifest = sub / "stream_project.yml"
    manifest.write_bytes(b"once present")
    _commit(repo)
    manifest.unlink()
    sub.rmdir()
    sub.parent.rmdir()
    _commit(repo)
    missing, added = reader.read_trees(sub, "HEAD~2", "HEAD~")
    previous, removed = reader.read_trees(sub, "HEAD~", "HEAD")
    assert missing.files == removed.files == {}
    assert missing.project_path == removed.project_path == "deleted/project"
    assert previous == added
    assert added.files == {"stream_project.yml": b"once present"}


@pytest.mark.parametrize(
    "ref",
    [
        "--help",
        ":stream_project.yml",
        "HEAD:token",
        "a..b",
        "A\0B",
        "HEAD@{1}",
        "$(pwd)",
        "no-token-here",
    ],
)
def test_invalid_or_unavailable_ref_never_echoed(repo: Path, ref: str) -> None:
    with pytest.raises(ReviewError) as error:
        reader.read_trees(repo, "HEAD", ref)
    assert ref not in str(error.value)


@pytest.mark.parametrize("target", ["models", "sources/a.yml", "macros/helper", "input.sql"])
def test_committed_symlinks_are_rejected_even_when_removed_on_disk(repo: Path, target: str) -> None:
    link = repo / target
    link.parent.mkdir(exist_ok=True)
    link.symlink_to("../secret")
    _commit(repo)
    link.unlink()
    with pytest.raises(ReviewError, match="symlinks"):
        reader.read_trees(repo, "HEAD", "HEAD")


def test_symlink_in_project_path_is_not_treated_as_deletion(repo: Path) -> None:
    link = repo / "jobs"
    link.symlink_to(repo)
    _commit(repo)
    with pytest.raises(ReviewError, match="symlink"):
        reader.read_trees(link, "HEAD^", "HEAD")
    link.unlink()
    with pytest.raises(ReviewError, match="directories"):
        reader.read_trees(link / "project", "HEAD^", "HEAD")


def test_submodule_in_input_directory_is_rejected(repo: Path) -> None:
    oid = _git(repo, "rev-parse", "HEAD")
    _git(repo, "update-index", "--add", "--cacheinfo", f"160000,{oid},models")
    _git(repo, "commit", "--quiet", "-m", "gitlink")
    with pytest.raises(ReviewError, match="submodules"):
        reader.read_trees(repo, "HEAD^", "HEAD")


def test_partial_clone_does_not_lazy_fetch_a_missing_blob(repo: Path) -> None:
    _git(repo, "config", "uploadpack.allowFilter", "true")
    clone = repo.parent / "partial"
    _git(repo, "clone", "-q", "--no-checkout", "--filter=blob:none", repo.as_uri(), str(clone))
    oid = _git(repo, "rev-parse", "HEAD:stream_project.yml")
    missing = ("--no-lazy-fetch", "rev-list", "--objects", "--missing=print", "HEAD")
    assert "?" + oid in _git(clone, *missing)
    with pytest.raises(ReviewError, match="locally"):
        reader.read_trees(clone, "HEAD", "HEAD")
    assert "?" + oid in _git(clone, *missing)


@pytest.mark.parametrize(
    ("constant", "limit", "message"),
    [
        ("_MAX_BLOB", 5, "per-file"),
        ("_MAX_TOTAL", 15, "total"),
        ("_MAX_FILES", 1, "count"),
        ("_MAX_LISTING", 10, "size"),
        ("_TIMEOUT", 0, "time limit"),
    ],
)
def test_limits_fail_closed(
    repo: Path, monkeypatch: pytest.MonkeyPatch, constant: str, limit: int, message: str
) -> None:
    (repo / "change.sql").write_bytes(b"select 1")
    _commit(repo)
    monkeypatch.setattr(reader, constant, limit)
    with pytest.raises(ReviewError, match=message):
        reader.read_trees(repo, "HEAD", "HEAD")


def test_batch_larger_than_pipe_buffers(repo: Path) -> None:
    contents = b"select " + b"x" * 1024
    for n in range(400):
        (repo / f"{n}.sql").write_bytes(contents)
    _commit(repo)
    before, after = reader.read_trees(repo, "HEAD^", "HEAD")
    assert len(before.files) == 1
    assert len(after.files) == 401
    assert after.files["399.sql"] == contents
