"""Read bounded, committed inputs without checking out or executing a project."""

from __future__ import annotations

import os
import re
import selectors
import shutil
import subprocess
import time
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

from streamt.review import ReviewError

_MAX_FILES = 512
_MAX_BLOB = 1024 * 1024
_MAX_TOTAL = 8 * 1024 * 1024
_MAX_LISTING = 16 * 1024 * 1024
_TIMEOUT = 15.0
_OID = re.compile(rb"(?:[a-f0-9]{40}|[a-f0-9]{64})")
_SUFFIXES = (".yaml", ".yml", ".sql", ".j2", ".jinja", ".jinja2")
_IGNORED = {"build", "dist", "node_modules", "target", "venv", "__pycache__"}
_INPUT_DIRS = {"models", "sources", "tests", "exposures", "environments", "macros"}
_MISSING = (
    "Cannot read a local Git commit or object. Check the refs and make the complete "
    "history and blobs available locally before retrying. No fetch was attempted."
)


@dataclass(frozen=True)
class GitTree:
    commit: str
    project_path: str
    files: dict[str, bytes]


@dataclass(frozen=True)
class _Git:
    executable: str
    directory: Path
    deadline: float

    def run(
        self,
        *args: str,
        limit: int = 4096,
        data: bytes = b"",
        error: str = _MISSING,
    ) -> bytes:
        # Only Git's built-in plumbing commands. Ignore inherited Git redirection,
        # credentials, external configuration, replace refs and partial-clone fetches.
        command = [
            self.executable,
            "--no-lazy-fetch",
            "--no-replace-objects",
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            "-c",
            f"core.hooksPath={os.devnull}",
            "-c",
            "protocol.allow=never",
            *args,
        ]
        env = {
            "PATH": os.defpath,
            "LC_ALL": "C",
            "GIT_ALLOW_PROTOCOL": "",
            "GIT_LITERAL_PATHSPECS": "1",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
        }
        try:
            with subprocess.Popen(  # noqa: S603
                command,
                env=env,
                cwd=self.directory,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            ) as proc:
                try:
                    output = self._exchange(proc, data, limit)
                    if proc.wait(timeout=self.deadline - time.monotonic()):
                        raise ReviewError(error)
                    return output
                finally:
                    if proc.poll() is None:
                        proc.kill()
        except (TimeoutError, subprocess.TimeoutExpired):
            raise ReviewError("Offline Git comparison exceeded its time limit.") from None
        except ReviewError:
            raise
        except (OSError, ValueError):
            raise ReviewError(error) from None

    def _exchange(self, proc: subprocess.Popen[bytes], data: bytes, limit: int) -> bytes:
        # Bound the listing while reading it. communicate() buffers all stdout,
        # and writing a full batch before draining responses can deadlock.
        assert proc.stdout is not None
        assert proc.stdin is not None
        result = bytearray()
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            if data:
                selector.register(proc.stdin, selectors.EVENT_WRITE)
            else:
                proc.stdin.close()
            while selector.get_map():
                events = selector.select(self.deadline - time.monotonic())
                if not events or time.monotonic() >= self.deadline:
                    raise TimeoutError
                for key, event in events:
                    if event == selectors.EVENT_WRITE:
                        # POSIX guarantees at least 512 bytes of atomic pipe writes.
                        data = data[os.write(key.fd, data[:512]) :]
                        if not data:
                            selector.unregister(proc.stdin)
                            proc.stdin.close()
                    else:
                        block = os.read(key.fd, 65536)
                        if not block:
                            selector.unregister(proc.stdout)
                        result.extend(block)
                        if len(result) > limit:
                            raise ReviewError("Committed Git data exceeds the review size limit.")
        return bytes(result)

    def resolve(self, ref: str) -> str:
        # Exclude revision searches, index/path selectors, ranges and reflogs.
        if (
            len(ref) > 1024
            or ".." in ref
            or not re.fullmatch(r"[\w@][\w@./+\-]*(?:[~^][0-9]*)*", ref)
        ):
            raise ReviewError("Expected a local Git ref, commit ID or ancestor revision.")
        oid = self.run("rev-parse", "--verify", "--quiet", "--end-of-options", ref + "^{commit}")
        if not _OID.fullmatch(oid.removesuffix(b"\n")):
            raise ReviewError(_MISSING)
        return oid.strip().decode("ascii")

    def read_tree(self, commit: str, project: Path) -> GitTree:
        # Resolve each directory without traversing a symlink or gitlink. A
        # missing directory is legitimate when the project was added or removed.
        tree = commit
        for part in project.parts:
            entry = self.run("ls-tree", "--full-tree", "-z", tree, "--", part, limit=8192)
            if not entry:
                return GitTree(commit, project.as_posix(), {})
            meta, _, segment = entry.partition(b"\t")
            oid = meta.removeprefix(b"040000 tree ")
            if not _OID.fullmatch(oid) or segment != os.fsencode(part) + b"\0":
                raise ReviewError("The committed project path must contain only directories.")
            tree = oid.decode("ascii")

        listing = self.run("ls-tree", "--full-tree", "-rzl", tree, limit=_MAX_LISTING)
        pending: dict[str, tuple[bytes, int]] = {}
        total = 0
        for entry in listing.split(b"\0"):
            if not entry:
                continue
            meta, _, raw_path = entry.partition(b"\t")
            name = os.fsdecode(raw_path)
            parts = name.split("/")
            if any(p in {"", ".", ".."} for p in parts):
                raise ReviewError("Invalid path in the committed Git tree.")
            # The DSL's "*.yml" glob includes dotfiles in declaration folders.
            if any(p.startswith(".") or p in _IGNORED for p in parts[:-1]):
                continue
            mode, kind, oid, size = meta.split()
            relevant = name.lower().endswith(_SUFFIXES) or "macros" in parts
            if mode not in {b"100644", b"100755"}:
                if relevant or parts[0] in _INPUT_DIRS:
                    raise ReviewError("Git review cannot follow symlinks or submodules in inputs.")
                continue
            if not relevant:
                continue
            if kind != b"blob" or not _OID.fullmatch(oid) or not size.isdigit() or name in pending:
                raise ReviewError(_MISSING)
            length = int(size)
            if length > _MAX_BLOB:
                raise ReviewError("A committed input exceeds the per-file size limit.")
            total += length
            if len(pending) >= _MAX_FILES or total > _MAX_TOTAL:
                raise ReviewError("Committed inputs exceed the file count or total size limit.")
            pending[name] = (oid, length)

        files: dict[str, bytes] = {}
        if pending:
            request = b"".join(oid + b"\n" for oid, _ in pending.values())
            batch = BytesIO(
                self.run("cat-file", "--batch", data=request, limit=total + 96 * len(pending))
            )
            for path, (oid, length) in pending.items():
                if batch.readline() != oid + b" blob " + str(length).encode() + b"\n":
                    raise ReviewError(_MISSING)
                files[path] = batch.read(length)
                if batch.read(1) != b"\n":
                    raise ReviewError(_MISSING)
            if batch.read(1):
                raise ReviewError(_MISSING)
        return GitTree(commit, project.as_posix(), files)


def read_trees(project_dir: Path, base: str, head: str) -> tuple[GitTree, GitTree]:
    """Compare exact, local commits even if the project was deleted on disk."""
    executable = shutil.which("git")
    if not executable:
        raise ReviewError("Offline review requires Git with --no-lazy-fetch support.")
    project_dir = Path(os.path.abspath(project_dir))
    directory = project_dir
    while not directory.is_dir() and directory != directory.parent:
        directory = directory.parent
    for ancestor in (directory, *directory.parents):
        if ancestor.is_symlink() and any((p / ".git").exists() for p in ancestor.parents):
            raise ReviewError("The project directory cannot traverse a repository symlink.")
    git = _Git(str(Path(executable).absolute()), directory, time.monotonic() + _TIMEOUT)
    root = git.run(
        "rev-parse",
        "--show-toplevel",
        limit=32768,
        error="Select a local Git working tree and install Git with --no-lazy-fetch support.",
    )
    try:
        project = project_dir.resolve().relative_to(Path(os.fsdecode(root.removesuffix(b"\n"))))
        if len(project.parts) > 64 or ".git" in project.parts:
            raise ReviewError("Invalid project directory for Git comparison.")
        base_id = git.resolve(base)
        head_id = base_id if head == base else git.resolve(head)
        before = git.read_tree(base_id, project)
        after = before if head_id == base_id else git.read_tree(head_id, project)
        return before, after
    except ReviewError:
        raise
    except (OSError, RuntimeError, ValueError):
        raise ReviewError("Invalid local Git project or incomplete committed tree.") from None
