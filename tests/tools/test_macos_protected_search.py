"""macOS TCC-safe behavior for broad file searches."""

import os
from pathlib import Path

import pytest

from tools import file_operations
from tools.environments.local import LocalEnvironment
from tools.file_operations import ShellFileOperations
from tools.file_operations_search import (
    _macos_protected_search_exclusions,
    _rg_dir_exclusion_glob,
)


class RecordingEnvironment:
    def __init__(self, cwd):
        self.cwd = str(cwd)
        self.commands = []

    def execute(self, command, cwd=None, **kwargs):
        self.commands.append(command)
        if command.startswith("test -e"):
            return {"output": "exists\n", "returncode": 0}
        if command.startswith("command -v"):
            return {"output": "yes\n", "returncode": 0}
        return {"output": "", "returncode": 1}


PROTECTED_NAMES = {
    "Desktop",
    "Documents",
    "Downloads",
    "Library",
    "Movies",
    "Music",
    "Pictures",
}


def _rg_files_commands(commands):
    return [command for command in commands if "--files" in command]


def test_broad_home_search_excludes_macos_protected_folders(tmp_path):
    home = tmp_path / "Users" / "alice"

    exclusions = _macos_protected_search_exclusions(
        str(home), cwd=str(tmp_path), home=str(home), platform="darwin"
    )

    assert {Path(item).parts[0] for item in exclusions} == PROTECTED_NAMES


def test_explicit_protected_folder_search_is_not_excluded(tmp_path):
    home = tmp_path / "Users" / "alice"

    exclusions = _macos_protected_search_exclusions(
        str(home / "Downloads"), cwd=str(tmp_path), home=str(home), platform="darwin"
    )

    assert exclusions == []


def test_non_macos_search_has_no_implicit_exclusions(tmp_path):
    home = tmp_path / "home" / "alice"

    exclusions = _macos_protected_search_exclusions(
        str(home), cwd=str(tmp_path), home=str(home), platform="linux"
    )

    assert exclusions == []


@pytest.mark.platforms("macos")
def test_grep_pruned_search_still_finds_nested_protected_names(tmp_path, monkeypatch):
    """A repo-internal directory literally named 'Downloads' must still be
    searched by the pruned grep path — the exact regression --exclude-dir had."""
    home = tmp_path / "Users" / "alice"
    project = home / "work" / "repo" / "Downloads"
    project.mkdir(parents=True)
    (project / "notes.txt").write_text("needle here\n")
    protected = home / "Downloads"
    protected.mkdir()
    (protected / "secret.txt").write_text("needle protected\n")
    monkeypatch.setattr(file_operations, "_HOME", str(home))
    ops = ShellFileOperations(LocalEnvironment(cwd=str(home)))
    monkeypatch.setattr(ops, "_has_command", lambda command: command == "grep")

    result = ops.search("needle", path=str(home), target="content")

    matched_paths = [m.path for m in (result.matches or [])]
    assert any("work/repo/Downloads/notes.txt" in p for p in matched_paths)
    assert not any(str(protected / "secret.txt") in p for p in matched_paths)


@pytest.mark.platforms("macos")
def test_remote_backend_never_prunes(tmp_path, monkeypatch):
    """Non-local environments get no exclusions: platform facts describe the
    controller, not the execution host (macOS controller + Linux SSH backend
    must not prune the remote's Downloads)."""
    home = tmp_path / "Users" / "alice"
    home.mkdir(parents=True)
    env = RecordingEnvironment(home)
    env.is_local = False  # remote/container-shaped backend
    ops = ShellFileOperations(env)
    monkeypatch.setattr(file_operations, "_HOME", str(home))

    result = ops.search("*.txt", path=str(home), target="files")

    rg_command = _rg_files_commands(env.commands)[0]
    assert "Downloads" not in rg_command
    assert result.warning is None


@pytest.mark.platforms("macos")
def test_rg_multi_root_scopes_protected_globs_and_restores_absolute_paths(monkeypatch):
    env = RecordingEnvironment("/")
    ops = ShellFileOperations(env)
    monkeypatch.setattr(file_operations, "_HOME", "/Users/alice")

    def execute(command, cwd=None, **kwargs):
        env.commands.append(command)
        if command.startswith("test -e"):
            output = "not_found\n" if "'/Users/alice /repo'" in command else "exists\n"
            return {"output": output, "returncode": 0}
        if command.startswith("command -v rg"):
            return {"output": "/usr/bin/rg\n", "returncode": 0}
        if "--version" in command:
            return {"output": "ripgrep 14.1.1\n", "returncode": 0}
        if "--files" in command:
            return {
                "output": "repo/Downloads/visible.txt\nUsers/alice/safe.txt\n",
                "returncode": 0,
            }
        raise AssertionError(command)

    env.execute = execute
    result = ops.search(
        "*.txt", path="/Users/alice /repo", target="files", order="modified"
    )

    commands = _rg_files_commands(env.commands)
    assert len(commands) == 1
    command = commands[0]
    assert command.startswith("set -o pipefail; cd '/' && ")
    assert "--sortr=modified" in command
    assert "'!/Users/alice/Downloads/'" in command
    assert "'!/repo/Downloads/'" not in command
    assert "'Users/alice' 'repo'" in command
    assert result.files == [
        "/repo/Downloads/visible.txt",
        "/Users/alice/safe.txt",
    ]


@pytest.mark.platforms("macos")
def test_rg_scoped_multi_root_terminates_options_before_dash_prefixed_root(monkeypatch):
    env = RecordingEnvironment("/Users/alice")
    ops = ShellFileOperations(env)
    monkeypatch.setattr(file_operations, "_HOME", "/Users/alice")

    def execute(command, cwd=None, **kwargs):
        env.commands.append(command)
        if command.startswith("test -e"):
            output = "not_found\n" if "'., --version'" in command else "exists\n"
            return {"output": output, "returncode": 0}
        if command.startswith("command -v rg"):
            return {"output": "/usr/bin/rg\n", "returncode": 0}
        if "--files" in command:
            return {"output": "", "returncode": 0}
        raise AssertionError(command)

    env.execute = execute
    result = ops.search("*.txt", path="., --version", target="files")

    command = _rg_files_commands(env.commands)[0]
    assert "cd '/Users/alice' &&" in command
    assert " -- '.' '--version'" in command
    assert result.error is None


@pytest.mark.platforms("macos")
def test_real_ripgrep_does_not_descend_into_protected_folder(tmp_path, monkeypatch):
    home = tmp_path / "Users" / "alice"
    safe = home / "safe"
    protected = home / "Downloads"
    safe.mkdir(parents=True)
    protected.mkdir()
    (safe / "visible.txt").write_text("needle")
    (protected / "protected.txt").write_text("needle")
    monkeypatch.setattr(file_operations, "_HOME", str(home))
    ops = ShellFileOperations(LocalEnvironment(cwd=str(home)))

    result = ops.search("needle", path=str(home), target="content")

    paths = [match.path for match in result.matches]
    assert any("visible.txt" in path for path in paths)
    assert all("protected.txt" not in path for path in paths)


def test_rg_dir_exclusion_glob_formats_directory_node_patterns():
    assert _rg_dir_exclusion_glob(".", "Library") == "!/Library/"
    assert _rg_dir_exclusion_glob("./", "Library") == "!/Library/"
    assert _rg_dir_exclusion_glob("..", "Library") == "!/../Library/"
    assert _rg_dir_exclusion_glob("./alice/", "Library") == "!/alice/Library/"
    assert _rg_dir_exclusion_glob("", "alice/Downloads") == "!/alice/Downloads/"
    assert _rg_dir_exclusion_glob("/", "alice/Library") == "!//alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice/", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/dir[1]/alice", "Library") == r"!//tmp/dir\[1\]/alice/Library/"


@pytest.mark.platforms("macos")
def test_rg_command_emits_directory_node_exclusions_across_all_search_paths(tmp_path, monkeypatch):
    home = tmp_path / "home"
    env = RecordingEnvironment(tmp_path)
    ops = ShellFileOperations(env)
    monkeypatch.setattr(file_operations, "_HOME", str(home))

    ops.search("needle", path=str(home), target="content", file_glob="*")
    content_cmds = [c for c in env.commands if "--line-number" in c]
    probe_cmds = [c for c in env.commands if "--count-matches" in c]
    assert len(content_cmds) == 1
    expected_glob = f"'!/{home}/Library/'"
    assert expected_glob in content_cmds[0]
    assert "/**" not in content_cmds[0]
    assert content_cmds[0].index("--glob '*'") < content_cmds[0].index(expected_glob)
    assert probe_cmds, "zero-match probes should have executed"
    for probe_cmd in probe_cmds:
        assert expected_glob in probe_cmd

    env.commands.clear()
    ops.search("*.txt", path=str(home), target="files")
    file_cmds = _rg_files_commands(env.commands)
    dir_find_cmds = [c for c in env.commands if "find -H" in c and "-type d" in c]
    assert len(file_cmds) == 1
    assert expected_glob in file_cmds[0]
    assert "/**" not in file_cmds[0]
    assert dir_find_cmds, "directory supplement find should have executed"
    for find_cmd in dir_find_cmds:
        assert f"-path '{home}/Library'" in find_cmd
        assert "-prune" in find_cmd


@pytest.mark.platforms("macos")
@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000")
def test_real_rg_never_opens_chmod_000_protected_dirs(tmp_path, monkeypatch):
    """Real rg regression: searching $HOME or an ancestor must prune protected
    directory nodes before opendir (zero permission diagnostics), while still
    returning sibling files and nested project dirs sharing a protected name."""
    home = tmp_path / "home_root"
    other_cwd = tmp_path / "other_cwd"
    safe = home / "safe"
    nested_library = home / "work" / "repo" / "Library"
    protected_dirs = [home / name for name in ("Library", "Desktop", "Downloads")]

    other_cwd.mkdir(parents=True)
    safe.mkdir(parents=True)
    nested_library.mkdir(parents=True)
    (safe / "visible.txt").write_text("needle safe\n")
    (nested_library / "notes.txt").write_text("needle nested\n")
    for pdir in protected_dirs:
        pdir.mkdir(parents=True)
        (pdir / "secret.txt").write_text("needle secret\n")

    monkeypatch.setattr(file_operations, "_HOME", str(home))
    for pdir in protected_dirs:
        os.chmod(pdir, 0o000)

    try:
        # 1. Absolute $HOME from an unrelated cwd: files, content (+ broad file_glob), 0-match probe
        ops_other = ShellFileOperations(LocalEnvironment(cwd=str(other_cwd)))
        files_res = ops_other.search("*.txt", path=str(home), target="files")
        assert files_res.error is None
        assert files_res.skipped_paths == []
        assert "Permission denied" not in (files_res.warning or "")
        assert any("safe/visible.txt" in f for f in files_res.files)
        assert any("work/repo/Library/notes.txt" in f for f in files_res.files)
        assert all("secret.txt" not in f for f in files_res.files)

        content_res = ops_other.search("needle", path=str(home), target="content", file_glob="*")
        assert content_res.error is None
        assert content_res.skipped_paths == []
        assert "Permission denied" not in (content_res.warning or "")
        matched = [m.path for m in content_res.matches]
        assert any("safe/visible.txt" in p for p in matched)
        assert any("work/repo/Library/notes.txt" in p for p in matched)
        assert all("secret.txt" not in p for p in matched)

        zero_res = ops_other.search("nonexistent_token_xyz", path=str(home), target="content")
        assert zero_res.error is None
        assert zero_res.skipped_paths == []
        assert "Permission denied" not in (zero_res.warning or "")

        # 2. Ancestor of $HOME (tmp_path) from unrelated cwd
        ancestor_files = ops_other.search("*.txt", path=str(tmp_path), target="files")
        assert ancestor_files.error is None
        assert ancestor_files.skipped_paths == []
        assert any("safe/visible.txt" in f for f in ancestor_files.files)
        assert any("work/repo/Library/notes.txt" in f for f in ancestor_files.files)

        ancestor_content = ops_other.search("needle", path=str(tmp_path), target="content")
        assert ancestor_content.error is None
        assert ancestor_content.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in m.path for m in ancestor_content.matches)

        # 3. Relative "." AND absolute str(home) when cwd == $HOME (tests rg's strip_prefix(cwd))
        ops_home = ShellFileOperations(LocalEnvironment(cwd=str(home)))
        for target_path in (".", str(home)):
            rel_files = ops_home.search("*.txt", path=target_path, target="files")
            assert rel_files.error is None
            assert rel_files.skipped_paths == []
            assert any("safe/visible.txt" in f for f in rel_files.files)
            assert any("work/repo/Library/notes.txt" in f for f in rel_files.files)

            rel_content = ops_home.search("needle", path=target_path, target="content")
            assert rel_content.error is None
            assert rel_content.skipped_paths == []
            assert any("work/repo/Library/notes.txt" in m.path for m in rel_content.matches)

        # 4. cwd is an ancestor of $HOME while searching absolute str(home)
        ops_parent = ShellFileOperations(LocalEnvironment(cwd=str(tmp_path)))
        parent_files = ops_parent.search("*.txt", path=str(home), target="files")
        assert parent_files.error is None
        assert parent_files.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in f for f in parent_files.files)

        parent_content = ops_parent.search("needle", path=str(home), target="content")
        assert parent_content.error is None
        assert parent_content.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in m.path for m in parent_content.matches)

        monkeypatch.setattr(ops_home, "_has_command", lambda cmd: cmd == "grep")
        grep_rel = ops_home.search("needle", path=".", target="content")
        assert grep_rel.error is None
        assert grep_rel.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in m.path for m in grep_rel.matches)
    finally:
        for pdir in protected_dirs:
            os.chmod(pdir, 0o700)


@pytest.mark.platforms("macos")
def test_explicit_search_inside_protected_dir_still_works(tmp_path, monkeypatch):
    home = tmp_path / "home_root"
    project = home / "Desktop" / "my-project"
    project.mkdir(parents=True)
    (project / "app.py").write_text("target_symbol = 1\n")
    monkeypatch.setattr(file_operations, "_HOME", str(home))
    ops = ShellFileOperations(LocalEnvironment(cwd=str(tmp_path)))

    files_res = ops.search("*.py", path=str(project), target="files")
    assert files_res.error is None
    assert files_res.warning is None
    assert any("app.py" in f for f in files_res.files)

    content_res = ops.search("target_symbol", path=str(project), target="content")
    assert content_res.error is None
    assert content_res.warning is None
    assert any("app.py" in m.path for m in content_res.matches)
