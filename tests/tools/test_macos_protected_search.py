"""macOS TCC-safe behavior for broad file searches."""

import os
import shlex
import subprocess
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
    assert _rg_dir_exclusion_glob(".///", "Library") == "!/Library/"
    assert _rg_dir_exclusion_glob("..", "Library") == "!/../Library/"
    assert _rg_dir_exclusion_glob("./alice/", "Library") == "!/alice/Library/"
    assert _rg_dir_exclusion_glob("", "alice/Downloads") == "!/alice/Downloads/"
    assert _rg_dir_exclusion_glob("/", "alice/Library") == "!//alice/Library/"
    assert _rg_dir_exclusion_glob("///", "alice/Library") == "!//alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice/", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice//", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/alice///", "Library") == "!//tmp/alice/Library/"
    assert _rg_dir_exclusion_glob("/tmp/dir[1]/alice", "Library") == r"!//tmp/dir\[1\]/alice/Library/"


def test_macos_apfs_data_volume_exclusions():
    data_users = _macos_protected_search_exclusions(
        "/System/Volumes/Data/Users", home="/Users/alice", platform="darwin"
    )
    assert "alice/Library" in data_users
    assert "alice/Desktop" in data_users

    data_root = _macos_protected_search_exclusions(
        "/System/Volumes/Data", home="/Users/alice", platform="darwin"
    )
    assert "Users/alice/Library" in data_root
    assert "Users/alice/Downloads" in data_root

    fs_root = _macos_protected_search_exclusions(
        "/", home="/Users/alice", platform="darwin"
    )
    assert "Users/alice/Library" in fs_root
    assert "System/Volumes/Data/Users/alice/Library" in fs_root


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


def _run_and_assert_unredirected_clean(ops, run_fn):
    """Run ``run_fn()`` while capturing real ``rg`` and ``find`` commands, then
    re-execute each captured command with unredirected stderr and assert zero
    stderr and clean exit codes (proving ``2>/dev/null`` is not masking errors)."""
    captured_rg: list[list[str]] = []
    captured_find: list[str] = []
    orig_rg = ops._run_rg_bounded
    orig_exec = ops._exec

    def spy_rg(argv, *args, **kwargs):
        captured_rg.append(list(argv))
        return orig_rg(argv, *args, **kwargs)

    def spy_exec(command, *args, **kwargs):
        if isinstance(command, str) and command.lstrip().startswith("find "):
            captured_find.append(command)
        return orig_exec(command, *args, **kwargs)

    ops._run_rg_bounded = spy_rg
    ops._exec = spy_exec
    try:
        result = run_fn()
    finally:
        ops._run_rg_bounded = orig_rg
        ops._exec = orig_exec

    cwd = getattr(ops.env, "cwd", None) or ops.cwd
    for argv in captured_rg:
        proc = subprocess.run(
            shlex.split(" ".join(argv)),
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.stderr == "", f"unexpected rg stderr for {argv}: {proc.stderr!r}"
        assert proc.returncode in (0, 1), (
            f"unexpected rg exit {proc.returncode} for {argv}: {proc.stderr!r}"
        )

    bsd_finds = [cmd for cmd in captured_find if "-printf" not in cmd]
    for cmd in bsd_finds:
        unredirected = cmd.replace(" 2>/dev/null", "").replace("2>/dev/null", "")
        proc = subprocess.run(
            unredirected,
            shell=True,
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.stderr == "", f"unexpected find stderr for {unredirected}: {proc.stderr!r}"
        assert proc.returncode == 0, (
            f"unexpected find exit {proc.returncode} for {unredirected}: {proc.stderr!r}"
        )

    return result, captured_rg, bsd_finds


@pytest.mark.platforms("macos")
@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000")
def test_real_rg_never_opens_chmod_000_protected_dirs(tmp_path, monkeypatch):
    """Real rg/find regression: searching $HOME or an ancestor must prune
    protected directory nodes before opendir (zero unredirected stderr, clean
    exit codes), while still returning sibling files and nested project dirs
    sharing a protected name."""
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
        ops_other = ShellFileOperations(LocalEnvironment(cwd=str(other_cwd)))

        # Positive chmod 000 control: without protected exclusions/prune, both
        # rg and BSD find DO hit Permission denied on stderr.
        rg_bin = ops_other._resolve_command("rg") or "rg"
        ctrl_rg = subprocess.run(
            [rg_bin, "needle", "--", str(home)],
            cwd=str(other_cwd),
            capture_output=True,
            text=True,
            check=False,
        )
        assert ctrl_rg.returncode == 2
        assert "Permission denied" in ctrl_rg.stderr

        ctrl_find = subprocess.run(
            ["find", "-H", str(home), "-mindepth", "1", "-type", "d", "-name", "*.txt", "-print"],
            cwd=str(other_cwd),
            capture_output=True,
            text=True,
            check=False,
        )
        assert "Permission denied" in ctrl_find.stderr

        # 1. Absolute $HOME from an unrelated cwd: files (+ BSD find), content (+ broad file_glob), 0-match probe
        files_res, rg_cmds, find_cmds = _run_and_assert_unredirected_clean(
            ops_other, lambda: ops_other.search("*.txt", path=str(home), target="files")
        )
        assert any("--files" in " ".join(cmd) for cmd in rg_cmds)
        assert find_cmds, "expected BSD find directory supplement to run"
        assert files_res.error is None
        assert files_res.skipped_paths == []
        assert "Permission denied" not in (files_res.warning or "")
        assert any("safe/visible.txt" in f for f in files_res.files)
        assert any("work/repo/Library/notes.txt" in f for f in files_res.files)
        assert all("secret.txt" not in f for f in files_res.files)

        content_res, content_rg_cmds, _ = _run_and_assert_unredirected_clean(
            ops_other,
            lambda: ops_other.search("needle", path=str(home), target="content", file_glob="*"),
        )
        assert content_rg_cmds
        assert content_res.error is None
        assert content_res.skipped_paths == []
        assert "Permission denied" not in (content_res.warning or "")
        matched = [m.path for m in content_res.matches]
        assert any("safe/visible.txt" in p for p in matched)
        assert any("work/repo/Library/notes.txt" in p for p in matched)
        assert all("secret.txt" not in p for p in matched)

        zero_res, zero_rg_cmds, _ = _run_and_assert_unredirected_clean(
            ops_other,
            lambda: ops_other.search("nonexistent_token_xyz", path=str(home), target="content"),
        )
        assert any("--count-matches" in " ".join(cmd) for cmd in zero_rg_cmds)
        assert zero_res.error is None
        assert zero_res.skipped_paths == []
        assert "Permission denied" not in (zero_res.warning or "")

        # 2. Ancestor of $HOME (tmp_path) from unrelated cwd
        ancestor_files, _, _ = _run_and_assert_unredirected_clean(
            ops_other, lambda: ops_other.search("*.txt", path=str(tmp_path), target="files")
        )
        assert ancestor_files.error is None
        assert ancestor_files.skipped_paths == []
        assert any("safe/visible.txt" in f for f in ancestor_files.files)
        assert any("work/repo/Library/notes.txt" in f for f in ancestor_files.files)

        ancestor_content, _, _ = _run_and_assert_unredirected_clean(
            ops_other, lambda: ops_other.search("needle", path=str(tmp_path), target="content")
        )
        assert ancestor_content.error is None
        assert ancestor_content.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in m.path for m in ancestor_content.matches)

        # 3. Relative "." AND absolute str(home) when cwd == $HOME (tests rg's strip_prefix(cwd))
        ops_home = ShellFileOperations(LocalEnvironment(cwd=str(home)))
        for target_path in (".", str(home)):
            rel_files, _, _ = _run_and_assert_unredirected_clean(
                ops_home, lambda tp=target_path: ops_home.search("*.txt", path=tp, target="files")
            )
            assert rel_files.error is None
            assert rel_files.skipped_paths == []
            assert any("safe/visible.txt" in f for f in rel_files.files)
            assert any("work/repo/Library/notes.txt" in f for f in rel_files.files)

            rel_content, _, _ = _run_and_assert_unredirected_clean(
                ops_home, lambda tp=target_path: ops_home.search("needle", path=tp, target="content")
            )
            assert rel_content.error is None
            assert rel_content.skipped_paths == []
            assert any("work/repo/Library/notes.txt" in m.path for m in rel_content.matches)

        # 4. cwd is an ancestor of $HOME while searching absolute str(home)
        ops_parent = ShellFileOperations(LocalEnvironment(cwd=str(tmp_path)))
        parent_files, _, _ = _run_and_assert_unredirected_clean(
            ops_parent, lambda: ops_parent.search("*.txt", path=str(home), target="files")
        )
        assert parent_files.error is None
        assert parent_files.skipped_paths == []
        assert any("work/repo/Library/notes.txt" in f for f in parent_files.files)

        parent_content, _, _ = _run_and_assert_unredirected_clean(
            ops_parent, lambda: ops_parent.search("needle", path=str(home), target="content")
        )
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
@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000")
def test_bsd_find_directory_supplement_never_returns_pruned_dirs(tmp_path, monkeypatch):
    """BSD find without explicit -print implicitly prints pruned directories;
    small-limit file searches must return ./safe.txt and never pruned dirs."""
    home = tmp_path / "home_root"
    other_cwd = tmp_path / "other_cwd"
    other_cwd.mkdir(parents=True)
    home.mkdir(parents=True)
    (home / "safe.txt").write_text("ok\n")
    (home / ".hidden").mkdir()
    protected_dirs = [home / name for name in ("Desktop", "Library", "Downloads")]
    for pdir in protected_dirs:
        pdir.mkdir(parents=True)

    monkeypatch.setattr(file_operations, "_HOME", str(home))
    for pdir in protected_dirs:
        os.chmod(pdir, 0o000)

    try:
        ops_home = ShellFileOperations(LocalEnvironment(cwd=str(home)))
        ops_other = ShellFileOperations(LocalEnvironment(cwd=str(other_cwd)))

        for ops, target_path in ((ops_home, "."), (ops_other, str(home))):
            for limit in (1, 10):
                res, _, find_cmds = _run_and_assert_unredirected_clean(
                    ops,
                    lambda o=ops, tp=target_path, lim=limit: o.search(
                        "*.txt", path=tp, target="files", limit=lim
                    ),
                )
                assert find_cmds, "expected BSD find directory supplement to run"
                assert res.error is None
                assert len(res.files) == 1
                assert res.files[0].endswith("safe.txt")
                for forbidden in ("Desktop", "Library", "Downloads", ".hidden"):
                    assert all(Path(f).name != forbidden for f in res.files)
    finally:
        for pdir in protected_dirs:
            os.chmod(pdir, 0o700)


@pytest.mark.platforms("macos")
@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000")
def test_real_rg_prunes_symlinks_case_variants_and_trailing_slashes(tmp_path, monkeypatch):
    """Real rg/find must prune protected dirs through symlinked $HOME, symlinked
    parent, case-variant APFS aliases, and trailing duplicate slashes (HOME//)."""
    home = tmp_path / "Users" / "Alice"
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

    sym_home = tmp_path / "sym_home"
    sym_home.symlink_to(home)
    sym_parent = tmp_path / "sym_parent"
    sym_parent.symlink_to(home.parent)

    monkeypatch.setattr(file_operations, "_HOME", str(home))
    for pdir in protected_dirs:
        os.chmod(pdir, 0o000)

    try:
        ops = ShellFileOperations(LocalEnvironment(cwd=str(other_cwd)))

        target_paths = [
            str(sym_home),
            str(sym_parent),
            f"{home}//",
            f"{home}///",
        ]
        lower_home = tmp_path / "users" / "alice"
        if lower_home.exists():
            target_paths.extend([str(lower_home), str(tmp_path / "users")])

        for target_path in target_paths:
            files_res, _, _ = _run_and_assert_unredirected_clean(
                ops, lambda tp=target_path: ops.search("*.txt", path=tp, target="files")
            )
            assert files_res.error is None, target_path
            assert files_res.skipped_paths == [], target_path
            assert any("safe/visible.txt" in f for f in files_res.files), target_path
            assert any("work/repo/Library/notes.txt" in f for f in files_res.files), target_path
            assert all("secret.txt" not in f for f in files_res.files), target_path

            content_res, _, _ = _run_and_assert_unredirected_clean(
                ops,
                lambda tp=target_path: ops.search(
                    "needle", path=tp, target="content", file_glob="*"
                ),
            )
            assert content_res.error is None, target_path
            assert content_res.skipped_paths == [], target_path
            matched = [m.path for m in content_res.matches]
            assert any("safe/visible.txt" in p for p in matched), target_path
            assert any("work/repo/Library/notes.txt" in p for p in matched), target_path
            assert all("secret.txt" not in p for p in matched), target_path

            zero_res, zero_rg_cmds, _ = _run_and_assert_unredirected_clean(
                ops,
                lambda tp=target_path: ops.search(
                    "nonexistent_token_xyz", path=tp, target="content"
                ),
            )
            assert any("--count-matches" in " ".join(cmd) for cmd in zero_rg_cmds), target_path
            assert zero_res.error is None, target_path
            assert zero_res.skipped_paths == [], target_path
    finally:
        for pdir in protected_dirs:
            os.chmod(pdir, 0o700)


@pytest.mark.platforms("macos")
def test_explicit_search_inside_protected_dir_still_works(tmp_path, monkeypatch):
    home = tmp_path / "home_root"
    project = home / "Desktop" / "my-project"
    project.mkdir(parents=True)
    (project / "app.py").write_text("target_symbol = 1\n")
    sym_desktop = tmp_path / "sym_desktop"
    sym_desktop.symlink_to(home / "Desktop")
    monkeypatch.setattr(file_operations, "_HOME", str(home))
    ops = ShellFileOperations(LocalEnvironment(cwd=str(tmp_path)))

    for target_path in (str(project), str(home / "Desktop"), str(sym_desktop)):
        assert (
            _macos_protected_search_exclusions(
                target_path, cwd=str(tmp_path), home=str(home), platform="darwin"
            )
            == []
        )
        files_res = ops.search("*.py", path=target_path, target="files")
        assert files_res.error is None
        assert files_res.warning is None
        assert any("app.py" in f for f in files_res.files)

        content_res = ops.search("target_symbol", path=target_path, target="content")
        assert content_res.error is None
        assert content_res.warning is None
        assert any("app.py" in m.path for m in content_res.matches)


@pytest.mark.platforms("macos")
@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses chmod 000")
def test_real_rg_prunes_case_mismatched_home_on_apfs(tmp_path, monkeypatch):
    """On case-insensitive APFS, when on-disk home is ``Alice`` while ``$HOME``
    is spelled ``alice``, searching the parent directory must still prune
    ``Alice/Library`` before opendir (zero stderr, zero skipped_paths)."""
    users_dir = tmp_path / "Users"
    on_disk_home = users_dir / "Alice"
    lower_home = users_dir / "alice"
    other_cwd = tmp_path / "other_cwd"
    safe = on_disk_home / "safe"
    protected_lib = on_disk_home / "Library"

    other_cwd.mkdir(parents=True)
    safe.mkdir(parents=True)
    protected_lib.mkdir(parents=True)
    if not lower_home.exists():
        pytest.skip("requires case-insensitive filesystem")

    (safe / "visible.txt").write_text("needle safe\n")
    (protected_lib / "secret.txt").write_text("needle secret\n")

    monkeypatch.setattr(file_operations, "_HOME", str(lower_home))
    os.chmod(protected_lib, 0o000)

    try:
        ops = ShellFileOperations(LocalEnvironment(cwd=str(other_cwd)))

        files_res, _, _ = _run_and_assert_unredirected_clean(
            ops, lambda: ops.search("*.txt", path=str(users_dir), target="files")
        )
        assert files_res.error is None
        assert files_res.skipped_paths == []
        assert any("Alice/safe/visible.txt" in f for f in files_res.files)
        assert all("secret.txt" not in f for f in files_res.files)

        content_res, _, _ = _run_and_assert_unredirected_clean(
            ops,
            lambda: ops.search(
                "needle", path=str(users_dir), target="content", file_glob="*"
            ),
        )
        assert content_res.error is None
        assert content_res.skipped_paths == []
        matched = [m.path for m in content_res.matches]
        assert any("Alice/safe/visible.txt" in p for p in matched)
        assert all("secret.txt" not in p for p in matched)
    finally:
        os.chmod(protected_lib, 0o700)


def test_macos_apfs_data_volume_exclusions_bidirectional():
    """APFS Data-volume firmlink aliasing works bidirectionally whether $HOME is
    spelled ``/Users/...`` or ``/System/Volumes/Data/Users/...``."""
    for home in ("/Users/alice", "/System/Volumes/Data/Users/alice"):
        fs_root = _macos_protected_search_exclusions("/", home=home, platform="darwin")
        assert "Users/alice/Library" in fs_root
        assert "System/Volumes/Data/Users/alice/Library" in fs_root

        assert (
            _macos_protected_search_exclusions(
                "/Users/alice/Library", home=home, platform="darwin"
            )
            == []
        )
        assert (
            _macos_protected_search_exclusions(
                "/System/Volumes/Data/Users/alice/Library", home=home, platform="darwin"
            )
            == []
        )


@pytest.mark.platforms("macos")
def test_macos_apfs_data_volume_exclusions_bidirectional_local_home():
    """On a real macOS host with APFS firmlinks, both ``/Users/<user>`` and
    ``/System/Volumes/Data/Users/<user>`` produce both root-relative exclusions."""
    real_home = Path(os.path.realpath(str(Path.home())))
    if len(real_home.parts) < 3 or real_home.parts[1] != "Users":
        pytest.skip("requires /Users/<name> home directory")
    data_home = Path("/System/Volumes/Data") / real_home.relative_to("/")
    if not data_home.exists() or not os.path.samefile(real_home, data_home):
        pytest.skip("requires APFS Data-volume firmlink for $HOME")

    user_rel = real_home.relative_to("/").as_posix()
    for home in (str(real_home), str(data_home)):
        fs_root = _macos_protected_search_exclusions("/", home=home, platform="darwin")
        assert f"{user_rel}/Library" in fs_root
        assert f"System/Volumes/Data/{user_rel}/Library" in fs_root
        assert (
            _macos_protected_search_exclusions(
                str(real_home / "Library"), home=home, platform="darwin"
            )
            == []
        )
        assert (
            _macos_protected_search_exclusions(
                str(data_home / "Library"), home=home, platform="darwin"
            )
            == []
        )
