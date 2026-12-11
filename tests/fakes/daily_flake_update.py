"""Process-level fakes for the unattended flake-update runner."""

from __future__ import annotations

import fcntl
import json
import os
import subprocess
from pathlib import Path
from typing import Any

from tests.fakes.subprocess_env import inherited_environment

_SHIM_MODULE = r'''# Shared body for the daily-flake-update fake git/nix/nix-shell commands.
# Imported by a tiny stub (never executed directly as __main__) so CPython
# compiles it once and caches the bytecode in __pycache__ across every fake
# command invocation within one fixture directory, instead of recompiling
# on every single subprocess spawn (issue #1156 items 4/5).
import fcntl
import json
import os
import sys
import time
from pathlib import Path


def main():
    state_path = Path(os.environ["DAILY_UPDATE_FAKE_STATE"])
    with state_path.with_suffix(".lock").open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = json.loads(state_path.read_text(encoding="utf-8"))
        command = Path(sys.argv[0]).name
        args = sys.argv[1:]

        def save():
            # Rename-into-place, never a truncating write. The stage-marker
            # wait in tests/test_daily_flake_update.py reads this file WITHOUT
            # the lock while this process holds it, so a plain write_text left a
            # window in which the path existed and was empty: open(mode="w")
            # truncates before anything is written, and the reader's
            # json.loads raised "Expecting value: line 1 column 1 (char 0)".
            # Measured on the pre-fix fixture: 9,086 empty reads out of
            # 15,769 in two seconds of contention. The reader stays
            # lock-free on purpose -- see FakeDailyFlakeUpdateCommands.state.
            tmp = state_path.with_name(f"{state_path.name}.tmp.{os.getpid()}")
            tmp.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
            os.replace(tmp, state_path)

        def fail(message):
            print(message, file=sys.stderr)
            save()
            raise SystemExit(1)

        state["events"].append([command, *args])

        if command == "git":
            if args[:1] == ["clone"]:
                clone_path = Path(args[-1])
                clone_path.mkdir(parents=True)
                clone_path.joinpath(".git").mkdir()
                clone_path.joinpath("flake.lock").write_text(
                    json.dumps(state["seed_lock"], sort_keys=True), encoding="utf-8"
                )
                state["clone_path"] = str(clone_path)
                state["lock_before"] = state["seed_lock"]
            elif args == ["diff", "--quiet", "--", "flake.lock"]:
                save()
                raise SystemExit(1 if state["lock_changed"] else 0)
            elif args[:2] == ["commit", "--only"]:
                if state.get("fault") == "commit":
                    fail("fake commit failed")
                state["commit_count"] += 1
                state["commit_args"] = args
                state["lock_at_commit"] = json.loads(
                    Path.cwd().joinpath("flake.lock").read_text(encoding="utf-8")
                )
            elif args[:2] == ["pull", "--rebase"]:
                if state.get("fault") == "pull":
                    fail("fake rebase failed")
                # A concurrent push to the branch is ordinary, not a canary
                # failure: the runner rebases its lock-only commit onto it and
                # the push that follows fast-forwards.
                state["pull_count"] += 1
                state["remote_moved"] = False
            elif args[:2] == ["push", "origin"]:
                if state.get("fault") == "push":
                    fail("fake push failed")
                if state["remote_moved"]:
                    fail(
                        "fake push rejected: remote contains work you do not have "
                        "(the runner must rebase onto the branch before pushing)"
                    )
                state["push_count"] += 1
                state["push_ref"] = args[2]
            else:
                fail(f"unexpected git argv: {args!r}")
            save()
            raise SystemExit(0)

        if command == "nix":
            if args[:2] == ["flake", "update"] and args[2:]:
                targets = args[2:]
                unknown = [t for t in targets if t not in state["seed_lock"]["nodes"]]
                if unknown:
                    fail(f"unexpected flake update targets: {unknown!r}")
                if state.get("fault") == "update":
                    fail("fake flake update failed")
                if state["lock_changed"]:
                    lock_path = Path.cwd().joinpath("flake.lock")
                    lock = json.loads(lock_path.read_text(encoding="utf-8"))
                    for target in targets:
                        lock["nodes"][target]["locked"]["rev"] = "new-" + target
                    lock_path.write_text(json.dumps(lock, sort_keys=True), encoding="utf-8")
                    state["lock_after_update"] = lock
                save()
                raise SystemExit(0)
            if args == [
                "build",
                ".#checks.x86_64-linux.beetsStableCandidate",
                "--print-build-logs",
            ]:
                stage = "stable-candidate"
            elif args == [
                "develop",
                ".#tip",
                "--command",
                "bash",
                "scripts/run_tests.sh",
            ]:
                stage = "tip-suite"
            elif args == [
                "build",
                ".#beetsTipMirrorPatches",
                "--no-link",
                "--print-build-logs",
            ]:
                stage = "tip-mirror-patches"
            else:
                fail(f"unexpected nix argv: {args!r}")
        elif command == "nix-shell":
            if args[:1] != ["--run"] or len(args) != 2:
                fail(f"unexpected nix-shell argv: {args!r}")
            shell_command = args[1]
            if shell_command == "bash scripts/run_tests.sh":
                # Issue #1322: the same suite command runs twice a night; the
                # seeded-shuffle variable is what tells the stages apart.
                stage = (
                    "shuffled-suite"
                    if os.environ.get("CRATEDIGGER_SHUFFLE_SEED")
                    else "suite"
                )
            elif shell_command == "bash scripts/fuzz_burst.sh":
                stage = "fuzz"
            elif shell_command == "bash scripts/world_model_burst.sh":
                stage = (
                    "mirror"
                    if os.environ.get("CRATEDIGGER_WORLD_ENGINE") == "mirror-harness"
                    else "world"
                )
            else:
                fail(f"unexpected nix-shell command: {shell_command!r}")
        else:
            fail(f"unexpected fake command: {command}")

        state["stage_started"].append(stage)
        if state.get("write_bundles") and stage in ("suite", "shuffled-suite"):
            # The real suite leaves its evidence bundle under
            # $XDG_RUNTIME_DIR (scripts/run_test_suite.py); issue #1461's
            # preservation step looks for exactly that shape.
            bundle = Path(os.environ["XDG_RUNTIME_DIR"]).joinpath(
                f"cratedigger-checks.fake-{stage}-{os.getpid()}"
            )
            bundle.mkdir()
            bundle.joinpath("python.log").write_text(
                f"{stage} traceback\n", encoding="utf-8"
            )
            state["bundles"].append(str(bundle))
        save()
        if state.get("hold_stage") == stage:
            time.sleep(float(state.get("hold_seconds", 0.25)))
        state["stages"].append(stage)
        state["stage_env"][stage] = {
            "TEST_DB_DSN": os.environ.get("TEST_DB_DSN"),
            "CRATEDIGGER_SHUFFLE_SEED": os.environ.get("CRATEDIGGER_SHUFFLE_SEED"),
            "CRATEDIGGER_SUITE_OWNS_HEADROOM": os.environ.get(
                "CRATEDIGGER_SUITE_OWNS_HEADROOM"
            ),
            "CRATEDIGGER_WORLD_DATABASE": os.environ.get(
                "CRATEDIGGER_WORLD_DATABASE"
            ),
            "CRATEDIGGER_WORLD_ENGINE": os.environ.get("CRATEDIGGER_WORLD_ENGINE"),
            "CRATEDIGGER_WORLD_MIRROR_URL": os.environ.get(
                "CRATEDIGGER_WORLD_MIRROR_URL"
            ),
            "CRATEDIGGER_WORLD_EXAMPLES": os.environ.get(
                "CRATEDIGGER_WORLD_EXAMPLES"
            ),
            "CRATEDIGGER_WORLD_STEPS": os.environ.get("CRATEDIGGER_WORLD_STEPS"),
            "HYPOTHESIS_STORAGE_DIRECTORY": os.environ.get(
                "HYPOTHESIS_STORAGE_DIRECTORY"
            ),
            "CRATEDIGGER_FUZZ_OUTPUT_DIR": os.environ.get(
                "CRATEDIGGER_FUZZ_OUTPUT_DIR"
            ),
            "CRATEDIGGER_FUZZ_MAX_EXAMPLES": os.environ.get(
                "CRATEDIGGER_FUZZ_MAX_EXAMPLES"
            ),
        }
        if state.get("fault") == stage:
            fail(f"fake {stage} failed")
        save()
'''

# `command` stays a tiny stub, not the shim body itself -- the body lives in
# one shared `_shim.py` module written once per fixture instance (see
# FakeDailyFlakeUpdateCommands.__init__). CPython never caches bytecode for
# a script run directly as __main__, so leaving the shim body inline here
# would recompile it from source on every fake command invocation; importing
# it instead lets CPython write `__pycache__/_shim.cpython-*.pyc` once and
# reuse it for the rest (issue #1156 item 5, the same fix item 4 applied to
# the since-deleted deploy-pin fixture). `-S` skips `site` for faster startup (issue
# #1156 item 5 also brings this sibling onto the #1152 startup fix). No
# explicit sys.path manipulation: the interpreter inserts the running
# script's own directory as sys.path[0] before user code executes, `-S`
# does not change that, and `_shim.py` always sits beside this stub in the
# same fixture directory -- so a bare `import _shim` already resolves.
# `git`/`nix`/`nix-shell` remain symlinks to this one file, same as before;
# a symlink's own path (not its target) is what the interpreter uses for
# sys.path[0], and both the symlink and `_shim.py` live in the same
# directory, so this still finds it.
_STUB_COMMAND = r'''#!/usr/bin/env -S python3 -S
import _shim

_shim.main()
'''


class FakeDailyFlakeUpdateCommands:
    """Fake git/Nix commands while the real Bash runner owns orchestration."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.fake_bin = root / "fake-bin"
        self.fake_bin.mkdir()
        self.state_path = root / "state.json"
        self.automation_state = root / "automation-state"
        # `root` itself resolves under whatever ambient TMPDIR the
        # enclosing nix-shell/test suite set (its own private tmpfs
        # scratch), so this fake's own TMPDIR/work_root can collide with
        # $XDG_RUNTIME_DIR the same way this repo's interactive dev shell
        # does. That is deliberately NOT worked around here: the resource
        # monitor's own state-root candidate list (issue #1214 review F9)
        # is what falls back past a colliding TMPDIR to a genuinely
        # distinct filesystem -- proving that fallback fires for real,
        # through this same fake harness, is the point, not something a
        # test-only relocation should paper over.
        self.tmpdir = root / "tmp"
        self.tmpdir.mkdir()
        # The heavy shim body is written once as an importable module so
        # CPython caches its compiled bytecode in __pycache__ across every
        # fake command invocation (issue #1156 item 5).
        (self.fake_bin / "_shim.py").write_text(_SHIM_MODULE, encoding="utf-8")
        command = self.fake_bin / "command"
        command.write_text(_STUB_COMMAND, encoding="utf-8")
        command.chmod(0o755)
        for name in ("git", "nix", "nix-shell"):
            (self.fake_bin / name).symlink_to(command)
        self._write_state(
            {
                "fault": None,
                "lock_changed": True,
                "events": [],
                "stages": [],
                "stage_env": {},
                "clone_path": None,
                "commit_count": 0,
                "commit_args": [],
                "push_count": 0,
                "push_ref": None,
                "pull_count": 0,
                # Set by a test to model another push landing on the branch
                # while the runner was busy. The fake's push then refuses
                # until a rebase clears it, exactly as Git does.
                "remote_moved": False,
                "seed_lock": {
                    "nodes": {
                        "root": {
                            "inputs": {
                                "nixpkgs": "nixpkgs",
                                "beets-tip": "beets-tip",
                                "mutagen-tip": "mutagen-tip",
                                "mediafile-tip": "mediafile-tip",
                            }
                        },
                        "nixpkgs": {"locked": {"rev": "old-nixpkgs"}},
                        "beets-tip": {"locked": {"rev": "old-beets-tip"}},
                        "mutagen-tip": {"locked": {"rev": "old-mutagen-tip"}},
                        "mediafile-tip": {"locked": {"rev": "old-mediafile-tip"}},
                    },
                    "root": "root",
                    "version": 7,
                },
                "lock_before": None,
                "lock_after_update": None,
                "lock_at_commit": None,
                "stage_started": [],
                # Opt-in: the suite stages write a fake evidence bundle into
                # the caller's real $XDG_RUNTIME_DIR, which the test removes.
                "write_bundles": False,
                "bundles": [],
                "hold_stage": None,
                "hold_seconds": 0.25,
            }
        )

    @property
    def state(self) -> dict[str, Any]:
        """Read the state file without taking the shim's lock.

        Deliberately lock-free. The shim holds ``state.lock`` across its
        hold sleep (`_SHIM_MODULE`'s ``time.sleep`` sits inside the ``with``
        that takes it), so a locking reader would block the stage-marker wait
        in tests/test_daily_flake_update.py for the whole hold -- 30 seconds in
        the process-group-term test, whose entire premise is signalling
        DURING the hold. Correctness comes from the writers renaming into
        place instead, so this read can never observe a half-published file.
        """
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def _write_state(self, state: dict[str, Any]) -> None:
        """Publish the state by rename, the shim's ``save()`` twin.

        The shim is a standalone process running out of the fixture
        directory with no import path back to this module, so it carries its
        own copy of these three lines rather than sharing this one.
        """
        tmp = self.state_path.with_name(
            f"{self.state_path.name}.tmp.{os.getpid()}"
        )
        tmp.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.state_path)

    def update_state(self, **changes: Any) -> None:
        """Merge ``changes`` into the state under the shim's own lock.

        Atomic publication alone is not enough here: this is a
        read-modify-write, and one test calls it AFTER launching the runner
        (`test_invalid_receipt_from_a_write_failure_...` sets ``hold_stage``
        on a live process). Unlocked, a shim invocation that read the state
        first would publish its own copy afterwards and silently drop this
        update -- including the ``hold_stage`` the caller is about to wait
        on. Taking the lock is bounded by what actually matters: every caller
        sets ``hold_stage`` while it is still ``None``, so no shim can be
        sleeping under the lock and the wait is never a hold sleep. It is not
        bounded to one invocation — Linux ``flock`` makes no fairness
        promise, so a waiter can lose a wake-up race to a stream of ordinary
        acquirers.
        """
        with self.state_path.with_suffix(".lock").open(
            "a+", encoding="utf-8"
        ) as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = self.state
            state.update(changes)
            self._write_state(state)

    def environment(
        self, *, extra_env: dict[str, str] | None = None
    ) -> dict[str, str]:
        env = inherited_environment()
        env.update(
            {
                "PATH": f"{self.fake_bin}:{env['PATH']}",
                "DAILY_UPDATE_FAKE_STATE": str(self.state_path),
                "CRATEDIGGER_AUTOMATION_STATE_DIR": str(self.automation_state),
                "CRATEDIGGER_MIRROR_URL": "http://mirror.example.test/ws/2",
                "CRATEDIGGER_UPDATE_REPOSITORY": (
                    "https://github.com/abl030/cratedigger.git"
                ),
                "CRATEDIGGER_UPDATE_BRANCH": "main",
                "TMPDIR": str(self.tmpdir),
                "TEST_DB_DSN": "postgresql://production-must-not-leak",
            }
        )
        if extra_env:
            env.update(extra_env)
        return env

    def run(
        self,
        script: Path,
        *,
        extra_env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(script)],
            cwd=self.root,
            env=self.environment(extra_env=extra_env),
            capture_output=True,
            text=True,
            check=False,
        )
