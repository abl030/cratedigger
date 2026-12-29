"""Real-Beets contract for the all-or-nothing import file stage (#1503)."""

from __future__ import annotations

import os
import subprocess
import sys
import unittest

_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

# Fresh interpreter: sibling harness tests mock ``beets`` in ``sys.modules``.
_CONTRACT = r'''
import os
import sqlite3
import sys
import tempfile
from types import SimpleNamespace

from beets import config
from beets.library import Item, Library
from beets.util import MoveOperation

from harness import beets_compat, replacement_guard

Action = beets_compat.CAPABILITIES.action
ImportTask = beets_compat.CAPABILITIES.import_task

config["paths"].set({"default": "$albumartist/$album/$track $title"})
config["import"]["duplicate_keys"]["album"].set(["mb_albumid"])

# The lock timeout is raised to the floor, never lowered.
for configured, expected in ((5.0, 30.0), (90.0, 90.0)):
    config["timeout"] = configured
    replacement_guard.raise_lock_timeout()
    assert config["timeout"].as_number() == expected, configured
config["timeout"] = 0.1

reports = []
GUARDED = sys.argv[1] == "guarded"
if GUARDED:
    replacement_guard.install(
        ImportTask,
        removes_duplicates=beets_compat.task_removes_duplicates,
        on_rollback=lambda restored, exc: reports.append((restored, str(exc))),
    )


def items(folder, tag, count):
    os.makedirs(folder)
    out = []
    for n in range(1, count + 1):
        path = os.path.join(folder, f"{tag}{n}.mp3")
        with open(path, "w") as handle:
            handle.write(f"{tag}-{n}")
        out.append(Item(path=os.fsencode(path), title=f"T{n}", track=n,
                        album="Album", albumartist="Artist", artist="Artist",
                        mb_albumid="rel"))
    return out


def tree(root):
    out = {}
    for current, _dirs, files in os.walk(root):
        for name in files:
            path = os.path.join(current, name)
            with open(path) as handle:
                out[os.path.relpath(path, root)] = handle.read()
    return out


def rows(db):
    with sqlite3.connect(db) as conn:
        return {t: conn.execute(f"SELECT * FROM {t} ORDER BY id").fetchall()
                for t in ("albums", "items", "album_attributes", "item_attributes")}


class World:
    def __init__(self, d, *, replacing=True):
        self.db = os.path.join(d, "lib.db")
        self.root = os.path.join(d, "Music")
        self.source = os.path.join(d, "source")
        os.makedirs(self.root)
        self.lib = Library(self.db, self.root)
        if replacing:
            old = self.lib.add_album(items(os.path.join(d, "old"), "old", 3))
            old.move(MoveOperation.MOVE)
            art = os.path.join(os.fsdecode(old.item_dir()), "cover.jpg")
            with open(art, "w") as handle:
                handle.write("old art")
            old.artpath = os.fsencode(art)
            old.store()
        self.before_rows, self.before_tree = rows(self.db), tree(self.root)
        new = items(self.source, "new", 3)
        self.before_source = tree(self.source)
        self.task = ImportTask(None, [os.fsencode(self.source)], new)
        self.task.choice_flag = Action.ASIS
        self.task.add(self.lib)
        if replacing:
            outcome = beets_compat.duplicate_outcome("remove", self.task)
            if outcome is not None:
                self.task.duplicate_action = outcome

    def run_stage(self):
        if beets_compat.task_removes_duplicates(self.task):
            self.task.remove_duplicates(self.lib)
        self.task.manipulate_files(
            session=SimpleNamespace(lib=self.lib),
            operation=MoveOperation.MOVE, write=False)

    def assert_untouched(self):
        assert tree(self.root) == self.before_tree, tree(self.root)
        assert tree(self.source) == self.before_source, tree(self.source)
        assert rows(self.db) == self.before_rows, rows(self.db)


def block_commits(world, *, release_on_rollback):
    """A real reader's SHARED lock: writes proceed, COMMIT is refused."""
    reader = sqlite3.connect(world.db, isolation_level=None)
    reader.execute("BEGIN")
    reader.execute("SELECT * FROM items").fetchone()
    if release_on_rollback:
        world.lib._connection().set_trace_callback(
            lambda sql: reader.close() if sql.startswith("ROLLBACK") else None)
    return reader


REAL_MOVE = Item.move


def fail_move(number):
    """Move ``number``'s file, then fail before anything else happens."""
    calls = []

    def move(self, *args, **kwargs):
        REAL_MOVE(self, *args, **kwargs)
        calls.append(1)
        if len(calls) == number:
            raise sqlite3.OperationalError("database is locked")

    Item.move = move


def expect_locked(world):
    reports.clear()
    try:
        world.run_stage()
    except sqlite3.OperationalError as exc:
        assert "locked" in str(exc), exc
    else:
        raise AssertionError("the stage should have failed")
    finally:
        Item.move = REAL_MOVE


if not GUARDED:
    # Control: stock Beets loses the installed copy to the same failure.
    with tempfile.TemporaryDirectory() as d:
        world = World(d)
        fail_move(2)
        expect_locked(world)
        contents = set(tree(world.root).values())
        assert not any(c.startswith("old-") for c in contents), contents
    print("UNGUARDED_LOSES_COPY")
    sys.exit(0)

with tempfile.TemporaryDirectory() as d:
    world = World(d)
    world.run_stage()
    assert tree(world.root) == {
        f"Artist/Album/0{n} T{n}.mp3": f"new-{n}" for n in (1, 2, 3)
    }, tree(world.root)
    # No hold folder is left, and the rows are the new album's alone.
    assert os.listdir(os.path.join(world.root, "Artist")) == ["Album"]
    assert not [n for n in os.listdir(os.path.join(world.root, "Artist", "Album"))
                if n.startswith(".")]
    (album,) = world.lib.albums()
    assert album.id == world.task.album.id
    assert reports == []
print("SUCCESS_OK")

for replacing in (True, False):
    for number in (1, 2, 3):
        with tempfile.TemporaryDirectory() as d:
            world = World(d, replacing=replacing)
            fail_move(number)
            expect_locked(world)
            world.assert_untouched()
            assert reports == [(True, "database is locked")], reports
            assert replacing or os.listdir(world.root) == [], os.listdir(world.root)
print("MOVE_FAILURE_OK")

with tempfile.TemporaryDirectory() as d:
    world = World(d)
    block_commits(world, release_on_rollback=True)
    expect_locked(world)
    world.assert_untouched()
    assert reports == [(True, "database is locked")], reports
print("BLOCKED_COMMIT_OK")

# The reader never lets go: the new rows cannot be dropped, which is
# reported, but every file and the installed rows are still back.
with tempfile.TemporaryDirectory() as d:
    world = World(d)
    reader = block_commits(world, release_on_rollback=False)
    expect_locked(world)
    reader.close()
    assert tree(world.root) == world.before_tree, tree(world.root)
    assert tree(world.source) == world.before_source, tree(world.source)
    assert rows(world.db)["albums"][:1] == world.before_rows["albums"]
    assert reports == [(False, "database is locked")], reports
print("STUCK_LOCK_OK")
'''


class TestReplacementGuardRealBeets(unittest.TestCase):
    def _run(self, mode: str) -> str:
        proc = subprocess.run(
            [sys.executable, "-c", _CONTRACT, mode],
            cwd=_REPO,
            env={**os.environ,
                 "PYTHONPATH": _REPO + os.pathsep + os.environ.get("PYTHONPATH", "")},
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(
            proc.returncode, 0,
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}")
        return proc.stdout

    def test_failed_file_stage_restores_library_and_source(self) -> None:
        output = self._run("guarded")
        for marker in ("SUCCESS_OK", "MOVE_FAILURE_OK", "BLOCKED_COMMIT_OK",
                       "STUCK_LOCK_OK"):
            self.assertIn(marker, output)

    def test_stock_beets_loses_the_installed_copy(self) -> None:
        """The failure this guard exists for is still real upstream."""
        self.assertIn("UNGUARDED_LOSES_COPY", self._run("unguarded"))


if __name__ == "__main__":
    unittest.main()
