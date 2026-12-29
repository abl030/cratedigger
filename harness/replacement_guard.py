"""All-or-nothing file stage for Beets imports (issue #1503).

Beets' last import stage deletes the installed duplicate (rows committed,
files unlinked) and then moves the new files one at a time, committing after
each. Any error part-way, such as a ``database is locked`` commit, used to
leave the installed copy gone and the new one half moved.

``install`` makes that stage atomic. Duplicate removal and every move run in
ONE SQLite transaction, and the installed copy's files are set aside, not
deleted, until it commits. On any error the transaction is rolled back, new
files go back to the source folder, the installed files go back where they
were, and the new album's rows (committed by an earlier stage) are dropped.

A process killed outright mid-stage cannot undo anything, but it still loses
nothing: SQLite discards the open transaction, and the installed files are in
a ``HOLD_PREFIX`` folder inside their album folder.

Runs inside the Beets interpreter: this module must not import ``lib``.
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from typing import TYPE_CHECKING

from beets import config, util

if TYPE_CHECKING:
    from beets.importer.session import ImportSession
    from beets.importer.tasks import ImportTask
    from beets.library import Album, Library
    from beets.util import MoveOperation

log = logging.getLogger("cratedigger.replacement_guard")

HOLD_PREFIX = ".cratedigger-replaced-"

#: Seconds a Beets import waits on another process's SQLite lock. Beets'
#: own default is 5; in rollback-journal mode one slow reader blocks COMMIT.
LOCK_TIMEOUT_SECONDS = 30.0

#: ``(restored, error)``: ``restored`` is False if any undo step failed.
type RollbackReporter = Callable[[bool, BaseException], None]


def raise_lock_timeout() -> None:
    """Raise Beets' SQLite lock timeout; a longer configured one stands."""
    if config["timeout"].as_number() < LOCK_TIMEOUT_SECONDS:
        config["timeout"] = LOCK_TIMEOUT_SECONDS


@contextmanager
def _atomic(lib: Library) -> Generator[None]:
    """One root transaction that rolls back on error, a failed COMMIT included.

    Beets' own ``Transaction`` commits even when its body raised. Committing
    or rolling back here first leaves its exit commit nothing to do.
    """
    with lib.transaction():
        connection = lib._connection()
        try:
            yield
            connection.commit()
        except BaseException:
            connection.rollback()
            raise


def _inside(path: str, root: str) -> bool:
    return os.path.normpath(path).startswith(os.path.normpath(root) + os.sep)


class _HeldFiles:
    """Installed files set aside inside their own folders."""

    def __init__(self, root: str) -> None:
        self._root = root
        self._folders: dict[str, str] = {}
        self._held: list[tuple[str, str]] = []

    def hold(self, path: str) -> None:
        if not _inside(path, self._root) or not os.path.isfile(path):
            return
        folder = os.path.dirname(path)
        if folder not in self._folders:
            self._folders[folder] = tempfile.mkdtemp(
                prefix=HOLD_PREFIX, dir=folder)
        held = os.path.join(self._folders[folder], os.path.basename(path))
        os.rename(path, held)
        self._held.append((path, held))

    def restore(self) -> bool:
        restored = True
        for original, held in self._held:
            try:
                os.replace(held, original)
            except OSError:
                restored = False
                log.exception("could not restore %s; it is at %s",
                              original, held)
        self._remove_folders()
        return restored

    def discard(self) -> None:
        for _original, held in self._held:
            try:
                os.remove(held)
            except OSError:
                log.exception("could not delete replaced file %s", held)
        self._remove_folders()

    def _remove_folders(self) -> None:
        for folder, hold in self._folders.items():
            try:
                os.rmdir(hold)
            except OSError:
                log.exception("could not remove %s", hold)
                continue
            _prune(folder, self._root)


def _prune(folder: str, root: str) -> None:
    util.prune_dirs(
        os.fsencode(folder), os.fsencode(root),
        clutter=config["clutter"].as_str_seq(),
    )


def _installed_paths(albums: Iterable[Album]) -> list[str]:
    paths: list[str] = []
    for album in albums:
        paths.extend(os.fsdecode(item.path) for item in album.items())
        art = album.artpath
        if art:
            paths.append(os.fsdecode(art))
    return paths


def _return_to_source(moves: list[tuple[str, str]], root: str) -> bool:
    """Undo ``(source, current)`` moves; a surviving source means a copy."""
    returned = True
    for source, current in moves:
        if current == source or not os.path.lexists(current):
            continue
        try:
            if os.path.exists(source):
                os.remove(current)
            else:
                os.makedirs(os.path.dirname(source), exist_ok=True)
                shutil.move(current, source)
            _prune(os.path.dirname(current), root)
        except OSError:
            returned = False
            log.exception("could not return %s to %s", current, source)
    return returned


def _drop_album(lib: Library, album: Album) -> bool:
    try:
        with _atomic(lib):
            album.remove(delete=False, with_items=True)
    except Exception:
        log.exception("could not drop the failed import's album id:%s",
                      album.id)
        return False
    return True


def install(
    task_class: type[ImportTask],
    *,
    removes_duplicates: Callable[[object], bool],
    on_rollback: RollbackReporter,
) -> None:
    """Patch ``task_class`` so its file stage is all-or-nothing.

    Beets calls ``remove_duplicates`` then ``manipulate_files`` from one
    stage. The first becomes a no-op for albums and the second runs both.
    """
    if getattr(task_class.manipulate_files, "_cratedigger_atomic", False):
        return
    original_remove = task_class.remove_duplicates
    original_manipulate: Callable[..., None] = task_class.manipulate_files

    def remove_duplicates(self: ImportTask, lib: Library) -> None:
        if not self.is_album:
            original_remove(self, lib)

    def manipulate_files(
        self: ImportTask,
        *args: MoveOperation | None,
        session: ImportSession,
        **kwargs: object,
    ) -> None:
        # Beets 2.1/2.2 pass ``operation`` positionally and later releases by
        # keyword; every release passes ``session`` by keyword.
        if not self.is_album:
            original_manipulate(self, *args, session=session, **kwargs)
            return
        lib = session.lib
        root = os.fsdecode(lib.directory)
        items = list(self.imported_items())
        sources = [os.fsdecode(item.path) for item in items]
        held = _HeldFiles(root)
        try:
            with _atomic(lib):
                if removes_duplicates(self):
                    for path in _installed_paths(self.find_duplicates(lib)):
                        held.hold(path)
                    original_remove(self, lib)
                original_manipulate(self, *args, session=session, **kwargs)
        except BaseException as exc:
            current = [os.fsdecode(item.path) for item in items]
            # Each step runs whatever the others did. New files leave the
            # library first: they can sit at the installed files' names.
            steps = [
                _return_to_source(
                    list(zip(sources, current, strict=True)), root),
                held.restore(),
                _drop_album(lib, self.album),
            ]
            on_rollback(all(steps), exc)
            raise
        held.discard()

    setattr(  # noqa: B010 - marker is intentionally attached at runtime
        manipulate_files, "_cratedigger_atomic", True)
    task_class.remove_duplicates = remove_duplicates
    setattr(  # noqa: B010 - signature is wider than the current Beets stub
        task_class, "manipulate_files", manipulate_files)
