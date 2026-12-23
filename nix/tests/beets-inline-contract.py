"""Behaviour and cost of the patched inline plugin, against real Beets.

Run by nix/beets-mirror-patches-check.nix for the pinned and the tip Beets,
so it checks the package the deployment builds, mirror patches included.
"""

import os
import tempfile

from beets import config, plugins
from beets.library import Album, Item, Library

ALBUMS = 25
FIELDS = {
    "ascii_albumartist": "__import__('unidecode').unidecode(albumartist)",
    "ascii_album": "__import__('unidecode').unidecode(album)",
    "path_disambig": (
        "albumdisambig or releasegroupdisambig or catalognum or label or str(year)"
    ),
    # Every way an expression can still need the variables that are skipped.
    "uses_items": "len(items)",
    "nested_items": "sum(1 for _ in range(1) for i in items if i.title)",
    "nested_scope": "(lambda: [f'{album}-{n}' for n in range(1)])()[0]",
    "dynamic": "len(eval('items')) + len(globals()['items'])",
    "via_db_obj": "db_obj.album",
    "body": "def inner():\n    return album + str(len(items))\nreturn inner()",
}
TEMPLATE = (
    "$albumartist/$year - $album"
    "%aunique{ascii_albumartist ascii_album,path_disambig}/$track $title"
)

for name, code in FIELDS.items():
    config["album_fields"][name] = code
config["plugins"] = "inline"
config["asciify_paths"] = True
config["paths"] = {"default": TEMPLATE}
plugins.load_plugins()

with tempfile.TemporaryDirectory() as root:
    lib = Library(os.path.join(root, "library.db"), root)

    def add(title: str, label: str = "") -> Album:
        return lib.add_album([
            Item(albumartist="Tristeza", album=title, year=2006, track=n,
                 title=f"T{n}", path=os.fsencode(f"{root}/{title}{n}.mp3"),
                 label=label)
            for n in (1, 2)
        ])

    accented = add("desafío", label="A")
    plain = add("desafio", label="B")
    for n in range(ALBUMS):
        add(f"Other {n}")

    expected = {
        "ascii_albumartist": "Tristeza",
        "ascii_album": "desafio",
        "path_disambig": "A",
        "uses_items": 2,
        "nested_items": 2,
        "nested_scope": "desafío-0",
        "dynamic": 4,
        "via_db_obj": "desafío",
        "body": "desafío2",
    }
    actual = {name: accented[name] for name in FIELDS}
    assert actual == expected, actual

    # #1463: accent-only siblings are still told apart.
    folders = [
        os.path.basename(os.path.dirname(os.fsdecode(a.items()[0].destination())))
        for a in (accented, plain)
    ]
    assert folders == ["2006 - desafio [A]", "2006 - desafio [B]"], folders

    # The cost: rendering one path must not query items once per album.
    item = accented.items()[0]
    item.store()  # empties Beets' %aunique memo, as every imported track does
    statements: list[str] = []
    lib._connection().set_trace_callback(statements.append)
    item.destination()
    lib._connection().set_trace_callback(None)
    assert len(statements) < ALBUMS, (len(statements), statements[:6])
    print(f"inline contract ok: {len(statements)} statements per path")
