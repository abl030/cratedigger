# nix/beets.nix mirror knobs, proved against whichever Beets `pkgs` carries.
#
# With the knobs set, the built plugin files carry the mirror URLs; with them
# unset, stock upstream URLs. `--replace-fail` inside beets.nix is the
# primary drift alarm (the patched build fails if a Beets drops the target
# strings); this check additionally pins the unpatched default to stock
# behaviour so the knobs can never become always-on.
#
# It also runs tests/beets-inline-contract.py: the always-on inline patch keeps
# every field value and no longer queries items once per album.
#
# Two callers, one body:
#   - flake.nix `checks.beetsMirrorPatches`: the pinned nixpkgs Beets, part
#     of the stable candidate gate.
#   - flake.nix `legacyPackages.beetsTipMirrorPatches`: the tip package set,
#     built by scripts/daily_beets_tip_update.sh so upstream drift against
#     these patches goes red on the canary weeks before a nixpkgs bump ships
#     it (#1489). Deliberately not a `checks` member: the stable gate must
#     never depend on tip.
{ pkgs, name ? "cratedigger-beets-mirror-patches-ok" }:

let
  lrclibMirror = "http://lrclib.example.test/api";
  discogsMirror = "https://discogs-mirror.example.test";
  patched = import ./beets.nix {
    inherit pkgs;
    discogsMirrorUrl = discogsMirror;
    lrclibUrl = lrclibMirror;
  };
  unpatched = import ./beets.nix { inherit pkgs; };
  # Compose the patched variant into a withPackages env the same way
  # pythonEnv does in production: the standalone build alone would leave the
  # real deploy shape (patched beets inside the env) as the first-ever
  # composition.
  patchedEnv = pkgs.python3.withPackages (_ps: [ patched ]);
  unpatchedEnv = pkgs.python3.withPackages (_ps: [ unpatched ]);
  # The LRCLib backend's class-level URL constants, whatever upstream calls
  # them (BASE_URL plus derived GET_URL/SEARCH_URL through 2.14, DEFAULT_URL
  # alone from 2.15), reduced to their distinct base. Importing from the
  # composed env proves the patched module still loads and that the backend
  # really resolves to the mirror, not only that a string landed in a file.
  lrclibUrls = pkgs.writeText "lrclib-urls.py" ''
    import beetsplug.lyrics as lyrics
    print(sorted({
        value.removesuffix("/get").removesuffix("/search")
        for value in vars(lyrics.LRCLib).values()
        if isinstance(value, str) and value.startswith("http")
    }))
  '';
in
pkgs.runCommand name { } ''
  set -euo pipefail
  p_lyrics=$(echo ${patched}/lib/python*/site-packages/beetsplug/lyrics.py)
  p_discogs=$(echo ${patched}/lib/python*/site-packages/beetsplug/discogs/__init__.py)
  u_lyrics=$(echo ${unpatched}/lib/python*/site-packages/beetsplug/lyrics.py)
  u_discogs=$(echo ${unpatched}/lib/python*/site-packages/beetsplug/discogs/__init__.py)
  grep -q '"${lrclibMirror}"' "$p_lyrics"
  if grep -q 'lrclib\.net/api' "$p_lyrics"; then
    echo "patched lyrics plugin still references public lrclib.net" >&2
    exit 1
  fi
  grep -q '_base_url = "${discogsMirror}"' "$p_discogs"
  # Positive stock-URL/stock-line assertions: if the knob defaults ever
  # became non-null (always-on mirrors), these lines change and the grep
  # fails. A negated grep would not survive set -e anyway.
  grep -q '"https://lrclib.net/api"' "$u_lyrics"
  grep -q 'self.discogs_client = Client(USER_AGENT, user_token=user_token)$' "$u_discogs"
  test -x ${patchedEnv}/bin/beet
  p_urls=$(${patchedEnv}/bin/python ${lrclibUrls})
  u_urls=$(${unpatchedEnv}/bin/python ${lrclibUrls})
  test "$p_urls" = "['${lrclibMirror}']" \
    || { echo "patched LRCLib resolves to $p_urls" >&2; exit 1; }
  test "$u_urls" = "['https://lrclib.net/api']" \
    || { echo "stock LRCLib resolves to $u_urls" >&2; exit 1; }
  export HOME=$TMPDIR
  ${patchedEnv}/bin/python ${./tests/beets-inline-contract.py}
  touch $out
''
