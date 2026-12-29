# Beets Primer for Cratedigger

This document defines the Beets ownership and runtime contract Cratedigger
consumes. Read it before changing imports, validation, the harness, library
operations, or deployment wiring.

## What is Beets?

Beets is the canonical source of truth for the currently installed tagged
music library. It handles:

- **Matching** — identifying which MusicBrainz (or Discogs) release an album is
- **Tagging** — writing corrected metadata (artist, album, track names, year, genre, etc.) into file tags
- **File structure** — renaming and organizing files into `Artist/Year - Album/Track Title.mp3`
- **Cover art** — fetching from Cover Art Archive, embedding into files
- **Lyrics** — fetching synced lyrics from a local LRCLIB mirror
- **Library DB** — SQLite database tracking every album and track

When Cratedigger acquires and validates an album, Beets performs the actual
catalog, tagging, and filesystem import.

## Ownership boundary

The deployment and its librarian own Beets: the package and plugin closure,
effective configuration, canonical SQLite catalog, library files, current
release identities, paths, tags, persistent state, secret delivery, and
operator maintenance. Cratedigger owns exact requested-release identity, the
acquisition lifecycle and history, and durable capture proof. An out-of-band
retag, move, byte change, or deletion changes the current Beets world; it does
not rewrite which pressing Cratedigger sought or erase a witnessed capture.
Cratedigger never projects holdings into its PostgreSQL database, correlates a
sibling pressing, or treats a nearby release as the requested release.

## Compatibility cohorts

The locked Nixpkgs package is this repository's standalone package/dev-shell
reference only. Deployment continues to supply the production package, exact
interpreter, immutable `BEETSDIR`, external state, library, catalogue, secrets,
and plain operator `beet`; Cratedigger validates that capability but never
selects it. `beets-tip`, `mutagen-tip` and `mediafile-tip` are checks-only
advance-warning inputs. One canary advances all three together in a
disposable clone and publishes nothing: they are one package set (mutagen is a
dependency of mediafile and music-tag, mediafile of Beets, so a partial
advance would test a combination no environment can hold), and the canary
re-resolves each to its branch HEAD at the start of every run, so a committed
revision would be overwritten before anything read it. The locked tip
revisions in `flake.lock` therefore record where a human last set them, not
what was last proven green — the signal is the run itself. When tip Beets
requires a released dependency newer than Nixpkgs ships, `nix/tip-python.nix`
pins that one package at the needed release inside the same checks-only set
through its `releaseAhead` helper (none at present; `discogs-client` 2.10
was the last, #1418, retired in #1491).
The pin expires on its own: once Nixpkgs reaches the pinned version,
evaluating the tip shell fails with an instruction to delete the override, so
the canary goes red already diagnosed. The stable Nixpkgs gate never
evaluates the tip set, so an expired pin cannot block a lock update. Meanwhile the
reviewed 730-day manifest runs disposable harness/delete contracts for
each final release. These checks do not establish live-catalog upgrade or downgrade
safety. LRCLIB and unrelated external plugin behaviour are deployment-owned
configuration, outside the compatibility promise.

`harness/beets_compat.py` (`CAPABILITIES`) is the one place the harness
child ever decides a beets-core upstream era, always by attribute
presence, never `__version__` (the Discogs plugin's own behaviour seams
live in `harness/discogs_patches.py`, resolved the same way; the delete
child's plugin-loading probe in `lib/beets_delete.py` is the one
beets-core era decision outside it, in a different child). Alongside the
duplicate-resolution-hook, Library-construction, and
duplicates-query-builder eras (the last absorbed `beets_harness.py`'s
former inline `Album.duplicates_query` probe — the seam is
`beets_compat.album_duplicates_query`), it detects a
**task-metadata era**: unreleased upstream PR #6681 removed
`ImportTask.cur_artist`/`cur_album` in favour of a cached `ImportTask.source`
property (a `Source` NamedTuple exposing `.artist`/`.name`), and in the SAME
change re-signatured `beets.autotag.distance()` from
`(items, album_info, item_info_pairs)` to
`(likelies, album_info, item_info_pairs, unmatched_count)`.
`beets_compat.task_description(task)` is the harness's one
accessor for both eras; `lib/beets_distance.py`'s standalone distance
computation (the Replace picker + YouTube resolver) reuses the SAME detected
era rather than probing `distance()`'s shape a second time. Both/neither
attribute present fails closed. The admitted production package remains
pre-#6681 (`cur_artist`/`cur_album`, the 3-arg `distance()`); the modern era is
exercised only by the tip canary — which runs Cratedigger's WHOLE
deterministic suite in the `tip` devShell (`nix develop .#tip`), whose Beets,
mutagen and mediafile are all at upstream tip, then builds `nix/beets.nix`'s
mirror source patches against tip Beets (`.#beetsTipMirrorPatches`). `task_description` is covered
through the harness `choose_match`/`resolve_duplicate` contract assertions and
the modern branch of `_beets_match_distance` through
`tests.test_beets_distance.TestBeetsDistanceIntegrationSlice`, both now reached
as ordinary suite members rather than by name. The 19-leg historical matrix
still runs the hand-picked `contract` function instead, because those releases
cannot run the modern suite — and they were never a target of
`lib/beets_distance.py` anyway. One older-release wrinkle the
cheap `hasattr(ImportTask, "cur_artist")` class-level check alone cannot see:
v2.1.0/v2.2.0 assign `cur_artist`/`cur_album` only inside `ImportTask.__init__`,
never as a class attribute (v2.3.0 added the class-level declaration), so the
detector falls back to a throwaway probe instance — `BaseImportTask.__init__`
is pure attribute assignment across the whole supported range — only when the
cheap check finds neither attribute. The 19-leg `beetsStableCandidate` matrix
is what caught this.

Cratedigger has four Beets mutation lanes. The three run-to-completion
children among them (Lanes 2–4) share one spawner,
`lib/beets_child.py::run_pinned_beets_child` — interpreter/env resolution
via `beets_subprocess_env`, `[<beets python>, *argv_tail]`, captured output,
lane-supplied timeout — while each lane keeps its own argv tail and its own
"did the mutation land" evidence (an exit code is never SUCCESS evidence;
the per-lane mechanisms, including the delete child's exit-as-refusal, are
in that module's docstring). Lane 1's interactive harness session spawns
`run_beets_harness.sh` instead — the two session shapes (validation
`--pretend`, real import) share one argv builder (`harness_session_argv`),
and the validation session's spawner (`spawn_harness_session`) is
kwarg-injectable behind the narrow `HarnessSession` protocol.

The lanes:

1. The serial importer worker drives the JSON harness for admitted imports and
   same-release duplicate replacement.
2. The exact-album delete child in `lib/beets_delete.py`, in either of two
   modes:
   - **Destructive, operator-authorized.** An explicitly operator-authorized
     library deletion (Bad Rip, Replace, library-delete) resolves one exact
     Beets album primary key and removes both its files and its catalog row.
   - **Metadata-only, recovery-side (issue #1089).** After a killed
     automation import's owning process is proven dead — whether by the
     restart-based startup sweep, the in-process self-heal path, or a
     force/YouTube job found still `running` at startup — recovery may
     remove ONE Beets catalog row it can prove is that exact job's own
     crash debris (`lib/automation_recovery_debris.py::remove_recovery_debris`),
     via this SAME child's metadata-only mode
     (`BeetsDeleteRequest.debris_confinement_root`): no file is ever
     touched, because the debris being removed is — by construction — an
     album whose files never reached the library. It never writes a
     `source_denylist` row.
3. The import-time MusicBrainz merge retag runs `beet modify -a -M -W -y`
   under a compound exact-match query — `id:=<album_id>` AND
   `mb_albumid:=<old-id>` — and a `mb_albumid=<new-id>` assignment
   (`lib/beets_retag.py`), from inside whichever importer lane
   holds the request's exact import claim — the automation processing owner,
   or a claimed force-import job (#1080). Issue #1087 replaced the original
   `beet mbsync -M` primitive: `mbsync` maps library items onto a fetched
   release's tracks by recording id, which a release-only merge (MusicBrainz
   merges the release but not the underlying recordings) does not preserve —
   so it silently retagged nothing on the common case. `beet modify` sets one
   field by query; it needs no candidate mapping and makes no network call.
4. The one-album file-tag sync (issue #1260, `lib/beets_tag_sync.py`) runs
   `beet write` under a compound exact-match ITEM query —
   `album_id:=<album_id>` AND `mb_albumid:=<identity>` — writing file tags
   DB→file for exactly one album, verified by re-reading the files through
   the census's own single-album scan (never the subprocess exit code). It
   heals Lane 3's accepted `-W` residual: a merge-retagged album no
   accepted import ever rewrote. One
   canonical execution path, three callers: the dashboard census card's
   "Write tags" button (`POST
   /api/audit/retag-divergence/album/<id>/sync-tags`), its
   `pipeline-cli sync-file-tags` HTTP adapter, and the merge seam itself —
   best-effort and outcome-inert after EVERY completed rekey (a valid
   revalidation can still be quality-rejected downstream, so the seam
   cannot predict acceptance; when an accepted import does follow, it
   replaces the files and the write was harmless waste). It writes tags
   only — never moves a file, never chooses a value; `beet write` syncs
   every out-of-sync media tag field DB→file for the matched items, not
   only the identity — holds the
   RELEASE advisory lock non-blocking across write+verify, and refuses
   (typed, files untouched) unless the album's DB identity equals the
   identity the caller authorized and at least one readable file actually
   diverges. Operator authority for the lane is
   quoted in issue #1260.

Lane 3 is deliberately the narrowest of the catalog-mutating lanes — narrower than Lane 1's
full harness-driven import, and narrower than Lane 2's exact-album delete
child in EITHER of its two modes (a whole album's files and catalog row in
the destructive mode, a whole album's catalog row alone in the
metadata-only mode) — Lane 3 mutates exactly one field on one album by
query. Every clause is load-bearing:

- **`-a` targets Albums, not Items.** `Album.try_sync(inherit=True)` (the
  default) fans every inheritable fixed attribute — `mb_albumid` is one — out
  to every item and stores it. Drop `-a` and the query matches ITEMS instead,
  and the `id:=<album_id>` clause then binds to the ITEMS table's own
  independent primary key namespace: only whichever item's OWN id happens to
  coincide with the guard-resolved album id can move at all (live-verified: a
  single coincidental collision, not every item). Either way the ALBUM row's
  `mb_albumid` does not move, leaving the library split into disagreeing
  identity fields.
- **Identity only, never a tag write, never layout.** `-M` (`--nomove`) and
  `-W` (`--nowrite`) are mandatory; `modify` otherwise honours `import.move` /
  `import.write`, which the config contract pins to `yes`. `-W` is the one
  that matters today: without it `modify` calls `item.try_write()` on every
  matched file — a WRITE, not the retag's one DB transaction, so a partial
  failure across N files could leave some files re-tagged and some not
  while the DB already reports the retag landed as one unit. That is the
  divergence `-W` closes: a fully successful write would actually leave
  disk and DB agreeing, but the guard has no way to tell "fully succeeded"
  from "landed on disk 2 files out of 3" — so it stays DB-only and the
  effect stays exactly one `Album.store()` transaction: it lands or it
  doesn't. `-M` is belt-and-braces rather than something reachable right
  now: `mb_albumid` is in no path template (`$albumartist`, `$year`,
  `$album`, and the `%aunique` disambiguator all derive from other
  fields), so retagging it alone cannot itself relocate a file under the
  current path configuration. It stays because `modify -a` with `-M`
  dropped would relocate the album on any FUTURE config that makes
  `mb_albumid` path-relevant — minting new Jellyfin item identities
  (identity is a hash of the path), risking the documented Plex
  album-split footgun, and pruning the vacated directory's `clutter`,
  which includes the `cratedigger.json` verified-lossless sidecar — and
  there is no cost to keeping the flag now.

  **The accepted residual of `-W` is not merely dormant — it can actively
  revert.** After a successful retag the beets DB holds the survivor while
  every installed file's tags still name the merged-away id. If the import
  that follows never lands, that gap persists; `beet update` normally
  leaves it alone, because it skips any item whose on-disk mtime has not
  advanced past what the DB recorded (`beets/ui/commands/update.py`). But
  the moment ANYTHING advances one track's mtime — an operator `beet
  write`, an unrelated tag edit, an art embed, a restore, a storage
  migration that recopies the file — a subsequent `beet update` re-reads
  that file's stale `mb_albumid` into the item row, and `update_items`
  then copies `first_item[key]` back onto the ALBUM row for every
  `Album.item_keys` field, `mb_albumid` included
  (`beets/ui/commands/update.py`). The album can therefore revert to the
  merged-away id while the pipeline's request row still names the
  survivor. Nothing re-derives that split — the merge branch only fires on
  a fresh `mbid_not_found`, and the request already believes it holds the
  survivor — so the next import at the survivor id finds no duplicate,
  lands a SECOND album, and `get_album_info` misses so the quality
  decision routes through `import_no_exist`, silently skipping the
  downgrade guard. `-w` would not close this either — a partial write
  across N files leaves the identical class of drift, just narrower — so
  `-W` stays. Since #1260 the mitigation is visibility PLUS a healing
  lane: the census surfaces the cohort, and Lane 4 (`lib/beets_tag_sync.py`)
  converges the files — automatically best-effort at the merge seam after
  every completed rekey, and on demand from the census card's "Write tags"
  button / `pipeline-cli sync-file-tags`. For every SUCCESSFULLY written
  item, Lane 4 does NOT arm the
  `beet update` revert described above: `beet write` runs each item
  through `item.try_sync(True, False)`, which stores the item's DB
  `mtime` alongside the file write (`beets/ui/commands/write.py`), so the
  written file reads as current, not modified — measured in the pinned
  runtime and pinned against the real subprocess in
  `tests/test_beets_tag_sync.py`. A write that FAILS mid-save after
  mutagen touched the file leaves the armed state (file mtime advanced,
  DB mtime stale) exactly like a failed manual `beet write` would; the
  census re-flags it. Every
  successful retag records the divergence in its outcome detail
  (`lib/beets_retag.py`) so an operator can find "DB identity moved, file
  tags did not" in the audit trail for that ONE retag rather than never
  knowing. For the COHORT — every album whose DB identity and file tags
  currently disagree, not just the one this retag just moved —
  `pipeline-cli audit retag-divergence` / `GET /api/audit/retag-divergence`
  (`lib/retag_divergence_audit.py`, issue #1093 item 1) is the read-only
  census: it reads every Beets album's own `mb_albumid` beside each item's
  installed file tag, with a distinct bucket for this `-W` shape versus the
  unrelated #570 Discogs neutralization shape (DB absent, file still
  tagged). **`pipeline-cli` reports every album where they disagree in one
  unbounded call; `GET /api/audit/retag-divergence` bounds each call to a
  time budget well under the deployed vhost's reverse-proxy read timeout
  and can therefore report only a PREFIX of the library per request — pass
  `?after_album_id=N` (the prior response's `next_after_album_id`) to
  resume. Chaining calls this way visits the same albums, in the same
  order, that the CLI's one call does — but NO SINGLE response in that
  chain ever reports `status="clean"` on its own, even the one that
  reaches the end: a resumed call only ever vouches for the range it
  itself scanned, never a prefix a cursor skipped. A caller that wants
  the CLI's one-call "library-wide clean" verdict has to accumulate it
  itself, by observing that every page in the chain found no
  divergence.** It never writes to Beets, PostgreSQL, or the filesystem —
  a reconciler is a separate, larger option nobody has built.
  `docs/debugging-cli.md` § "Retag divergence audit scope" is the full
  report-shape, status/exit-code, and containment-mechanism reference.
- **One album, one selection mechanism, pinned to the exact row the guard
  resolved.** The `mb_albumid:=<old-id>` half is exact SQL-equality
  (Beets' `=` prefix), not a regex, so it can only name albums filed under
  exactly the merged-away release id — and it selects with the SAME
  mechanism the post-retag guard (`lib/beets_db.py::
  BeetsDB.resolve_current_releases`) already reads the library back with,
  rather than two independently-correct mechanisms that could silently
  disagree (#1093). Before #1093 this was an anchored regex evaluated by
  Beets' SQLite `regexp()` UDF, which decodes a BLOB-stored `mb_albumid`
  before matching; a value stored that way (only reachable via a
  third-party raw-SQL writer, since Beets itself always writes `str`)
  could match the regex while staying invisible to the guard's
  exact-equality read. Live-verified against a real BLOB write: the
  retired regex form matched it, the exact-match form and the guard both
  now report it absent. The `id:=<album_id>` half closes a narrower,
  still-real gap: the guard resolves the row on one connection, then
  `beet modify` re-selects by value on a separate connection at a later
  time, so a value-only query would retag WHOEVER holds that value at
  `modify`-time, not only the row the guard actually authorized. Pinning
  the primary key makes the guard's resolution literally the selection —
  by ROWID, not a row identity guaranteed unique forever: `albums.id` is
  `INTEGER PRIMARY KEY` with no `AUTOINCREMENT` (live-verified against the
  real schema), so SQLite may reuse a deleted album's rowid for a later
  insert; the value clause stays alongside it as the compare-and-set, so a
  row that has already moved off the old id since the guard's read is not
  blindly overwritten by primary key alone. Live-verified against a real
  subprocess: correct id + correct value retags; correct value with a
  WRONG id (a different album now holding the resolved id) is refused
  untouched; correct id with a CHANGED value (something else retagged
  this exact album since the guard's read) is refused the same way.
- **Only on `mbid_not_found`, only under an exact import claim**, and only
  when MusicBrainz observably redirects the stored id to a survivor Beets just
  offered as a candidate. Two claims qualify, and they are the two the
  importer already takes: the automation processing owner
  (`status='processing'` + `active_automation_import_job_id`) and a `running`
  `force_import` job on an unowned, non-`replaced` row. Force import is the
  same path as any other import with the Beets distance overridden, so it
  follows a merge through the same seam (#1080).
- **Both `RELEASE` advisory locks are held** across the retag and the request
  rekey, because the retag mutates two release identities at once and the
  destructive operator lanes fence per release from other processes.
- **The library moves before the row.** Beets keys album duplicate detection on
  `mb_albumid`, so rekeying first would land a second album.
- **The library is not touched until the rekey is known to be possible.** The
  rekey write has exactly two `UniqueViolation` refusals — another request
  already holds the survivor (`UNIQUE(mb_release_id)`, including a frozen
  `replaced` ancestor) and an evidence row already exists at
  `(survivor, snapshot_fingerprint)` — and both are plain reads
  (`PipelineDB.merge_rekey_collision`), taken under the release locks
  immediately before the retag. Retagging first and discovering the refusal
  afterwards leaves the installed album at the survivor and the request at the
  merged-away id; nothing re-derives that, because the collision that refused
  the write is still there on the next attempt, which this same pre-check now
  refuses before the library is read at all. Note that a curated collection
  deliberately holds multiple pressings per album, so a rival at the survivor
  is a normal state, not an anomaly (invariant 5).
- **A blocked rekey is audited too.** It is the one non-ready outcome no retry
  can clear — every other one (mirror silent, lock held, retag not ready)
  describes a world the next cycle re-derives — and the force lane carries no
  rejection of its own to explain it, because force imports despite the
  verdict and then meets the merged-away id inside `harness/import_one.py`
  as a bare `mbid_missing`. So the seam records a durable `download_log` row
  (`outcome='failed'`) naming the collision, once per execution that reaches
  the branch: one per operator force action, one per completed-download
  validation, deliberately not deduplicated. This is also how a split
  identity left behind by an earlier execution surfaces — the pre-check
  refuses before the library is read, so the seam never learns the library
  already moved, and the blocked audit is the operator's evidence.
- **The residual race is audited, and stops the force launch.** No lock covers
  "another request acquires this release id" (nor "another lane writes
  evidence at the survivor"), so the pre-check narrows that window without
  closing it. If it loses, the seam records a durable `download_log` row
  naming the split (invariant 11's Recents audit evidence, not a log line),
  and the force lane refuses to launch Beets at the id whose library album
  *this execution* just moved away — continuing would report the pre-#1080
  `mbid_missing` while the library had silently moved. That refusal is scoped
  to the split this execution created; a pre-existing one arrives as the
  blocked audit above. The request stays runnable throughout; resolving two
  requests over one release is an operator decision.

Authority: "this was supposed to be just at import time. we go, oh, re=direct.
re-tag and then import." and "update the request row definitely. we don't care
about the old ID. the new ID is -the- ID" —
https://github.com/abl030/cratedigger/issues/1059

Every other Cratedigger Beets access is observational. Deployment-owned plain
`beet` remains a powerful trusted-librarian command outside Cratedigger's
serialization. Startup admission neither locks Beets against concurrent
operator mutation nor authorizes unrelated operator commands. Do not run
operator mutations while automation is active; quiesce the importer first and
re-run the checker afterward when the effective contract may have changed.

## Portable runtime contract

The NixOS module consumes the same deployment-neutral capability another
packager, container, or conventional service can supply:

- one compatible Beets Python package and its exact interpreter;
- one immutable, non-secret `BEETSDIR` containing the effective configuration;
- the canonical SQLite database and canonical library root;
- a distinct absolute, persistent, host-local Beets state file writable by
  the importer and librarian but read-only to the main, preview, and web roles.
  It must sit alone in a dedicated directory the importer can write: Beets
  saves the state by writing `<statefile>.tmp` beside it and renaming it over
  (beetbox/beets#7057), and silently drops the save when it cannot. The
  startup contract refuses an importer that cannot replace the state there;
- one designated mutable secret include containing exactly a non-empty
  `discogs.user_token` scalar and no other key; and
- deployment-owned readiness edges that complete storage, state, and secret
  provisioning before guarded applications start.

The deployment must keep the database, root, state file, interpreter, config
directory, and secret-include path consistent across Beets, Cratedigger's
six-field `[Beets]` runtime section, the harness, checker, and operator
environment. The config directory stays immutable to every application
identity. The state file must not live beneath it or share catalog storage; a
common host path is `/var/lib/beets/state/state.pickle`, with `state/` at
`0770 root:<shared group>`. The secret include is a
fixed-schema credential channel, never a mutable configuration overlay. Encode
a hostile-looking token as a scalar value rather than interpolating YAML, and
restart every guarded application after config or token rotation; there is no
live reload.

Each top-level application performs intrinsic exactly-once startup admission in
a fresh Beets configuration context. Hard failures include a missing or
incompatible runtime, mismatched database/root/state/interpreter, mutable
non-secret config, invalid state capability, unsafe import/path policy, an
inactive required plugin (`musicbrainz`, `permissions`, `inline`), or a
missing, multiple, wrong, or non-token-only designated secret include. The
merge retag (`lib/beets_retag.py`) needs no plugin — since #1087 it runs
`beet modify`, which makes no network call and needs no candidate mapping —
so `mbsync` is no longer in this required set; it stays active in the
deployed configuration for the operator's own manual use, and is still
reported observationally (`BeetsPluginContract.mbsync`). Approved
MusicBrainz endpoint drift is warning-only. The checker rejects only named
harness conflicts: active `convert.auto` or `convert.auto_keep` is unsafe, while
intentional metadata/artwork hooks such as `fetchart`, `embedart`, `scrub`,
`lyrics`, and `lastgenre` remain supported. The standalone
`cratedigger-check-beets-config` runs the same contract for deployment and
operator checks, but systemd alone is not the enforcement boundary.

On NixOS, the consumer supplies this capability through
`services.cratedigger.beets.runtime.{package,configDir,expectedLibrary,expectedDirectory,expectedStateFile,expectedSecretInclude,readinessUnits}`.
Cratedigger may offer `nix/beets.nix` as a compatible package factory, but the
deployment instantiates and owns it, its config, state, secrets, storage, and
plain `beet`. See [`docs/nixos-module.md`](nixos-module.md) and
[`examples/cratedigger.nix`](../examples/cratedigger.nix).

### IMPORTANT: `musicbrainz` is a Plugin

In modern beets (2.x), `musicbrainz` is a **plugin** that must be explicitly listed in the plugins string. Without it, beets returns 0 candidates for every album and all imports fail silently. This has bitten us multiple times.

## Configuration

Beets configuration is deployment-owned. Keep non-secret configuration in an
immutable directory (a Nix store directory in the NixOS composition), keep the
token-only include at its declared runtime path, and provision the host-local
state file separately. Change and deploy the owning configuration, restart the
guarded applications, then run `cratedigger-check-beets-config` and plain
`beet config` under the trusted operator environment. Never hand-edit the
effective config or secret include in place.

### Required production config shape (key settings)

```yaml
# Library
directory: /mnt/virtio/Music/Beets
library: /mnt/virtio/cratedigger/beets-db/beets-library.db
statefile: /var/lib/beets/state/state.pickle
include:
  - /run/beets/secrets.yaml  # exactly discogs.user_token

# Import behavior
import:
  copy: false        # Don't copy — move files into library structure
  move: true         # Move files (rename into Artist/Year - Album/Track Title.ext)
  write: true        # Write tags to files
  incremental: true  # Skip previously-seen directories
  incremental_skip_later: true

# Path templates
paths:
  default: $albumartist/$year - $album%aunique{ascii_albumartist ascii_album,path_disambig}/$track $title
  comp: Compilations/$album%aunique{ascii_albumartist ascii_album,path_disambig}/$track $title
  singleton: Non-Album/$artist/$title
album_fields:
  path_disambig: albumdisambig or releasegroupdisambig or catalognum or label or str(year)
  ascii_albumartist: __import__('unidecode').unidecode(albumartist)
  ascii_album: __import__('unidecode').unidecode(album)
# %aunique finds an album's siblings by exact equality on its key fields, but
# asciify_paths folds the rendered folder name with unidecode. Raw
# `albumartist album` keys let `En nuestro desafío` and `En nuestro desafio`
# miss each other, render no bracket, and asciify into one shared folder
# (issue #1463, Tristeza). The keys are the asciified values, so any two
# albums that could render the same folder are always one %aunique set.
# Cost: computed keys make %aunique's sibling query a Python scan of every
# album, repeated per track because each item write empties Beets' memo.
# nix/beets.nix patches the inline plugin so a scan costs ~0.3 s at 8.7k
# albums; stock Beets also queries every album's items, ~10 s per track.
# path_disambig is an inline-plugin album field: the first non-empty of
# albumdisambig / releasegroupdisambig / catalognum / label / str(year).
# It is never empty by construction — beets' %aunique renders an album's
# OWN value for the chosen disambiguator, and an empty value renders NO
# bracket (plain path → collides into the sibling pressing's folder; the
# Passenger incident, 2026-07-18). Ties fall back to beets' album-id
# bracket, which is also never empty. Contract-tested against real beets
# in tests/test_harness_beets2_contract.py.

# MusicBrainz — dedicated local mirror guest
musicbrainz:
  host: 192.168.1.43:5200
  https: false
  ratelimit: 100

# Matching
match:
  strong_rec_thresh: 0.10
  medium_rec_thresh: 0.25
  preferred:
    countries: [AU, US, "GB|UK"]
    media: ["Digital Media|File", CD]
    original_year: true

# Active plugins
plugins: musicbrainz mbsync discogs fetchart embedart lyrics lastgenre scrub info missing duplicates edit fromfilename ftintitle the inline permissions
```

**Recurrence hazard: an ordinary import can rename a folder (issue #1203
item 2).** `%aunique` only emits a bracket when a `path_disambig` value is
present, and it renders the FIRST time any higher-priority field in that
`albumdisambig or releasegroupdisambig or catalognum or label or str(year)`
chain gets populated for an album that already collided with a sibling
pressing — this is not limited to a beets config change. Any ordinary import
that fills in `catalognum` (or `label`, or `albumdisambig`) for the first
time on an album with a same-artist/same-title sibling renames its folder
mid-collection, e.g. `1969 - David Bowie [1969]` → `[SBL 7912]` when
`catalognum` first arrives (live incident, request 8964). Nothing in beets
itself notices the rename affects Plex/Jellyfin, which is why
`lib/dispatch/core.py` reconciles every vanished pre-upgrade path with both
media servers after every import — see `docs/plex-primer.md` and
`docs/jellyfin-primer.md` § "Post-import vanished-path reconciliation". The
blast radius is exactly the intentional multi-pressing cohort (CLAUDE.md
invariant 5, curated duplicate editions) — large and permanent, not a
one-time migration artifact.

### Active Plugins

| Plugin | Purpose | Auto? |
|--------|---------|-------|
| `musicbrainz` | MB lookups (REQUIRED — without it, 0 candidates) | — |
| `mbsync` | `beet mbsync` command — refetches an album by its stored `mb_albumid`, follows a MusicBrainz merge redirect, and rewrites the ID. Not required by Cratedigger since #1087 (the merge retag now runs `beet modify`, `lib/beets_retag.py`) — kept active for the operator's own manual use | — |
| `discogs` | Discogs lookups (fallback for obscure releases) | — |
| `fetchart` | Downloads cover art from CAA/iTunes/Amazon | Yes |
| `embedart` | Embeds cover art into audio file tags | Yes |
| `lyrics` | Fetches synced lyrics from local LRCLIB | Yes |
| `lastgenre` | Fetches genre tags from Last.fm | Yes |
| `scrub` | Strips old tags before writing new ones | Yes |
| `info` | `beet info` command for inspecting tags | — |
| `missing` | `beet missing` command — lists tracks beets expects but can't find on disk | — |
| `duplicates` | `beet duplicates` command | — |
| `edit` | `beet edit` command — hand-edit metadata in an external editor during import/ops | — |
| `fromfilename` | Guesses metadata from filenames when tags are missing | — |
| `ftintitle` | Moves "feat." from artist to title field | — |
| `the` | Handles "The" prefix in artist names | — |
| `inline` | Lets config.yaml define computed item/album fields in Python — powers `path_disambig` (the never-empty %aunique disambiguator in the path templates below) | — |
| `permissions` | Sets imported file/art mode to 0664 and dir mode to 02775 (setgid) | Yes |

`permissions` exists so media servers (Jellyfin) can read album art: beets'
native `fetchart` writes art via `mkstemp` (forces 0600 regardless of umask)
then renames it into place, and nothing else chmods it — without the plugin,
art lands 0600 and Jellyfin throws `UnauthorizedAccessException` trying to
read it. Its `art_set` listener (`fix_art`) fixes the mode on BOTH initial
import and a manual `beet fetchart` re-fetch (issue #570 defect 1).

`dir: 02775` is setgid, not plain `0775` — that bit is load-bearing: it's
what lets every child album dir beets creates underneath inherit the
library's group, which is what makes it safe to run the library group-owned
by a shared consumer group (e.g. `users`) so media servers can both read art
and write NFO/artwork alongside it. `fix_library_modes` (`lib/permissions.py`)
only touches directories, never files — it's the post-import
belt-and-suspenders pass that re-asserts `02775` on dirs the plugin's
per-item listener misses (empty/intermediate dirs), and `reset_umask()` sets
the process umask to `0o002` (group-writable) at every pipeline entry point.
Full non-root + setgid recipe: `docs/nixos-module.md` § "Running non-root +
filesystem permissions".

### Cover Art Config

This is the required order (issue #1200), enforced as a startup WARNING by
`lib/beets_config_contract.py` whenever `discogs`+`fetchart` are both active
and `sources` doesn't rank `cover_art_url` ahead of `itunes` — including
`sources` being unset, which is Beets' own upstream default and ranks
`cover_art_url` LAST. `examples/cratedigger.nix` ships it; the live
nixosconfig deployment reorders its own copy separately (a deploy-owned
change, not shipped by this repo).

```yaml
fetchart:
  auto: true
  minwidth: 300     # Reject thumbnails too small to display
  maxwidth: 500     # CAA serves pre-built 500px thumbnails (no local resize needed)
  quality: 75       # JPEG compression for non-CAA sources
  sources:          # Priority order:
    - coverart      # MusicBrainz Cover Art Archive — exact release OR release-group
    - cover_art_url # Exact-release art the matched metadata-source plugin found
    - itunes        # Apple Music — title-guessed, not pressing-exact
    - amazon
    - albumart      # albumart.org
    - filesystem    # Local cover.jpg — LAST resort (prevents tiny legacy art shadowing)
```

**Why maxwidth: 500 matters**: Embedded art is duplicated in EVERY track. At the old average (1138KB/cover), embedding across 83K tracks = ~91GB. At 500px (~71KB), it's ~6GB. An 85GB saving.

**Artwork floor**: `minwidth: 300` prevents unusably small embedded artwork from entering the curated library.

**Why `cover_art_url` must outrank `itunes` (issue #1200)**: `cover_art_url` is
populated by whichever metadata-source plugin matched the request — for a
Discogs-sourced request, by `beetsplug.discogs.DiscogsPlugin.select_cover_art`.
Cratedigger's Discogs mirror (`nix/beets.nix`) is built from the CC0 XML
dumps, which carry **zero artwork**, so the mirror-backed client structurally
cannot populate `cover_art_url` on its own — it always sees `"images": []`.
`harness/discogs_patches.py::configure_discogs_cover_art_fallback` wraps
`select_cover_art` to fall through to ONE authenticated lookup against the
real `api.discogs.com` for that exact release id whenever the (mirror- or
stock-)original returns nothing, using `discogs.user_token` from the Beets
secret include; it fails soft (no art, never an import failure) on any
network error, timeout, non-2xx response, or malformed payload, and is a
complete no-op — the real API is never called — whenever the original
lookup already has an answer. Either way, the result is exact-release art,
never a guess. `itunes`, by contrast, matches on exact `collectionName`
string equality against `f"{albumartist} {album}"` — two different pressings
that share a title (e.g. a reissue and the original) collide onto the same
iTunes result and therefore the same wrong image. Ranking `cover_art_url`
above `itunes` closes exactly that collision for Discogs-sourced requests —
`discogs` is the only one of Cratedigger's configured metadata-source
plugins (the `plugins` list above) that populates `cover_art_url`. This is
NOT a categorical claim about beets: the pinned version also ships
`deezer`/`tidal` plugins that populate the same field, and
`beetsplug/fetchart.py`'s own `CoverArtUrl` source is documented as usable
with any plugin that sets it, or by an operator setting it by hand —
neither `deezer`/`tidal` nor manual field-setting is part of this
deployment's plugin list or workflow. It is also not a categorical
strict-pressing-identity guarantee for the whole `sources` list:
`coverart` (ranked first) expands to a Cover Art Archive lookup by BOTH
release id AND release-group id, and release-group art is not
pressing-exact. That gap happens to be unreachable for Discogs-sourced
albums specifically (their `mb_releasegroupid` is neutralized, issue #570,
so CAA is always skipped for them) but is real for MusicBrainz-sourced
requests in general.

## Library Structure

### Paths

| Path | Purpose |
|------|---------|
| `/mnt/virtio/Music/Beets` | Tagged library — organized by beets path templates |
| `/mnt/virtio/cratedigger/beets-db/beets-library.db` | SQLite database — the DB source of truth |
| `/mnt/virtio/cratedigger/beets-db/beets-import.log` | Import log |
| `/mnt/virtio/Music/AI` | Staging area — raw copies from `/Me`, pre-import |
| `/mnt/virtio/Music/Incoming` | Auxiliary import staging — `/Incoming/auto-import` for YouTube rescues, `/Incoming/post-validation` for redownload/manual-review staging; Soulseek request imports stay at their exact processing-owner path |
| `/mnt/virtio/Music/Re-download` | Re-download queue — each album has a README.md explaining why |

### File Organization

Beets enforces this structure:
```
/mnt/virtio/Music/Beets/
  Artist Name/
    Year - Album Title/
      01 Track Title.mp3
      02 Track Title.mp3
      ...
  Compilations/
    Album Title/
      01 Track Title.mp3
      ...
```

### Library Format

Lossless sources first produce a temporary MP3 VBR V0 quality probe, then use
the configured storage target (commonly Opus) before Beets import. Conversion
maps only audio and preserves the source tag surface Beets matches on, while
deleting the art-in-tag surfaces (`METADATA_BLOCK_PICTURE`, legacy
`COVERART`/`COVERARTMIME`) — Beets matches on the staged tags, then applies
fresh canonical tags (issue #863; the discarded V0 probe still strips
everything). Every album derivative is staged before commit, so the source
is removed only after all files converted successfully with nonempty outputs.
On any conversion failure every source is retained and the typed failure audit
is returned to preview.

Legacy formats remain in the library where no later managed import replaced
them. The active target is configuration, not a hard-coded MP3-only invariant.

### Library Stats (as of 2026-03-24)

- **Tracks**: 83,643
- **Albums**: 7,582+
- **Album Artists**: 3,890
- **Size**: ~618 GB
- **Formats**: 81,578 MP3, 1,761 M4A, 183 FLAC, 62 WMA, 35 OPUS, 24 OGG

## The Beets Harness

The harness (`harness/beets_harness.py`) is a custom `ImportSession` subclass that replaces beets' interactive terminal prompts with a JSON protocol over stdin/stdout. This is how Cratedigger (and all automated imports) communicate with beets.

### Why the Harness Exists

`beet import` is designed for interactive terminal use — it prints colored text, waits for keyboard input, and has no machine-readable output. The harness subclasses `ImportSession` and overrides `choose_match()`, `choose_item()`, `get_duplicate_action()`, and `should_resume()` to communicate via newline-delimited JSON instead.

### Running the Harness

**NEVER run `python harness/beets_harness.py` directly.** The system Python doesn't have beets installed. Always use the shell wrapper:

```bash
./harness/run_beets_harness.sh [options] /path/to/album
```

The wrapper execs `$CRATEDIGGER_BEETS_PYTHON` (the admitted external Beets
environment's interpreter) on `beets_harness.py`. In production that variable
and `BEETSDIR` come from `lib/util.py::beets_subprocess_env()`, which reads the
deployment-owned six-field `[Beets]` runtime contract; in the dev shell the
shell hook exports the test environment. A missing interpreter is an
actionable error with no per-user config fallback. Dispatch also passes its
snapshotted Beets DB/root/config-dir/Python
authority explicitly to `import_one.py`: the child opens the DB/root pair
directly for preflight and postflight, while its nested harness resolves the
same library through `BEETSDIR` and that config directory's `config.yaml`.
Thus a runtime-config change between dispatch and child launch cannot redirect
either child or harness library reads.

### Harness Options

| Flag | Purpose |
|------|---------|
| `--search-id MBID` | Restrict search to a specific MB release ID |
| `--noincremental` | Don't skip previously-seen directories |
| `--pretend` | Dry run — show matches but don't import |
| `--upstream` | Use upstream musicbrainz.org instead of local mirror |

### JSON Protocol

The harness communicates over stdin/stdout using newline-delimited JSON (NDJSON).

**Harness → Controller (stdout)**:

```jsonc
// Session lifecycle
{"type": "session_start", "paths": [...], "pretend": false, "library": "...", "directory": "..."}
{"type": "session_end"}

// Match decision needed
{"type": "choose_match", "task_id": 0, "path": "...", "cur_artist": "...", "cur_album": "...",
 "item_count": 12, "items": [...], "candidate_count": 3, "candidates": [...],
 "recommendation": "strong"}

// Duplicate detected. duplicate_candidates is the exact beets album set that
// Beets will remove if the controller answers {"action": "remove"}.
{"type": "resolve_duplicate", "path": "...", "duplicate_count": 1,
 "duplicate_mbids": ["..."], "duplicate_album_ids": [123],
 "duplicate_candidates": [{"beets_album_id": 123, "mb_albumid": "...",
   "discogs_albumid": "", "album_path": "...", "item_count": 10}]}

// Import completed (added 2026-03-24)
{"type": "album_imported", "album_id": 123, "artist": "...", "album": "...",
 "mb_albumid": "...", "path": "...", "item_count": 12, "items": [...]}

// Per-track import event (added 2026-03-24)
{"type": "item_imported", "item_id": 456, "artist": "...", "title": "...", "track": 1, "path": "..."}
```

**Controller → Harness (stdin)**:

```jsonc
// Accept a match — ALWAYS use candidate_id, NEVER candidate_index
{"action": "apply", "candidate_id": "mb-release-uuid"}

// Skip this album
{"action": "skip"}

// Import with existing metadata (no MB match)
{"action": "asis"}

// Duplicate resolution. Cratedigger may answer remove only after validating
// exactly one duplicate candidate whose release identity matches the target.
{"action": "keep"}     // Keep both editions
{"action": "remove"}   // Let Beets atomically remove the old copy and import the new copy
{"action": "merge"}    // Merge into existing album entry
{"action": "skip"}     // Skip (don't import)
```

### Current library membership and paths

`lib.beets_db.BeetsDB.resolve_current_release()` is the one read authority for
current installed membership and location. It accepts a typed
`ReleaseIdentity`, enumerates every exact Beets album row, and returns one of
three frozen outcomes: `CurrentBeetsUnique`, `CurrentBeetsMissing`, or
`CurrentBeetsAmbiguous`. A unique result includes the album primary key, every
item primary key and absolute path, the single album directory, and the exact
MB/Discogs selectors. Empty albums, split-directory albums, and duplicate exact
identities are ambiguous and therefore cannot authorize a path-dependent
operation.

Discogs IDs are queried in both `discogs_albumid` (current layout) and numeric
`mb_albumid` (legacy layout). No title, artist, release-group, folder, or sibling
fallback exists. Batch presence/detail APIs expose only usable unique results;
they never collapse two exact rows by `LIMIT 1` or dictionary overwrite.
Library presence badges use this exact live read independently from durable
capture history and linked proof. A failed Beets read is an API error, never
evidence of absence and never a request transition. See
`docs/webui-primer.md` for the independent badge vocabulary and
`docs/debugging-cli.md` for the grouped A/B/C world-audit contract; detailed
evidence authority remains canonical in `docs/quality-verification.md`.

The deployment supplies the canonical database/root pair as both effective
Beets configuration and `beets.runtime.expectedLibrary` /
`beets.runtime.expectedDirectory`; the module records those values in the
guarded `[Beets]` runtime section.
`open_beets_db()` and the zero-argument `BeetsDB()` constructor both open that
runtime pair. Passing paths directly to `BeetsDB(...)` or web `--beets-db` is
for explicit development/test injection.

### CRITICAL: Always Match by candidate_id, Never candidate_index

Candidate ordering is **NOT stable** between beets runs. MB mirror updates, timing, and internal sorting change the order. Using `candidate_index` has caused wrong imports in the past. Always find the candidate whose `album_id` matches your target MB release ID.

The harness supports both `candidate_id` (preferred) and `candidate_index` (legacy). The `candidate_id` field matches against `candidate.info.album_id`.

### Discogs matches keep their id in `discogs_albumid`, never `mb_albumid`

beets' native `discogs` plugin sets `AlbumInfo.album_id`/`releasegroup_id` to
**numeric** Discogs ids, and beets core maps `album_id -> mb_albumid`. Left
alone, a Discogs import would write a bare integer into `mb_albumid` and the
`MUSICBRAINZ_ALBUMID` file tag — downstream MusicBrainz taggers choke on it
(Jellyfin does `new Guid(tag)`, which throws `FormatException` and aborts the
whole album's metadata fetch).

The harness neutralizes this at apply time
(`harness/beets_harness.py::_neutralize_discogs_provider_ids`, called from
`_apply_decision`): for a chosen **Discogs** candidate it blanks
`album_id`/`releasegroup_id` before beets writes anything, so `mb_albumid`/
`mb_releasegroupid` end up empty and the release id lives ONLY in
`discogs_albumid`. MusicBrainz matches (UUID `album_id`) are untouched — this
is the layout the rest of Cratedigger already assumes (`duplicate_keys =
[mb_albumid, discogs_albumid]`, `lib/beets_db.py`) (issue #570).

### The album_imported Event

Added 2026-03-24 to fix the "silent import" problem. Previously, a successful import produced no JSON output at all — the harness went straight from `choose_match` to `session_end` with nothing in between. Now every successful import emits an `album_imported` event with full track details. This is essential for pipeline automation — you need to know what actually happened.

## import_one.py

The one-shot import script used by Cratedigger for auto-importing `source='request'` albums. Lives at `harness/import_one.py`.

### Flow

```
1. Pre-flight: is this MBID already in beets? → exit 0 if yes
2. Strictly validate mapped audio and collect spectral/source evidence
3. Stage the V0 probe and configured storage conversion as an album transaction
4. Drive harness: --search-id MBID --noincremental
   → Find candidate matching MBID
   → Check distance ≤ 0.5
   → If Beets reports duplicates, inspect the exact duplicate candidate set
   → Answer remove only for exactly one same-release duplicate
   → Apply match
5. Post-flight: verify MBID appeared in beets DB
6. Cleanup: remove staged files (beets moved them to /Beets)
7. Update pipeline DB: status → imported
```

### Guarded Beets Replacement

Beets owns duplicate replacement again for safe upgrades. The Palo Santo root
cause was a misplaced Beets `duplicate_keys` config block, not Beets' atomic
replacement model. Cratedigger now keeps the startup guard that requires
`import.duplicate_keys.album` to be exact release identifiers only:
`mb_albumid` and `discogs_albumid`. Including mutable metadata such as
`albumartist` or `album` can make same-release upgrades with normalized
metadata drift miss Beets' duplicate callback and fall back to Cratedigger's
temporary cleanup path.

The controller answers `{"action": "remove"}` only when Beets reports exactly
one duplicate album and that album's exact release identity matches the import
target. MusicBrainz rows match on `mb_albumid`; Discogs rows match on
`discogs_albumid`. Missing identity, multiple duplicates, or a mismatched
identity fails closed with `duplicate_remove_guard_failed` before Beets can
remove anything.

The harness also patches Beets 2.9 duplicate lookup inside the harness process.
Beets builds the duplicate query before applying provider metadata to library
field names, so a MusicBrainz candidate still carries `album_id` while the
library column is `mb_albumid`. The harness maps duplicate lookup metadata
through Beets' media-field names first; otherwise exact release-id
`duplicate_keys` silently query an empty `mb_albumid` and never reach the
guarded duplicate callback.

Guard failures are source failures. Dispatch records the structured
would-remove set in `download_log.import_result`, denylists the source/user,
and moves the staged files to `Incoming/duplicate-remove-guard/`. That folder is
preserved for diagnostics only; it is separate from Wrong Matches and has no v1
UI.

The old Cratedigger stale-row cleanup and sibling canonicalization state
machine has been removed. Beets owns the atomic delete-and-replace operation;
Cratedigger's job is to fail before mutation when Beets' would-remove set is
not exactly one same-release album.

### All-or-nothing file stage (issue #1503)

Stock Beets deletes the installed duplicate, commits, and then moves the new
files one at a time with a commit after each. A `database is locked` part-way
lost most of an album. `harness/replacement_guard.py` patches `ImportTask` so
removal and every move share one SQLite transaction. The installed files (and
art) wait in a `.cratedigger-replaced-*` folder inside their album folder and
are deleted only after the commit.

On any error the rows roll back, new files return to the source folder, the
installed files return to their old names, and the new album's rows are
dropped. The harness then sends `import_rolled_back`; `restored: false` means
an undo step failed and the harness log names the file. If the process is
killed outright, nothing is undone, but the installed files are still in the
hold folder and the installed rows are still in the library.

The harness also raises Beets' SQLite `timeout` to at least 30 s. The library
uses a rollback journal, so a slow *reader* is enough to block a commit.

### Folder exclusivity guard (issue #1465)

One album per folder is a library invariant (`check_folder_exclusivity` in
`lib/world_invariants.py`). The asciified `%aunique` keys stop same-key
siblings sharing a folder, but nothing in the templates stops an already
occupied destination: Beets `replace` rules (`Foo?` and `Foo_` both render
`Foo_` with different `%aunique` keys), path separator replacement, filename
truncation, or an album whose stored path predates its sibling. Beets itself
just suffixes clashing filenames with `.1` and moves in beside the occupant.

Beets removes same-release duplicates (deleting their files) and moves the
new files back to back inside `stages.manipulate_files`, so there is no point
that is both after removal and before a file mutation. The harness instead
appends one last plugin import stage (`harness/folder_guard.py`, installed by
`_install_folder_exclusivity_stage`). It runs after `apply_choice` added the
album row and before `manipulate_files`, and computes each item's
destination with the duplicate set hidden from `Library.albums`, which is how
`%aunique` finds siblings. That renders the post-removal folder without
removing anything. The folder is refused when it holds items of any other
Beets album, any audio file no duplicate owns, or any file at a planned
destination.

A refused task becomes SKIP: Beets removes no duplicate and moves no file,
the staged source is untouched, and the harness drops the refused album rows
(database only) once the session ends. It reports a `folder_collision`
message; the controller returns exit code 8 and decision
`folder_exclusivity_guard_failed` with the occupants and planned paths in
`postflight.folder_exclusivity_guard`.

Dispatch then **holds** the copy in Wrong Matches through the same
machinery as a held upgrade (`_hold_folder_collision` in
`lib/dispatch/outcome_actions.py`; `HELD_SCENARIOS` in
`lib/wrong_match_policy.py`). The folder moves whole into `wrong_matches/`,
its audit row stores the collision as `validation_result.folder_collision`,
the source user is denylisted for that request only with **no cooldown
strike** (not the peer's fault; the denylist already stops the same copy
being fetched again), and the request returns to `wanted`, so searching
never stops. Each further peer's copy that collides is held the same way.

The held card names the occupied folder and what is in it. The operator
fixes the folder on disk (moves or retags the occupant), then presses
**Retry import** (the same force import "Use new copy" runs) or **Delete
this copy**. A retry that still collides is held again in place, so the card
always shows the current occupants, on the operator's own folder (never the
private action copy Beets ran on). A local import has no pipeline folder to
hold, so its collision settles as an ordinary rejection. The collision itself
is never resolved automatically.

**Pre-conversion probe.** The guard above runs inside the real session,
after `import_one` has converted a lossless source to its import target and
removed the lossless files. So when the staged folder holds lossless audio,
`import_one` first runs the same harness session with `--probe-folder`
(`_probe_folder_before_conversion`): the match is applied through the real
pipeline up to the guard, which reports the planned folder (`folder_probe`
with `planned_paths` and the collision, if any) and refuses the task, so
nothing is kept, removed or moved, and the refused rows are released. The
probe switches off the `fetchart`, `lyrics` and `lastgenre` auto stages
(network lookups that cannot change the folder). The destination folder does
not depend on the format: the config contract pins the path templates and
none reads it. A collision the probe reports refuses the import before any
conversion, so the held copy is the download as fetched, lossless included,
and a retry re-converts from it. Lossy sources, and lossless sources whose
target keeps lossless, skip the probe (nothing is removed before the real
guard refuses them). A probe session never lets any task through. The real guard stays the authority: a probe
that fails, or a library that changes between probe and import, falls back to
it, and only then is a lossless download held as its converted copy.

### Exit Codes

| Code | Meaning |
|------|---------|
| 0 | Imported successfully (or already in beets) |
| 1 | FLAC conversion failed |
| 2 | Beets import failed (harness error, high distance, post-flight fail) |
| 3 | Album path not found |
| 4 | Target MBID not found in beets candidates |
| 7 | Duplicate-remove guard failed before Beets removed anything |
| 8 | Folder exclusivity guard refused before Beets removed or moved anything |

### Constants

```python
HARNESS_TIMEOUT = 300           # 5 min for match selection
IMPORT_TIMEOUT = 1800           # 30 min for actual import (fetchart, embedart, lyrics can be slow)
DEFAULT_MAX_DISTANCE = 0.5      # Reject matches above this distance
```

The Beets library pair is not a constant: dispatch snapshots it and passes
`--beets-library-db` / `--beets-library-root` on the child's argv, so a
runtime-config swap between dispatch and child launch cannot redirect the
preflight/postflight DB. The distance ceiling is not a constant either at
runtime — `DEFAULT_MAX_DISTANCE` is only the floor value one run starts
from, and `--force` raises that run's ceiling to
`lib.beets.FORCE_IMPORT_DISTANCE_THRESHOLD`.

## Beets Distance

The match "distance" is a 0.0–1.0 score where 0.0 = perfect match and 1.0 = completely wrong.

| Distance | Meaning | Action |
|----------|---------|--------|
| 0.00–0.10 | Strong match (exact or near-exact metadata) | Auto-apply |
| 0.10–0.25 | Medium match (minor differences — capitalization, punctuation) | Auto-apply with review |
| 0.25–0.50 | Weak match (significant differences — may be wrong edition) | Manual review |
| 0.50+ | Poor match (probably wrong album entirely) | Reject |

The pipeline uses 0.15 as the threshold for auto-staging redownloads and 0.50 as the hard reject threshold in `import_one.py`.

### What Affects Distance

- **Track count mismatch** — big penalty
- **Track title differences** — proportional to number of different titles
- **Track length differences** — proportional to total length deviation
- **Artist/album name differences** — proportional to edit distance
- **Missing tracks** — `extra_tracks > 0` means MB has more tracks than local files

Distance is never permission to discard audio. Before either automatic or
force import applies a candidate, Cratedigger requires the selected mapping to
cover the complete action-time audio inventory exactly once. `extra_items`, a
missing path, a duplicated path, or an unmatched release track fails closed as
`unmapped_audio`; force changes only the distance threshold.

Discogs flat indexed entries such as `A2.1` / `A2.2` are ambiguous: they may
describe one physical composite file or separate files. The default Beets
representation stays in place when it covers the inventory, and Cratedigger
sums every component duration for that composite. A composite is complete only
when every indexed component has positive parseable duration evidence and the
local file is at least that long. Only a proved-incomplete default composite
authorizes validation and action to retry once with flat indexed entries
preserved separately; an unrelated extra file does not. Older supported Beets
releases without the upstream flat-coalescing seam are left unchanged. Nested
Discogs index containers retain Beets' original coalescing semantics. After
apply, the importer records and requires equality across admitted, applied,
and catalogued audio counts before source cleanup or terminal success.

## Trusted operator Beets commands

These are deployment-owned plain `beet` commands. Run them with the same
immutable `BEETSDIR`, interpreter, database, root, state file, and secret
authority admitted for Cratedigger. Quiesce the serial importer first, target
one exact album primary key, inspect the selection before mutation, and run the
standalone checker again before resuming automation.

```bash
# Search library
beet ls "Artist" "Album"                    # List items matching query
beet ls -a "Artist"                          # List albums matching query
beet ls -f '$track $title :: $path' "Artist" # Custom format

# Inspect
beet info -l "Artist" "Album"                # Show all tag fields for items
beet info -l -a "Artist" "Album"             # Show album-level fields
beet missing -c "Artist" "Album"             # Count missing tracks
beet missing "Artist" "Album"                # List missing tracks

# Library health
beet stats                                   # Track/album/artist counts
beet bad "Artist" "Album"                    # Check for corrupt files (needs badfiles plugin)
beet duplicates                              # Find duplicate albums

# Modify one already-inspected exact album (CAREFUL — changes library)
beet modify -a -M -W 'id:123' field=value     # DB-only edit; defer move/write
beet write 'album_id:123'                     # Write admitted DB metadata to tags
beet move -p -a 'id:123'                      # Preview a path move first
beet move -a 'id:123'                         # Apply only after reviewing the preview
beet remove -a 'id:123'                       # Catalog-only removal; files stay on disk
```

`beet move` and path-affecting configuration can rename library trees and mint
new Plex/Jellyfin identities. Never run a collection-wide move as routine
maintenance. Review one exact album, ensure notifier/rescan consequences are
understood, and keep it outside a Cratedigger deployment or cutover. Concurrent
plain-`beet` mutation is not locked against the importer.

### One-shot config overlays — how an operator run overrides the deployment

A one-shot does NOT have to wait on a deployed config change to get different
behaviour. `beet` layers `-c/--config` **above** the deployment-owned immutable
`BEETSDIR`, and `-P/--disable-plugins` drops a plugin for that run only. Keys
the overlay omits are inherited from the deployed config, so an overlay states
only what it changes:

```bash
# Overlay wins for the keys it names; everything else stays deployment-owned.
printf 'fetchart:\n  minwidth: 0\n  sources: [cover_art_url]\n' > /tmp/art.yaml
beet -c /tmp/art.yaml config | sed -n '/^fetchart:/,/^[a-z]/p'   # confirm first
TMPDIR=~/beet-oneshot beet -c /tmp/art.yaml -P embedart fetchart 'id:14345'
```

Three facts that each cost a wasted batch if learned the hard way:

- **`beet fetchart` exposes only `-f/--force` and `-q/--quiet`.** There is no
  source-selection flag. The overlay above is how a one-shot pins its own
  `fetchart.sources` order, which is what keeps an art run pressing-exact
  (`cover_art_url` keys on the exact Discogs release id; `itunes` matches on
  album-title string equality and collides sibling pressings — cratedigger#1200).
- **The embed floor and the folder-art floor cannot be decoupled by config.**
  `minwidth` is a `fetchart` option that rejects *candidates* before they become
  art at all, so a below-floor image yields no folder art and no embedded art.
  `embedart` has no `minwidth` of its own, and it auto-embeds off the `art_set`
  event that `beet fetchart` itself fires — so simply lowering `minwidth` embeds
  the small image into every track. `-P embedart` is how a one-shot writes a
  small folder `cover.jpg` while leaving the tracks untouched.

  **Manual art is an operator lane with a lifecycle precondition (issue #1203
  item 3).** When no configured source clears `minwidth: 300` — the exact
  Discogs primary is itself below the floor and there is no better
  pressing-exact candidate — the only remedy is an operator applying art by
  hand with the overlay recipe above. Safe only AFTER the request has reached
  `status = 'imported'`: `PipelineDB.get_wanted`
  (`lib/pipeline_db/requests.py:1607`) selects `WHERE status = 'wanted' AND
  (next_retry_after IS NULL OR next_retry_after <= now)` — `next_retry_after`
  only narrows WHEN an eligible `wanted` row is picked up; `status = 'wanted'`
  is the hard requirement either way, so an `imported` request is never
  re-searched or automatically re-imported regardless of retry timing —
  manually applied art survives every automatic pipeline behavior. It does
  NOT survive an operator-INITIATED re-import of
  the same album (Replace, a Bad Rip re-acquisition, a fresh request for the
  same release): beets' duplicate removal deletes the old album's items and
  its `artpath` outright, and the deployed `minwidth: 300` again rejects
  every candidate, so the album silently returns to art-less. Cratedigger
  deliberately does not try to preserve manual art across a re-import — that
  would be new machinery at the import seam, and the archivist frame is to
  surface state rather than auto-decide (CLAUDE.md). If this ever needs
  enforcing, the honest shape is a census listing art-less albums (the
  pattern the existing `cratedigger-retag-census` daily oneshot already
  uses), not import-time logic — read the gap as intentional, not an
  oversight.

  The seven beets album ids remediated this way for issue #1203 item 3
  (2026-08-20): cratedigger#1200's pressing-exact remediation correctly set
  `cover_art_url` for all 101 affected albums, but these 7 still produced no
  art at all, because their exact Discogs primary image (150×150 to 284×284)
  never clears the floor.
  **10520, 11722, 14345, 18569, 18576, 19587, 19803.**
- **Set a private `TMPDIR`.** beets caches downloads under
  `$TMPDIR/beets/<plugin>`, and the service already owns `/tmp/beets` as
  `cratedigger:users` mode 0755. An operator running as another account gets
  `Permission denied`, reported as the misleading `no art found`.

Queries do not OR by default: `beet fetchart 'id:1' 'id:2'` is an AND and
matches nothing. Loop one album per invocation.

### Dangerous Commands — NEVER Use Without Approval

```bash
beet remove -d ...     # -d DELETES FILES FROM DISK. If those files came from a
                       # niche source that can't be re-acquired, they're gone forever.

beet import ...        # Raw imports bypass exact-request inspection and the JSON harness.
beet import -A ...     # "As-is" imports are especially forbidden.

printf 'a\n' | beet import ...  # Blindly accepts ANY match without inspection.
                                # Use the harness instead — it lets you verify MBID and distance.
```

Cratedigger's explicit Bad Rip, Replace, library-delete, and recovery-side
crash-debris-removal actions are the narrow exceptions: they resolve one
current exact album primary key and route removal through the
admitted-runtime exact-delete child in `lib/beets_delete.py`. Bad Rip,
Replace, and library-delete route DESTRUCTIVE removal (files and catalog
row); recovery-side crash-debris removal routes its own metadata-only mode
instead (files are never touched — see below). Selector-based
`beet remove -d` is retired. The
effective Beets `clutter` list includes the exact derived filename
`cratedigger.json`, allowing Beets to prune a directory whose managed audio
and sidecar are all gone. Any file that does not match the configured clutter
patterns prevents pruning and remains untouched.

Library delete (`POST /api/beets/delete` / `pipeline-cli library-delete`) is a
separate exact-album-PK operation using the same admitted Beets runtime. It
does not write Beets SQLite directly and does not use stock `beet remove -d`:
the admitted Beets 2.x removes metadata before its filesystem loop. Instead,
`harness/delete_album.py` keeps the album row as the retry manifest while Beets
removes and verifies exact item paths, exact art, `cratedigger.json`, and
configured clutter. Paths are confined to `directory:` with realpath/symlink
checks. Before mutation, the harness also proves that its active `library:`
and `directory:` resolve to the exact SQLite path and root used by the web/CLI
preflight. Beets metadata is removed with `delete=False` only after every
owned artifact is absent; album, item, and flexible-field rows share one outer
transaction with explicit rollback on any exception. This is the file-removing
mode of the child, and its "removes and verifies exact item paths" claim
applies to THIS mode only.

Recovery-side crash-debris removal (`lib/automation_recovery_debris.py`,
issue #1089) drives the SAME child in a second, metadata-only mode
(`BeetsDeleteRequest.debris_confinement_root`) instead: it never touches a
file. It removes ONLY the Beets catalog row for an album whose release
identity matches a killed automation job's `beets_launch_release_id` AND
whose every item path is confined under that job's own
`beets_launch_source_path` — never the configured library root — because
debris that never reached the library cannot be library-confined by
definition. Any album failing either precondition is surfaced, never
removed, and this mode writes no `source_denylist` row.

The child commits that final metadata transaction before its JSON result can
reach the parent, so a process exit or malformed/truncated acknowledgement is
commit-ambiguous. The synchronous endpoint deliberately does not infer success
from later metadata absence: it returns `delete_incomplete`, preserves the
PostgreSQL request, skips Plex/Jellyfin notification, and retains the preflight
album, artist, exact former path, and pipeline state for explicit operator
recovery. Its message says that filesystem deletion is unconfirmed and Beets
metadata may be gone; it never claims files were deleted. Honest automatic
crash recovery would require a durable queued delete owned by the serialized
importer worker. That larger architecture is outside this endpoint hardening.

This endpoint is the existing destructive Web/CLI surface being hardened; it
does not create a second general Beets-mutating entry point. Confirmed success
still requires the child result plus a fresh exact album-and-item
metadata postcondition. Optional pipeline purge remains last, and
Plex/Jellyfin notification still waits until the destructive locks are
released.

Unknown content is never recursively guessed away. It remains on disk, appears
in `preserved_paths`, and blocks directory pruning. An error enumerating an
album directory fails closed before metadata removal; it is never interpreted
as an empty directory. Owned-path presence uses strict `lstat`: only
`FileNotFoundError` means absent, while every other probe error fails closed
before Beets metadata removal. Partial I/O leaves both the Beets row and pipeline row
available for retry. Zero newly deleted files is
successful only when the complete postcondition was already satisfied.

## The Beets SQLite Database

Located at `/mnt/virtio/cratedigger/beets-db/beets-library.db`. Two main tables:

### `albums` table (key fields)

| Column | Type | Purpose |
|--------|------|---------|
| `id` | INTEGER | Primary key |
| `albumartist` | TEXT | Album artist (used for grouping) |
| `album` | TEXT | Album title |
| `mb_albumid` | TEXT | MusicBrainz release ID |
| `year` | INTEGER | Release year |
| `path` | BLOB | Filesystem path to album directory |
| `added` | REAL | Timestamp when imported |

### `items` table (key fields)

| Column | Type | Purpose |
|--------|------|---------|
| `id` | INTEGER | Primary key |
| `album_id` | INTEGER | FK to albums.id |
| `artist` | TEXT | Track artist |
| `title` | TEXT | Track title |
| `track` | INTEGER | Track number |
| `disc` | INTEGER | Disc number |
| `path` | BLOB | Filesystem path to audio file |
| `mb_trackid` | TEXT | MusicBrainz recording ID |
| `length` | REAL | The matched release's DECLARED track length in seconds, written at import — **not** a measurement of the file. On doc2, Kurt Vile "So Outta Reach" item 195486 stores 289.9s (the MusicBrainz value) while the file reads 336.3s. To know how long an installed file really is, read the file (the upgrade guard, `lib/dispatch/core.py::_load_installed_track_lengths`, does). |

### Useful Queries

```sql
-- Check if an MBID is imported
SELECT id, albumartist, album, path FROM albums WHERE mb_albumid = 'uuid-here';

-- Count tracks for an album
SELECT COUNT(*) FROM items WHERE album_id = 123;

-- Find all items for an album
SELECT track, title, path FROM items WHERE album_id = 123 ORDER BY disc, track;

-- Check for orphan albums (in DB but path missing)
SELECT id, albumartist, album, path FROM albums
WHERE NOT EXISTS (SELECT 1 FROM items WHERE items.album_id = albums.id);
```

**Note**: Paths are stored as BLOBs (bytes) in the DB, not TEXT. When querying from Python:
```python
raw = row[0]
if isinstance(raw, bytes):
    raw = raw.decode("utf-8", errors="replace")
```

## MusicBrainz Mirror

The dedicated MusicBrainz guest serves the local mirror at
`192.168.1.43:5200`. Beets is configured to use it instead of the public MB
API.

- **Web UI**: `http://192.168.1.43:5200`
- **API**: `http://192.168.1.43:5200/ws/2/`
- **Replication**: Daily from upstream MetaBrainz at 03:00
- **Rate limit**: 100 req/s (vs 1 req/s on public API)

### API Examples

```bash
# Search for a release
curl -s "http://192.168.1.43:5200/ws/2/release?query=artist:Artist+AND+release:Album&fmt=json"

# Get release with tracks
curl -s "http://192.168.1.43:5200/ws/2/release/MBID?inc=recordings+media&fmt=json"

# Get all releases in a release group
curl -s "http://192.168.1.43:5200/ws/2/release-group/RGID?inc=releases&fmt=json"
```

**Newly seeded releases**: If you seed a release on upstream musicbrainz.org, it won't appear in the local mirror until the next daily replication. Use `--upstream` flag on the harness to query upstream directly for fresh seeds.

## Retagging, moving, and catalog-only removal

These are librarian decisions, not acquisition-history rewrites. Stop the
importer, resolve and inspect the exact Beets album primary key, back up the
catalog, and use the plain-`beet` exact-ID forms above. A release-identity retag
may make the old requested pressing render as Captured plus Missing and the new
held identity as Untracked; that is truthful. Do not merge the pressings in
Cratedigger or change the old request's durable proof.

For a release-identity retag, use the admitted JSON harness—not raw
`beet import`—so the operator selects the exact candidate ID and inspects the
match. With the importer stopped and the exact album path verified:

```bash
printf '{"action":"apply","candidate_id":"NEW-MBID"}\n{"action":"merge"}\n' | \
  ./harness/run_beets_harness.sh \
    --search-id "NEW-MBID" --noincremental "/exact/current/album/path"
```

For a known metadata-field edit, use exact-ID `beet modify -a -M -W` so the
initial edit neither moves files nor writes tags; write only after inspection.
Preview any resulting path change with
`beet move -p -a 'id:<pk>'` before applying the exact move. For a catalog-only
removal, use `beet remove -a 'id:<pk>'`; never add `-d`. Resume automation only
after the harness/operator command has exited and the standalone checker passes.

## Audio Health & Validation

### Current State (2026-03-24)

A full library health check found:
- **mp3val** fixed 11,268 MP3 header issues (frame sync errors, Xing header mismatches, garbage at EOF)
- **ffmpeg full decode** found 81 MP3s with actual audio corruption across 23 albums
- **5 M4A files** with corrupt AAC frames
- **1 OPUS file** with muxing issues

### Available Tools

| Tool | Format | What it checks | Speed |
|------|--------|---------------|-------|
| `mp3val` | MP3 | Frame headers, Xing headers, stream structure | Fast (header only) |
| `mp3val -f` | MP3 | Same + auto-fix (rewrite headers, trim garbage) | Fast |
| `flac -t -s` | FLAC | CRC-verified full decode (FLAC has built-in checksums) | Fast |
| Cratedigger strict FFmpeg policy (`-max_error_rate 0`, audio-scoped error detection, `-map 0:a`, null output) | All | Complete mapped-audio decode with typed outcomes; positive exit on stable readable bytes is bad audio | Slow (~18 files/s) |

Plain FFmpeg defaults can print recoverable decoder errors and still return
zero, so `ffmpeg -v error -i FILE -f null -` alone is not an integrity proof.
Cratedigger also ignores tags, pictures, chapters, and exit-zero stderr at this
read-only boundary. Kept conversion outputs preserve the tag surface Beets
matches on and strip only the embedded-art surfaces (#863); the discarded V0
probe strips everything; Beets writes canonical tags fresh after matching.

### Validation Script

`tagging-workspace/scripts/audio_health_check.py` in the separate
tagging-workspace repo:
```bash
python3 scripts/audio_health_check.py --ext mp3 --workers 8  # Full MP3 decode, 8 parallel
python3 scripts/audio_health_check.py --ext flac              # FLAC integrity check
python3 scripts/audio_health_check.py                          # All formats
```

### badfiles Plugin

Beets has a built-in `badfiles` plugin that provides:
- `beet bad [QUERY]` — on-demand file corruption check
- `check_on_import: yes` — validate files before importing (interactive prompt: abort/skip/continue)

Currently NOT enabled. The `check_on_import` option triggers interactive prompts that break the JSON harness. See GitHub issue #2 for the plan to integrate audio validation into Cratedigger's post-download pipeline instead.

## Deploying Beets Config Changes

Beets config belongs to the deployment, not this module. Change the owning
immutable config and fixed-schema token delivery, keep all six runtime fields
aligned, restart the guarded Cratedigger applications after config or token
rotation, and run the standalone checker before releasing automation. In the
homelab this is a signed nixosconfig change followed by the normal fleet
deployment; a conventional service or container owes the equivalent atomic
config replacement, readiness, restart, and checker evidence.

```bash
# Verify after deploy
ssh doc2 'cratedigger-check-beets-config --role importer'
ssh doc2 'beet config >/dev/null && echo OK'             # same operator BEETSDIR
ssh doc2 'beet version'                                  # deployment-owned package
```

Never edit the effective config or token include in place. Replace and deploy
them through their owner so restart triggers and readiness edges run. The
module VM asserts that the external configuration is immutable, the runtime
contract is admitted intrinsically at application startup, and importer-only
state write capability remains separate from config storage.

## Troubleshooting

### "0 candidates" for every album
The `musicbrainz` plugin is not loaded. Check that `plugins` string includes `musicbrainz` in the beets config.

### Import writes wrong path structure
The `Library()` constructor needs ALL FOUR args: `dbpath, directory, get_path_formats(), get_replacements()`. Without `path_formats` and `replacements`, it uses the hardcoded default `$artist/$album/$track $title` instead of the user's config. The harness handles this correctly.

### "incremental" skips directories
Beets remembers every directory it's imported from. Use `--noincremental` flag on the harness (sets `config["import"]["incremental"] = False`) to re-process.

### Harness hangs with no output
Usually means beets is waiting for a network request (MB lookup, cover art fetch). Check that:
- MB mirror is reachable: `curl -s http://192.168.1.43:5200/ws/2/release?query=test&fmt=json | head`
- No firewall blocking the application host from the dedicated mirror guest
- Not stuck on chroma fingerprinting (disabled by default, but check `chroma.auto`)

### Files with special characters in paths
**NEVER use bash shell commands** (`ls`, `rm`, `find`, `cd`) on paths containing quotes, ampersands, unicode dashes, or CJK characters. Bash mangles embedded quotes. Always use Python (`os.listdir`, `os.path.exists`, `shutil.rmtree`, `pathlib`).

### "Controller disconnected — aborting"
The harness's stdin closed before it finished reading decisions. This happens when you pipe input but don't provide enough lines for all prompts (e.g., `choose_match` needs one line, then `resolve_duplicate` needs another).

### scrub plugin strips tags from source files
In pretend mode, the harness returns `Action.SKIP` instead of the candidate to prevent beets from calling `apply()`. The old approach (copy=False, move=False, write=False) still let beets write to the DB and run scrub, which corrupted source files.
