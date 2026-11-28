# music.ablz.au — Web UI Primer

## What It Is

A single-page web app for browsing MusicBrainz and adding album releases to the Cratedigger pipeline. It is the operator's album picker and is served at `https://music.ablz.au`.

## Post-U6B target architecture

At U6A this is the required cutover topology, not a claim about the current
live doc2 listener chain. U6B must deploy and prove it before the audit can
describe it as active:

```
Browser → https://music.ablz.au
           → public nginx vhost (localProxy on doc2, DNS/ACME/TLS)
             → 127.0.0.1:8086
               → module-owned nginx authentication gateway
                 → /run/cratedigger-web/web.sock
                   → web/server.py (stdlib http.server, inherited AF_UNIX fd)
                     → PostgreSQL (pipeline DB, nspawn container 10.20.0.11)
                     → SQLite (beets library, /mnt/virtio/cratedigger/beets-db/beets-library.db, read-only)
                     → MusicBrainz API (dedicated mirror, 192.168.1.43:5200)
```

- **No build step, no npm, no framework** — stdlib `http.server`, vanilla JS, single HTML file
- Runs on doc2 as `cratedigger-web` systemd service
- Python env shared with cratedigger (psycopg2, requests, etc.)
- The Python process has no production TCP listener. systemd owns the one Unix
  socket; only nginx and explicitly authorized web access group members can
  connect.

## Authentication and request security

The NixOS module has exactly two current, mutually exclusive web modes:

- **Basic mode** protects the whole site: document, static files, read APIs,
  route discovery, audio, and mutations.
- **Explicit insecure mode** requires `web.enableInsecure = true`. It removes
  only the Basic challenge, logs
  `Authentication is disabled for this Cratedigger instance.` at `CRITICAL` on
  every start, and renders the same text as a persistent footer.

Missing or conflicting mode configuration fails closed. The only anonymous
exception in Basic mode is exact `GET` or `HEAD` `/healthz` with no query. It
returns a bare `204` and reads no database, cache, mirror, Beets, collection,
route, version, or configuration state. Wrong-host, query-bearing,
non-canonical, and other method/path requests do not inherit the exception.

Authentication stays at the nginx gateway. It strips the browser's
`Authorization`, cookies, tokens, connection/framing headers, forwarded
identity, roles/groups, and any client-supplied internal request marker.
`web/server.py` receives only a gateway-written `browser` channel plus the
small reviewed header set; it never sees or verifies the Basic username or
password.

The UI is same-origin only. Wildcard CORS is absent, documents deny framing,
and resources carry a same-origin policy. Every unsafe browser request must
carry at least one valid `Origin` or `Referer`; every supplied signal must
match the configured canonical `https://<web.hostName>` origin before the body
or route is touched. Destructive confirmation words remain intent checks, not
authentication.

Installations choose exactly one of three mutually exclusive modes: Basic
authentication, deliberate insecure operation, or `web.externalAuth = true` for
a deployment whose own reverse proxy authorizes every request before forwarding
it. In that third mode Cratedigger performs no authorization and contacts no
authorizer; it stops claiming authentication is absent, and nothing else about
the perimeter changes. See `docs/nixos-module.md` for the deployment contract it
depends on.

## Files

The browse tab's two mirror clients are NOT web files. They sit under
`lib/` because far more than the web server calls them: `pipeline-cli`,
the YouTube ingest worker, the completeness census, and the Replace,
field-resolution and YouTube-album services. (The main pipeline cycle is
not among them — `album_source.py` speaks to the same mirrors through its
own urllib calls against the configured bases.) Issue #1389 moved them
here and Ruff's TID251 ban now refuses a `lib`→`web` import, so the
dependency runs one way only.

| File | Purpose |
|------|---------|
| `web/server.py` | HTTP server, route dispatch tables, and startup: builds one `WebRuntime` and installs it around the serve loop |
| `web/runtime.py` | The frozen `WebRuntime` every route reads through `runtime()` — admitted config, injected handles, per-thread DB handles |
| `lib/mb_api.py` | MusicBrainz mirror client (search, artist discography, releases) |
| `lib/discogs_api.py` | Discogs mirror client (search, artist releases, master pressings) |
| `lib/api_bases.py` | Process-startup wiring for both clients' mirror origins |
| `lib/redis_cache.py` | The Redis client behind the clients' `meta:` metadata namespace and the routes' `web:` invalidation groups (`lib/peer_cache.py` has its own, for a different subject) |
| `web/static_assets.py` | The one rule deciding which URLs serve a file out of `web/`, and the normalization applied before asking it; `web/server.py` and `scripts/web_dev_server.py` both ask it, so the dev server cannot answer a URL production refuses (#1390) |
| `web/index.html` | Frontend HTML shell and inline CSS |
| `web/js/` | Vanilla JavaScript ES modules |
| `web/js/jsconfig.json` | The type-check project: the options `scripts/run_tsc.sh` and an editor both read |
| `web/js/globals.d.ts` | The `window.*` handlers `main.js` installs, declared for the modules that call them |

## Type checking

Every module carries `// @ts-check`, and the canonical suite's `tsc` phase
(`scripts/run_tsc.sh` → `scripts/phase_parsers/tsc.py`) is what makes those
pragmas mean something: issue #1390 found 48 errors across the 31 modules on a
surface no checker had ever run over, burned them down, and left the gate
behind. Run it directly with:

```bash
nix-shell --run "bash scripts/run_tsc.sh"
```

Three things to know when it goes red:

- **A cross-module handler needs a declaration.** `main.js` installs the
  onclick surface with `Object.assign(window, {…})`, which type-checks
  nothing. A module that then *calls* `window.foo()` gets TS2339 until `foo`
  is declared in `web/js/globals.d.ts`, typed as the exported function it
  actually is (`typeof import('./recents.js').loadRecents`). Only handlers
  read from JavaScript are declared there; the rest reach the page through
  `onclick` attribute strings in rendered HTML, which nothing checks.
- **`querySelector`-family results are `Element`.** Reading `.dataset` or
  `.value`, or passing one to an `HTMLElement` parameter, needs the JSDoc
  cast the modules already use — `/** @type {HTMLElement|null} */ (…)`.
  Prefer casting at the query so the whole downstream is typed. Reach for
  `instanceof HTMLElement` only where no `.mjs` suite can reach the line:
  the Node test runner defines no such global (measured on node 24.19.0,
  `typeof HTMLElement` is `undefined`, and `x instanceof undefined` throws
  `TypeError`), so it throws wherever a suite does drive the code. Two
  sites predate the gate and sit in that safe corner — `web/js/main.js:55`
  and `web/js/replace_picker.js:576`, both reading `document.activeElement`
  behind a fetch response no suite drives. tsc accepts the shape, so
  nothing mechanical stops a third; the cast is the default.
- **A stale JSDoc typedef is a documentation bug, not a checker
  complaint.** 14 of the original 48 were fields the server really sends
  (`status` from `web/routes/pipeline_mutations.py`, `started_at` from
  `web/triage_runner.py`, `masterless`/`pairing` from the rendered row's own
  onclick). Fix the typedef against the producer, never by widening to
  `Object`.

`tests/*.mjs` is deliberately outside the project. Measured 2026-09-09, the
same options over the 30 suites report 285 errors, 37 of which are the Node
runtime the suites are written against and tsc cannot see: `node:` module
imports (13), `process` (12) and `setImmediate` (12). Those need
`@types/node`, an npm package, and there is no npm here
(`.claude/rules/web.md`). Strictness is at the tsc default; raising it is
not on anyone's list.

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/healthz` | GET, HEAD | Exact anonymous process liveness only; no query and no dependency or metadata reads |
| `/` | GET | Serves the HTML UI |
| `/api/search?q=...` | GET | Search MB for artists |
| `/api/artist/<mbid>` | GET | Artist's normalized work catalogue plus an empty `ungrouped_releases` bucket; each row carries structural and provenance evidence |
| `/api/browse/resolve?source=...&id=...&kind=...` | GET | Resolve a pasted release/master/group ID to an artist target, including explicit `target_identity_kind` (`work` or `release`) |
| `/api/release-group/<mbid>` | GET | All releases for a release group (paginated from MB) |
| `/api/release/<mbid>` | GET | Full release details with tracks |
| `/api/pipeline/add` | POST | Add a release to the pipeline DB `{"mb_release_id": "..."}` or `{"discogs_release_id": "..."}` |
| `/api/pipeline/status` | GET | Pipeline DB status counts + wanted list |
| `/api/pipeline/acquisition` | GET | Combined active downloading/processing requests plus active YouTube rescue rows; each processing request names its exact owner |
| `/api/pipeline/downloading` | GET | Transfer-owner-only downloading requests; processing is deliberately excluded |
| `/api/pipeline/<id>` | GET | Single request details |
| `/api/pipeline/force-import` | POST | Queue force-import for a rejected download `{"download_log_id": N}`; returns `202` + job id |
| `/api/youtube-album` | POST | Resolve an MB/Discogs release or group to the cache-writing YouTube Music matrix; body `{"identifier": "...", "refresh": false}` |
| `/api/wrong-matches` | GET | Group rejected downloads by release for triage; held upgrades come back separately as `held_upgrades` (issue #1445) |
| `/api/other-pressings/<download_log_id>` | GET | Read-only, on-demand check of one attempt against the other releases in its MusicBrainz release group and the release's disc IDs (issue #1445); 200 answer (including a Discogs target, a release gone from MusicBrainz, and a release with no tracks), 404 unknown row, 503 mirror unreachable; `pipeline-cli other-pressings` relays it |
| `/api/wrong-matches/explorer` | GET | List files for one wrong-match candidate, including extracted tags and audio-preview URLs |
| `/api/wrong-matches/audio` | GET | Stream an individual wrong-match audio file with byte-range support |
| `/api/wrong-matches/converge` | POST | Queue every wrong-match candidate within a release's loosen threshold and delete the rest; never touches a held upgrade (`held_upgrades` count, `ordinary_group_empty`) |
| `/api/wrong-matches/triage` | POST | Evidence-only full-queue Wrong Matches cleanup; requires `{"confirm_all_wrong_matches": true}` |
| `/api/wrong-matches/triage/status` | GET | Poll the background sweep's state (`idle`/`running`/`completed`/`cancelled`/`failed`) and summary |
| `/api/wrong-matches/triage/cancel` | POST | Request cancellation of the in-flight sweep, if any; never 409 — same route the CLI's `Ctrl-C` handler and the UI's Stop button both use (#1083). Optional `{"arm_pending": true}` (#1106) arms a sticky pre-cancel for the next sweep start admitted within a short window; only the CLI's `Ctrl-C` handler sends it — the UI's Stop button and the standalone `wrong-match-triage-cancel` command stay unarmed |
| `/api/import-preview` | POST | Strict path-free preview: nested typed `values` or a positive `download_log_id`. `pipeline-cli import-preview --download-log-id` relays this route (its `failed_path` is under the private processing tree, #1063); the CLI-only `--path` mode keeps the explicit-path inspector off the HTTP surface (CD-SEC-03). |
| `/api/import-jobs` | GET | List recent import queue jobs |
| `/api/import-jobs/timeline` | GET | List active queued/running/recovery-required import jobs in importer order, with server-classified display fields |
| `/api/import-jobs/<id>` | GET | Poll a single import queue job |
| `/api/import-jobs/<id>/recovery` | GET | Inspect read-only exact-owner recovery evidence, liveness, and cleanup progress for any import job; historical `recovery_required` rows remain readable |
| `/api/library/artist?name=...` | GET | Exact live Beets albums plus independent acquisition-history, evidence, and request facts; a failed Beets read is an HTTP error, never an empty Library |
| `/api/triage/list?filter=converged` | GET | Request-locally paged provisional-lossless convergence cohort with atomic-peer, snapshot, codec, raw-cliff range/spread, and rounded-band facts |
| `/api/triage/<id>/stop-converged-search` | POST | Explicit reversible search stop, guarded by `confirm: "STOP"` and the current opaque signal token |
| `/api/audit/world` | GET | Grouped read-only A/B/C ownership report with completeness and Bucket-A integrity status; unexpected defects return HTTP 503 |
| `/api/discogs/search?q=...` | GET | Search Discogs mirror (artist or release mode via `type=` param) |
| `/api/discogs/artist/<id>` | GET | Artist's normalized catalogue identities, including exact masterless releases (via mirror `/masters/all` + `/appearances`) |
| `/api/discogs/master/<id>` | GET | All pressings within a Discogs master release |
| `/api/discogs/release/<id>` | GET | Full Discogs release details with tracks |

## Frontend Features

- **Convergence prompt (#978)** — Recents renders one prominent prompt on the
  newest visible history row for each signalled request; older attempts do not
  repeat it. A compact Library or exact-pressing row carries only the distinct
  `search converged` badge; the expanded Library detail owns the one full
  prompt/action and suppresses generic status, quality, and intent controls
  beside it. Copy shows codec diversity and the raw cliff range/spread, names
  the rounded value as a shared band, and calls the holding provisional—not
  proof. The inter-candidate threshold requires at least five qualifying
  observations from at least five distinct structured peer identities. The
  action is **Stop searching**, never Accept. While submitting it is
  single-flight; stale responses remove and refresh the originating surface,
  while network/server failures restore the action. After success the request
  is `unsearchable`, provisional evidence remains unchanged, and Resume reopens
  the forever cadence.

- **Source toggle** — a labelled **Source** MB / Discogs switch in the browse tab
  header. Both sources contribute to one semantic catalogue. For an associated
  row, the selected source authors the exact expansion/action identity; the UI
  never substitutes the counterpart pressing or copies its ownership/request
  state onto the selected identity. The hint line states this action contract.
- **Search** — debounced text search returns artists (or releases in album
  mode); the explicit **ID/URL** mode accepts canonical MusicBrainz and Discogs
  release, release-group, and master URLs as well as bare release identifiers.
- **Unified artist page (#575 PR4)** — one scrolling page (the old
  Discography / Analysis / Library / Compare sub-tabs are gone) with the simple
  top-level model: **In library / In flight / Missing / Other releases**.
  Albums open inside In library and Missing; EPs, Singles, Compilations, Live,
  and every type inside the collapsed Other releases area start closed.
  Appearance provenance comes from each source rather than title heuristics:
  MusicBrainz release groups discovered through the `track_artist` release
  browse and Discogs rows from `/artists/<id>/appearances` are kept out of
  mainline Albums even when they are VA compilations. The MusicBrainz adapter
  unions status evidence per release group across both direct-artist and
  `track_artist` release browses: `Official` becomes `ordinary`, `Promotion`
  becomes `promo`, and `Bootleg` becomes `unofficial`. Null or unsupported
  statuses remain unknown (`provenance: []`); absence from a direct-official
  query is never treated as proof that a work is unofficial. Ownership matching uses
  exact ID evidence only: MusicBrainz work rows match `mb_releasegroupid`,
  while an ungrouped Discogs release may match its exact release ID. Titles
  never establish ownership and a Discogs master never inherits ownership
  from one of its child pressings. The artist page's broader Missing catalogue
  section = ordinary own-work
  release groups the beets library doesn't hold; In flight =
  requests currently `downloading` or processor-owned `processing`. `wanted`
  is ambient after the full-library
  backfill and stays a badge; `unsearchable` is a stopped request, not active
  work. Appearances, promo-only,
  unofficial-only, and unknown-provenance rows all remain visible inside Other
  releases; pairing and master topology are internal diagnostic facts, not page
  taxonomy. Two slow feeds decorate the page after the fast render:
  `/api/artist/compare` completes the one cross-source catalogue (silently
  skipped on hosts without the Discogs mirror) while retaining already-loaded
  expansions by exact source/kind/id. Unmatched works from the non-selected
  source remain musically visible inside Other releases so the selected
  source's Missing counts stay work-scale, and
  `/api/artist/<id>/disambiguate` adds
  unique-track / covered-by chips to rows plus colour-dot recordings
  breakdowns inside expanded release groups (MB artists only). Expanding an
  in-library pressing's detail offers a lazy **Library detail** panel (path,
  download history, status / min-bitrate / intent controls) fetched from
  `/api/beets/album/<id>`. That catalogue section is distinct from the
  per-release **Missing** badge, which means one exact captured pressing is not
  currently held.
  Cross-source pairing is conservative: normalized titles and appearance
  provenance must agree; two known provenance sets must overlap while unknown
  evidence is not treated as a conflict; known Album/EP/Single sets must
  overlap; exact years
  may pair when a type is genuinely unknown; and an adjacent-year discrepancy
  pairs only with positive type overlap. Discogs structural evidence comes
  from the mirror's master-wide `primary_types`, never its representative
  pressing's legacy scalar `type`; `format_qualifiers` supplies compilation,
  live, remix, DJ-mix, and demo grouping. This preserves the Beatles' distinct
  *Twist and Shout* Album/EP/Single works while pairing *The Pointless Gift*
  despite MB (2000) and Discogs (2001) date disagreement. Reissues and
  remasters remain child pressings inside their existing MB release group or
  Discogs master. A masterless Discogs release may associate with an MB work
  under the same policy, but remains `identity_kind=release` and expands or
  acts only on its exact Discogs release ID. On the opposite-source view an
  exactly owned counterpart is labelled **other edition in library** rather
  than turning the selected pressing into an in-library match. Unmatched
  masterless releases remain exact, reachable action targets inside the one
  collapsed Other releases area; they never inflate work-level Missing/type
  counts. Pair display classification treats positive MB release-group primary
  or secondary type evidence as the authoritative work classification, so a
  Discogs edition's format qualifier cannot turn a known MB Album into a
  Compilation. Discogs structural and qualifier evidence is used only when the
  MB work is genuinely unclassified. Each selected source field remains exact.
  The pure metadata fill uses the mirror's bulk artist endpoint and is
  single-flight per cache key inside the threaded web process, so concurrent
  cold requests share one MB/Discogs/merge pass while every caller still gets
  an isolated copy for its live library and pipeline overlays.
  Pipeline badges use exact `(source, identity kind, id)` keys. A Discogs
  request's persisted `mb_release_group_id` is its exact master identity, so
  that master receives the badge; a numerically equal leaf release does not.
  Expansion DOM IDs and search-target selectors use the same source/kind
  namespace, allowing master 122 and release 122 to coexist and dispatch to
  `/api/discogs/master/122` and `/api/discogs/release/122` respectively.
  Search-by-ID consumes the resolver's explicit `target_identity_kind`; it
  never infers masterlessness from `expand_id == leaf_id`, because a grouped
  Discogs release may legitimately have the same numeric ID as its master.
- **Release editions** — when you expand a release group, shows all editions sorted by date
  - Official releases first, bootleg/promo collapsed — EXCEPT pressings that
    are in the library or have a pipeline request, which are always hoisted
    into the visible list with a `promo`/`bootleg` provenance chip
    (`splitPressings` in `web/js/discography.js`; an owned pressing is never
    hidden, whatever its status)
  - The artist page opens only Albums inside In library/Missing. Other releases
    and all of its musical type buckets stay collapsed even when a row is
    exactly owned or requested.
  - The shared renderer presents four independent fact families. Current
    presence comes from a successful exact-identity Beets read (`in library`
    plus current quality). Acquisition history is **Captured** when a durable
    successful download/import witness exists, with only the accepted current
    `imported` legacy fallback. **Missing** means Captured but not currently
    held. **Untracked** means currently held with no exact pipeline request.
    **Replaced** exposes a frozen superseded request independently from all
    three facts. Wanted, Downloading, Processing, and Unsearchable remain
    acquisition-lifecycle badges; Captured replaces the redundant Imported
    pill. Tracking is the independent Untracked fact.
  - Linked evidence adds **Verified Lossless** when the acquired source proof
    is terminal, or `provisional` for an unverified lossless-source conversion
    still hunting a verified copy. Retags, path changes, fingerprint drift,
    and disappearance or deletion of the library holding do not erase carried
    proof or Captured history while the request survives. Deleting the pipeline
    request removes that request-owned projection and its cascaded witnesses.
    There is no
    identity-drift, sibling-inference, or “Holding unknown” badge: a sibling
    retag truthfully renders the old request Captured plus Missing and the new
    exact held identity Untracked.
  - A failed Beets read logs loudly and returns an HTTP/API error without
    changing request state. It never fabricates Missing or Untracked badges.
  - Click release metadata to open MB release page in new tab
- **Add button** — adds release to pipeline DB (same logic as `pipeline-cli add`)
- **Pipeline tab** — operational Dashboard + Long Tail views. The old global
  request Queue subview was removed in #575 PR5: request state and actions live
  on Browse's unified artist/release rows, while diagnostic API/CLI routes
  remain available.
- **Dashboard Disk Coverage drift panel — "Follow MB merge" button (#1089)** —
  each `imported` row that is not uniquely present in Beets (`imported` on
  the pipeline ledger, but the strict exact identity resolves as either
  `missing` or `ambiguous` against the current library — a MusicBrainz merge
  is only ONE of several possible causes) shown for an MB-sourced row
  (`source === 'musicbrainz'`, a field
  the dashboard route derives server-side from the VALUE's shape via
  `ReleaseIdentity.from_strict_fields` — the SAME strict, conflict-failing
  derivation `MergeRekeyService.rekey_request`'s own admission test uses
  (#1089 N4, review round 4), so the gate never renders a button the
  service would refuse — NEVER from `mb_release_id` column presence:
  production Discogs rows duplicate the numeric id into BOTH
  `mb_release_id` and `discogs_release_id`, so a column-truthiness gate
  would render the button on every one of them; #1089 MAJOR-A, review
  round 3 — Discogs-sourced drift rows still list, just with no action
  this arm has a redirect concept for) gets a button that calls
  `POST /api/pipeline/<id>/merge-rekey` (`MergeRekeyService.rekey_request`;
  CLI counterpart `pipeline-cli merge-rekey`). Request-ledger-only — it
  rekeys `album_requests` (and the request's evidence lineage) onto the
  MusicBrainz survivor, and never mutates Beets. On success the row
  disappears from the drift list on the next render. On refusal the row
  shows the outcome inline: `not_merged` for a request MusicBrainz ANSWERED
  was never actually merged — e.g. request #8792, Slipknot Vol. 3, which
  resolves to two current Beets albums with no MusicBrainz redirect —
  distinct from `mirror_unavailable`, which means no answer was obtained at
  all (unconfigured, or the mirror is unreachable); a down mirror is never
  read as "MusicBrainz confirms this was never merged". `wrong_state`,
  `library_not_at_survivor`, `library_still_at_stored` (Beets has not moved
  off the merged-away id yet — retag the library first),
  `evidence_fingerprint_mismatch` (the survivor adoption could not be
  witnessed against the request's linked current evidence — no linked
  evidence at all, a dangling link, unreadable survivor files, a survivor
  album with zero audio files (vanished or genuinely empty), or a genuine
  content-fingerprint mismatch — an unrelated, pipeline-untracked album can
  otherwise sit at the merged MBID and this action would proof-lock the
  wrong bytes; the operator decides in every case),
  `survivor_collision` (a rival request or a
  colliding evidence fingerprint already occupies the survivor — the
  operator must resolve it directly), `rekey_refused` (the write itself
  refused — a pre-existing queued/running import job says wait for it to
  finish, since nothing raced; any other cause is a genuine race and says
  retry, #1089 MINOR-4, review round 2), or `beets_unavailable` (the Beets
  SQLite authority is transiently unreadable) round out the refusal set.
  Resolution happens only at click time, never during dashboard render.
- **Wrong Matches tab** — the obsolete Complete-folder/manual-import page is gone;
  the tab now opens straight into Wrong Matches. Import actions queue work and
  poll `import_jobs`, so long beets imports do not block the web request.
  A successful queued force-import deletes the reviewed wrong-match source
  (issue #1077, D7 — completing the operator's own explicit action) and
  clears it from the actionable list. A failed force-import on the
  `audio_corrupt` decision also deletes it (D3: bad rips are never
  preserved); every other failure preserves the source and the actionable
  list entry exactly as-is, alongside the failed job/download audit.
- **Recents Acquisition + Imports subviews** — Recents has History,
  Acquisition, and Imports subviews. Acquisition combines downloading and
  processing requests with the separate active YouTube-rescue feed; it does
  not broaden the transfer-owner-only downloading endpoint. A processing row
  links to its recorded owner job, never a latest-job/path inference. Imports
  shows active jobs in beets-import order. The server
  classifies each job into the same `badge` / `badge_class` / `border_color` /
  `summary` display contract as Recents history, while raw preview/import
  states remain visible as forensic metadata.
- **Processing action lock** — every request-shaped payload used by badges and
  actions carries `processing_owner: {job_id, status, preview_status}` or null.
  One presentation table maps that durable owner stage to queued for preview,
  previewing, waiting to import, importing, or historical needs-recovery.
  Historical recovery detail is read-only while startup convergence continues
  automatically. Mutating controls remain focusable with
  `aria-disabled="true"` and a visible
  `aria-describedby` explanation; pointer, Enter, and Space do nothing. A
  typed stale-click conflict locks immediately, announces through `aria-live`,
  and refetches only that request while preserving tab/filter/expansion,
  scroll, and focus. A failed refetch keeps the lock and exposes an accessible
  retry.
- **Proof-gate verdict rows (issue #829 Phase 5 PR4)** — the expanded
  download-history card carries a `Proof gate` row with ONE statement about
  what the proof legs found (`Transcode detected: in-window spectral cliff`,
  `No ultrasonic content — not spectrally provable`, `No evidence of lossy
  origin from the tests that ran`) and a `Verified lossless` row naming the
  model that minted the proof (`proved by cliff/grade + ultrasonic legs`).
  Neither row appears when no leg could adjudicate — "nothing was found" and
  "nothing was looked for" are different facts. The Spectral row remains the
  measurement the finding came from, not a second verdict; on a codec whose
  spectral evidence cannot support a transcode accusation (AAC, Opus,
  HE-AAC) the grade chip keeps the measured grade but drops the accusing
  colour and reads `· audit-only` — or `· codec unresolved` when no codec
  family could be resolved at all, because "native encoder rolloff" is a
  claim about a codec and there is none to make it about. The flag reaches
  the Recents strip and the download-history card only; the request-detail
  Quality header, the Wrong Matches badges and the long-tail worklist chip
  still render the raw grade (named in `docs/quality-verification.md`
  § "Which surfaces carry the audit-only flag"). The forensics toggle gains
  `If stage 1 had deferred` (PR2d's Stage-2 counterfactual, worded exactly
  as `pipeline-cli quality` prints it) and `Fired proof legs`. Every string
  is server-owned: `web/classify.py::proof_gate_projection` derives them
  through `lib/quality/verdict_tiers.py`, the same function
  `pipeline-cli quality` calls. Details: `docs/quality-verification.md`
  § "Verdict tiers and their display".
- **Recents evidence schema (#575 PR2)** — History list rows carry a compact
  monospace `IN … HAVE …` evidence strip (measured incoming bitrate/spectral/
  V0 probe vs on-disk at download time); rows with no measurements (download-
  phase failures) show none. Expanded download-history blocks render a fixed
  Source / Spectral / Bitrate / Distance vocabulary (em-dash when unknown, one
  label/value pair per row so columns never shift), with the server-classified
  badge as the header — the same words as the list badges, never the raw
  outcome enum. The verdict (the entry's story) renders first, directly under
  the header and red on failure-family rows, so a rejection whose quality
  evidence all reads positive never buries its reason below the grid (request
  8781: `mbid_missing` under a "transparent vs transparent" comparison). The
  expanded pipeline/Recents detail panel puts Download History above the
  track list for the same reason, shows the newest 10 attempts initially,
  and puts older attempts plus track inventories behind disclosures. Force
  imports show `overridden` in the
  Distance row instead of beets' misleading 0.000. Debug internals (Detail /
  Preview / Reason / Stages) sit behind a collapsed `forensics` toggle per
  attempt. Decision inputs and stored output are separate: the "Compared" row
  renders the persisted decision basis, while the "Output" row renders only
  `materialized_measurement` captured from Beets after import. Explicit targets
  are codec contracts (`OPUS 128 contract`), never measured labels attached to
  a temporary V0 probe. The compact strip likewise distinguishes source,
  target, probe, and output: `IN FLAC → OPUS 128 contract ... actual OPUS avg
  132k (min 102k) ... V0 224k avg`. Historical rows without materialized
  evidence show no inferred output measurement rather than recycling a
  decision-time bitrate.
  Spectral evidence is attempt-local and two-sided. `IN` and `HAVE` are
  authorized independently against their own exact snapshots: complete
  matching evidence with a decision-usable grade is projected without another
  scan, while changed, incomplete, or unusable evidence is measured. `HAVE`
  additionally resolves the exact
  requested release's current Beets files. A current copy proven to be a
  derivative converted from a lossless source uses persisted pre-conversion
  evidence because the derivative's altered spectrum could mislabel the
  source. Both sides show grade plus floor when measured. Historical rows
  remain explicitly unmeasured, or `ungraded` when an old row has only an
  existing floor. A side that was attempted but could not be decoded renders
  `analysis failed`; this is distinct from a legacy row whose analysis was
  never attempted.
  V0 probes render for every candidate — research probes of lossy sources
  qualified "(from lossy)" — matching the Wrong Matches convention. Probe
  averages and minima stay under that V0 label (`V0 171k avg (min 165k)`);
  a temporary probe minimum must never render as a FLAC/source minimum.
  New version-3 rows provide `source_measurement`, `target_quality_contract`,
  `v0_probe`, and `materialized_measurement` directly. Historical v1/v2 rows
  are marked by `legacy_projection_version`; equality-based lineage inference
  is confined to that legacy display path.
- **Failure copy is derived at render time (#868)** — `download_log.error_message`
  and `download_log.transfer_detail` stay raw and audit-faithful; the operator
  sentence is derived from them on every read by `lib/failure_presentation.py`,
  which `web/classify.py` and `pipeline-cli show` both wrap, so the two
  surfaces cannot drift. Nothing is written, so improving the wording improves
  every historical row instead of only new ones. Peer-supplied per-file text is
  classified into four families — refusal before transfer, transport/connection
  failure, peer-side file problem, and local storage failure — by an ordered
  prefix table over the messages Soulseek peers actually send; unrecognised
  text is quoted verbatim (bounded, whitespace-collapsed, truncated) rather
  than diagnosed. Identical reasons are grouped, and a group owned by one peer
  is attributed to that peer in the sentence. **Local storage failures are
  never attributed to a peer**: slskd failing to write to our share is our
  fault, needs a different operator response, and carries the `Storage error`
  label instead of `Peer message`. The card's `Peer message` row is the bounded
  projection of that raw text (`transfer_message` / `transfer_message_label` on
  the payload) — `transfer_detail` itself remains log-only by contract, so
  without that row humanizing the verdict would delete the peer's own words
  from the UI. The label names the owner of that text: `Peer message`,
  `Storage error` when every failure was slskd writing to our own share, and
  `Transfer state` when the evidence is an slskd terminal state token
  (`Completed, Errored`) rather than peer speech — a state machine is not a
  peer talking, and the verdict qualifies such quotes as `slskd state "…"`.
  The forensics `Detail` row is labelled by the server too: since #868's
  evidence work `beets_detail` can hold a machine reason code, which renders
  as `Reason code` rather than being captioned as beets prose.
  **A Cratedigger decision never suppresses the cause**: our own
  headline (we stopped retrying; the peer never started) leads the sentence
  but the dominant evidence family is always appended — `Gave up on
  "05 Seventeen.flac" after 5 failed attempts — local storage error writing
  1 file`. Live-data review of 400 rows found the earlier ranking hiding
  storage in 10 of its 14 occurrences, which reads as a flaky peer and sends
  the operator to retry the peer instead of the mount. Cratedigger's own
  messages are humanized on the same seam:
  retry-limit give-ups name the file's basename instead of dumping a peer's
  absolute path, stall/queue timeouts read as durations instead of config
  tokens, and materialize/abandon rows drop the wrong `Import error:` label.
  Materialize failures render PR1's persisted reason (`download_log.beets_detail`),
  keeping storage errnos and containment refusals in separate vocabularies;
  historical rows without a reason degrade to the generic staging sentence.
- **Rejection copy is minted only for decision names a producer emits
  (#882)** — every decision-name literal `web/classify.py` matches is a claim
  about what some producer writes, so each is traced to the production file
  that SPELLS it (parsed, not grepped: a mention in a comment or docstring is
  not a spelling), and an unhandled name is humanized to words rather than
  acquiring an invented sentence. That is now the module's ONE fallback
  doctrine — `_rejection_verdict` used to dump the raw machine token while its
  sibling `_wrong_match_action_label` humanized, so 123 live rows read as
  `extra_tracks` / `import_failed` / `strong_match`. `extra_tracks` and
  `import_failed` — and five more producible names — earned real copy in the
  #888 PR4 bullet below; humanized words remain the fallback for a name the
  module says nothing about, which after that PR is `strong_match` (5 live
  rendered rows).
  `tests/test_classify_producer_audit.py`
  derives the match targets from the module itself (inline comparison grammar,
  literal containers at ANY scope, and module-level tables) and fails closed on
  an unregistered one; a literal a past revision emitted and live rows still
  carry is registered as historical with structured evidence — source
  expression, row count, last-seen date — so a reviewer has one falsifiable
  query.
  The audit's first run convicted `no_candidates`: fluent copy ("No
  MusicBrainz match found") behind a scenario nothing has ever written, while
  the real producing literal `mbid_not_found` fell through to the raw token.
  `lib/beets.py` writes that from `if not result.mbid_found`, whether or not
  the candidate set was empty, and the two cases send the operator to
  different places — so the copy splits on the persisted `candidates` list:
  32 live rows with a populated set read "Requested release ID not among the
  match candidates" (a pressing mismatch), 18 with an empty one read "Beets
  returned no match candidates for the requested release ID". The empty arm
  names the LOOKUP, not the folder, and asserts no mechanism: `lib/beets.py`
  always passes `--search-id`, so beets' `tag_album` takes its `if
  search_ids:` branch and derives candidates from `albums_for_ids` alone —
  the folder cannot decide whether a candidate exists, and every one of the
  13 requests behind those 18 rows has sibling attempts on the same release
  ID that did return candidates. It says "Beets" rather than "MusicBrainz"
  because two of the 18 requested Discogs release IDs.
  The empty arm requires positive proof beets actually ran — the `items` and
  `recommendation` its `choose_match` handler writes — because a synthesized
  rejection stub carries an empty `candidates` list by default: of every live
  row with a zero-candidate validation blob, only 18 carry both signals and
  911 carry neither. A row without that proof falls back to the general
  sentence, which is the weaker claim and holds of an empty candidate set
  either way.
  The paired generated properties additionally hold every rendered decision
  claim — verdict and collapsed summary alike — against what the importer
  really does with that decision (`dispatch_action`, `decision_denylists`), so
  a proof lock cannot claim the search continues and a no-denylist reject
  cannot claim the source was banned.
- **A run that reviewed no match names itself (#888)** — when
  `beets_validate` returns without a decoded `choose_match`, the result used
  to leave `scenario`, `detail` and `error` all NULL, so the card read the
  bare word "Rejected" and nothing else. 276 live rows across 215 requests
  (2026-04-19 → 2026-07-21, 254 of them in the 2026-06-28/29 beets 2.12
  window) landed there, and 181 were later re-previewed as importable.
  `lib/beets.py` now names the run and persists a `harness_session` audit —
  the harness message types it saw, whether a `session_end` was announced,
  and the bounded TAIL of the harness's stderr.
  **Two names, split on whether an error was recorded**, which is the same
  discriminator the #888 RCA used. A clean run that offered nothing is
  `no_choose_match` → "Beets ended without offering a match to review". A
  run that recorded an error first — harness would not start, strict wire
  decode refused a `choose_match`, read loop raised, 120s timeout — is
  `validation_error` → "Validation failed before a match could be
  reviewed: `<the recorded error>`". Merging them would be a fabricated
  cause: in the strict-decode world beets DID offer a match and Cratedigger
  declined to decode it, and `harness_session.message_types` says
  `choose_match` in the same row. Its mass trigger is a beets version bump
  changing a field type — precisely the 2026-06-28/29 shape this copy exists
  to explain.
  Both sentences name the OBSERVATION only and never a cause, and the clause
  Cratedigger composes for `beets_detail` is the first `;`-separated segment
  so wire-controlled text can never be read as our assertion. Neither
  scenario is added to `WRONG_MATCH_EXCLUDED_REJECTION_SCENARIOS`, so the
  download lands in the same `wrong_matches/` tree and stays on the same
  operator worklist an unnamed `NULL` scenario always did — naming changes
  copy and audit, not routing.
- **The remaining producible rejections say what their producer knows
  (#888 PR4)** — seven scenarios a producer really writes still fell through
  to the humanized-token fallback, so 148 live rows read "extra tracks" /
  "import failed" / "untracked audio": words, not an explanation. Each now
  carries a sentence claiming exactly what the site that writes the scenario
  records, and no more.
  - `extra_tracks` (45 rows) → "Requested release has *N* track(s) with no
    matching local file". `lib/beets.py` writes it from inside the branch
    that FOUND the requested release, so the pressing is right and part of
    it has no local audio. *N* is read from the producer's own
    `extra_tracks` array on the `is_target` candidate — the array it counts
    for its own `detail` — never parsed out of the sentence, and a row
    without that array renders no number at all. It says nothing about WHY
    (partial download, incomplete rip and a different track layout are all
    consistent) and nothing about the match distance, which this branch
    pre-empts.
  - `import_failed` (47) → "Import failed: `<recorded reason>`", degrading to
    "Import did not leave beets in the expected state". Five
    `harness/import_one.py` sites share the decision and differ only in the
    reason each records, so the reason is the discriminator and is passed
    through bounded.
  - `crash` (11) → "Import crashed: `<recorded reason>`". The importer's
    top-level exception envelope records `Type: message` and nothing else;
    the live pair are a `UnicodeDecodeError` on beets output and a missing
    `beet` binary.
  - `mbid_missing` (10) → "Requested release ID was not among the import
    candidates; nothing was applied". `run_import` returns rc 4 from ONE
    place, so the decision name already fixes the reason and the sentence
    states it instead of quoting the uninformative "Harness returned rc=4"
    all 10 rows carry. It is the import-time twin of the validation-time
    `mbid_not_found`; naming each candidate SET is what keeps them apart.
  - `quality_evidence_action_failed` (2) → "Quality-evidence action failed
    before beets ran: `<recorded reason>`". Both producer sites exit before
    `run_import`, so "before beets ran" is structural, not inferred.
  - `untracked_audio` (14) → "Import folder does not match the selected
    audio manifest". Deliberately NOT "contains extra audio", true though
    that is of every live row: `check_audio_manifest` reports extra AND
    missing audio and both guards label either one `untracked_audio`.
  - `exception` (19) → "Auto-import raised an unhandled exception; the
    traceback is in the service log". `lib/dispatch/core.py` calls
    `logger.exception` and then persists only the words "exception" and
    "unhandled exception in auto-import", so quoting the row would hand the
    operator their own token back.

  Whether a branch quotes is DERIVED in
  `tests/test_classify_producer_audit_generated.py` by rendering each
  scenario with and without a recorded diagnostic, and the derived set is
  pinned; the paired properties hold the rendered count to the producer's
  count, require a quoting branch to carry the producer's text verbatim and
  to invent none when the row is silent, and require a non-quoting branch to
  stay invariant under the diagnostic. Measured against the live corpus
  (Rule D, 36,323 rows): 148 changed rows, every one in `verdict` +
  `summary`, each token moving exactly its own rows.
- **Track-length warning chip (issue #1178, post-correction)** — a
  render-time-only fact, never a pipeline decision. `web/classify.py`'s
  `_track_length_warning` reads the ALREADY-PERSISTED `validation_result`
  candidate mapping on an imported row (`outcome == "success"` only) and
  surfaces a warning when the worst per-track `|file − declared|` deviation,
  on the SELECTED (`is_target`) candidate's own mapping only, exceeds
  `TRACK_LENGTH_WARNING_BOUND_SECONDS` (60s) — a pair missing either length
  (a CD pregap hidden track, most commonly) is skipped, and a non-target
  sibling candidate's own mismatch (a different pressing beets also
  considered) never leaks into the warning even when far more extreme (live
  evidence this is load-bearing: ignoring `is_target` entirely flags 146
  historical rows instead of the true 124). A pair whose track carries
  `discogs_indexed_component_count > 1` (a coalesced Discogs composite,
  issue #1183) is also skipped regardless of deviation — that acceptance is
  deliberately unbounded above, so a legitimately coalesced file overshooting
  its declared summed program is not a mismatch; a missing key (every row
  predating the field) means 1 (issue #1196 item 3). Nothing is denylisted, no
  scenario is renamed, no folder moves; the operator judges (Replace / Bad
  Rip / leave as-is) via the existing lanes. This replaced a validation-time
  REJECT design: independent review found that magnitude could not separate
  #1178's own defect from the legitimate hidden-track/appended-medley
  population (85% of the historical >60s cohort is a single-pair deviation
  on an otherwise-correct rip), and every reject would have permanently
  denylisted contributing peers offering correct rips. Because the
  derivation is render-time, it is retroactive — every accepted import in
  the corpus is re-evaluated on the next page load, not just future ones.
  Issue #1445 item 1 replaced the single worst-pair sentence with a named
  SHAPE, classified by the pure `lib/track_length_shape.py` (no web
  imports, reusable by later census/guard work). The bound and tolerances
  live there: a pair is "off" above 60s, two lengths within 2s are the same
  audio. Rules, first match wins:
  `tracks_in_wrong_slots` (every track more than 10s off has another
  track's listed length, one-to-one — Kurt Vile, download_log 24179),
  `tracks_split_differently` (adjacent tracks on one disc add up to about
  the listed total, or one off track plus an in-bound neighbour that absorbs
  it, each neighbour absorbing at most one track — Genesis 15039,
  Chumbawamba 35012), then one off track by position and direction
  (`single_track_disc` for the only track of one disc on a multi-disc
  release, `hidden_track_in_file` for a long last track,
  `end_of_last_track_missing` for a short one, `one_track_longer`,
  `one_track_shorter`), else `several_tracks_differ` (counted against the
  tracks that had both lengths). A non-finite length counts as unknown. Each shape carries a
  short chip label (`hidden track?`, `wrong order?`, ...), a plain sentence
  with m:ss times, and the tracks it is about. Shapes whose lengths say the
  audio is all there (split differently, hidden track, a one-track disc
  running long) render calmer (`badge-muted`) than the ones that need a look (`badge-warn`).
  Surfaced as `ClassifiedEntry.track_length_warning` (the sentence),
  `track_length_shape`, `track_length_label`, `track_length_badge_class` and
  `track_length_slots`; both the Recents-log route and the pipeline-detail
  history route carry them — the latter via its own
  `DownloadHistoryViewRow` Struct, a SEPARATE reader of the same
  classification that must declare every field it forwards. Rendered in two
  places: `web/js/recents.js` as a chip next to the main badge (label as
  text, sentence in the hover title), and `web/js/history.js`'s detail grid
  as a labelled "Track length" row with the sentence and one line per
  track, so the explanation is visible without hovering.
- **Held upgrades** (issue #1445 item 3) — when the automatic upgrade guard
  keeps an installed copy because a new copy's track lengths disagree with
  it, the new copy appears in a "Held upgrades" section at the top of the
  Wrong Matches tab, above and apart from the ordinary groups and hidden
  when empty. Copies are grouped under one heading per album; each card shows
  the plain-English reason, a Track / Release lists / Current copy / New copy
  table (m:ss, differing tracks highlighted), the peer and time, a line when
  the last try to use the new copy failed, and two buttons: **Use new copy**
  (the existing force import) and **Keep current copy** (the existing
  wrong-match delete; that peer stays skipped for this album). Each asks once
  more inline ("Yes, replace my current copy" / "Yes, delete the new copy",
  with Cancel) before acting. The summary line counts held copies. The table
  scrolls inside its own box and the buttons wrap at phone width. Recents and
  History show the attempt with an "Upgrade held" badge, the sentence in
  amber, and the same table.
- **Import as its own release** — a button on each actionable Wrong Matches
  candidate (`web/js/own_release.js`), for a candidate that is really a
  sister pressing when the operator wants a good copy more than a particular
  pressing. Clicking runs the other-pressings check and offers the pressings
  the files fit (`matching_pressings`, then `same_listing_pressings`) as
  radio choices, plus a box for any pasted MB or Discogs release id; one
  inline "Yes, import as this release" posts `POST
  /api/pipeline/<id>/replace` with the chosen target,
  `adopt_download_log_id` and `displace_after_import: true`. The request
  moves to that release, this candidate is force-imported there, and the
  current copy is removed only after that import completes (the importer's
  `displacement` receipt), and the old request goes with it; a failed import
  leaves both. The album's other
  waiting candidates are deleted at once, as with any Replace. The panel
  says all of that before the confirm.
- **Check other pressings** (issue #1445) — a button beside the track-length
  lines of any History row that has a track-length shape, and on each Held
  upgrades card (for the new copy). Clicking runs the read-only check in
  `lib/other_pressing_check.py` through `GET /api/other-pressings/<id>`; it
  never runs at render time and writes nothing. The answer appears inline
  and claims no more than the lengths show. It first says whether the files
  fit the release's own listing (every track within 2s). A listed length
  the release leaves blank falls back to the recording's, as Beets does,
  and the sentence then says for which tracks the recording's length was
  used; a pregap hidden track counts as track 0, as in Beets. If the files
  fit, other pressings they also fit are reported as having "the same
  listing within two seconds", never as a match. Only when the files do not
  fit the release is a sibling they do fit reported as a matching pressing,
  with where its titles differ (punctuation and case are not differences;
  combining marks are) or that the listings differ only in length. A
  sibling counts only on lengths it gives its own tracks: one that leaves
  some or all track lengths blank, and fits only through its recordings'
  lengths (which every release using those recordings shares), is counted
  in its own sentence as not comparable. Disc IDs are judged twice: the
  release's listed lengths against every attached table of contents (a
  disc vouches for the listing only when it matches it; a blank listed
  length is unknown, not a mismatch), and the files against every attached
  disc (the listing's disc, a different attached disc, or none; 2 to 5s off
  is said as "a few seconds off", more as "does not match"). With no disc
  ID it says only that there is no disc to check against; a digital,
  vinyl, cassette, DVD, Blu-ray or VHS medium is named as one that cannot
  carry a disc ID, any other format (DualDisc, SACD, "Other") gets the
  neutral sentence, and a multi-disc release is described disc by disc. A
  release MusicBrainz lists with no tracks says so. Links go to the
  matching pressings and the release on MusicBrainz. A Discogs release gets
  "not available"; an unreachable or slow mirror (30s budget, a busy mirror
  slot included) gets one plain sentence. `web/js/other_pressings.js` owns
  the control; every sentence is server-owned.
- **Wrong Matches unavailable sources** — a candidate whose folder the server
  could not READ (permissions, I/O — never a folder proven gone) stays in the
  list with a `source unavailable` badge, an amber card, both Force Import and
  Delete disabled, and copy that says the folder has NOT been confirmed
  missing. It is also excluded from Converge's green set. Before issue #1063
  such a row was silently dropped from the payload, hiding the broken world
  from the only surface that could report it. A folder proven absent still
  leaves the list as before.
- **Wrong Matches group Delete All** — like Converge, the group Delete All
  button is gated on what it can actually act on (issue #1086 item 2): it
  relabels `Delete All (X of N)` when some (but not all) candidates in the
  group are unavailable, and disables outright only when the actionable
  count is zero — a partially unavailable group is still the right thing to
  act on, so only a fully dead-end group is blocked before the operator hits
  a truthful 503. A fully available group keeps the plain `Delete All (N)`
  label.
- **Wrong Matches group delete summary** — the delete-group response and
  toast split a candidate the server could not even observe into its own
  `unavailable` count, distinct from both `skipped` and `errors` (issue
  #1086 item 3). Before this fix `OUTCOME_SKIPPED_PATH_UNAVAILABLE` set both
  fields on the same result, so the toast could read `deleted 1 · skipped 1
  · errors 1` for two real outcomes; it now reads `deleted 1 · unavailable
  1`. The unsafe-path refusal (`skipped_unsafe_path`) shares the same
  pre-existing double-counting shape and is fixed the same way, but stays in
  `skipped` rather than joining `unavailable` — that path WAS positively
  observed and refused on containment grounds, unlike a folder the server
  never got to look at.
- **Wrong Matches evidence provenance** — candidate rows keep the downloaded
  source codec, configured target contract, and temporary V0 probe separate.
  A lossless candidate destined for Opus therefore reads `FLAC → OPUS 128
  contract` beside `V0 ≈ 224 kbps`, never `OPUS 128 avg 224k · min 191k`.
  New evidence rows (`quality_lineage_version=3`) use only the explicit
  `target_format`; the old explicit-label fallback is restricted to rows
  marked `quality_lineage_version=1`. The UI never guesses legacy lineage from
  a version-3 storage label.
- **Comparison basis rendering (request 6039)** — rows whose
  `import_result` JSONB carries the persisted `comparison_basis` render the
  decision's own comparison: the verdict line names the deciding metric or
  explicit codec contract,
  values, and ranks ("Upgrade: MP3 avg 196k (good) → avg 288k
  (transparent)"), the strip's IN/HAVE sides show `fmt metric value · rank`,
  and the detail grid gains a "Compared" row (with a verified-lossless-bypass
  note when that changed the outcome). Rows predating the field fall back to
  the legacy min-bitrate labels — the ones that rendered a real avg 196→288
  rank upgrade as "MP3 V2 to MP3 V2". See docs/quality-verification.md
  § "Comparison basis".
- **Current quality labels and ranks** — request-card Quality rows, library
  badges, artist/release/pressing/label overlays, and current Wrong Matches
  summaries use the mean of positive beets track bitrates. The request-6039
  on-disk shape (min 194k, avg 288k, median 320k) therefore renders MP3 V0,
  never the old min-derived MP3 V2. Wire fields keep both meanings explicit:
  `beets_bitrate` / `library_min_bitrate` / `min_bitrate` remain floor and
  control/audit values, while `beets_avg_bitrate` / `library_avg_bitrate` /
  `avg_bitrate` drive current labels and codec-aware rank colour. Legacy
  history rows without `comparison_basis` remain frozen on the old floor
  vocabulary.
- **Wrong Matches Converge** — each release starts with a `180` milli-distance
  loosen threshold. Candidates at or below that threshold turn green; Converge
  queues those folders as force-import jobs and deletes the non-green folders
  in one action, then removes the release row without repainting the whole
  review pane.
- **Wrong Matches explorer** — expanding a candidate now shows the original
  downloaded folder names captured from the Soulseek user, a per-file explorer,
  extracted audio tags, and inline browser playback for supported audio files.
  It walks no-follow descriptors with deterministic bounded traversal and
  visibly labels partial/truncated results; audio streaming validates, ranges,
  and reads the same opened descriptor. **A refused read is labelled
  separately from a truncating limit** (#1063): entries the server was not
  permitted to read are counted and named, and when nothing was readable the
  route answers 200 with `status: "unavailable"` and the panel says the folder
  is unreadable rather than empty — explicitly "this is NOT evidence that the
  folder is empty". The counted/uncounted decision asks
  `lib.fs_authority.errno_proves_absence`, not whether the refusal is
  retryable (#1086) — so a symlink the server refuses to follow, and a socket
  or driverless device node it refuses to open, are counted the same as an
  EACCES/EIO refusal, each with its own honest reason: a containment refusal
  (symlink/socket) reads "refused ... out of the quarantine root", never
  worded like a transient world failure. `web/js/wrong-matches.js` renders both `ok` and
  `unavailable` payloads; a refusal of the WHOLE root (the folder open
  itself, not one entry inside it) also splits into three verdicts, via the
  single `web/wrong_match_file_service.py::_classify_wrong_match_refusal`
  function that both the whole-root open and the single-file stream resolve
  share (issue #1099; before this, every CONTAINMENT refusal, and the
  unclassified residual, of either was reported as 404 "not found" — the
  pre-existing world-failure codes already routed to 503 at both sites):
  - **404** — the name is definitively absent (`missing`/`not_a_directory`).
    This also covers a symlink, socket, FIFO, or plain file used AS the root
    itself: every directory-open primitive this module uses always opens
    with `O_DIRECTORY`, and the kernel answers ENOTDIR (`not_a_directory`,
    an ABSENCE code) rather than a containment errno for any non-directory
    name under `O_DIRECTORY` — there genuinely is no directory at that
    name, so 404 is correct here, not a gap.
  - **422** — a containment DECISION (`path_escape`, `unsafe_symlink`,
    `not_regular_file`, `untrusted_ownership`): the name may well exist, the
    server simply refuses to read it. At this exact whole-root granularity
    only `path_escape` is actually reachable today — from an ordinary,
    unnormalised configured root (`lib.config` never strips or validates
    one) that hands `open_directory_path`'s own `_parts()` check a
    ``""``/``"."``/``".."`` path component, e.g. a TRAILING SLASH (an empty
    final component) but equally a stray `//`, `/./`, or `/../` anywhere in
    the value. `untrusted_ownership` is a real declared `FsAuthorityCode`
    member but is never raised at this granularity:
    `open_configured_quarantine_directory` has no ownership check (only
    `lib.fs_authority._assert_private_parent`, used by the sibling
    private-processing-root open, raises it).
  - **503** — either a genuine, potentially-retryable world failure
    (`open_failed`/`read_failed`/`write_failed`, e.g. EACCES/EIO/ESTALE) or
    an unclassified residual code (`unspecified` — e.g. a `failed_path`
    lexically outside every configured quarantine root). The two share a
    verdict deliberately: an unclassifiable refusal must never make a
    definitive claim of absence or containment.

  The browser's load-failure catch turns each status into its own honest
  lead sentence via the pure `wrongMatchExplorerFailureCopy` function in
  `web/js/util.js` — never "not found" for a 422, and the 503 wording
  deliberately does NOT promise a retry will succeed (the residual code in
  that bucket is a data mismatch, not a disk hiccup); before this fix every
  non-ok status showed the identical generic "Failed to load file explorer."
  **Every listing that recorded a refusal —
  `unavailable`, or a PARTIAL `ok` listing that read some files and was refused
  others — is deliberately NOT cached**, so reopening the panel always
  re-fetches rather than short-circuiting on a stale answer. The Retry
  button follows one doctrine across BOTH the per-entry notice (inside a
  200 payload) and the whole-root load-failure catch: offer Retry only
  where retrying could plausibly change the answer. Per-entry, a
  WORLD-FAILURE refusal (EACCES/EIO/ESTALE/…) carries a Retry — the
  operator is expected to go and fix the permission, and a plain reload
  might just see the fix — while a CONTAINMENT refusal (a symlink, socket,
  FIFO or device node) carries none, since re-fetching the same name
  answers the same refusal every time (#1086). The whole-root catch
  applies the identical rule keyed on STATUS instead of the per-entry
  discriminator: 404/503/an unrecognised status keep the Retry button (a
  genuinely-missing folder can reappear, a world failure can clear, and an
  unrecognised failure shape must not silently strand the operator with no
  way to reload), a 422 offers none — nothing short of the operator
  physically replacing the entry changes a containment decision, and that
  is a filesystem action, not a button click (#1099). A listing that was
  truncated by a LIMIT and
  recorded no refusals stays cached, because retrying hits the same limit;
  one that was both truncated and refused is still evicted, since the
  refusal half is repairable.
- **Replace across pathways (issue #1366)** — the Browse tab already pairs
  an MB release group with a Discogs master (or masterless release) as one
  album through `GET /api/artist/compare`; the inverted Replace button on a
  pressing row now consults that pairing too. Two key sets come from
  `GET /api/pipeline/active-rgs`: the release-group / master ids held by
  non-replaced requests, and the exact release ids of non-replaced
  MASTERLESS Discogs requests (the only group-less rows the compare can
  pair; a legacy MB row with no group is not a key). The button is enabled
  iff either the row's own key or the paired key holds a request
  (`replaceOfferState` in `web/js/replace_offer.js` is the pure decision).
  A disabled button's tooltip says what was checked: a failed key lookup
  ("could not check"), a compare still pending ("the other pathway's
  pairing could not be checked"), no pair found, or a pair with no request
  on either side. Surfaces that never run the compare — Browse search
  results, the Various Artists card — keep the plain pre-#1366 copy and say
  nothing about pairing. The picker fetches candidates from
  both sides (`requests-by-rg` for a group, `requests-by-release` for a
  paired masterless Discogs release), lists paired ones as "on the other
  pathway — paired with …", and a cross-pathway confirm carries an explicit
  note; only that pick posts `cross_pathway: true` to `POST
  /api/pipeline/<id>/replace`, the operator's assertion that the two are the
  same album. Every expansion opened before the late compare render is
  reloaded once the pairing is known, paired or not, so no "pending"
  tooltip outlives the compare. The standard-mode picker (Pipeline tab,
  Wrong Matches, long-tail accept-sibling) still lists the source's own
  group only and posts `cross_pathway: false`.
- **Replace picker distance badge** — each pressing row carries the best
  beets-distance against the request's Wrong Matches folders. When the service
  was refused part of a folder, the response's `partial_read` is set and the
  badge reads `best 0.07 (6/12) · incomplete manifest (…)` in amber, with the
  full refusal text on hover (#1063). A distance is a per-track average, so
  scoring an incomplete manifest as a plain number misinforms the one surface
  where the operator picks a pressing. The parenthetical is a VISIBLE,
  structured qualifier — `may be transient` or `refused: symlink or special
  file`, driven off the wire's `partial_read_is_containment` boolean, never
  parsed from the free-text reason — so the operator does not need to hover
  to learn whether the incompleteness is a retryable world failure or a
  permanent containment decision (#1086). Beets reads audio files by path, so
  `lib/beets_distance.py` closes the matching containment gap with an
  `lstat` guard that refuses every symlink — a loop, a dangling target, or a
  valid target outside the quarantine root — AND every non-regular name (a
  FIFO, socket, or device node; a `*.flac` FIFO with no writer would
  otherwise block `open()` forever, since this module has no `O_NONBLOCK`
  lever) before the path ever reaches beets, the same posture the file
  explorer already held per FILE entry with `O_NOFOLLOW` plus its own
  `S_ISREG` check. A symlinked SUBDIRECTORY gets the equivalent refusal at
  the walk level, not only a symlinked file. This is a per-file/per-entry
  posture only: `compute_beets_distance` still resolves the folder itself
  (`failed_path`) via `observe_directory` → `os.stat`, which follows a
  symlinked parent component and performs no quarantine-root containment
  check on it — a gap that predates this guard and is out of scope here.
- **Wrong Matches cleanup** — the "Cleanup Wrong Matches" action runs over
  the full Wrong Matches queue on a background thread. It consumes existing
  evidence only, deletes force-mode confident cleanup-eligible rejects, and
  leaves would-import, uncertain, missing-evidence, stale-evidence,
  active-job, and missing-path candidates for review. A second "Stop"
  control sits beside it, and is always rendered even when the queue is
  currently empty (issue #1106 review) — a mid-sweep Refresh that drains the
  last visible candidate must not lose the control while a sweep started
  elsewhere is still running against rows this pane no longer shows. Both
  toolbar buttons are looked up by element id at every mutation, never held
  as a node captured at click time, and on EVERY render of the pane (initial
  load, a tab switch back to it, an explicit Refresh, a threshold slider
  re-render) the frontend fetches `GET /api/wrong-matches/triage/status` and
  derives the buttons' state from the server's answer rather than this tab's
  memory of it (issue #1106, closing the #1083 gap where Stop was only ever
  enabled inside the click handler that happened to start the sweep). A
  failed status fetch gets one bounded (~3s) background retry before
  painting a conservative fallback (Cleanup disabled, Stop enabled) instead
  of leaving whatever shape the last successful render painted stranded.
  When the status is `running` — because this tab's own click started it,
  because a mid-sweep Refresh or a page reload just discovered one already
  running, or because it was started from the CLI or another browser tab —
  Cleanup disables, Stop enables, and the tab ATTACHES a poll with no
  confirm dialog, keyed by the sweep's own `started_at` so a second,
  genuinely different sweep discovered while an earlier one's terminal
  handling is still unwinding always gets its own follower rather than
  being silently stranded; that poll runs the exact same terminal handling
  described below as the click path that actually started the sweep.
  Clicking Stop posts `/api/wrong-matches/triage/cancel` with no body — the
  same route the CLI's `Ctrl-C` handler uses, but UNARMED — and
  cancellation lands between rows, never mid-delete, so a row already in
  flight always finishes. An unarmed cancel (the browser's Stop button, and
  the standalone `wrong-match-triage-cancel` command) only ever stops a
  sweep it can see is actually RUNNING; it is a pure no-op with nothing
  running, and never affects a LATER sweep it did not itself observe. Only
  the CLI's own `Ctrl-C` handler sends `{"arm_pending": true}` — it is
  specifically racing its own still-in-flight start POST, so a cancel that
  beats the server's `start()` still needs to stop that exact sweep: it is
  recorded and consumed by the very next start admitted within a short
  window, pre-cancelling it before any row runs (issue #1106). A completed
  sweep shows its summary as an ordinary toast; a stopped one shows a
  distinct `Cleanup stopped — ...` toast reporting exactly what ran before
  the stop, and the pane refreshes either way. A failed Stop request itself
  toasts `Stop request failed` and re-enables the button.
- **Wrong Matches history** — rows evaluated by the cleanup reducer
  (`lib.wrong_match_cleanup_service.cleanup_wrong_match`, individual or bulk)
  render their chip/detail in Recents from
  `download_log.validation_result.wrong_match_triage`, the reducer's ONLY
  writer. Rejection scenarios outside the cleanup-lane-admission allowlist
  (`extra_tracks` / `high_distance` / `mbid_not_found` / `no_choose_match` —
  D6, `docs/rejection-routing.md`) never reach the reducer, so they never get
  this block — they still render, just with no triage chip, which is correct
  for that whole cohort and not a missing-data bug. `recents.js`/`history.js`
  render the `wrong_match_triage_*` fields conditionally on presence.
- **Search-plan inspector** — the 🔍 button `renderSearchPlanButton` injects
  into Browse artist-page release rows (`discography.js`) and Recents rows
  (`recents.js`) opens an inline summary panel (plan status, cursor, cycle,
  last three attempts, Advance / Regenerate); "Open detail →" swaps the Pipeline
  tab for the full detail page and the single Back button restores the
  originating tab, sub-view, and scroll position. `web/js/search_plan.js`
  owns both surfaces; the detail page is one composed entry,
  `renderDetailPage`, over three fetches — the inspection payload, one
  history page, and `GET /api/pipeline/<id>` for the library column. That
  third fetch never breaks the page: a failure renders the column as
  `library state unavailable`, because a search plan is readable whether or
  not Beets is.
- **Search-plan detail page (issue #811)** — sections in order: header
  (Back, title, request-status chip, Refresh / Advance / Regenerate); a meta
  line with plan status, cursor, cycle, attempts-since-created, last search,
  and next eligible time; **Searching for** — the effective tier ladder as
  lit / struck chips (plus an `any` chip bound to catch-all) beside the
  override, bitrate floor and target format, and **In the library now**, the
  compact HAVE strip. That strip's format facts come from the per-request
  route's `beets_tracks` — Beets is the library authority — as the codecs
  present with their counts when an album is mixed, then the lowest bitrate,
  samplerate and non-zero bitdepth across its items, then the track count;
  the request row's own `final_format` is not read (it is null on request
  986 while every Beets item there reads MP3 / 320000 / 48000). The
  spectral grade and verified-lossless flag still come from the request.
  A non-`unique` resolution, or a `unique` one the route sent no
  `beets_tracks` for, renders the state word instead of invented facts;
  **Is the override holding?** — check rows keyed ✓ or !
  on candidates scored outside the scope, grabs by filetype and their last
  outcome, the last found folder with the outcome of the grab it produced,
  and the peers seen; **Plan** — the slot list and the per-slot tallies as
  one table, current slot highlighted; **Attempts** — one line per attempt
  with an Interesting / All toggle (`isInterestingAttempt`) that re-renders
  from the loaded rows without refetching, and a per-row `raw` expander
  holding cycle, peers, fanout, cursor status and the full candidates JSON;
  **Plan health** — one line plus a provenance sentence grouping the
  generator's omitted candidates by reason; and the collapsed pre-rollout
  legacy history, omitted entirely when the request has no legacy rows.
  Facts that are constant or normal stay off the page: the generator id
  appears only as an amber `plan generator out of date` chip when
  `currentness.generator_id_mismatch` is set, and `stale` / `not consumed` /
  a non-`Completed` final state appear as inline chips only when abnormal.
  Per-slot tallies merge onto a slot by the payload's own identity keys,
  `identity.plan_id` and `identity.ordinal` — the pre-#811 renderer read
  `identity.plan_ordinal`, which no producer writes, so every tally showed
  as a dash.

## Dev Server Workflows

`scripts/web_dev_server.py` exists so you can edit local frontend files without
deploying `music.ablz.au`. The important split is:

- `--data live-db` — run local route code against a read-only PostgreSQL
  session and the backend host's filesystem. Supply the metadata mirror bases;
  missing Discogs configuration deliberately makes cross-source routes 503.
- `--data prod-api` — serve local `web/` files while proxying `/api/*` to some
  other read-only backend.

For Wrong Matches, the backend must be able to read the actual rejected folders
from disk. A laptop with only DB access is not enough because the explorer and
audio endpoints open the real files. In this homelab, `doc1` and `doc2` are the
useful backend hosts.

A practical "develop anywhere" loop is:

```bash
# backend host shell
PIPELINE_DB_DSN=postgresql://cratedigger@127.0.0.1:15432/cratedigger \
  nix-shell --run "python3 scripts/web_dev_server.py --data live-db \
    --host 127.0.0.1 --port 8096 \
    --mb-api http://192.168.1.43:5200/ws/2 \
    --discogs-api https://discogs.ablz.au"

# Required from a second backend-host shell before accepting screenshots.
test "$(curl --silent --show-error --output /tmp/artist-compare.json \
  --write-out '%{http_code}' --get --data-urlencode 'name=Deloris' \
  http://127.0.0.1:8096/api/artist/compare)" = 200

# local machine shell
ssh -N -L 18096:127.0.0.1:8096 <backend-host>
nix-shell --run "python3 scripts/web_dev_server.py --data prod-api --prod-base-url http://127.0.0.1:18096 --host 127.0.0.1 --port 8096"
```

If the backend host does not have direct reachability to `10.20.0.11:5432`,
add an SSH tunnel there first:

```bash
ssh -N -L 15432:10.20.0.11:5432 doc2
```

The local proxy forwards byte-range headers, so wrong-match audio preview and
seek still work through the tunnel. The dev server is deliberately read-only
and is not a production authentication boundary: every mutating API request is
blocked. `--preview-insecure-warning` previews the exact production insecure
footer without granting mutation authority.

## NixOS Configuration

The upstream module declares the web options at `nix/module.nix` in this repo:

```nix
services.cratedigger = {
  user = "cratedigger";  # Basic mode requires a non-root app identity
  group = "users";
  web = {
    enable = true;
    hostName = "music.example.net";
    gatewayPort = 8086;  # loopback nginx, not the Python server
    basicAuthFile = "/run/secrets/cratedigger.htpasswd";
  };
};

# The public HTTPS vhost forwards to http://127.0.0.1:8086.
# Add only trusted local API-backed CLI operators:
users.users.operator.extraGroups = [ "cratedigger-web" ];
```

`basicAuthFile` is a runtime string outside `/nix/store`, not a Nix path or an
inline nginx `basicAuth` value. Provision a non-empty bcrypt `htpasswd` file as
exactly `root:nginx 0440` (using the configured nginx group) through sops or an
equivalent runtime secret manager. The module verifies its resolved target,
ACL, root-owned non-writable ancestors, nginx readability, and denial to the
application and non-nginx socket users before nginx starts/reloads. See
[`docs/nixos-module.md`](nixos-module.md#web-authentication-perimeter) for
creation, atomic sops-backed rotation, health monitoring, CLI authority, and
rollback.

For deliberate insecure operation, omit `basicAuthFile` and set only
`enableInsecure = true`; never set both. The same HTTPS canonical hostname,
loopback gateway, Unix socket, header isolation, and same-origin mutation rules
remain active.

The web service observes the externally owned catalog/root pair admitted as
`beets.runtime.expectedLibrary` and `beets.runtime.expectedDirectory` through
the guarded `[Beets]` runtime contract. The paired `--beets-db` and
`--beets-directory` flags on
`web/server.py` remain explicit development/test overrides only; the NixOS
service passes neither.

The homelab's high-level Cratedigger switch already lives in
`~/nixosconfig/hosts/doc2/configuration.nix`; that fact alone does not mean the
candidate authentication gateway is deployed. U6B must update the downstream
wrapper and prove the resulting chain:

```nix
# in hosts/doc2/configuration.nix — picks up the wrapper's defaults
homelab.services.cratedigger.enable = true;
# U6B's wrapper candidate supplies the secure web options and gateway upstream
```

After the U6B cutover, the target configuration must create the following.
This inventory is acceptance scope, not current-live evidence:
- `cratedigger-web.socket` — systemd-owned `root:cratedigger-web 0660` Unix
  listener under a separately managed `0750` runtime directory
- `cratedigger-web.service` — socket-activated backend with no production TCP
  listener; simple type, restart on failure, ExecStart wraps `web/server.py`
  with the python env from `nix/package.nix`
- module-owned loopback nginx exact-host/default-reject vhosts — whole-site
  Basic or explicit insecure policy, fixed health exception, request-header
  reconstruction, and Unix upstream
- `cratedigger-importer.service` — long-lived worker that drains queued
  force/automation imports after DB migrations have run
- `cratedigger-import-preview-worker.service` — long-lived async preview worker
  that prepares queued jobs for the serial importer when
  `services.cratedigger.importer.enable = true`; defaults to two worker
  loops via `services.cratedigger.importer.previewWorkers`
- `redis-cratedigger.service` — provided by the upstream module as `services.redis.servers.cratedigger`
- `music.ablz.au` HTTPS nginx reverse proxy via `homelab.localProxy.hosts`
  (homelab wrapper), forwarding only to the module gateway
- Cloudflare DNS + ACME cert auto-provisioned

## Deployment

Code changes in `web/` ship with merged `main`: doc1's nightly rolling flake
update pins the tip and doc2 applies it the next morning. To see a change
live now, run the one deploy command from doc1 after the merge:

```bash
scripts/deploy.sh
```

It pins nixosconfig to `origin/main`, pushes the signed commit to Forgejo,
triggers doc2's verified rebuild and waits for it; GitHub nixosconfig is a
frozen fallback and is never a deployment source. The web service restarts
on the switch, so the new frontend is live as soon as the script returns.

After deploy, check `systemctl status cratedigger-import-preview-worker
cratedigger-importer` and the worker journals. The Recents Imports subview shows
active queued/running/recovery-required import jobs as they move from waiting
preview, to previewing, to importable, to importing—or stop for operator
recovery. Completed, failed, or preview-rejected rows are history/audit rows,
not live queue rows.
On doc2 the homelab wrapper enables the importer pair explicitly. Deployments
that leave `services.cratedigger.importer.enable = false` do not start either
queue worker; newly queued jobs remain safely non-runnable until the
preview/evidence path is restored.

For the web perimeter, also verify the exact public chain: anonymous
`/healthz` returns `204`; anonymous/invalid Basic requests to `/`, a static
asset, a read API, route discovery, and a mutation receive `401`; valid Basic
credentials reach protected reads and a same-origin mutation reaches its
ordinary route contract; query-bearing `/healthz` is rejected without a
liveness `204`; and `cratedigger-web.service` owns no TCP listener. Do not
print credentials in argv or logs while probing.

## MusicBrainz API Usage

All queries hit the dedicated mirror at `http://192.168.1.43:5200/ws/2`.

Key endpoints used:
- `artist?query=NAME&fmt=json` — artist search
- `release-group?artist=MBID&inc=artist-credits&fmt=json` — discography with credits
- `release?artist=MBID&status=official&inc=release-groups&fmt=json` — official release RG IDs
- `release?release-group=MBID&inc=media&fmt=json` — all releases for a release group (paginated)
- `release-group/MBID?fmt=json` — release group metadata
- `release/MBID?inc=recordings+artist-credits+media&fmt=json` — full release with tracks

## Beets Library Integration

Reads `/mnt/virtio/cratedigger/beets-db/beets-library.db` (SQLite, read-only) to show what you own:
- Queries `albums` table by `albumartist LIKE %name%`
- Distinguishes MB imports (UUID in `mb_albumid`) from Discogs imports (numeric ID or `discogs_albumid` set)
- Also checks individual release MBIDs against beets for the "in library" badge on editions
- Batches minimum and positive-track-average bitrate projections with those
  identity lookups; no per-release quality query is added

## Known Issues

- **Born to Run bug** — some release groups with 100+ releases intermittently fail to render in the frontend. Likely a JS rendering or caching issue. Needs browser dev tools to debug.
- **Beatles loading time** — ~6 seconds to load due to fetching official release RG IDs (1000+ release groups, 2000+ releases). Acceptable but could be cached.
- **External identity providers are deferred** — the current portable secure
  mode is whole-site Basic. No OIDC/external-auth option is exposed until its
  session-credential bridge is designed and qualified.
- **No websocket/live updates** — pipeline status is fetched on tab switch, not live.
