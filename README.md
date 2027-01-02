# bliss-guidance-lastfm

`bliss-guidance-lastfm` is a provider addon for a Bliss-first host using the
[`bliss-playlist-guidance-spi`](https://github.com/chrober/bliss-playlist-guidance-spi).
Current hosts use two acquisition modes. **Artifact mode** consumes a frozen,
resolved `semantic-evidence-v1` artifact prepared by trusted host code (for
example through LastMix). **Direct mode** obtains relations once during
`prepare`, using an API key inherited only through the process environment,
then persists them in a versioned provider-owned SQLite graph and freezes the
relations needed by that job. Both modes return the same
bounded `lastfm_track` and `lastfm_artist` guidance; `score` never performs
network I/O.

The host-neutral wire contract is maintained by
[bliss-playlist-guidance-spi](https://github.com/chrober/bliss-playlist-guidance-spi).

Its SPI provider ID is `lastfm-guidance`. In artifact mode, trusted Lyrion host
code and LastMix obtain and resolve evidence. In direct mode, this binary
contacts Last.fm only during `prepare`.

## Data and information flow

```mermaid
flowchart LR
    S[Provider settings and host policy] --> H[Trusted native host]
    L[LastMix adapter] --> E[Resolved LastMix artifact]
    G -->|read-artists cache lookup| L
    E -->|artifact prepare| P[bliss-guidance-lastfm]
    K[API key in child environment] -->|direct prepare| P
    F[(Last.fm API)] -->|direct prepare only| P
    G[(lastfm-guidance.sqlite)] <-->|direct read-through; background persistence| P
    A[Route anchors\ntrack IDs and metadata] -->|prepare| P
    H -->|bounded candidates and context| P
    P -->|GuidanceSignal and diagnostics| H
```

The separately installed Lyrion provider owns the LastMix/API Key choice and
its default channel settings. A compatible host owns opt-in and optional
host/job overrides. In LastMix mode, trusted host integration resolves track-
and artist-similarity evidence against the frozen local inventory; it also
includes successful artist observations before candidate filtering for graph
persistence. Only resolved candidate identities can produce guidance signals.

This add-on consumes no Lyrion-plugin preference directly. In artifact mode, a
trusted host passes a prepared artifact in an SPI `prepare` descriptor with
its expected SHA-256; the provider verifies the hash before decoding it. In
direct mode, the trusted host passes non-secret connection limits and supplies
the API key through the child process environment only.

During artifact-mode `prepare`, the add-on reads the artifact once and builds
an index of `source entity -> local candidate ID -> channel -> strongest
support`. During direct-mode `prepare`, it resolves the requested anchor
relations from the SQLite graph or bounded HTTP requests and builds the same
in-memory shape. Newly fetched results are persisted asynchronously after the
guidance response. If local-only artist membership is unavailable during a
library scan, artist observations are queued for a later provider-triggered
drain; queued data counts towards the retained-data limit. Track similarities
remain in the separate track cache, not the SQLite artist graph. It also
uses the supplied local anchors to build `track anchor ID -> Last.fm artist
source ID(s)`: it joins an anchor's artist MBID to an artist edge's MBID first,
then uses a normalized artist-name fallback only when no MBID relation exists.
The result is frozen for that provider session and reported as
`track_artist_mappings` in prepared diagnostics.

When explicitly enabled by trusted host options, LastMix artifact preparation
also schedules its successful artist observations, including confirmed empty results, for background
graph persistence, without making network requests. At most 25 artists per
source are retained, subject to a smaller configured limit, the storage budget
and local-artist scope. LastMix does not provide a reliable response age: these
observations are stored separately from direct API observations, with their
local receipt time, source identity, target identities, ranks and scores. The
receipt time is not a Last.fm fetch or validation time. A limited LastMix
response never shortens or revalidates the direct API observation. Later
LastMix responses may replace earlier LastMix observations; older responses
cannot replace newer ones. Failed or malformed responses do not replace data.
The graph retains the latest observation per source, not a complete history of
all responses. Graph schema version 4 migrates earlier databases and records
whether a LastMix response was empty; pre-existing zero-edge results retain an
unknown status rather than being assumed empty. Read-only lookups can also read
version 3 without migrating it. Older binaries cannot open the migrated graph;
back up the database before
upgrading if a rollback may be necessary.

Direct API observations remain in `artist_queries` and
`artist_similarity_edges`, including their validation and expiry times. The
separate `lastmix_artist_observations` and `lastmix_artist_edges` retain the
LastMix receipt time, source and target names and MBIDs, ranks and scores.
That receipt time does not indicate when Last.fm generated the data or whether
LastMix returned a cached result. Both sets count toward the retained-data
budget; maintenance applies the configured scope and result limit to both.
The Lyrion LastMix adapter reads the graph with the bounded `read-artists`
command before consulting LastMix; only API Key mode can run a full update.

For each `score` request the add-on expands all applicable local context track
IDs into those prepared artist source IDs. This includes global
`context_track_ids` and both `left_anchor_id` and `right_anchor_id` for an edge;
raw track IDs remain present so recording-level evidence still works. It then
evaluates only the requested candidate batch and emits positive signals for the
independently weighted `lastfm_track` and `lastfm_artist` channels. Within one
channel it retains the strongest relation after combining raw Last.fm score (or
rank) with identity confidence. Unresolved entities, unavailable endpoint
evidence, and candidates without support emit no signal; they remain neutral.

## Track, artist, and Last.fm identities

The four relevant identities are intentionally different:

| Identity | Example shape | Owner and purpose |
| --- | --- | --- |
| Host route track ID | `lms-track-123` | The optimizer's score context and Better Call Bliss source/history anchors. |
| Last.fm artist source ID | `artist:normalized-artist-name` | The resolved `artist.getSimilar` evidence edge. It is not sent back as a route track ID. |
| MusicBrainz artist ID | `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` | Stable cross-source join key carried in the anchor and resolved artifact whenever available. |
| Local candidate ID | `bliss-row-456` | A frozen, eligible local Bliss/LMS candidate. This is the only ID the provider may return in a signal. |

In other words, an artist relation follows the chain `lms-track-123 -> anchor
artist MBID -> artist:... -> bliss-row-456`. Recording similarity can use the
host track ID directly where the artifact has that relationship. This prevents a
Last.fm artist source ID from being mistaken for either a route member or a
local candidate.

The optimizer owns channel weights and applies these advisory signals only after
Bliss has admitted candidates acoustically and all hard constraints have passed.

`lastfm_track` declares support for the host's `bounded_influence` policy.
`lastfm_artist` declares both `bounded_influence` and `target_share` support.
Those declarations do not alter the raw observations emitted by this provider:
the host chooses and applies the policy after it receives the same normalized
track or artist support. In particular, the provider never calculates a target
share multiplier or ranks candidates itself.

Direct mode accepts only trusted launch configuration: `acquisition_mode`,
provider-owned store and legacy-migration paths, retrieval policy, persistence
scope, result limit, deadline, bounded request concurrency, and (where a test
or trusted host needs it) the Last.fm endpoint. Its API key is read solely from
`BLISS_GUIDANCE_LASTFM_API_KEY`; it is never included in options, requests,
artifacts, SQLite rows, diagnostics, or errors. Misses and eligible
revalidations are fetched by a
bounded worker pool (at most `max_concurrent_requests`), and transient `429`,
`5xx`, and transport failures receive two short deadline-bounded retries.
Successful empty relations are cached like any other result. When requests
remain unavailable, `prepare` succeeds in a redacted `degraded` state with
neutral guidance for those sources, so the host can continue with Bliss-only
selection.

## Offline artist graph maintenance

The Lyrion provider can launch graph operations with a trusted request file;
only `sync` requires direct API Key mode:

```text
bliss-guidance-lastfm graph status  --request request.json
bliss-guidance-lastfm graph sync    --request request.json
bliss-guidance-lastfm graph compact --request request.json
bliss-guidance-lastfm graph delete  --request request.json
bliss-guidance-lastfm graph read-artists --request request.json
```

`sync` consumes a frozen `lastfm-library-artist-roots-v1` snapshot containing
Lyrion contributor IDs, names, and available Artist MBIDs. It skips sufficient
fresh observations, limits network traffic to one worker and at most one call
per second, persists each complete response, and emits
`lastfm_graph_progress_v1` JSONL. Cancellation, rate limiting, and the configured
retained-Last.fm-data budget leave already committed roots resumable. The budget
defaults to 100 decimal MB. Last.fm's [API terms](https://www.last.fm/api/tos)
require prior written consent to exceed its 100 MB reasonable-usage cap.
Optional positive `artist_refresh_days` and `empty_artist_refresh_days` set
refresh targets relative to the last validation for both graph sync and direct
guidance. When omitted, Last.fm freshness headers or the 30/7-day fallbacks are
used. Revalidation uses available validators; this does not schedule updates.
The current implementation does not interpret every HTTP caching directive.
The budget counts a deterministic canonical representation of stored Last.fm
result identities, ranks, scores, and HTTP validators; it does not count
SQLite pages, indexes, WAL, SHM, or Lyrion-owned identities. Physical SQLite
storage is reported separately. `compact` uses an optional current library
snapshot to repair unambiguous encoding errors and remove unreferenced artists,
then trims artist edges to the current result limit and optional local-library
scope before checkpointing SQLite. Repaired observations are revalidated on a
later request; ambiguous matches remain untouched. `delete` requires explicit
confirmation. The retained-data budget includes track-result value bytes, not
JSON field names, punctuation, cache keys or timestamps. Expired track entries
are removed under lock on cache access and when graph status checks usage. An
unreadable or unrecognized cache is preserved and reported as an accounting error.
Separate concurrent writers can race between the SQLite and JSON checks.

In LastMix mode, the adapter's asynchronous `read-artists` worker reads a
bounded set of source artists in a consistent read-only snapshot. It receives
separate API and LastMix observations; the adapter applies its configured
freshness policy before building the artifact. LastMix does not expose its own
HTTP cache age, so its intervals are measured from local receipt. Status,
cleanup and deletion are also available without an API key; full sync is not.

The SQLite store is deliberately artist-only: it persists artist identities,
`artist.getSimilar` observations, directed artist edges, freshness data, and
local library membership. Job-time `track.getSimilar` results may still use the
separate short-lived JSON cache, but track identities, queries, and edges are
never written to SQLite. Schema-v1 databases are migrated by removing their
former track tables. Local/internal fields do not consume the retained Last.fm
data budget.

The native `offline_only` retrieval policy is available for controlled testing.
The Lyrion provider does not expose it as a supported user option while the
applicable Last.fm terms remain unresolved; its public choices are online
read-through and offline-preferred fallback.

SPI v2 prepare input:

```json
{
  "artifacts": [{
    "kind": "resolved-lastfm-evidence-v1",
    "path": "/path/to/semantic-evidence.json",
    "sha256": "..."
  }],
  "resources": []
}
```

`version --json` exposes declared host-policy support: `lastfm_track` supports
bounded influence, while `lastfm_artist` supports bounded influence and target
share. A host can use this metadata to avoid offering an unsupported choice.

The addon communicates through versioned JSONL on stdin/stdout. It contributes
bounded guidance only; Bliss acoustic quality and all hard route constraints
remain optimizer responsibilities.

## Diagnostics

The host can request `warning`, `info`, or `debug` diagnostics through the
trusted `diagnostic_level` prepare option. The provider emits bounded
`guidance_log_event_v1` objects inside prepare and score diagnostics:

- warnings for tolerated Last.fm lookup failures;
- information events for lookup requests, cache hits or fresh result counts,
  and the preparation summary; and
- debug events containing sanitized request/result structures and scoring
  coverage.

The native process never writes human log text to stderr or stdout. The owning
Lyrion provider validates and renders these events in its own log category.
API keys and signatures are excluded or redacted before an event is emitted.

## Source snapshots

The release workflow builds a source snapshot from its exact Git commit and
vendors the locked Cargo dependencies. After unpacking, run
`cargo build --locked --offline` from `source/` with the required Rust and platform build
tools installed. `SOURCE_MANIFEST.json` lists dependency metadata and available
notice files; it is not a legal review. Existing releases may predate this step.
The release also includes a checksummed ZIP of collected dependency license and notice material.
