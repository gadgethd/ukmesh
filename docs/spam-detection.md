# Message-Spam Detection (Spam Watch)

Detects people spamming the MeshCore mesh by finding **repeated, near-duplicate
messages** sent in short time windows, groups them into incidents, and estimates
a **coarse** origin area. Powers the public `ukmesh.com/spam` dashboard.

This is distinct from the older advert/identity-spoof detector
(`backend/src/mqtt/spamDetector.ts`), which scores repeater/device adverts. This
system is about **chat-message** abuse.

## How it works

```
packets (type 5, decoded messages or encrypted group patterns)
        │  loadRecentMessages()       backend/src/spam/repository.ts
        ▼
MessageRecord[]  (one per packet_hash, with observers)
        │  clusterMessages()          backend/src/spam/cluster.ts
        ▼
Incident[]       (near-duplicate text, close in time)
        │  estimateOrigin()           backend/src/spam/origin.ts
        │  sanitizeIncident()         backend/src/spam/sanitize.ts
        ▼
spam_message_incidents / spam_message_members   (public_json is pre-sanitized)
        │  getPublic*()               backend/src/spam/repository.ts
        ▼
/api/spam/messages/*  →  Spam Watch dashboard (frontend SpamPage)
```

The overview map groups similar coarse origin estimates into suspected source
areas, with one circle and an incident-count label per area. Centres must be on
the same network, within 15 km of every other centre in the group, and within
each other's original uncertainty radius. Broad uncertainty circles therefore
cannot join distant centres or form chains across a region. The strongest
origin estimate anchors each circle; its radius expands to retain every
member's uncertainty. A group is red if any member is active. This is a display
of similar origin estimates, not confirmed sender attribution: incident records,
counts, details, and individual origin maps remain independent. Redacted sender
prefixes and sanitized message placeholders are not evidence of a shared source.

Direct messages are excluded. Publicly visible group packets without a decoded
body can qualify as **Unknown channel (encrypted)**. The database skips the
first 16-byte block, which includes the timestamp, and hashes the remaining
encrypted blocks for comparison. The analyser discards the digest after each run.
At most a quarter of the candidate and message budgets go to encrypted traffic.

To start an incident on a network and channel byte, a pattern must recur at least three times
in the qualifying window. Defaults require eight qualifying transmissions in
ten minutes or 25 in 30 minutes, plus two geolocated observers across the
evidence. Copies heard by multiple receivers count once.

After qualification, a later transmission with the same network, channel byte
and exact encrypted tail advances the incident’s last seen time even if the
rate falls. Each pass recovers patterns from still-visible incident members
within the analysis window and current visibility generation. This lets the
same incident reopen when a matching transmission arrives after the usual
30-minute active period. A channel byte may
collide and repeated blocks can occur in automated traffic, so the result is
a suspicion. The public timeline, status and coarse origin use the usual
visibility checks. Channel bytes and sender hints stay hidden.
Spam Watch identifies a public channel for encrypted group packets with a
separate, disk-backed **public-channel index database**
(`SPAM_PUBLIC_CHANNEL_DB`, default
`/var/lib/meshcore-spam-public-channels/public-channels.sqlite`). It is a
standalone SQLite file with its own worker and budgets — not part of the
website channel registry, decrypt/ingest configuration, or Postgres schema.
The website's committed documented public list is read as one *published* source
and copied into the index; the index never writes back to that registry.

The index imports two source kinds:

- **published** — the committed documented public channel list
  (`published:registry`) plus files named in
  `SPAM_PUBLIC_CHANNEL_PUBLISHED_LISTS`.
- **operator** — files named in `SPAM_PUBLIC_CHANNEL_OPERATOR_LISTS` plus the
  legacy comma-separated `SPAM_PUBLIC_HASHTAGS` setting (`operator:env`).

List files are auto-detected and streamed line-by-line: `#hashtag` lines, a
two-column `name<TAB|,>secret` text format, CSV with `name,secret` (or
`hashtag`/`label` + `key`) headers, JSON Lines objects, or a JSON array
(small files). A hashtag's key is the first 16 bytes of
`SHA-256(utf8 hashtag)`, exact case included; explicit-key entries supply a
32-hex secret. Duplicate fingerprints are deduplicated; a channel shared by
several sources stays active until the last source removes it. Operator
names take precedence over published names. Re-imports are skipped when a
file's size/mtime signature and the normalised source revision are unchanged.
Every list change increments a registry version and invalidates cached
verdicts so new colliding entries cannot be masked by old misses.
Use `npm run spam:public-channels -- --help` (backend image:
`node dist/tools/importPublicChannels.js`) or `--file`/`--published-list`/
`--operator-list`, `--stats` to import and inspect; the worker refreshes
configured lists on startup and every `SPAM_PUBLIC_CHANNEL_LIST_REFRESH_MS`.

**Collision safety.** The wire channel identifier is one byte, so millions of
documented entries collide by design (the index's primary lookup is an
indexed `channel_hash` candidate query). A name is only returned when, after
the 2-byte HMAC prefilter over every candidate in the bucket, full decoder
metadata validation succeeds for the complete packet and **exactly one**
distinct channel fingerprint verifies it. Zero verified keys → `none`; two or
more distinct verifying keys → `ambiguous` (never a guessed name). A bucket
larger than `SPAM_PUBLIC_CHANNEL_MAX_CANDIDATES` fails closed as ambiguous.
The old single-channel-hash shortcut is never used for attribution.

**Persistent caching and bounded work.** Verified matches are stored in the
index (`verified_matches`, joined to the current channel name) and misses,
exclusions and ambiguities in `negative_cache` with the registry version and
`SPAM_PUBLIC_CHANNEL_NEGATIVE_TTL_MS`. The request/analyzer path only
verifies buckets up to `SPAM_PUBLIC_CHANNEL_SYNC_CANDIDATES` inline; larger
buckets are inserted into a bounded `pending_lookups` queue and the packed
checker returns "unknown channel" until the background worker resolves them
on a later pass. Cache rows contain sanitised samples, never raw plaintext;
the pending queue holds the encrypted packet hex temporarily and is bounded
by `SPAM_PUBLIC_CHANNEL_PENDING_MAX` / `PENDING_MAX_AGE_MS`. Pruning is
budgeted in the worker.

**Background limits.** `spam-public-channel-worker` (compose service, command
`node dist/workers/public-channel.js`) runs a cooperative slice capped by
`SPAM_PUBLIC_CHANNEL_WORKER_CPU_SLICE_MS` and `..._WORKER_MAX_ROWS`, sleeps
between slices, uses SQLite `cache_size=-SPAM_PUBLIC_CHANNEL_SQLITE_CACHE_KB`,
`mmap_size=0`, `temp_store=FILE`, WAL + synchronous=NORMAL, and is additionally
constrained by compose `cpus`, `mem_limit`/`memswap_limit`, `cpu_shares` and
`blkio_config.weight`, with `NODE_OPTIONS=--max-old-space-size=64`. List
imports stream from disk into a staging table in the SQLite file (not the
container's small tmpfs), so memory and `/tmp` use stay bounded for
multi-million-row lists. The worker never touches Postgres or packet
plaintext.

At least three distinct transmissions and 80% of the incident must match one
public channel without conflicting matches. Only verified timeline entries
receive the name. A sanitised sample requires three identical verified message
bodies before redaction (`sanitizeVerifiedSample` strips links, mentions,
emails, phone-like runs, long ids and redacts profanity). Unverified incidents
keep the encrypted placeholder. Confidential keys are excluded from this
extra check. Public visibility is checked by the database before lookup on
every run.

A private relay does not disqualify a packet. The origin estimator uses its
masked point. Protected source packets remain excluded.

### Operator check for a reported public hashtag

From the backend directory run `node dist/tools/checkSpamChannel.js '#example' < packets.txt`
with up to 5,000 raw group packet hex lines from an authorised sample. Use the
exact case. The command checks just the supplied public hashtag with the packet
decoder, deduplicates relay copies and prints counts. A matching channel byte
alone is insufficient. Add `--samples` in an interactive terminal to inspect
up to five sanitized repeated messages locally. Samples can contain sensitive
free text. The command does not update the registry or save any plaintext.

### Tests and benchmark

Unit tests cover list parsing, separate-database imports/provenance, cache and
negative-cache persistence, collision-safe verification, the bounded worker
queue and sanitisation behaviour. Run the performance benchmark
with synthetic hashtags (default 200,000 entries; pass `--entries=1000000` for
the million-entry target):

```
cd backend
npm run bench:public-channels -- --entries=1000000 --json
npm run spam:public-channels -- --db /tmp/spam-public-channels.sqlite --file list.jsonl --stats
```

### Pipeline stages

1. **Normalize** (`normalize.ts`) — lowercase, trim, collapse whitespace,
   normalize punctuation, collapse stretched repeats (`heyyyy`→`heyy`), and
   strip/canonicalize URLs (drop scheme/`www.`/query so tracking variants
   collapse). `ukmesh.com/spam` is recognised as a marker — supporting evidence,
   never sufficient on its own.
2. **Fuzzy match** (`similarity.ts`) — message similarity blends trigram Dice,
   token-set Jaccard and Levenshtein ratio; a shared canonical URL is a strong
   signal. Username similarity adds prefix/substring affinity so `John`,
   `John2`, `John_UK` read as related.
3. **Cluster** (`cluster.ts`) — time-ordered greedy clustering inside a join
   window. Similar usernames lower the text-similarity bar but never create a
   cluster alone. A qualification gate then separates abuse from normal chatter
   (see below).
4. **Estimate origin** (`spamResolver.ts` and `origin.ts`). Each distinct
   transmission contributes at most one route. The resolver chooses its
   shortest visible reception with deterministic tie breaks. Up to 40
   transmissions are sampled by default. Only repeaters are relay candidates.

   When a receiver is within two hops, the resolver traces short routes
   backwards, preferring observed links and reducing confidence when it
   relies on distance. Predicted or forced links alone do not count as
   observations.

   For distant receivers the resolver compares the first two relay identifiers
   with links supported by at least two multibyte observations and some link
   activity in the past 30 days. It rejects ambiguous first repeaters and
   gives each distinct pair equal total weight. A region needs two or more
   distinct pairs, at least 60% of the resolved weight and at least a third
   of the sampled transmissions. The default minimum is three supporting
   transmissions across two receivers. Confidence is capped at medium.
   The radius includes the furthest supporting repeater and a radio range
   allowance. It describes a relay area, not a verified sender position.

   Without a path consensus, nearby receiver locations can provide a coarse
   estimate. If the shortest reception exceeds the near-hop threshold by
   more than two hops, the receiver-only fallback reports insufficient data.
5. **Sanitize** (`sanitize.ts`) — the single gate to public output (see Privacy).
6. **Persist** (`repository.ts`) — merge qualifying bursts sharing a campaign
   key before origin estimation and sanitization, then upsert once per key.
   The campaign retains the union of transmissions, newest activity and strongest
   qualifying burst's confidence. Preserve historical `first_seen` in both the
   row and public JSON. An older snapshot cannot replace newer activity or its
   member evidence. A bounded pass never deletes campaigns it did not see.

## What counts as spam (and what doesn't)

A cluster only becomes an incident when it is genuine abuse, not normal traffic:

- **Requires** `minTransmissions` near-duplicates with `minBurst` inside one
  burst window. Only the full rotating-ID profile below gets the lower
  `rotatingMinTransmissions` floor (six by default); ordinary repeats still
  require eight transmissions.
- **Requires substantive content** — at least `minContentChars`, *or* a URL,
  *or* the spam marker. Trivial/connectivity messages (`test`, `ack`, `morning`,
  `gm`, …) never qualify on their own.
- **Requires a suspicious sender pattern** — a single repeating sender, one
  dominant sender, **rotating similar usernames**, or a **rotating-ID botnet**
  (see below). Many *dissimilar* **people** sending the same thing is treated
  as broad legitimate chatter, not one abuser — but "many senders" made of
  single-shot machine-named identities is a botnet, not people.
- The **test channel is excluded by default** (it carries repeated test traffic
  by design). Configurable via `SPAM_MESSAGE_EXCLUDE_CHANNELS`. A flood that
  *also* hits another channel (e.g. Public) is still caught via those copies.
- Content is dampened only when it is **dominated by** connectivity/test tokens
  — i.e. once benign words, bare numbers and 1–2-char fragments are removed,
  nothing substantive is left (`test`, `rx ack 73`, `test 123`). A templated
  message that merely *contains* the word `test` (e.g. an automated
  `ANDY KIRBY MESHCORE(TM) 00:16:4: !test` flood) keeps real words and is **not**
  treated as testing — so this camouflage no longer hides spam.
- A **sustained high-volume flood** (≥ `floodMinMessages` near-duplicates) is a
  strong automated-abuse signal on its own and is scored up — but a benign
  test/connectivity flood is never rewarded, so it stays below the public floor
  no matter how large it grows.

### Rotating-ID botnets

A distinct abuse class: the **same canned line blasted from many fresh sender
IDs** — one message per ID, in timed bursts (a handful of IDs within minutes),
then quiet. Per-sender rate logic sees nothing; the tell is one text arriving
from many *one-shot* identities. A cluster is flagged `rotatingIdentities`
when ALL of:

- ≥ `SPAM_MESSAGE_ROTATING_MIN_SENDERS` distinct senders,
- ≥ `SPAM_MESSAGE_ROTATING_SINGLE_SHOT_SHARE` of them appear exactly once in the
  analysis window (one-shot identities, not established members),
- ≥ `SPAM_MESSAGE_ROTATING_MACHINE_NAME_SHARE` (30% by default) of the names look
  machine-generated (`looksMachineGeneratedName` in `normalize.ts`:
  separator-free base32-ish tokens, ≥1 digit, vowel-poor, mostly uppercase —
  amateur-callsign shapes and human composites are excluded), and
- ≥ `SPAM_MESSAGE_ROTATING_MIN_BURST_SENDERS` distinct senders inside one burst
  window.

Flagged clusters are exempted from the broad-chatter rejection, scored +0.3, and
carry the reason "N single-shot identities (X% machine-style names, N within
10 min) posted near-identical text". First production catch: the Oct-2026
anti-Kirby campaign — 9 incidents, 8–15 sender IDs each, confidence 0.54–0.81.

The lower transmission floor applies only when **all four** profile conditions
hold. The volume component uses that same floor when scoring rotating bursts.
The 30% name share accommodates bursts mixing vowel-poor and vowel-rich random
IDs without weakening the individual name heuristic or classifying every
uppercase human handle as machine-generated. Human chatter, established senders,
trivial messages and excluded test-channel traffic retain their existing guards.

### Bounded analysis and truncation

The default message budget is 5,000 logical transmissions per pass, with an
operator-configurable hard ceiling of 10,000. This gives headroom above the
reported approximately 2,900-message day; it is still a bounded sample on busier
days. Candidate materialization is independently bounded (10,000 by default),
as are observer evidence, work time and published campaigns.

The candidate query reads one extra row to distinguish an exactly full page
from truncation. Exceeding a candidate, message or incident limit emits an
aggregate warning and increments
`meshcore_spam_analysis_truncations_total{phase="candidates|messages|incidents"}`
(one of those three phase values per event). Warning counts are lower bounds
when the candidate query was itself capped. They contain no sender names or
message text. These limits do not constitute evidence that unseen traffic is
clean, and existing incidents are not deleted because of an incomplete pass.

## Incident lifecycle

- **active / ongoing** while the last matching message is within
  `SPAM_MESSAGE_ONGOING_WINDOW_MIN`.
- **closed** after that cooldown elapses with no new matching messages.

The periodic analyzer recomputes recent incidents every
`SPAM_MESSAGE_INTERVAL_MS` and re-evaluates active→closed transitions each run.
Separate qualifying bursts with the same network/text signature share one row:
activity follows the newest burst, message/observer counts cover their union in
the analyzed window, and reasons identify the strongest burst used for confidence.
Member evidence is sampled only after merging, under its existing evidence cap.
The cap is strict even at one or two records: keep the newest observation first,
then the earliest endpoint, then the representative message as space permits.
Campaign message counts still describe every qualifying transmission in the window.
When an older burst leaves the rolling window, historical first-seen time remains
while current-window counts/confidence may change.

## Configuration

All knobs live in `backend/src/spam/config.ts` and read from the environment.

| Env var | Default | Meaning |
| --- | --- | --- |
| `SPAM_MESSAGE_ANALYZER_ENABLED` | `true` | Run the in-process periodic analyzer |
| `SPAM_MESSAGE_INTERVAL_MS` | `300000` | Analyzer interval (5 min) |
| `SPAM_MESSAGE_WINDOW_HOURS` | `24` | Rolling window the analyzer (re)clusters |
| `SPAM_MESSAGE_MAX_MESSAGES` | `5000` | Per-pass message budget, clamped to 100–10000; truncation is reported |
| `SPAM_MESSAGE_MAX_CANDIDATE_ROWS` | `10000` | Candidate materialization budget, plus one lookahead row |
| `SPAM_MESSAGE_TEXT_SIM` | `0.82` | Min text similarity to join a cluster |
| `SPAM_MESSAGE_TEXT_SIM_NAME` | `0.6` | Lower text bar when usernames are similar |
| `SPAM_MESSAGE_NAME_SIM` | `0.7` | Min username similarity (evidence) |
| `SPAM_MESSAGE_JOIN_WINDOW_MIN` | `30` | Max gap to join the same incident |
| `SPAM_MESSAGE_MIN_TRANSMISSIONS` | `8` | Min distinct messages for an incident |
| `SPAM_MESSAGE_BURST_WINDOW_MIN` | `10` | Burst window |
| `SPAM_MESSAGE_MIN_BURST` | `3` | Min messages inside one burst window |
| `SPAM_MESSAGE_MIN_CONTENT_CHARS` | `12` | Min canonical length (unless URL/marker) |
| `SPAM_MESSAGE_MAX_INDEPENDENT_SENDERS` | `4` | Above this (dissimilar) → broad chatter |
| `SPAM_MESSAGE_DOMINANT_SENDER_SHARE` | `0.6` | One sender at this share qualifies |
| `SPAM_MESSAGE_FLOOD_MIN_MESSAGES` | `25` | ≥ this many near-duplicates → sustained-flood boost |
| `SPAM_MESSAGE_ROTATING_MIN_SENDERS` | `5` | Min distinct senders for rotating-ID detection |
| `SPAM_MESSAGE_ROTATING_MIN_TRANSMISSIONS` | `6` | Lower floor only for the full rotating-ID profile; never raises the ordinary floor |
| `SPAM_MESSAGE_ROTATING_SINGLE_SHOT_SHARE` | `0.8` | Share of senders seen exactly once in the window |
| `SPAM_MESSAGE_ROTATING_MACHINE_NAME_SHARE` | `0.3` | Share of names that must look machine-generated |
| `SPAM_MESSAGE_ROTATING_MIN_BURST_SENDERS` | `3` | Min distinct senders inside one burst window |
| `SPAM_MESSAGE_EXCLUDE_CHANNELS` | `test` | Channel labels skipped (comma list) |
| `SPAM_MESSAGE_PUBLIC_MIN_SCORE` | `0.5` | Confidence floor for public list / status |
| `SPAM_MESSAGE_ONGOING_WINDOW_MIN` | `30` | How long an incident stays "ongoing" |
| `SPAM_MESSAGE_ORIGIN_USE_PATHS` | `true` | Anchor origin on the relay-path first repeater |
| `SPAM_MESSAGE_ORIGIN_PATH_MAX_PACKETS` | `40` | Max closest-receiver transmissions resolved |
| `SPAM_MESSAGE_ORIGIN_PATH_MIN_VOTES` | `3` | Min resolved paths before a path anchor is trusted |
| `SPAM_MESSAGE_ORIGIN_PATH_CLUSTER_KM` | `45` | Consensus cluster radius (outliers beyond it dropped) |
| `SPAM_MESSAGE_ORIGIN_PATH_AMBIGUOUS_WEIGHT` | `0.4` | Weight of an ambiguous vs certain repeater resolution |
| `SPAM_MESSAGE_ORIGIN_MIN_OBSERVERS` | `2` | Min observers before estimating origin (fallback) |
| `SPAM_MESSAGE_ORIGIN_NEAR_HOP_MAX` | `2` | Receivers within this many hops count as "near source" |
| `SPAM_MESSAGE_ORIGIN_NEAR_HOP_SLACK` | `1` | Width (hops) of the closest-receiver cohort that anchors it |
| `SPAM_MESSAGE_ORIGIN_PER_HOP_KM` | `12` | Radius allowance per hop (≈ LoRa link range) |
| `SPAM_MESSAGE_ORIGIN_MIN_RADIUS_KM` | `8` | Floor on reported radius (privacy) |
| `SPAM_MESSAGE_COARSEN_STEP_DEG` | `0.1` | Public coordinate coarsening (~11 km) |
| `SPAM_MESSAGE_REGION_SNAP_KM` | `70` | Max distance to snap to a named region |

**Tuning sensitivity:** lower `SPAM_MESSAGE_PUBLIC_MIN_SCORE` to surface more
(noisier) clusters; raise `SPAM_MESSAGE_MIN_TRANSMISSIONS` / `MIN_CONTENT_CHARS`
to be stricter.

## Confidence scores

Two separate confidences are shown:

- **Detection confidence** (incident `confidence`, 0–1) — how strongly the
  pattern resembles spam. Built from volume, burst density, sustained-flood
  size, repeated links, the spam marker, rotating sender names, and
  rotating-identity evidence; content dominated by connectivity/test tokens is
  dampened. `High ≥ 0.66`,
  `Medium ≥ 0.4`, else `Low`. Only incidents at/above
  `SPAM_MESSAGE_PUBLIC_MIN_SCORE` appear publicly by default.
- **Origin confidence** (origin `confidence` + `level`) — how trustworthy the
  reported *zone* is (region + radius), driven mainly by how close the nearest
  reception was (low hop count) and how much it stands out from the flood's
  overall reach, plus corroboration from other near-source receivers.
  `insufficient` means too few geolocated observers to triangulate; the map
  zone is then omitted. Note that confidence is confidence in the *zone* — a
  larger radius absorbs the uncertainty, so "high confidence" means the source
  is very likely inside that (coarse) area, not that it is pinpointed.

A single low-hop receiver gives a confident *region* but a coarse radius; more
near-source receivers tighten the radius and raise confidence further. On the
dashboard, click **Estimated origin** (or "View area on map") to see the coarse
confidence circle on a map.

## Privacy model

Abuse mitigation only. The public API serves the pre-computed `public_json`
column, which is produced solely by `sanitizeIncident()`. Delivery also requires
its migration-136 visibility certificate to match the current ready privacy
generation; uncertified or old geometry is withheld. Fresh checks fence both
publication and public response delivery:

- **Sender names** are redacted to a short non-identifying hint (`John_UK`→`Jo…`)
  that still conveys variant similarity. Raw names stay in local-only columns.
- **Message samples** strip URLs (`[link]`, marker → `[spam-link]`), `@mentions`
  (`[mention]`) and long hex/number runs (`[id]`), and are length-bounded.
- **Locations** are coarse only: a region label, a confidence level, and an
  optional broad heat zone (centre coarsened to a ~0.1° grid, radius floored at
  `ORIGIN_MIN_RADIUS_KM` and bucketed to 5 km). Exact coordinates, observer ids
  and node metadata are never published.
- Clusters are labelled **"suspected spam cluster"** — neutral, not an
  accusation of any named individual.
- No IPs, credentials, public keys or channel keys are exposed.

## API

| Endpoint | Description |
| --- | --- |
| `GET /api/spam/messages/status` | Current status: ongoing?, counts, last activity |
| `GET /api/spam/messages/incidents?status=&minConfidence=&limit=&offset=` | Sanitized incident list |
| `GET /api/spam/messages/incidents/:id` | One incident + sanitized timeline |

`minConfidence` defaults to `SPAM_MESSAGE_PUBLIC_MIN_SCORE`; pass `0` to include
lower-confidence clusters (the dashboard's "show lower-confidence" toggle).

## Deployment

The derived tables are created by migration
`backend/src/db/migrations/005_spam_message_incidents.sql` (additive, no
destructive changes). The one-shot `db-migrate` service applies unrecorded
migrations before the backend starts. Do not apply the SQL file or insert its
migration-ledger row manually.

Production uses the approved immutable backend digest and the
[release procedure](runbook-release-rollback.md). Complete pending migrations
before starting the analyzer; do not build over a deployed release. After
selecting the reviewed image, the explicit migration command is:

```bash
docker compose run --rm db-migrate
```

The in-process analyzer starts automatically. To backfill historical incidents
or run a one-off pass:

```bash
# dry run over 30 days (no writes)
docker compose exec backend node dist/tools/recomputeSpamMessages.js --hours 720
# apply
docker compose exec backend node dist/tools/recomputeSpamMessages.js --hours 720 --apply
```

If the analyzer log shows `status=timed_out`, the run's work exceeded
`SPAM_MESSAGE_ANALYSIS_BUDGET_MS` — the 5 s default is tuned for quiet days;
busy spam days need ~30–60 s (each public incident resolves relay paths for
origin). Raise it in `.env` (e.g. `SPAM_MESSAGE_ANALYSIS_BUDGET_MS=60000`) and
recreate the backend. The recompute tool first counts the selected logical transmissions and refuses
an over-budget window. Reduce `--hours`, or qualify a higher
`SPAM_MESSAGE_MAX_MESSAGES` within its 10,000-message ceiling; it does not
silently publish a truncated historical recomputation.

## Tests

Pure logic (normalization, fuzzy matching, username similarity, clustering,
ongoing/closed status, origin scoring, sanitization) is covered by unit tests:

```bash
cd backend && npm ci && npm test
```
