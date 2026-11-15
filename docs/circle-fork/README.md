# Circle fork of Open Wearables

This directory documents what the Circle fork (`a-dilettante/open-wearables`, branch
`fork/ow-<upstream tag>`) adds on top of upstream Open Wearables. Upstream's own pages under
`docs/` carry no fork edits; everything fork-specific lives here.

The fork is upstream's release tag plus a small set of topic commits. Each upgrade rebuilds it on
the new tag rather than merging, so the rules below exist to keep that rebuild small.

## Rules for fork code

1. **Fork code lives in fork-owned files.** Upstream files carry the smallest possible hook: an
   import and a call into a fork module, an extra enum block, a registration line. When a fork
   change needs a large upstream function to behave differently, take upstream's version and call
   out to a fork module instead of editing it in place.
2. **No edits to upstream documentation.** Do not change pages outside `docs/circle-fork/` or
   `docs/docs.json`. Fork guides (workout-owned detail, analytics evidence, the workout change
   feed, Garmin Personal, webhook notes) live in this directory.
3. **Fork-only series type ids are ≥ 9000** (`9001 grade`, `9002 distance_cumulative`, …). Upstream
   owns everything below. A fork series that shares a code with an upstream type must be renamed,
   never renumbered into upstream's range.
4. **Day and session values follow upstream's model.** A provider's value for one local day is
   written with `period=CalendarPeriod…` and one for a sleep or workout with
   `session=SessionValue(…)`, so it lands in `series_aggregate` / `event_record_aggregate`, not as a
   sample. Every fork write to `workout_details` must also reach `event_record_aggregate`
   (through `EventRecordDetailRepository` or `_mirror_workout_stats`).
5. **Tombstoned and retention-masked rows must not reach responses.** The soft-delete filter is an
   ORM listener; raw SQL and Core queries bypass it, so any query over `event_record`,
   `series_sample` or the aggregate tables that feeds an API response states `deleted_at IS NULL`
   and the Strava-source exclusion itself.
6. **Migrations.** Fork revisions form their own line. Each upgrade adds one empty merge revision
   (`ow_<tag>_fork_merge`) joining the fork head with upstream's head, plus a reconcile revision for
   anything the new upstream release collides with. Never linearise the history; fork migrations
   that name a table upstream may rename resolve the table name at run time.
7. **SDK wire versions.** Fork builds of the mobile SDKs report `sdkVersion` as
   `X.Y.Z+circle.N` (PEP 440 local version), where `X.Y.Z` is the upstream release they are built
   on. The backend's percentage-scaling gate parses it; a `-circle.N` string fails to parse and is
   treated as an old build.
8. **No upstream PRs or issues** from fork work.

## Behaviour that differs from upstream

- **Outgoing webhooks retry on a Svix connection error.** Upstream drops an event when the Svix
  server cannot be reached; the fork returns `None` from the send so the Celery task retries it
  (two retries, then dropped). The workout-detail revision outbox relies on this and acknowledges
  an outbox row only after a successful send.
- **Worker concurrency.** `scripts/start/worker.sh` caps the worker at `CELERY_WORKER_CONCURRENCY`
  (default 2) with prefetch 1 to bound SDK-upload memory (see
  [SDK queue memory](sdk-queue-memory.mdx)). Upstream's long-running aggregate backfill and
  rollup tasks share that queue, so raise the concurrency while a backfill is running.

- **FIT parsing** (`services/fit_parser.py`, all providers): strength `set` segments, pool-length distances,
  and `session` segments only for multisport files (a lone session is dropped). See
  [Garmin Personal API](garmin-personal.mdx).
- **Workout responses carry `external_id`**, the provider-native workout id (masked for legacy Strava).

## Caveat: duplicate data-source merge

Upstream's `scripts/data_migrations/merge_duplicate_data_sources.py` is carried verbatim. It
records a clean run in `data_migration` and is skipped afterwards; the fork's database recorded it
on 18 Oct 2026, when a fork-aware version ran. **Restoring a database dump taken before that date
and starting this fork would re-run the merge without fork awareness**: it would cascade-delete
workout-owned detail, ignore HealthKit identity and tombstones, and could trip
`uq_event_record_source_external_id`. Start such a restore on the 0.10 fork first (tag
`pre-0.11-rebase-backup-20261115-1758`, whose startup runs the fork-aware merge from `557ef574`
and records it), then upgrade; the upstream script then finds its `data_migration` row and skips.

## Pages

- [Workout-owned detail](workout-owned-detail.mdx)
- [Workout lifecycle webhooks](webhooks.mdx)
- [Workout change feed](workout-changes.mdx)
- [SDK queue memory](sdk-queue-memory.mdx)
- [Strava streams, demand refresh and retention](strava.mdx)
- [Internal native workout evidence](workout-analytics-evidence.mdx)
- [Garmin Personal API](garmin-personal.mdx)
- [Garmin FIT recorder and history replay](garmin-fit-recorder.mdx)
