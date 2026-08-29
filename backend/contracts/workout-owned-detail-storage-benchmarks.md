# Workout-owned detail: storage and read benchmarks

Measured evidence for brief release gate 17.2, *the measured PostgreSQL
representation and chunk size*. Regenerate with:

```bash
python scripts/benchmark_workout_owned_detail.py
```

Generated 2026-08-17 · 5 workouts per row · PostgreSQL 18 (testcontainers).

## Stored payload per published workout

Exact compressed bytes - `sum(octet_length(payload))` before and after the batch,
divided by the number of workouts. Chunk payloads are gzip-compressed columnar
JSON in `bytea`. This excludes row headers, indexes and TOAST overhead, which the
allocated table below covers; it is quantization-free, so it is the number to
reason about per workout.

| Fixture | Chunk points | Chunks | Heart rate | Route | Payload / workout |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 hour | 256 | 20 | 23 KiB | 11 KiB | **34 KiB** |
| 1 hour | 1024 | 6 | 22 KiB | 11 KiB | **33 KiB** |
| 1 hour | 4096 | 2 | 24 KiB | 11 KiB | **35 KiB** |
| 3 hours | 256 | 58 | 66 KiB | 33 KiB | **99 KiB** |
| 3 hours | 1024 | 15 | 65 KiB | 33 KiB | **98 KiB** |
| 3 hours | 4096 | 4 | 67 KiB | 33 KiB | **101 KiB** |
| 10 hours (long race) | 256 | 188 | 218 KiB | 109 KiB | **327 KiB** |
| 10 hours (long race) | 1024 | 48 | 213 KiB | 108 KiB | **321 KiB** |
| 10 hours (long race) | 4096 | 12 | 217 KiB | 110 KiB | **327 KiB** |

## Allocated relation size

`pg_total_relation_size` deltas across the batch, including indexes and TOAST.
PostgreSQL allocates in 8 KiB pages, so these step rather than grow smoothly and
the small parent tables (manifests, parts, generation, identity, upload) are
mostly page granularity rather than data - read `parents` as an upper bound.
`staged` is the exact compressed payload one in-flight upload holds immediately
before completion: a transient second copy that publication then deletes.

| Fixture | Chunk points | Chunk tables | Parents | Allocated / workout | Staged |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 hour | 256 | 48 KiB | 56 KiB | 104 KiB | 34 KiB |
| 1 hour | 1024 | 38 KiB | 42 KiB | 80 KiB | 33 KiB |
| 1 hour | 4096 | 34 KiB | 27 KiB | 61 KiB | 35 KiB |
| 3 hours | 256 | 133 KiB | 142 KiB | 275 KiB | 99 KiB |
| 3 hours | 1024 | 118 KiB | 125 KiB | 243 KiB | 98 KiB |
| 3 hours | 4096 | 78 KiB | 85 KiB | 163 KiB | 101 KiB |
| 10 hours (long race) | 256 | 440 KiB | 435 KiB | 875 KiB | 327 KiB |
| 10 hours (long race) | 1024 | 405 KiB | 400 KiB | 805 KiB | 321 KiB |
| 10 hours (long race) | 4096 | 203 KiB | 216 KiB | 419 KiB | 327 KiB |

## Wall time

Medians across the repeats. `publish` is the `complete()` call alone: validation,
hashing, family writes, the published flip and the outbox event in one transaction.
`full decode` reads every stored sample with no decimation, which the API never
does - it is the decode cost, not a response. `serving read` is the 400-point
downsampled read, and `route read` the 1500-point polyline.

| Fixture | Chunk points | Stage | Publish | Full decode | Serving read (400) | Route read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 hour | 256 | 128 ms | 41 ms | 6 ms | 7 ms | 6 ms |
| 1 hour | 1024 | 55 ms | 42 ms | 5 ms | 6 ms | 5 ms |
| 1 hour | 4096 | 21 ms | 41 ms | 5 ms | 6 ms | 6 ms |
| 3 hours | 256 | 383 ms | 43 ms | 10 ms | 11 ms | 13 ms |
| 3 hours | 1024 | 95 ms | 38 ms | 10 ms | 11 ms | 14 ms |
| 3 hours | 4096 | 27 ms | 38 ms | 10 ms | 12 ms | 14 ms |
| 10 hours (long race) | 256 | 1,324 ms | 94 ms | 33 ms | 35 ms | 38 ms |
| 10 hours (long race) | 1024 | 366 ms | 68 ms | 31 ms | 36 ms | 37 ms |
| 10 hours (long race) | 4096 | 95 ms | 69 ms | 30 ms | 34 ms | 36 ms |

## Methodology

- Fixtures approximate brief 13's shapes: 1 hour (3.6k heart-rate points at 1 Hz
  plus 1.2k route points), 3 hours (10.8k + 3.6k) and a 10-hour race (36k + 12k).
- Data is seeded and deterministic. Heart rate is a slow effort curve plus small
  jitter at one decimal; the route is a wandering loop at seven decimals. Both
  extremes would mislead: a constant series compresses far better than real data,
  uniform noise far worse.
- Every workout is written through the production ingest path - the same manifest
  model, content-hash recipes, staging and publication the device drives. Nothing
  is inserted directly, so the measured rows are rows the system really writes.
- Storage is reported twice on purpose. Exact payload bytes answer *how much data
  is this*; allocated relation size answers *how much disk does it cost*, and only
  the latter includes indexes and overhead. They disagree, and the gap is real.
- A throwaway workout is published before any measurement, so the first
  combination is not charged for allocating every table's and index's first page.
  Allocated deltas are still page-granular; batching and dividing removes most of
  that, but the small parent tables remain an upper bound.
- Timings are medians from a laptop against a containerized PostgreSQL. They rank
  these options against each other. They are **not** evidence about production
  latency, and nothing here should be quoted as a p95.
- Events and activities are omitted so the storage attribution stays clean. They
  are bounded inline families (2,000 and 200 entries) and do not scale with
  duration the way streams and routes do.

## What this supports

Read the tables before the prose. Four things they do show:

1. **Chunk size does not change the payload, but it does change the disk cost.**
   Compressed payload per workout is flat across 256/1,024/4,096 - it is the same
   data, differently divided. Allocated size is not flat: fewer, larger rows mean
   fewer row headers and fewer index entries, and on the 10-hour fixture the
   4,096-point layout allocates roughly half what the 256-point layout does.
2. **An in-flight upload is an exact second copy.** Staged bytes equal published
   payload bytes to the byte, because the same compressed chunk is stored twice
   until the manifest is proven complete. Peak disk during ingest is therefore
   about double the steady-state payload, and completion's delete leaves dead
   tuples that stay allocated until autovacuum runs - the staging table needs
   vacuum headroom, not merely room for what is currently in flight.
3. **A route point costs more than a heart-rate point, by about half again.** On
   the 10-hour fixture heart rate is ~6 bytes/point compressed and route ~9: two
   float8-precision coordinates against one small scalar that compresses well.
   Route is still the smaller family here only because it has a third as many
   points.
4. **The 400-point serving read costs the same as a full decode.** This one
   contradicts the obvious expectation and is the most useful number in the
   document. Downsampling runs after every chunk is inflated, so the budget
   decides response size, not work. Making the budget smaller will not make the
   endpoint faster; only decoding less would, and that would mean storing a
   pre-decimated projection.

What this does **not** settle: whether the immutable-`bytea`-chunk representation
beats the three alternatives brief 6.3 lists. Only option 1 is implemented and
only option 1 is measured here. A claim that this is the best representation
would need the other three built and measured the same way.

On this evidence the recommendation is to keep the current immutable compressed
`bytea` chunks. Payload size does not distinguish the chunk sizes at all, so the
choice rests on allocated cost against retry cost - and those point in opposite
directions.

**On storage alone, 4,096 wins and it is not close.** Going 256 -> 1,024 recovers
only 56% / 25% / 14% of the available allocation saving on the 1-hour, 3-hour and
10-hour fixtures; the rest arrives at 4,096. The advantage grows with workout
length, which is exactly where the storage forecast is most sensitive.

**The case for 1,024 is not in this document.** It is that a failed chunk costs a
quarter as much to re-send over cellular, and that a partially uploaded workout
wastes less work - neither of which is measured here. That is a real argument, but
it is a claim about device networks, not about PostgreSQL.

So: **adopt 4,096 if the 12-month storage forecast is the binding constraint, and
1,024 if upload reliability on cellular is.** Do not read a storage justification
into 1,024 - there isn't one. Settle it with real device retry telemetry before
the gate closes; that measurement, not this one, is the missing input.
