# Workout-detail revision webhook

Open Wearables defines the Svix event type `workout_detail.revision.v1` for
consumers that hydrate workout-owned routes and sample streams from the OW API.
The event is a small invalidation authority, not a data-bearing workout export.

```json
{
  "type": "workout_detail.revision.v1",
  "data": {
    "schema_version": 1,
    "event_id": "0e6dfb31-375b-44b4-a05f-15e875d531df",
    "event_type": "published",
    "occurred_at": "2026-08-29T12:00:00Z",
    "event_record_id": "6559c685-2bf6-4aa5-a14f-eabf7b55355e",
    "generation_id": "81a30fed-c0d3-4bf7-9ba6-2b49d1f1ae9b",
    "generation_number": 1,
    "root_content_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "detail_schema_version": 1
  }
}
```

Version 1 has exactly two tagged variants:

- `published` identifies one immutable owned-detail generation. Consumers fetch
  that generation through their owner-scoped OW read path.
- `deleted` means the workout was tombstoned. It uses the same keys, with
  `generation_id` and `root_content_hash` set to `null`; `generation_number` is
  the last published number when one existed.

Provider or account purge is not a third record-level variant. The existing
signed `connection.revoked` event remains authoritative for that lifecycle.
Consumers must ignore unknown future versions or variants rather than treating
them as deletion.

Delivery is at least once. `data.event_id` is the transactional outbox UUID and
the Svix idempotency identity, so consumers must persistently deduplicate it.
Generation numbers are monotonic per `event_record_id`; for the same generation
number, `deleted` dominates `published` so an out-of-order duplicate cannot
resurrect removed detail.

The envelope intentionally excludes user identifiers, provider/source metadata,
workout summary fields, samples, route points, and coordinates.
