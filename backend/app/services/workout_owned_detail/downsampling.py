"""Scalar-stream downsampling for the serving API.

Activity Details Premium accepts at most 600 points per timeline series. A stored
heart-rate stream is routinely thousands, so something has to go - and *what* goes
decides whether the chart is a smaller version of the truth or a different claim
about the workout.

Plain index-striding is the wrong answer, and the brief forbids it. Keeping every
k-th sample silently deletes the peak of a hill sprint and the trough of a
recovery interval, because a maximum is one sample wide and striding hits it only
by luck. The user then sees a lower maximum than their watch reported, with
nothing in the response to say so.

The algorithm below is min/max extrema decimation with mandatory anchors:

1. **Anchors are chosen first and are never dropped.** They are the first and
   last sample; the samples on either side of every declared gap; and, for an
   interval axis, both samples around any point where one interval ends before
   the next begins. These carry the shape of the *timeline* rather than of the
   values: lose one and a gap closes up, or an interval boundary moves.
2. **The remaining budget buys extrema.** The sample index range is cut into
   ``K = (budget - anchors) // 2`` equal buckets and each bucket contributes its
   minimum and its maximum, first occurrence wins. Every local peak survives,
   because a peak is by definition the maximum of whatever bucket contains it.
3. **The union is returned in original order**, so the series stays monotonic in
   elapsed time and a consumer can plot it directly.

Two consequences worth stating plainly:

* the result holds at most ``max_points`` samples, *except* when the anchors
  alone exceed the budget. Then every anchor is still returned. A response that
  quietly merged the two sides of a gap to respect a display limit would be a
  fabricated continuity, and the count is the cheaper thing to give up;
* it is deterministic. The same stored generation and the same budget always
  produce the same samples, which is what makes the ETag on this endpoint mean
  anything.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field


@dataclass(frozen=True)
class StreamSample:
    """One stored sample. ``end_elapsed_us`` is set only on an interval axis."""

    elapsed_us: int
    value: float
    end_elapsed_us: int | None = None


@dataclass(frozen=True)
class Gap:
    """A declared hole in the metric. Missing is never zero, so gaps are stated."""

    start_elapsed_us: int
    end_elapsed_us: int


@dataclass
class DownsampleResult:
    """The samples to serve, and whether anything was dropped to get them."""

    samples: list[StreamSample] = field(default_factory=list)
    downsampled: bool = False


def downsample(
    samples: Sequence[StreamSample],
    gaps: Sequence[Gap],
    max_points: int,
) -> DownsampleResult:
    """Reduce a scalar stream to a display budget without losing its shape."""
    total = len(samples)
    if total <= max_points:
        return DownsampleResult(samples=list(samples), downsampled=False)

    anchors = _anchor_indexes(samples, gaps)
    budget = max_points - len(anchors)
    buckets = budget // 2 if budget > 0 else 0

    kept = set(anchors)
    kept.update(_extrema_indexes(samples, buckets))

    return DownsampleResult(samples=[samples[index] for index in sorted(kept)], downsampled=True)


def _anchor_indexes(samples: Sequence[StreamSample], gaps: Sequence[Gap]) -> set[int]:
    """First, last, both sides of every gap, and every interval discontinuity."""
    last = len(samples) - 1
    anchors: set[int] = {0, last}

    for gap in gaps:
        before = _last_index_at_or_before(samples, gap.start_elapsed_us)
        if before is not None:
            anchors.add(before)
        after = _first_index_at_or_after(samples, gap.end_elapsed_us)
        if after is not None:
            anchors.add(after)

    # An interval sample whose end does not meet the next sample's start is a
    # boundary in its own right: the metric genuinely stops being observed
    # there. Both sides are kept, so the break survives at any budget.
    for index in range(last):
        end = samples[index].end_elapsed_us
        if end is not None and end < samples[index + 1].elapsed_us:
            anchors.add(index)
            anchors.add(index + 1)

    return anchors


def _extrema_indexes(samples: Sequence[StreamSample], buckets: int) -> set[int]:
    """Per-bucket minimum and maximum over equal slices of the index range.

    Buckets are cut on index rather than on elapsed time because an empty
    time-bucket would forfeit part of the budget and leave the chart coarser
    than the caller asked for. Gaps are already represented by their anchors, so
    index buckets cost no honesty here.
    """
    if buckets <= 0:
        return set()

    total = len(samples)
    chosen: set[int] = set()

    for bucket in range(buckets):
        start = (bucket * total) // buckets
        end = ((bucket + 1) * total) // buckets
        if start >= end:
            continue

        lowest = start
        highest = start
        for index in range(start + 1, end):
            value = samples[index].value
            # Strict comparisons keep the first occurrence of a repeated
            # extreme, so a flat run always resolves to the same index.
            if value < samples[lowest].value:
                lowest = index
            if value > samples[highest].value:
                highest = index

        chosen.add(lowest)
        chosen.add(highest)

    return chosen


def _last_index_at_or_before(samples: Sequence[StreamSample], elapsed_us: int) -> int | None:
    for index in range(len(samples) - 1, -1, -1):
        if samples[index].elapsed_us <= elapsed_us:
            return index
    return None


def _first_index_at_or_after(samples: Sequence[StreamSample], elapsed_us: int) -> int | None:
    for index, sample in enumerate(samples):
        if sample.elapsed_us >= elapsed_us:
            return index
    return None


__all__ = ["DownsampleResult", "Gap", "StreamSample", "downsample"]
