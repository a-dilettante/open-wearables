"""Route serving geometry: budget-driven simplification and polyline encoding.

The stored route is canonical: full-precision timestamped coordinates, split into
the ``HKWorkoutRoute`` parts the recorder produced. Nothing here changes that.
This module builds the *display* projection - a bounded, encoded line - under two
rules the brief makes non-negotiable:

* geometry-aware, never index-striding. Dropping every k-th coordinate deletes
  exactly the switchbacks and hairpins that make a route recognisable, while
  faithfully preserving the straight sections nobody is looking at;
* structural boundaries survive at any budget. The first and last point of every
  part are retained before any simplification runs, so the gap between two parts
  - a pause, a tunnel, a stretch of unusable accuracy - can never be smoothed
  into a line the user did not travel.

Simplification is Douglas-Peucker driven by a point budget rather than a fixed
epsilon. A plain epsilon cannot answer "give me at most N points" without a
search, and the search is what would make the result depend on floating-point
luck. Instead the algorithm keeps the segment with the largest perpendicular
deviation in a heap, splits it at its worst vertex, and repeats until the budget
is spent. That is exactly Douglas-Peucker's recursion, ordered so the most
significant vertex is always the next one bought. It is deterministic, so an
unchanged generation always produces a byte-identical polyline and therefore a
usable ETag.
"""

import heapq
import math
from collections.abc import Sequence
from dataclasses import dataclass

# Longitude degrees shrink toward the poles. Scaling them by cos(latitude) makes
# the deviation metric roughly isotropic, so a 10 m wiggle counts the same in
# Reykjavik as in Quito. Without it a northern route loses its east-west detail
# first, which reads as a straightened road rather than a simplification.
_MIN_LONGITUDE_SCALE = 1e-6


@dataclass(frozen=True)
class RoutePoint:
    """One stored coordinate, still carrying its offset into the workout."""

    elapsed_us: int
    lat: float
    lng: float
    altitude_m: float | None = None
    vertical_accuracy_m: float | None = None


def encode_polyline(points: Sequence[tuple[float, float]]) -> str:
    """Encode (lat, lng) pairs as a Google "encoded polyline algorithm" string.

    Precision 5: coordinates are scaled by 1e5 and rounded, successive values are
    delta-encoded against the previous *scaled* value, each signed delta is
    left-shifted by one with negatives inverted, then emitted little-endian in
    5-bit groups with 0x20 set on every group but the last, and 63 added so the
    result is printable ASCII.

    Rounding is half-away-from-zero, so a coordinate and its mirror image encode
    symmetrically. Delta-encoding against the scaled value means a decoder
    reproduces those scaled integers exactly; the only loss is the single
    rounding step, bounded by 5e-6 degrees.
    """
    chunks: list[str] = []
    previous_lat = 0
    previous_lng = 0

    for latitude, longitude in points:
        scaled_lat = _scale(latitude)
        scaled_lng = _scale(longitude)
        _encode_signed(scaled_lat - previous_lat, chunks)
        _encode_signed(scaled_lng - previous_lng, chunks)
        previous_lat = scaled_lat
        previous_lng = scaled_lng

    return "".join(chunks)


def _scale(value: float) -> int:
    """Round half away from zero at 1e5, the polyline-5 fixed point."""
    scaled = value * 1e5
    return math.floor(scaled + 0.5) if scaled >= 0 else -math.floor(-scaled + 0.5)


def _encode_signed(value: int, out: list[str]) -> None:
    """One signed integer, zig-zag shifted then 5-bit chunked with continuation."""
    shifted = ~(value << 1) if value < 0 else value << 1
    while shifted >= 0x20:
        out.append(chr((0x20 | (shifted & 0x1F)) + 63))
        shifted >>= 5
    out.append(chr(shifted + 63))


def simplify_parts(parts: Sequence[Sequence[RoutePoint]], max_points: int) -> list[list[RoutePoint]]:
    """Reduce the whole route to at most ``max_points`` coordinates.

    The budget is global rather than per-part: a workout paused for thirty
    seconds should not spend half its detail on the two-point stub that follows
    the pause. Every part keeps its own first and last point unconditionally,
    and the remaining budget is auctioned across all parts by deviation, so the
    part with the most geometry to lose buys the most vertices.

    When the mandatory boundary points alone exceed the budget they are all
    returned anyway. Dropping one would silently join two disconnected parts
    into a line the recorder never produced, and a wrong map is worse than a
    coarse one.
    """
    material = [list(part) for part in parts if part]
    if not material:
        return []

    total = sum(len(part) for part in material)
    if total <= max_points:
        return material

    longitude_scale = _longitude_scale(material)

    # Seed with the structural boundaries, then buy interior vertices.
    retained: list[set[int]] = [{0, len(part) - 1} for part in material]
    spent = sum(len(indexes) for indexes in retained)

    heap: list[tuple[float, int, int, int, int]] = []
    for part_index, part in enumerate(material):
        _push_segment(heap, material, part_index, 0, len(part) - 1, longitude_scale)

    while spent < max_points and heap:
        _, part_index, start, end, split = heapq.heappop(heap)
        if split in retained[part_index]:
            continue
        retained[part_index].add(split)
        spent += 1
        _push_segment(heap, material, part_index, start, split, longitude_scale)
        _push_segment(heap, material, part_index, split, end, longitude_scale)

    return [[part[index] for index in sorted(retained[part_index])] for part_index, part in enumerate(material)]


def _push_segment(
    heap: list[tuple[float, int, int, int, int]],
    parts: Sequence[Sequence[RoutePoint]],
    part_index: int,
    start: int,
    end: int,
    longitude_scale: float,
) -> None:
    """Queue a segment by the deviation of its worst interior vertex.

    The key is negated so ``heapq``'s min-heap pops the largest deviation first.
    ``part_index`` and ``start`` break ties deterministically: two segments that
    deviate by exactly the same amount must always be bought in the same order,
    or the polyline - and therefore its ETag - would vary between identical
    requests.
    """
    if end - start < 2:
        return
    deviation, split = _worst_vertex(parts[part_index], start, end, longitude_scale)
    if deviation <= 0.0:
        return
    heapq.heappush(heap, (-deviation, part_index, start, end, split))


def _worst_vertex(
    part: Sequence[RoutePoint],
    start: int,
    end: int,
    longitude_scale: float,
) -> tuple[float, int]:
    """Largest perpendicular distance from the chord, and where it occurs."""
    first = part[start]
    last = part[end]

    base_x = (last.lng - first.lng) * longitude_scale
    base_y = last.lat - first.lat
    base_length_squared = base_x * base_x + base_y * base_y

    worst_distance = -1.0
    worst_index = start + 1

    for index in range(start + 1, end):
        point = part[index]
        offset_x = (point.lng - first.lng) * longitude_scale
        offset_y = point.lat - first.lat

        if base_length_squared == 0.0:
            # A closed chord: the two endpoints coincide, as they do when a
            # recorder emits a stationary run of points. Distance from that
            # single endpoint is then the only meaningful measure.
            distance = math.hypot(offset_x, offset_y)
        else:
            cross = abs(offset_x * base_y - offset_y * base_x)
            distance = cross / math.sqrt(base_length_squared)

        if distance > worst_distance:
            worst_distance = distance
            worst_index = index

    return worst_distance, worst_index


def _longitude_scale(parts: Sequence[Sequence[RoutePoint]]) -> float:
    """cos(mean latitude), floored so a polar route never collapses to zero."""
    latitudes = [point.lat for part in parts for point in part]
    mean_latitude = sum(latitudes) / len(latitudes)
    return max(math.cos(math.radians(mean_latitude)), _MIN_LONGITUDE_SCALE)


__all__ = ["RoutePoint", "encode_polyline", "simplify_parts"]
