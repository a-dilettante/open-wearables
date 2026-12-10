"""Garmin Connect Personal API transport and complete published GET catalogue.

Source: Garmin Personal API Swagger, version 1.0.0 (retrieved 2026-10-23).
Business Health API authentication and payloads are intentionally separate.
"""

import base64
import json
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Literal

import httpx
from pydantic import JsonValue

BASE_URL = "https://personal.connectapi.garmin.com"
TOKEN_PATH = "/personalapitoken-service/personal-api/personal-api-key/token"
PAGE_SIZE = 99
MAX_DOWNLOAD_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class PersonalToken:
    access_token: str = field(repr=False)
    expires_at: datetime


@dataclass(frozen=True)
class PersonalEndpoint:
    key: str
    domain: str
    path: str
    history_mode: Literal["date", "list", "snapshot", "activity"]
    window_days: int
    query_dates: tuple[str, ...] = ()
    supported: bool = True


@dataclass(frozen=True)
class PersonalPage:
    records: list[JsonValue]
    next_cursor: str | None = None


PERSONAL_ENDPOINTS: tuple[PersonalEndpoint, ...] = (
    PersonalEndpoint("activity", "activities", "/activity-service/activity/{activityId}", "activity", 0, ()),
    PersonalEndpoint(
        "activity_workouts", "activity_workouts", "/activity-service/activity/{activityId}/workouts", "activity", 0, ()
    ),
    PersonalEndpoint(
        "activities",
        "activities",
        "/activitylist-service/activities/search/activities",
        "list",
        0,
        ("startDate", "endDate"),
    ),
    PersonalEndpoint("heart_rate_zones", "heart_rate_zones", "/biometric-service/heartRateZones/v2", "snapshot", 0, ()),
    PersonalEndpoint(
        "activity_files", "activity_files", "/download-service/files/activity/{activityId}", "activity", 0, ()
    ),
    PersonalEndpoint("fitness_age", "fitness_age", "/fitnessage-service/fitnessage/v2/{calendarDate}", "date", 1, ()),
    PersonalEndpoint(
        "weight_goals",
        "weight_goals",
        "/goal-service/goal/user/effective/weightgoal/{startDate}/{endDate}",
        "date",
        30,
        (),
    ),
    PersonalEndpoint("hrv", "hrv", "/hrv-service/hrv/{calendarDate}", "date", 1, ()),
    # VO2 max per day: MaxMetDTO{generic, cycling, rowing}, each VO2MaxDTO{calendarDate, vo2MaxPreciseValue, ...}.
    PersonalEndpoint(
        "maxmet", "vo2_max", "/metrics-service/metrics/maxmet/daily/{startDate}/{endDate}", "date", 30, ()
    ),
    PersonalEndpoint("hrv_summaries", "hrv", "/hrv-service/hrv/daily/{fromDate}/{toDate}", "date", 30, ()),
    PersonalEndpoint("nutrition", "nutrition", "/nutrition-service/food/logs/{date}", "date", 1, ()),
    PersonalEndpoint(
        "menstrual_cycle_summary",
        "reproductive_health",
        "/periodichealth-service/menstrualcycle/summary/{calendarDate}",
        "date",
        1,
        (),
    ),
    PersonalEndpoint(
        "menstrual_cycle_day",
        "reproductive_health",
        "/periodichealth-service/menstrualcycle/dayview/{calendarDate}",
        "date",
        1,
        ("todayDate",),
    ),
    PersonalEndpoint("sleep", "sleep", "/sleep-service/sleep/dailySleep", "date", 1, ("date",)),
    PersonalEndpoint(
        "sleep_summaries",
        "sleep",
        "/sleep-service/sleep/dailySleepSummariesByDate",
        "date",
        31,
        ("startDate", "endDate"),
    ),
    PersonalEndpoint("profile", "profile", "/userprofile-service/userprofile/settings", "snapshot", 0, ()),
    PersonalEndpoint(
        "hydration", "hydration", "/usersummary-service/stats/hydration/daily/{startDate}/{endDate}", "date", 31, ()
    ),
    PersonalEndpoint(
        "steps", "movement", "/usersummary-service/stats/steps/daily/{startDate}/{endDate}", "date", 28, ()
    ),
    PersonalEndpoint(
        "stress", "stress", "/usersummary-service/stats/stress/daily/{startDate}/{endDate}", "date", 28, ()
    ),
    PersonalEndpoint(
        "daily_summary", "daily_summary", "/usersummary-service/usersummary/daily", "date", 1, ("calendarDate",)
    ),
    PersonalEndpoint(
        "daily_summaries",
        "daily_summary",
        "/usersummary-service/v2/dailysummaries",
        "date",
        365,
        ("startDate", "endDate"),
    ),
    # Published, but Garmin answers HTTP 400 to every range (owner account,
    # 30-day and 3-day windows alike; independently reported by other Personal
    # API clients). "weight" below returns the same weigh-ins with includeAll.
    PersonalEndpoint(
        "weight_all", "weight", "/weight-service/weight/all/{startDate}/{endDate}", "date", 30, (), supported=False
    ),
    PersonalEndpoint("weight", "weight", "/weight-service/weight/range/{startDate}/{endDate}", "date", 30, ()),
    PersonalEndpoint(
        "body_battery",
        "body_battery",
        "/wellness-service/wellness/bodyBattery/reports/daily",
        "date",
        31,
        ("startDate", "endDate"),
    ),
    PersonalEndpoint("spo2", "spo2", "/wellness-service/wellness/daily/spo2acclimation/{calendarDate}", "date", 1, ()),
    PersonalEndpoint("heart_rate", "heart_rate", "/wellness-service/wellness/dailyHeartRate", "date", 1, ("date",)),
    PersonalEndpoint(
        "wellness_activity",
        "wellness_activity",
        "/wellnessactivity-service/activity/summary/range/{fromDate}/{untilDate}",
        "date",
        30,
        (),
    ),
)
PERSONAL_ENDPOINT_BY_KEY = {endpoint.key: endpoint for endpoint in PERSONAL_ENDPOINTS}
SYNCED_PERSONAL_ENDPOINTS = tuple(endpoint for endpoint in PERSONAL_ENDPOINTS if endpoint.supported)


class GarminPersonalError(Exception):
    """Credential-safe transport error; never include provider bodies or headers."""

    def __init__(self, status_code: int, retry_after: str | None = None):
        self.status_code = status_code
        self.retry_after = retry_after
        super().__init__(f"Garmin Personal API request failed (HTTP {status_code})")


class GarminPersonalClient:
    """Stateless client; the owning service persists and locks token renewal."""

    def __init__(self, api_key: str, *, transport: httpx.BaseTransport | None = None):
        if not api_key.strip():
            raise ValueError("Garmin Personal API key is required")
        self._api_key = api_key.strip()
        self._transport = transport

    def _request(
        self,
        method: str,
        path: str,
        access_token: str | None = None,
        params: dict[str, str | int] | None = None,
        binary: bool = False,
    ) -> bytes:
        authorization = f"Bearer {access_token}" if access_token else f"ApiKey {self._api_key}"
        accept = "*/*" if path == TOKEN_PATH or binary else "application/json"
        headers = {"Authorization": authorization, "Accept": accept}
        try:
            with (
                httpx.Client(transport=self._transport, timeout=60, follow_redirects=False) as client,
                client.stream(method, BASE_URL + path, headers=headers, params=params) as response,
            ):
                if response.status_code >= 300:
                    raise GarminPersonalError(response.status_code, response.headers.get("Retry-After"))
                size = 0
                chunks: list[bytes] = []
                for chunk in response.iter_bytes():
                    size += len(chunk)
                    if size > MAX_DOWNLOAD_BYTES:
                        raise ValueError("Garmin Personal API response exceeds size limit")
                    chunks.append(chunk)
                return b"".join(chunks)
        except httpx.HTTPError:
            # Request reprs retain the Authorization header; avoid chained credentials.
            raise GarminPersonalError(503) from None

    def obtain_token(self) -> PersonalToken:
        raw = self._request("POST", TOKEN_PATH).decode().strip()
        try:
            # Garmin currently returns a plain-text JWT, not an OAuth JSON envelope.
            token = raw.strip('"')
            encoded = token.split(".")[1]
            payload = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
            expiry = datetime.fromtimestamp(float(payload["exp"]), tz=timezone.utc)
            if expiry <= datetime.now(timezone.utc):
                raise ValueError
        except (IndexError, KeyError, TypeError, ValueError, OverflowError):
            raise ValueError("Garmin token endpoint returned an invalid or expired token") from None
        return PersonalToken(token, expiry)

    @staticmethod
    def _activity_id(value: str | None) -> str:
        if value is None or not value.isascii() or not value.isdecimal() or int(value) <= 0:
            raise ValueError("Garmin activity ID must be a positive integer")
        return value

    def fetch_page(
        self,
        endpoint: PersonalEndpoint,
        start: date | None,
        end: date | None,
        cursor: str | None,
        access_token: str,
    ) -> PersonalPage:
        if not endpoint.supported:
            raise ValueError(f"Garmin endpoint {endpoint.key} is not synced")
        params: dict[str, str | int] = {}
        path = endpoint.path
        if endpoint.history_mode == "activity":
            path = path.replace("{activityId}", self._activity_id(cursor))
            if endpoint.key == "activity_files":
                raise ValueError("Use download_activity for original activity archives")
        elif endpoint.history_mode == "date":
            if start is None or end is None or end < start:
                raise ValueError("An ordered Garmin date range is required")
            if (end - start).days >= endpoint.window_days:
                raise ValueError("Garmin endpoint date range exceeds configured window")
            for placeholder, value in (
                ("startDate", start),
                ("fromDate", start),
                ("endDate", end),
                ("toDate", end),
                ("untilDate", end),
                ("calendarDate", start),
                ("date", start),
            ):
                path = path.replace("{" + placeholder + "}", value.isoformat())
            for name in endpoint.query_dates:
                value = (
                    end if name == "endDate" else datetime.now(timezone.utc).date() if name == "todayDate" else start
                )
                params[name] = value.isoformat()
        elif endpoint.history_mode == "list":
            offset = int(cursor or 0)
            if offset < 0:
                raise ValueError("Garmin activity cursor must be non-negative")
            params.update(start=offset, limit=PAGE_SIZE, excludeChildren="false", sortOrder="desc")
            if start:
                params["startDate"] = start.isoformat()
            if end:
                params["endDate"] = end.isoformat()
        if endpoint.key == "weight":
            params["includeAll"] = "true"
        if endpoint.key == "menstrual_cycle_day":
            params["includeAnalysis"] = "true"
        raw = self._request("GET", path, access_token, params)
        payload = json.loads(raw) if raw else None
        records = payload if isinstance(payload, list) else [payload] if payload is not None else []
        next_cursor = None
        if endpoint.history_mode == "list":
            if not isinstance(payload, list):
                raise ValueError("Garmin activity search returned an unexpected response shape")
            if len(records) >= PAGE_SIZE:
                next_cursor = str(int(cursor or 0) + len(records))
        return PersonalPage(records, next_cursor)

    def download_activity(self, activity_id: str, access_token: str) -> bytes:
        activity_id = self._activity_id(activity_id)
        content = self._request("GET", f"/download-service/files/activity/{activity_id}", access_token, binary=True)
        if not content:
            raise ValueError("Garmin original activity archive was empty")
        return content
