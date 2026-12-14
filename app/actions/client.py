"""Client for the iTrackLive vehicle-tracking API.

iTrackLive publishes no API documentation we have. Everything here follows the Gundi v1 connector
(PADAS/gundi-integration-itracklive-v1), which runs against the live API:

- Every request is a form-encoded POST carrying the account's API key as the field `auth`. There is
  no login step.
- `POST {api root}unit_list` with `auth` and `filter=current` lists the account's vehicles; each has
  a `UID` and a `Name`.
- `POST {api root}data` with `auth`, `uid`, `from` and `to` returns a JSON list of positions, each
  `{"DateTime", "Lat", "Lon", "Speed", "Direction"}`.
- Times, both sent and received, are written `YYYY/MM/DD HH:MM:SS` with no timezone. v1 reads and
  writes them as UTC; see API_TIMEZONE.

This module is independent of Gundi: functions take plain values, return plain values, and raise the
exceptions below. Retries and time budgets are the caller's concern.

The API key travels in the request body, which no error raised here ever quotes: the template's
redaction masks fields named like "api_key" or "token", but not "auth".
"""
import json
import math
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)  # as in the v1 connector

TIME_FORMAT = "%Y/%m/%d %H:%M:%S"
# The timezone iTrackLive's times are written in: UTC, as v1 assumes for the times it sends and reads.
# Confirmed on live data (2026-12-14): positions taken at 15:01 UTC arrived by a 15:11 UTC run, where
# South African time would have put them 2 hours in the future.
API_TIMEZONE = timezone.utc

# How much of an unreadable position is kept as a sample for the activity log.
SAMPLE_LENGTH = 200


# Errors

class ITrackLiveError(Exception):
    """Base class for iTrackLive client errors."""


class ITrackLiveConnectionError(ITrackLiveError):
    """iTrackLive could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error: Exception):
        self.what = what
        self.error = error
        super().__init__(f"Could not reach iTrackLive for the {what} request: {type(error).__name__}")


class ITrackLiveInvalidURL(ITrackLiveError):
    """The API root can't be sent to: a settings problem, not iTrackLive being unreachable, so not retried."""

    def __init__(self, *, what: str):
        self.what = what
        super().__init__(f"The iTrackLive API URL can't be used for the {what} request: check the connection's "
                         "base URL")


class ITrackLiveBadResponse(ITrackLiveError):
    """iTrackLive answered with a success status but a body that can't be read."""

    def __init__(self, *, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"iTrackLive returned an unreadable {what} response: {reason}")


class ITrackLiveRequestRejected(ITrackLiveError):
    """iTrackLive answered with an error status."""

    def __init__(self, *, what: str, status_code: int):
        self.what = what
        self.status_code = status_code
        super().__init__(f"iTrackLive rejected the {what} request: HTTP {status_code}")


class ITrackLiveUnauthorized(ITrackLiveRequestRejected):
    """HTTP 401: the API key was refused."""


class ITrackLiveForbidden(ITrackLiveRequestRejected):
    """HTTP 403: the API key may not read this resource."""


class ITrackLiveNotFound(ITrackLiveRequestRejected):
    """HTTP 404: e.g. a vehicle iTrackLive no longer knows."""


class ITrackLiveRateLimited(ITrackLiveRequestRejected):
    """HTTP 429: iTrackLive is throttling the account."""


_REJECTIONS = {401: ITrackLiveUnauthorized, 403: ITrackLiveForbidden, 404: ITrackLiveNotFound,
               429: ITrackLiveRateLimited}


# Values

class Vehicle(NamedTuple):
    # The UID as v1 wrote it, str(UID): its device id in Gundi (so EarthRanger keeps the v1 subject) and the
    # key of its saved state.
    id: str
    # The UID its positions are requested with, as v1 sent it: int(UID) as text where that can be read.
    uid: str
    name: Optional[str]


class VehicleList(list):
    """The vehicles of an account, and how many records could not be used."""

    def __init__(self, vehicles=(), *, unreadable: int = 0):
        super().__init__(vehicles)
        # Records without a UID, which can't be fetched.
        self.unreadable = unreadable


class Position(NamedTuple):
    recorded_at: datetime  # in UTC
    timestamp_ms: int
    latitude: float
    longitude: float
    # None when iTrackLive sent none, or one that can't be read: the position is still sent, without it.
    speed: Optional[int]
    direction: Optional[int]


class Positions(list):
    """A vehicle's positions, and how many could not be read, with a sample of the last of them."""

    def __init__(self, positions=(), *, unreadable: int = 0, sample: Optional[str] = None):
        super().__init__(positions)
        self.unreadable = unreadable
        self.sample = sample


# Pure helpers

def _text(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def format_time(moment: datetime) -> str:
    """A time as iTrackLive's `from` and `to` take it."""
    return moment.astimezone(API_TIMEZONE).strftime(TIME_FORMAT)


def _request_uid(uid: Any) -> Optional[str]:
    """The UID positions are requested with, as v1 sent it: int(UID) as text, so 12345.0 and " 12345" are both
    "12345". A UID int() can't read (v1 crashed on it) is sent as its text."""
    if _text(uid) is None:
        return None
    try:
        return str(int(uid))
    except (TypeError, ValueError, OverflowError):
        return _text(uid)


def vehicle_from_record(record: Any) -> Optional[Vehicle]:
    """A `unit_list` record as a Vehicle, or None if it has no UID."""
    if not isinstance(record, dict):
        return None
    raw = record.get("UID")
    uid = _request_uid(raw)
    if uid is None:
        return None
    # The device id is str(UID), exactly as v1 sent it: normalising it (12345.0 to "12345", say) would make
    # EarthRanger start a new subject for the vehicle at cutover.
    return Vehicle(id=str(raw), uid=uid, name=_text(record.get("Name")))


def _number(value: Any) -> Optional[float]:
    """A finite number from a number or numeric text, as v1's pydantic float fields took them."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):  # OverflowError: an integer too large for a float
        return None
    return number if math.isfinite(number) else None


def _integer(value: Any) -> Optional[int]:
    """An integer as v1's pydantic int fields took it: fractions truncated (12.5 is 12), integer text read
    ("42" is 42); null, text that isn't an integer ("12.5", "north") and booleans can't be read."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else None
    try:
        return int(str(value).strip())
    except ValueError:
        return None


def parse_position(item: Any) -> Optional[Position]:
    """A `data` item as a Position, or None if its time or location can't be read.

    Speed and Direction only fill the observation's extra data, so one that's missing or can't be read is left
    out rather than losing the position (v1 stopped on it, and every vehicle after it).
    """
    if not isinstance(item, dict) or not isinstance(item.get("DateTime"), str):
        return None
    try:
        local = datetime.strptime(item["DateTime"].strip(), TIME_FORMAT)
    except ValueError:
        return None
    recorded_at = local.replace(tzinfo=API_TIMEZONE).astimezone(timezone.utc)
    latitude, longitude = _number(item.get("Lat")), _number(item.get("Lon"))
    if latitude is None or longitude is None:
        return None
    speed, direction = _integer(item.get("Speed")), _integer(item.get("Direction"))
    return Position(recorded_at=recorded_at, timestamp_ms=int(recorded_at.timestamp()) * 1000,
                    latitude=latitude, longitude=longitude, speed=speed, direction=direction)


def _sample(item: Any) -> str:
    return json.dumps(item, default=str)[:SAMPLE_LENGTH]


def parse_positions(items: List[Any]) -> Positions:
    """The positions of a `data` answer, counting what can't be read rather than failing on it.

    v1 stopped the vehicle, and every vehicle after it, on any position it couldn't read.
    """
    positions, unreadable, sample = [], 0, None
    for item in items:
        position = parse_position(item)
        if position is None:
            unreadable, sample = unreadable + 1, _sample(item)
        else:
            positions.append(position)
    return Positions(positions, unreadable=unreadable, sample=sample)


# Requests

def _url(base_url: str, path: str) -> str:
    # v1 appended the path to the stored endpoint as is, so endpoints were stored ending in "/".
    return f"{base_url.rstrip('/')}/{path}"


async def _post(base_url: str, path: str, form: Dict[str, str], *, what: str, timeout: httpx.Timeout,
                http: Optional[httpx.AsyncClient]) -> Any:
    """POST a form and return its JSON answer (None for an empty body). Errors never quote the form."""
    try:
        if http is not None:
            response = await http.post(_url(base_url, path), data=form, timeout=timeout)
        else:
            async with httpx.AsyncClient(timeout=timeout) as client:
                response = await client.post(_url(base_url, path), data=form)
    except httpx.InvalidURL:
        raise ITrackLiveInvalidURL(what=what) from None
    except (httpx.TransportError, httpx.DecodingError) as e:
        raise ITrackLiveConnectionError(what=what, error=e) from e
    if not 200 <= response.status_code < 300:
        raise _REJECTIONS.get(response.status_code, ITrackLiveRequestRejected)(
            what=what, status_code=response.status_code)
    if not response.content.strip():
        return None
    try:
        return response.json()
    except ValueError:
        # v1 crashed here (it read the body outside its error handling).
        raise ITrackLiveBadResponse(what=what, reason="not JSON") from None


async def list_units(base_url: str, api_key: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                     http: Optional[httpx.AsyncClient] = None) -> VehicleList:
    """The account's vehicles, as v1 listed them (`filter=current`)."""
    what = "vehicle list"
    body = await _post(base_url, "unit_list", {"auth": api_key, "filter": "current"}, what=what,
                       timeout=timeout, http=http)
    if body is None:
        # Not "no vehicles", which is []: an empty answer says nothing about the key, so a connection test
        # must not pass on it (v1 crashed on it).
        raise ITrackLiveBadResponse(what=what, reason="empty body")
    if not isinstance(body, list):
        raise ITrackLiveBadResponse(what=what, reason="expected a JSON list")
    vehicles = [vehicle for vehicle in map(vehicle_from_record, body) if vehicle]
    return VehicleList(vehicles, unreadable=len(body) - len(vehicles))


async def get_positions(base_url: str, api_key: str, uid: str, start: datetime, end: datetime, *,
                        timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                        http: Optional[httpx.AsyncClient] = None) -> Positions:
    """A vehicle's positions between two times, in the order iTrackLive sent them."""
    what = "positions"
    form = {"auth": api_key, "uid": uid, "from": format_time(start), "to": format_time(end)}
    body = await _post(base_url, "data", form, what=what, timeout=timeout, http=http)
    if body is None:
        return Positions()
    if not isinstance(body, list):
        raise ITrackLiveBadResponse(what=what, reason="expected a JSON list")
    return parse_positions(body)
