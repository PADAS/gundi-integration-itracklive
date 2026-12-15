"""Tests for the iTrackLive API client.

The request and parsing cases follow itracklive_v2_migration.feature (in gundi-integration-itracklive-v1);
the positions are the shapes the v1 connector read, and the ones it stopped on.
"""
from datetime import datetime, timezone
from urllib.parse import parse_qs

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    ITrackLiveBadResponse,
    ITrackLiveConnectionError,
    ITrackLiveForbidden,
    ITrackLiveInvalidURL,
    ITrackLiveNotFound,
    ITrackLiveRateLimited,
    ITrackLiveRequestRejected,
    ITrackLiveUnauthorized,
)

BASE_URL = "https://itracklive.example.test/itl/api/"
KEY = "k3ySECRET"
START = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
END = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


def form(route):
    return {key: values[0] for key, values in parse_qs(route.calls.last.request.content.decode()).items()}


def position(**overrides):
    item = {"DateTime": "2026/12/11 10:15:00", "Lat": -33.5, "Lon": 26.1, "Speed": 42, "Direction": 180}
    item.update(overrides)
    return item


# Requests

@pytest.mark.asyncio
async def test_the_vehicle_list_is_requested_as_v1_did():
    with respx.mock:
        route = respx.post(f"{BASE_URL}unit_list").mock(
            return_value=httpx.Response(200, json=[{"UID": 101, "Name": "Game Drive 3"}]))
        vehicles = await client.list_units(BASE_URL, KEY)
    request = route.calls.last.request
    assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
    assert form(route) == {"auth": KEY, "filter": "current"}
    assert vehicles == [client.Vehicle(id="101", uid="101", name="Game Drive 3")]


@pytest.mark.asyncio
async def test_positions_are_requested_with_the_uid_as_text_and_v1_time_format():
    with respx.mock:
        route = respx.post(f"{BASE_URL}data").mock(return_value=httpx.Response(200, json=[]))
        await client.get_positions(BASE_URL, KEY, "101", START, END)
    assert form(route) == {"auth": KEY, "uid": "101", "from": "2026/12/11 10:00:00", "to": "2026/12/11 12:00:00"}


@pytest.mark.asyncio
async def test_a_base_url_without_a_trailing_slash_still_reaches_the_api():
    with respx.mock:
        route = respx.post(f"{BASE_URL}unit_list").mock(return_value=httpx.Response(200, json=[]))
        await client.list_units(BASE_URL.rstrip("/"), KEY)
    assert route.called


@pytest.mark.asyncio
@pytest.mark.parametrize("status, error", [
    (401, ITrackLiveUnauthorized), (403, ITrackLiveForbidden), (404, ITrackLiveNotFound),
    (429, ITrackLiveRateLimited), (500, ITrackLiveRequestRejected), (502, ITrackLiveRequestRejected),
])
async def test_an_error_status_raises_its_error_without_quoting_the_key(status, error):
    with respx.mock:
        respx.post(f"{BASE_URL}data").mock(return_value=httpx.Response(status, text=f"auth={KEY} refused"))
        with pytest.raises(error) as raised:
            await client.get_positions(BASE_URL, KEY, "101", START, END)
    assert raised.value.status_code == status
    assert KEY not in str(raised.value) and KEY not in repr(raised.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("exception", [httpx.ConnectError("down"), httpx.ReadTimeout("slow")])
async def test_a_connection_failure_is_a_connection_error(exception):
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(side_effect=exception)
        with pytest.raises(ITrackLiveConnectionError) as raised:
            await client.list_units(BASE_URL, KEY)
    assert raised.value.error is exception
    assert KEY not in str(raised.value)


@pytest.mark.asyncio
async def test_a_body_that_is_not_json_is_a_bad_response():
    with respx.mock:
        respx.post(f"{BASE_URL}data").mock(return_value=httpx.Response(200, text="<html>error</html>"))
        with pytest.raises(ITrackLiveBadResponse, match="not JSON"):
            await client.get_positions(BASE_URL, KEY, "101", START, END)


@pytest.mark.asyncio
@pytest.mark.parametrize("call", ["list_units", "get_positions"])
async def test_a_json_answer_that_is_not_a_list_is_a_bad_response(call):
    with respx.mock:
        respx.post(url__startswith=BASE_URL).mock(return_value=httpx.Response(200, json={"error": "invalid auth"}))
        with pytest.raises(ITrackLiveBadResponse, match="expected a JSON list"):
            if call == "list_units":
                await client.list_units(BASE_URL, KEY)
            else:
                await client.get_positions(BASE_URL, KEY, "101", START, END)


@pytest.mark.asyncio
async def test_an_empty_body_is_no_positions():
    with respx.mock:
        respx.post(f"{BASE_URL}data").mock(return_value=httpx.Response(200, content=b"  "))
        assert await client.get_positions(BASE_URL, KEY, "101", START, END) == []


@pytest.mark.asyncio
async def test_an_empty_vehicle_list_body_is_a_bad_response_not_an_empty_account():
    """An empty answer says nothing about the key, so a connection test can't pass on it; [] is no vehicles."""
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(return_value=httpx.Response(200, content=b""))
        with pytest.raises(ITrackLiveBadResponse, match="empty body"):
            await client.list_units(BASE_URL, KEY)


@pytest.mark.asyncio
async def test_an_api_url_httpx_cant_send_to_is_an_invalid_url_not_a_connection_error():
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(side_effect=httpx.InvalidURL("bad host"))
        with pytest.raises(ITrackLiveInvalidURL) as raised:
            await client.list_units(BASE_URL, KEY)
    assert not isinstance(raised.value, ITrackLiveConnectionError)
    assert KEY not in str(raised.value)


@pytest.mark.asyncio
async def test_a_shared_http_client_is_used_when_given():
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(return_value=httpx.Response(200, json=[]))
        async with httpx.AsyncClient() as http:
            assert await client.list_units(BASE_URL, KEY, http=http) == []


# Vehicles

@pytest.mark.asyncio
async def test_records_without_a_uid_are_counted_not_listed():
    records = [{"UID": 101, "Name": "one"}, {"Name": "no uid"}, {"UID": None}, {"UID": "  "}, "junk",
               {"UID": "A1"}, {"UID": 102}]
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(return_value=httpx.Response(200, json=records))
        vehicles = await client.list_units(BASE_URL, KEY)
    # "A1" is kept: v1 crashed the whole run on a UID that isn't a number; v2 sends it as given.
    assert [vehicle.id for vehicle in vehicles] == ["101", "A1", "102"]
    assert vehicles[2].name is None
    assert vehicles.unreadable == 4


@pytest.mark.asyncio
async def test_a_uid_is_read_as_v1_sent_it():
    """v1 requested positions with int(UID), but sent str(UID) as the device id: both are kept, so EarthRanger
    keeps each vehicle's v1 subject."""
    records = [{"UID": 101.0}, {"UID": " 102 "}, {"UID": 103.5}, {"UID": "A1"}, {"UID": 10 ** 400}]
    with respx.mock:
        respx.post(f"{BASE_URL}unit_list").mock(return_value=httpx.Response(200, json=records))
        vehicles = await client.list_units(BASE_URL, KEY)
    assert [vehicle.id for vehicle in vehicles][:4] == ["101.0", " 102 ", "103.5", "A1"]
    assert [vehicle.uid for vehicle in vehicles] == ["101", "102", "103", "A1", str(10 ** 400)]


# Positions

def test_a_position_is_read_as_utc_with_v1_types():
    parsed = client.parse_position(position())
    assert parsed == client.Position(
        recorded_at=datetime(2026, 12, 11, 10, 15, tzinfo=timezone.utc), timestamp_ms=1796984100000,
        latitude=-33.5, longitude=26.1, speed=42, direction=180)


@pytest.mark.parametrize("overrides, speed, direction", [
    ({"Direction": 12.5}, 42, 12),    # v1 truncated fractions
    ({"Speed": "42"}, 42, 180),       # and read integer text
    ({"Speed": 42.9, "Direction": "7"}, 42, 7),
])
def test_speed_and_direction_are_coerced_to_integers_as_v1_did(overrides, speed, direction):
    parsed = client.parse_position(position(**overrides))
    assert (parsed.speed, parsed.direction) == (speed, direction)


def test_coordinates_given_as_text_are_read_as_v1_did():
    parsed = client.parse_position(position(Lat="-33.5", Lon="26.1"))
    assert (parsed.latitude, parsed.longitude) == (-33.5, 26.1)


@pytest.mark.parametrize("overrides, speed, direction", [
    ({"Speed": None}, None, 180),    # v1 stopped the vehicle, and every vehicle after it, on each of these
    ({"Direction": "north"}, 42, None),
    ({"Speed": "12.5"}, None, 180),
    ({"Speed": True, "Direction": None}, None, None),
])
def test_a_speed_or_direction_that_cant_be_read_is_left_out_and_the_position_kept(overrides, speed, direction):
    parsed = client.parse_position(position(**overrides))
    assert (parsed.speed, parsed.direction) == (speed, direction)
    assert parsed.timestamp_ms == 1796984100000


@pytest.mark.parametrize("overrides", [
    {"Lat": 10 ** 400},              # an integer too large for a float: OverflowError, not a crash
    {"Lat": "abc"},
    {"Lon": None},
    {"Lat": float("nan")},
    {"DateTime": "not a date"},
    {"DateTime": "2026-12-11T10:15:00Z"},
    {"DateTime": 1796984100},
])
def test_a_position_that_cant_be_read_is_none(overrides):
    assert client.parse_position(position(**overrides)) is None


@pytest.mark.parametrize("item", [None, [], "2026/12/11 10:15:00", {}])
def test_an_item_that_isnt_a_position_is_none(item):
    assert client.parse_position(item) is None


@pytest.mark.asyncio
async def test_unreadable_positions_are_counted_and_the_rest_kept():
    items = [position(), position(Lat=None), position(DateTime="2026/12/11 10:16:00"), "junk"]
    with respx.mock:
        respx.post(f"{BASE_URL}data").mock(return_value=httpx.Response(200, json=items))
        positions = await client.get_positions(BASE_URL, KEY, "101", START, END)
    assert [p.recorded_at.minute for p in positions] == [15, 16]
    assert positions.unreadable == 2
    assert positions.sample == '"junk"'


def test_a_long_unreadable_item_is_sampled_short():
    positions = client.parse_positions([position(Lat=None, Note="x" * 1000)])
    assert len(positions.sample) == client.SAMPLE_LENGTH


def test_times_follow_the_api_timezone(monkeypatch):
    """Open question Q1: if iTrackLive uses SAST, changing API_TIMEZONE converts both ways."""
    from datetime import timedelta
    monkeypatch.setattr(client, "API_TIMEZONE", timezone(timedelta(hours=2)))
    assert client.parse_position(position()).recorded_at == datetime(2026, 12, 11, 8, 15, tzinfo=timezone.utc)
    assert client.format_time(START) == "2026/12/11 12:00:00"
