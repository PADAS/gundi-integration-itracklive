"""Tests for the Pull Observations action.

Scenarios follow itracklive_v2_migration.feature (in gundi-integration-itracklive-v1). A fake iTrackLive API
(below) serves vehicles and positions the way the v1 connector used the real one.
"""
import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs

import httpx
import pydantic
import pytest
import respx
import stamina
from gundi_client_v2.errors import GundiAPIError

from app.actions import handlers
from app.actions.configurations import PullObservationsConfig
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)

HOST = "https://itracklive.example.test"
BASE_URL = f"{HOST}/itl/api/"
KEY = "k3ySECRET"
AUTH = {"api_key": KEY}
NOW = 1796990400.0  # 2026-12-11T12:00:00Z
NOW_MS = int(NOW * 1000)
SECOND = 1000
MINUTE = 60 * SECOND
DAY = 24 * 60 * MINUTE
TIME_FORMAT = "%Y/%m/%d %H:%M:%S"


def text(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime(TIME_FORMAT)


def ms_of(time_text):
    return int(datetime.strptime(time_text, TIME_FORMAT).replace(tzinfo=timezone.utc).timestamp()) * 1000


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def windows(uid, start_ms, count, end_ms=None):
    """The data requests a vehicle makes reading `count` 24-hour windows from `start_ms`."""
    requests = []
    for _ in range(count):
        end = min(start_ms + DAY, end_ms if end_ms is not None else NOW_MS)
        requests.append((str(uid), start_ms, end))
        start_ms = end
    return requests


# Fakes

class FakeITrackLive:
    """iTrackLive's API as the v1 connector used it, with failures tests can switch on."""

    def __init__(self):
        self.vehicles = []
        self.positions = {}   # UID (text) -> [(ms, lat, lon, speed, direction)]
        self.raw = {}         # UID (text) -> items served as they are, for every window
        self.failures = {}    # UID (text) or "unit_list" -> statuses, exceptions or responses (the last repeats)
        self.data_requests = []  # (UID, from ms, to ms)
        self.keys_seen = set()
        self.to_is_exclusive = False
        self.now = NOW
        self.clock = 0.0
        self.time_runs_out_after = None  # a UID: once its positions are served, the run's time is up
        self.clock_jumps_to = handlers.settings.MAX_ACTION_EXECUTION_TIME - (
            handlers.STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS + handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS) / 2

    def add_vehicle(self, uid, name="__default__", **fields):
        record = {"UID": uid, "Name": f"Vehicle {uid}" if name == "__default__" else name, **fields}
        self.vehicles.append(record)
        return record

    def add_position(self, uid, ms, lat=-33.5, lon=26.1, speed=42, direction=180):
        self.positions.setdefault(str(uid), []).append((ms, lat, lon, speed, direction))

    def fail(self, key, *statuses):
        self.failures[str(key)] = list(statuses)

    def _answer_failure(self, key):
        statuses = self.failures.get(key)
        if not statuses:
            return None
        status = statuses.pop(0) if len(statuses) > 1 else statuses[0]
        if status is None:
            return None
        if isinstance(status, Exception):
            raise status
        if isinstance(status, httpx.Response):
            return status
        return httpx.Response(status)

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
        form = {key: values[0] for key, values in parse_qs(request.content.decode()).items()}
        self.keys_seen.add(form.get("auth"))
        if form.get("auth") != KEY:
            return httpx.Response(401)
        if request.url.path == "/itl/api/unit_list":
            assert form["filter"] == "current"
            return self._answer_failure("unit_list") or httpx.Response(200, json=self.vehicles)
        assert request.url.path == "/itl/api/data", request.url.path
        uid, start, end = form["uid"], ms_of(form["from"]), ms_of(form["to"])
        self.data_requests.append((uid, start, end))
        if uid == self.time_runs_out_after:
            self.clock = self.clock_jumps_to
        if (failure := self._answer_failure(uid)) is not None:
            return failure
        if uid in self.raw:
            return httpx.Response(200, json=self.raw[uid])
        in_window = (lambda ms: start <= ms < end) if self.to_is_exclusive else (lambda ms: start <= ms <= end)
        return httpx.Response(200, json=[
            {"DateTime": text(ms), "Lat": lat, "Lon": lon, "Speed": speed, "Direction": direction}
            for ms, lat, lon, speed, direction in self.positions.get(uid, []) if in_window(ms)])


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def expire_reports(self):
        """What Redis does when the report keys' TTL runs out."""
        for key in [k for k in self.values if k[2].startswith(handlers.REPORTED_SOURCE_ID)]:
            del self.values[key]
        self.values = {k: v for k, v in self.values.items() if k[2] != handlers.UNREADABLE_REPORT_SOURCE_ID}

    def vehicle(self, integration, uid):
        return self.values.get((str(integration.id), "pull_observations", f"vehicle:{uid}"), {})

    async def set_cursor(self, integration, uid, cursor):
        await self.set_state(str(integration.id), "pull_observations", {"cursor": cursor}, source_id=f"vehicle:{uid}")


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def api(mocker):
    fake = FakeITrackLive()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    # The connection's general base URL is not read: the Connection URL is in the Authentication settings.
    return SimpleNamespace(id=uuid.uuid4(), base_url="https://ignored.example.test/api/",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"),
                                                           data={**AUTH, "endpoint": BASE_URL})])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


async def up_to_date(state, integration, *uids):
    """Vehicles read up to 5 minutes ago, so a run reads one short window for each."""
    for uid in uids:
        await state.set_cursor(integration, uid, NOW_MS - 5 * MINUTE)


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_times(sent, source=None):
    return [o["recorded_at"] for o in observations(sent) if source is None or o["source"] == source]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def warning_data(warnings, starts_with):
    return [call.kwargs["data"] for call in warnings.call_args_list if call.kwargs["title"].startswith(starts_with)]


# The observation and the first run

@pytest.mark.asyncio
async def test_first_run_sends_a_position_as_v1_shaped_it(api, state, sent, warnings, integration):
    api.add_vehicle(101, name="Game Drive 3")
    api.add_position(101, NOW_MS - 10 * MINUTE, lat=-33.5, lon=26.1, speed=42, direction=180)

    result = await pull(integration)

    assert observations(sent) == [{
        "source": "101",
        "source_name": "Game Drive 3",
        # v1 got its subject type from Gundi v1's device-group settings; v2 sends the connection's, truck by default.
        "subject_type": "truck",
        "type": "tracking-device",
        "recorded_at": iso(NOW_MS - 10 * MINUTE),
        "location": {"lat": -33.5, "lon": 26.1},
        "additional": {"Direction": 180, "Speed": 42},
    }]
    # Seven days back, as v1, read a day at a time.
    assert api.data_requests == windows(101, NOW_MS - 7 * DAY, 7)
    assert state.vehicle(integration, 101) == {"cursor": NOW_MS - 10 * MINUTE}
    assert result == {"vehicles": 1, "observations_sent": 1, "observations_rejected": 0,
                      "dropped": {"zero_position": 0, "out_of_range": 0, "at_or_before_cursor": 0, "duplicate": 0,
                                  "in_the_future": 0},
                      "unreadable_positions": 0, "vehicles_skipped": 0, "vehicles_behind": 0,
                      "vehicles_left_for_next_run": 0, "vehicle_records_unreadable": 0}
    assert titles(warnings) == []
    assert api.keys_seen == {KEY}


@pytest.mark.asyncio
async def test_the_configured_subject_type_is_sent(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.add_position(101, NOW_MS - 10 * MINUTE)
    api.add_position(102, NOW_MS - 9 * MINUTE)

    await pull(integration, subject_type="car")

    assert [o["subject_type"] for o in observations(sent)] == ["car", "car"]


@pytest.mark.parametrize("value", [None, "", "   "])
def test_a_cleared_subject_type_falls_back_to_truck(value):
    # The portal saves a cleared field as "", and Gundi drops an empty subject type: new subjects would be rangers.
    assert PullObservationsConfig(subject_type=value).subject_type == "truck"


def test_a_subject_type_is_trimmed_and_lowercased():
    # EarthRanger matches subtypes exactly and creates unknown ones, so "Truck" would not be a truck.
    assert PullObservationsConfig(subject_type="  Truck ").subject_type == "truck"


def test_a_connection_saved_before_the_field_existed_gets_truck():
    assert PullObservationsConfig.parse_obj({}).subject_type == "truck"


def test_a_subject_type_longer_than_earthranger_allows_is_refused():
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="x" * 41)
    assert PullObservationsConfig.schema()["properties"]["subject_type"]["maxLength"] == 40


def test_the_subject_type_shows_in_the_portal_form_after_the_lookback():
    schema = PullObservationsConfig.schema()["properties"]["subject_type"]
    assert (schema["title"], schema["default"]) == ("Subject type", "truck")
    assert PullObservationsConfig.ui_schema()["ui:order"] == ["run_on_schedule", "initial_lookback_days", "subject_type"]


@pytest.mark.asyncio
async def test_the_first_run_covers_the_configured_days(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await pull(integration, initial_lookback_days=2)
    assert api.data_requests == windows(101, NOW_MS - 2 * DAY, 2)


@pytest.mark.asyncio
async def test_a_vehicle_without_a_name_is_named_after_its_uid(api, state, sent, warnings, integration):
    api.add_vehicle(101, name=None)
    api.add_position(101, NOW_MS - MINUTE)
    await pull(integration)
    assert observations(sent)[0]["source_name"] == "101"


@pytest.mark.asyncio
async def test_speed_and_direction_are_sent_as_v1_coerced_them(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.raw["101"] = [{"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": "42",
                       "Direction": 12.5}]
    await pull(integration)
    assert observations(sent)[0]["additional"] == {"Direction": 12, "Speed": 42}


@pytest.mark.asyncio
async def test_a_speed_or_direction_that_cant_be_read_is_left_out_not_the_position(api, state, sent, warnings,
                                                                                 integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.raw["101"] = [{"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": None,
                       "Direction": 90}]
    result = await pull(integration)
    assert observations(sent)[0]["additional"] == {"Direction": 90}  # v1 lost the position, and every vehicle after
    assert result["unreadable_positions"] == 0


@pytest.mark.asyncio
async def test_positions_are_requested_with_the_uid_as_v1_sent_it(api, state, sent, warnings, integration):
    api.add_vehicle(101.0)
    api.add_position(101, NOW_MS - MINUTE)
    await pull(integration)
    assert {request[0] for request in api.data_requests} == {"101"}  # int(UID), as v1 requested it
    assert observations(sent)[0]["source"] == "101.0"  # str(UID), as v1's device id: the same EarthRanger subject
    assert state.vehicle(integration, "101.0")["cursor"] == NOW_MS - MINUTE


@pytest.mark.asyncio
async def test_a_uid_that_isnt_a_number_is_pulled_like_any_other(api, state, sent, warnings, integration):
    api.add_vehicle("A1")
    api.add_vehicle(102)
    api.add_position("A1", NOW_MS - MINUTE)
    api.add_position(102, NOW_MS - MINUTE)
    await pull(integration)  # v1 crashed on int("A1") before requesting anything
    assert {o["source"] for o in observations(sent)} == {"A1", "102"}


@pytest.mark.asyncio
async def test_a_vehicle_listed_twice_is_pulled_once(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(101, name="Same again")
    api.add_position(101, NOW_MS - MINUTE)
    await pull(integration)
    assert len(observations(sent)) == 1


@pytest.mark.asyncio
async def test_records_without_a_uid_are_counted(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.vehicles.append({"Name": "no UID"})
    result = await pull(integration)
    assert result["vehicle_records_unreadable"] == 1 and result["vehicles"] == 1


# Cursors and windows

@pytest.mark.asyncio
async def test_each_vehicle_continues_from_its_own_cursor_without_resending_it(api, state, sent, warnings,
                                                                              integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.add_position(101, NOW_MS - 120 * MINUTE)
    api.add_position(102, NOW_MS - 10 * MINUTE)
    await pull(integration)
    sent.reset_mock()
    api.data_requests.clear()
    api.now += 600

    result = await pull(integration)

    assert sorted(api.data_requests) == [("101", NOW_MS - 120 * MINUTE, NOW_MS + 10 * MINUTE),
                                         ("102", NOW_MS - 10 * MINUTE, NOW_MS + 10 * MINUTE)]
    # "from" is inclusive here, so each cursor position comes back: v1 sent it again every run.
    assert observations(sent) == []
    assert result["dropped"]["at_or_before_cursor"] == 2
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 120 * MINUTE


@pytest.mark.asyncio
async def test_a_position_uploaded_late_is_still_sent(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_MS - 180 * MINUTE)
    await pull(integration)
    api.now += 3600  # out of coverage: nothing new
    await pull(integration)
    api.add_position(101, NOW_MS - 120 * MINUTE)  # then it uploads what it buffered
    api.add_position(101, NOW_MS - 30 * MINUTE)
    sent.reset_mock()
    api.now += 600

    await pull(integration)

    assert sent_times(sent) == [iso(NOW_MS - 120 * MINUTE), iso(NOW_MS - 30 * MINUTE)]


@pytest.mark.asyncio
async def test_positions_uploaded_three_days_late_are_still_sent_within_the_hour(api, state, sent, warnings,
                                                                               integration):
    """The empty days within LATE_DATA_GRACE_MS aren't moved past, so what the tracker uploads late is read."""
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 3 * DAY)  # its last position, then out of coverage
    await pull(integration)
    assert api.data_requests == windows(101, NOW_MS - 3 * DAY, 3)
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 3 * DAY  # v1 moved it past the empty days

    api.add_position(101, NOW_MS - 2 * DAY - 6 * 60 * MINUTE)  # it uploads what it buffered, nothing newer yet
    api.add_position(101, NOW_MS - 2 * DAY)
    for _ in range(6):  # the next full read of its grace comes within the hour
        api.now += 600
        await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS - 2 * DAY - 6 * 60 * MINUTE), iso(NOW_MS - 2 * DAY)]


async def silent_since(state, integration, uid, cursor, read_at):
    await state.set_state(str(integration.id), "pull_observations", {"cursor": cursor, "late_data_read_at": read_at},
                          source_id=f"vehicle:{uid}")


def newest_window(uid, now_ms):
    return (str(uid), now_ms - DAY, now_ms)


@pytest.mark.asyncio
async def test_a_silent_vehicle_costs_one_request_a_run_between_full_reads(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW))  # read in full just now

    requests_per_run = []
    for _ in range(6):
        api.now += 600
        api.data_requests.clear()
        await pull(integration)
        requests_per_run.append(list(api.data_requests))

    def now_ms(run):
        return NOW_MS + (run + 1) * 10 * MINUTE

    # Five runs read only the newest window; the sixth, an hour on, reads the grace in full (v1: 1 a run).
    assert requests_per_run[:5] == [[newest_window(101, now_ms(run))] for run in range(5)]
    assert requests_per_run[5] == windows(101, NOW_MS - 3 * DAY, 4, end_ms=now_ms(5))
    assert state.vehicle(integration, 101)["late_data_read_at"] == int(NOW) + 3600
    assert sent.call_count == 0


@pytest.mark.asyncio
async def test_a_silent_vehicle_that_is_back_has_its_grace_read_at_once(api, state, sent, warnings, integration):
    """Read in full the run it's back, so its cursor never moves past what it uploaded late before."""
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW) - 600)
    api.add_position(101, NOW_MS - 2 * DAY)  # buffered while out of coverage
    api.add_position(101, NOW_MS - MINUTE)   # and its live position

    await pull(integration)

    assert api.data_requests == [newest_window(101, NOW_MS)] + windows(101, NOW_MS - 3 * DAY, 3)
    assert sent_times(sent) == [iso(NOW_MS - 2 * DAY), iso(NOW_MS - MINUTE)]
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - MINUTE

    api.data_requests.clear()
    api.now += 600
    await pull(integration)  # no longer silent: one short window, as any vehicle that reports
    assert api.data_requests == [("101", NOW_MS - MINUTE, NOW_MS + 10 * MINUTE)]
    assert "late_data_read_at" not in state.vehicle(integration, 101)


@pytest.mark.asyncio
@pytest.mark.parametrize("record", [
    {"Lat": 0, "Lon": 0},             # a heartbeat without a GPS fix: dropped, not sent
    {"Lat": 95.0, "Lon": 26.1},       # out of range: dropped
    {"DateTime": "not a date"},       # unreadable
])
async def test_a_silent_vehicle_sending_only_what_cant_be_sent_stays_on_one_request_a_run(
        api, state, sent, warnings, integration, record):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW))
    item = {"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": 0, "Direction": 0, **record}
    api.raw["101"] = [item]

    requests_per_run = []
    for _ in range(6):
        api.now += 600
        api.data_requests.clear()
        await pull(integration)
        requests_per_run.append(len(api.data_requests))

    assert requests_per_run == [1, 1, 1, 1, 1, 1 + 3]  # still counted, at the hourly full read
    assert sent.call_count == 0


@pytest.mark.asyncio
async def test_a_full_read_that_fails_part_way_is_not_taken_as_done(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)  # so the run doesn't fail for every vehicle failing
    await up_to_date(state, integration, 102)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW) - 3600)
    api.fail(101, None, 500)  # the first window answers, the second fails every retry

    result = await pull(integration)

    assert result["vehicles_skipped"] == 1
    assert state.vehicle(integration, 101)["late_data_read_at"] == int(NOW) - 3600
    api.failures.clear()
    api.data_requests.clear()
    api.now += 600
    await pull(integration)  # read in full again, not left for an hour
    assert [r for r in api.data_requests if r[0] == "101"] == windows(101, NOW_MS - 3 * DAY, 4, end_ms=NOW_MS + 10 * MINUTE)


@pytest.mark.asyncio
async def test_a_read_time_a_few_seconds_ahead_is_a_clock_difference_not_damage(api, state, sent, warnings,
                                                                                integration):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW) + 30)
    await pull(integration)
    assert api.data_requests == [newest_window(101, NOW_MS)]


@pytest.mark.asyncio
async def test_a_silent_vehicle_stays_on_the_hourly_schedule_as_its_cursor_falls_behind(api, state, sent, warnings,
                                                                                      integration):
    """A full read leaves the cursor up to a window past the grace; the runs before the next one don't take the
    vehicle for one catching up, which is read in full every run."""
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 8 * DAY + MINUTE, int(NOW))
    for _ in range(5):
        api.now += 600
        api.data_requests.clear()
        await pull(integration)
        assert len(api.data_requests) == 1


@pytest.mark.asyncio
async def test_a_vehicle_back_then_silent_again_gets_a_fresh_read_time(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW) - 600)
    api.add_position(101, NOW_MS - MINUTE)
    await pull(integration)  # back
    assert "late_data_read_at" not in state.vehicle(integration, 101)

    api.now += 2 * 24 * 3600  # silent again for two days
    await pull(integration)  # read in full, as it hadn't been since it went silent
    assert handlers._is_time(state.vehicle(integration, 101)["late_data_read_at"])


@pytest.mark.asyncio
async def test_a_run_starting_a_few_seconds_short_of_the_hour_still_reads_in_full(api, state, sent, warnings,
                                                                                 integration):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, int(NOW) - 3590)
    await pull(integration)
    assert api.data_requests == windows(101, NOW_MS - 3 * DAY, 3)  # not left to the run after, 70 minutes on


@pytest.mark.asyncio
@pytest.mark.parametrize("read_at", ["2026-12-11", None, True, NOW + 3600])
async def test_a_read_time_that_isnt_a_time_up_to_now_means_a_full_read(api, state, sent, warnings, integration,
                                                                        read_at):
    api.add_vehicle(101)
    await silent_since(state, integration, 101, NOW_MS - 3 * DAY, read_at)
    await pull(integration)
    assert api.data_requests == windows(101, NOW_MS - 3 * DAY, 3)
    assert handlers._is_time(state.vehicle(integration, 101)["late_data_read_at"])


@pytest.mark.asyncio
async def test_vehicles_that_went_silent_together_are_read_in_full_in_different_runs(api, state, sent, warnings,
                                                                                     integration):
    uids = list(range(101, 121))
    for uid in uids:
        api.add_vehicle(uid)
        await state.set_cursor(integration, uid, NOW_MS - 3 * DAY)
    await pull(integration)  # every one read in full: none had been

    full_reads = []
    for _ in range(6):
        api.now += 600
        api.data_requests.clear()
        await pull(integration)
        full_reads.append({uid for uid, start, _ in api.data_requests if start == NOW_MS - 3 * DAY})

    assert set().union(*full_reads) == {str(uid) for uid in uids}  # each read in full again within the hour
    assert sum(len(run) for run in full_reads) == len(uids)  # once
    assert max(len(run) for run in full_reads) < len(uids) / 2  # spread over the runs, not all in one


def test_no_vehicle_is_read_in_full_again_the_run_after_its_first_full_read():
    now = int(NOW)
    for uid in map(str, range(10_000)):
        read_at = handlers._late_data_read_at({}, uid, now)
        assert not handlers._late_data_reread_due({"late_data_read_at": read_at}, now + 600), uid


@pytest.mark.asyncio
async def test_a_vehicle_seen_for_the_first_time_reads_its_lookback(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_MS - 5 * DAY)
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS - 5 * DAY)]


@pytest.mark.asyncio
async def test_an_empty_gap_older_than_the_grace_is_moved_past_and_the_vehicle_still_reaches_now(
        api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 10 * DAY)

    result = await pull(integration)

    assert api.data_requests == windows(101, NOW_MS - 10 * DAY, handlers.WINDOWS_PER_VEHICLE_PER_RUN)
    # The empty days more than a week old are moved past, to a second before the grace's edge, and not read again.
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 7 * DAY - SECOND
    assert result["vehicles_behind"] == 1

    # From the grace's edge, one run still reaches now: a silent vehicle reads its last week every run.
    api.add_position(101, NOW_MS + 5 * MINUTE)
    api.data_requests.clear()
    api.now += 600
    result = await pull(integration)
    assert api.data_requests == windows(101, NOW_MS - 7 * DAY - SECOND, 8, end_ms=NOW_MS + 10 * MINUTE)
    assert sent_times(sent) == [iso(NOW_MS + 5 * MINUTE)]
    assert result["vehicles_behind"] == 0


def test_a_run_reads_enough_windows_to_cross_the_grace():
    assert handlers.WINDOWS_PER_VEHICLE_PER_RUN * handlers.WINDOW_MS >= handlers.LATE_DATA_GRACE_MS + 2 * DAY


@pytest.mark.asyncio
async def test_a_position_at_a_window_end_is_not_lost_when_to_is_exclusive(api, state, sent, warnings,
                                                                          integration):
    api.to_is_exclusive = True
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 2 * DAY)
    api.add_position(101, NOW_MS - DAY)  # exactly where the first window ends
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS - DAY)]


@pytest.mark.asyncio
async def test_a_position_at_a_window_end_is_sent_once_when_to_is_inclusive(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 2 * DAY)
    api.add_position(101, NOW_MS - DAY)  # in both windows
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS - DAY)]


@pytest.mark.asyncio
async def test_a_backlog_is_read_nine_days_a_run_without_holding_up_other_vehicles(api, state, sent, warnings,
                                                                               integration, mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    api.add_vehicle(101)
    api.add_vehicle(102)
    await state.set_cursor(integration, 101, NOW_MS - 20 * DAY)
    await up_to_date(state, integration, 102)
    for day in range(20):
        api.add_position(101, NOW_MS - (20 - day) * DAY + 10 * MINUTE)
    api.add_position(102, NOW_MS - MINUTE)

    result = await pull(integration)

    assert sent_times(sent, "102") == [iso(NOW_MS - MINUTE)]  # up to date, whatever 101's backlog
    assert len(sent_times(sent, "101")) == 9
    assert [r for r in api.data_requests if r[0] == "101"] == windows(101, NOW_MS - 20 * DAY, 9)
    assert result["vehicles_behind"] == 1 and result["vehicles_left_for_next_run"] == 0
    assert titles(warnings) == []  # a count, not a row

    for _ in range(2):  # it catches up over the next runs
        api.now += 600
        await pull(integration)
    assert len(sent_times(sent, "101")) == 20


@pytest.mark.asyncio
async def test_a_vehicle_silent_for_long_is_read_back_no_further_than_30_days(api, state, sent, warnings,
                                                                             integration):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 60 * DAY)
    await pull(integration)
    assert api.data_requests[0] == ("101", NOW_MS - 30 * DAY, NOW_MS - 29 * DAY)


@pytest.mark.asyncio
async def test_a_cursor_saved_in_the_future_is_ignored_and_the_lookback_read(api, state, sent, warnings,
                                                                            integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_MS - DAY + MINUTE)
    await state.set_cursor(integration, 101, NOW_MS + 365 * DAY)
    await pull(integration)
    assert api.data_requests == windows(101, NOW_MS - 7 * DAY, 7)
    assert sent_times(sent) == [iso(NOW_MS - DAY + MINUTE)]


@pytest.mark.asyncio
@pytest.mark.parametrize("damaged", [["not", "an", "object"], "text", 42, None])
async def test_saved_state_that_is_not_an_object_is_treated_as_empty(api, state, sent, warnings, integration,
                                                                     damaged):
    api.add_vehicle(101)
    integration_id = str(integration.id)
    for source_id in ("vehicle:101", handlers.RESUME_SOURCE_ID):
        state.values[(integration_id, "pull_observations", source_id)] = damaged
    api.add_position(101, NOW_MS - MINUTE)

    result = await pull(integration)

    assert sent_times(sent) == [iso(NOW_MS - MINUTE)]
    assert result["vehicles_skipped"] == 0
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - MINUTE


@pytest.mark.asyncio
async def test_a_position_dated_in_the_future_waits_for_its_time_and_is_sent_once(api, state, sent, warnings,
                                                                                 integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    # A tracker's clock a day fast, served whatever the window asked for.
    api.raw["101"] = [{"DateTime": text(NOW_MS + DAY), "Lat": -33.5, "Lon": 26.1, "Speed": 0, "Direction": 0}]

    result = await pull(integration)
    assert observations(sent) == []
    assert result["dropped"]["in_the_future"] == 1

    for _ in range(3):  # its time comes, then the next run
        api.now += 24 * 3600 + 600 if api.now == NOW else 600
        await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS + DAY)]  # once, not every run


@pytest.mark.asyncio
async def test_a_cursor_just_past_now_is_kept_as_clocks_may_differ(api, state, sent, warnings, integration,
                                                                    caplog):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS + 10 * MINUTE)
    await pull(integration)
    assert api.data_requests == []  # nothing to read up to now
    assert state.vehicle(integration, 101) == {"cursor": NOW_MS + 10 * MINUTE}
    assert "Ignored vehicle" not in caplog.text


@pytest.mark.asyncio
async def test_a_damaged_cursor_is_cleared_so_it_is_logged_once(api, state, sent, warnings, integration, caplog):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, "yesterday")
    await pull(integration)
    assert "Ignored vehicle" in caplog.text
    caplog.clear()
    api.now += 600
    await pull(integration)
    assert "Ignored vehicle" not in caplog.text


@pytest.mark.asyncio
async def test_positions_are_sent_oldest_first(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    for minute in (2, 4, 3):
        api.add_position(101, NOW_MS - minute * MINUTE)
    await pull(integration)
    assert sent_times(sent) == [iso(NOW_MS - 4 * MINUTE), iso(NOW_MS - 3 * MINUTE), iso(NOW_MS - 2 * MINUTE)]


def test_batches_never_split_the_positions_that_share_a_time(mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    position = lambda ms: handlers.Position(recorded_at=None, timestamp_ms=ms, latitude=1, longitude=1, speed=0,
                                            direction=0)
    batches = list(handlers._batches([position(1), position(2), position(2), position(3), position(4)]))
    assert [[p.timestamp_ms for p in batch] for batch in batches] == [[1, 2, 2], [3, 4]]


# Dropped and unreadable positions: counts in the result, never a row each

@pytest.mark.asyncio
async def test_unusable_positions_and_repeats_are_counted_and_the_rest_sent(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    t = NOW_MS - 4 * MINUTE
    api.add_position(101, t, lat=0, lon=0)
    api.add_position(101, t + SECOND, lon=181)        # v1 sent it (its schema allowed lon up to 360)
    api.add_position(101, t + 2 * SECOND, lat=91)     # v1 lost the window and skipped the other vehicles
    api.add_position(101, t + 3 * SECOND)
    api.add_position(101, t + 3 * SECOND)             # the same position twice
    api.add_position(101, t + 4 * SECOND, lat=-33.4)
    api.add_position(102, t)

    result = await pull(integration)

    assert sent_times(sent, "101") == [iso(t + 3 * SECOND), iso(t + 4 * SECOND)]
    assert sent_times(sent, "102") == [iso(t)]
    assert result["dropped"] == {"zero_position": 1, "out_of_range": 2, "at_or_before_cursor": 0, "duplicate": 1,
                                 "in_the_future": 0}
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_unreadable_positions_are_skipped_and_reported_once_a_day(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    good = {"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": 1, "Direction": 2}
    api.raw["101"] = [good, {**good, "Lat": None}, {**good, "DateTime": "not a date"}]
    api.add_position(102, NOW_MS - MINUTE)

    result = await pull(integration)

    assert len(observations(sent)) == 2  # v1 sent nothing for 101, or any vehicle after it, on every run
    assert result["unreadable_positions"] == 2
    [data] = warning_data(warnings, "iTrackLive sent 2 positions v2 couldn't read")
    assert data["by_vehicle"] == {"Vehicle 101": 2} and "not a date" in data["sample"]

    warnings.reset_mock()
    for _ in range(5):  # the same every 10 minutes: no more rows that day
        api.now += 600
        await pull(integration)
    assert titles(warnings) == []

    api.raw["101"] = [{"bad": i} for i in range(20)]  # a tenfold jump is reported at once
    api.now += 600
    await pull(integration)
    assert len(warning_data(warnings, "iTrackLive sent 20 positions")) == 1

    warnings.reset_mock()
    api.now += 24 * 3600  # and the next day, again (two windows now, so twice the count)
    await pull(integration)
    assert len(warning_data(warnings, "iTrackLive sent 40 positions")) == 1


# The API key

@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_key_fails_the_run_without_leaking_it(api, state, sent, warnings, integration, caplog,
                                                            activity, status):
    api.add_vehicle(101)
    api.fail("unit_list", status)
    caplog.set_level(logging.DEBUG)

    with pytest.raises(IntegrationAuthError, match="refused the API key"):
        await pull(integration)

    assert observations(sent) == []
    assert KEY not in caplog.text
    assert all(KEY not in json.dumps(call.kwargs, default=str) for call in activity.call_args_list)


@pytest.mark.asyncio
async def test_the_key_never_appears_in_logs_or_activity(api, state, sent, warnings, integration, caplog, activity):
    for uid in (101, 102, 103, 104):
        api.add_vehicle(uid)
    api.fail(102, 500)
    api.fail(103, httpx.Response(200, text=f"<html>auth={KEY}</html>"))
    api.fail(104, 403)
    caplog.set_level(logging.DEBUG)
    await pull(integration)
    assert KEY not in caplog.text
    for mock in (warnings, activity):
        assert all(KEY not in json.dumps(call.kwargs, default=str) for call in mock.call_args_list)


# Failures

@pytest.mark.asyncio
@pytest.mark.parametrize("failing", ["unit_list", 101])
async def test_an_unreachable_itracklive_fails_the_run(api, state, sent, warnings, integration, failing):
    # Can't connect at all, even partway through: iTrackLive itself is down, so the run stops rather than
    # skipping vehicle after vehicle.
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(failing, httpx.ConnectError("refused"))
    with pytest.raises(IntegrationConnectionError):
        await pull(integration)


@pytest.mark.asyncio
async def test_a_vehicle_list_that_cant_be_read_fails_the_run(api, state, sent, warnings, integration):
    api.fail("unit_list", httpx.Response(200, json={"error": "something"}))
    with pytest.raises(IntegrationBadResponseError, match="vehicle list"):
        await pull(integration)


@pytest.mark.asyncio
async def test_one_vehicle_failing_does_not_stop_the_others(api, state, sent, warnings, integration):
    for uid in (101, 102, 103):
        api.add_vehicle(uid)
        api.add_position(uid, NOW_MS - MINUTE)
    await state.set_cursor(integration, 102, NOW_MS - DAY + MINUTE)
    api.fail(102, 500)

    result = await pull(integration)

    # v1 stopped at vehicle 102: 103 got nothing while 102 kept failing.
    assert {o["source"] for o in observations(sent)} == {"101", "103"}
    assert result["vehicles_skipped"] == 1
    [data] = warning_data(warnings, "Could not read 1 vehicle this run")
    assert data["errors"] == [{"error": "iTrackLive rejected the positions request: HTTP 500", "status_code": 500,
                               "vehicles": ["Vehicle 102"]}]
    assert len(titles(warnings)) == 1
    assert state.vehicle(integration, 102)["cursor"] == NOW_MS - DAY + MINUTE  # read again next run
    assert state.vehicle(integration, 102)["failures"] == 1


@pytest.mark.asyncio
async def test_a_response_that_isnt_json_skips_the_vehicle(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(102, NOW_MS - MINUTE)
    api.fail(101, httpx.Response(200, text="<html>error</html>"))
    await pull(integration)  # v1 crashed here
    assert {o["source"] for o in observations(sent)} == {"102"}
    assert titles(warnings) == ["Could not read 1 vehicle this run; they are read again next run: iTrackLive "
                                "returned an unreadable positions response: not JSON"]


@pytest.mark.asyncio
async def test_many_failing_vehicles_make_one_row(api, state, sent, warnings, integration):
    for uid in range(1, 41):
        api.add_vehicle(uid)
        if uid <= 30:
            api.fail(uid, 500)
    await pull(integration)
    assert len(titles(warnings)) == 1
    [data] = warning_data(warnings, "Could not read 30 vehicles this run")
    assert len(data["errors"][0]["vehicles"]) == 30


@pytest.mark.asyncio
async def test_a_vehicle_that_keeps_failing_moves_to_a_daily_report(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 500)
    for _ in range(3):
        await pull(integration)
        api.now += 600
    assert titles(warnings) == ["Could not read 1 vehicle this run; they are read again next run: "
                                "iTrackLive rejected the positions request: HTTP 500"] * 3
    warnings.reset_mock()

    await pull(integration)  # the 4th run in a row
    assert titles(warnings) == ["1 vehicle can't be pulled"]
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert data["vehicles"][0]["vehicle"] == "Vehicle 102"
    assert data["vehicles"][0]["failing_since"] == "2026-12-11T12:00:00Z"

    warnings.reset_mock()
    for _ in range(10):  # the rest of the day
        api.now += 600
        await pull(integration)
    assert titles(warnings) == []

    state.expire_reports()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]

    api.failures.clear()  # once read again, its count starts over
    api.now += 600
    await pull(integration)
    assert "failures" not in state.vehicle(integration, 102)
    api.fail(102, 500)
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings)[0].startswith("Could not read 1 vehicle this run")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 404])
async def test_a_vehicle_whose_positions_are_refused_is_reported_daily_at_once(api, state, sent, warnings,
                                                                             integration, status):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, status)
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == []


@pytest.mark.asyncio
async def test_a_newly_broken_vehicle_is_reported_at_once(api, state, sent, warnings, integration):
    for uid in (101, 102, 103):
        api.add_vehicle(uid)
    api.fail(102, 403)
    await pull(integration)
    warnings.reset_mock()
    api.fail(103, 403)
    api.now += 3600

    await pull(integration)

    assert titles(warnings) == ["1 vehicle can't be pulled; 1 more were reported in the last 24 h"]
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert [v["vehicle"] for v in data["vehicles"]] == ["Vehicle 103"]


@pytest.mark.asyncio
async def test_every_vehicle_failing_fails_the_run_after_reporting_them(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(101, 500)
    api.fail(102, 502)
    with pytest.raises(IntegrationBadResponseError, match="Every vehicle this run reached failed"):
        await pull(integration)
    assert len(titles(warnings)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_every_vehicle_refused_is_an_access_error_not_a_bad_response(api, state, sent, warnings, integration,
                                                                         status):
    api.add_vehicle(101)
    api.fail(101, status)
    with pytest.raises(IntegrationAuthError, match="refuses the positions of every vehicle"):
        await pull(integration)


@pytest.mark.asyncio
async def test_every_vehicle_unknown_to_itracklive_is_not_blamed_on_the_key(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.fail(101, 404)
    with pytest.raises(IntegrationBadResponseError, match="HTTP 404 for every vehicle") as raised:
        await pull(integration)
    assert not isinstance(raised.value, IntegrationAuthError)


@pytest.mark.asyncio
async def test_an_account_listing_no_vehicles_fails_naming_the_key_and_the_account(api, state, sent, warnings,
                                                                                   integration):
    """iTrackLive answers a wrong key with HTTP 200 and []: v1 completed every run with nothing sent. An account
    without vehicles looks the same, so it isn't classified as an auth error."""
    with pytest.raises(IntegrationError, match="listed no vehicles") as raised:
        await pull(integration)
    assert type(raised.value) is IntegrationError
    assert "API key" in str(raised.value) and "add vehicles" in str(raised.value)
    assert api.data_requests == []


@pytest.mark.asyncio
async def test_a_transient_failure_is_retried(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.add_position(101, NOW_MS - MINUTE)
    api.fail(101, httpx.ReadTimeout("slow"), None)
    await pull(integration)
    assert len(observations(sent)) == 1 and titles(warnings) == []


@pytest.mark.asyncio
async def test_rate_limiting_after_retries_fails_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.fail(101, 429)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)


@pytest.mark.asyncio
async def test_at_most_three_warnings_a_run(api, state, sent, warnings, integration):
    good = {"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": 1, "Direction": 2}
    for uid in range(1, 201):
        api.add_vehicle(uid)
        await up_to_date(state, integration, uid)
        if uid % 3 == 0:
            api.fail(uid, 500)
        elif uid % 3 == 1:
            api.fail(uid, 403)
        else:
            api.raw[str(uid)] = [{"Speed": "bad"}] * 50 + [good]

    result = await pull(integration)

    assert result["unreadable_positions"] == 67 * 50
    assert len(titles(warnings)) == 3
    assert [t.split(" ")[0] for t in titles(warnings)] == ["Could", "67", "iTrackLive"]


# Reporting under trouble

@pytest.mark.asyncio
async def test_a_report_that_could_not_be_published_is_sent_next_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 403)
    warnings.side_effect = [RuntimeError("pubsub down")]
    await pull(integration)
    warnings.side_effect = None
    warnings.reset_mock()
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]


@pytest.mark.asyncio
async def test_redis_trouble_reports_rather_than_hides(api, state, sent, warnings, integration, mocker):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.fail(102, 403)
    await pull(integration)
    warnings.reset_mock()
    real_get = state.get_state

    async def slow_for_reports(integration_id, action_id, source_id="no-source"):
        if source_id.startswith(handlers.REPORTED_SOURCE_ID):
            await asyncio.sleep(10)
        return await real_get(integration_id, action_id, source_id)

    mocker.patch.object(state, "get_state", side_effect=slow_for_reports)
    mocker.patch.object(handlers, "REPORT_STATE_TIMEOUT_SECONDS", 0.01)
    api.now += 600
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled"]


@pytest.mark.asyncio
async def test_a_report_that_fails_does_not_fail_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    good = {"DateTime": text(NOW_MS - MINUTE), "Lat": -33.5, "Lon": 26.1, "Speed": 1, "Direction": 2}
    api.raw["101"] = [{"bad": 1}, good]
    await state.set_state(str(integration.id), "pull_observations", [1, 2],  # damaged
                          source_id=handlers.UNREADABLE_REPORT_SOURCE_ID)
    result = await pull(integration)
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_vehicles_sharing_a_name_are_told_apart(api, state, sent, warnings, integration):
    api.add_vehicle(101, name="Truck")
    api.add_vehicle(102, name="Truck")
    api.add_vehicle(103)
    api.fail(101, 403)
    api.fail(102, 403)
    await pull(integration)
    [data] = warning_data(warnings, "2 vehicles can't be pulled")
    assert sorted(v["vehicle"] for v in data["vehicles"]) == ["Truck (iTrackLive UID 101)",
                                                              "Truck (iTrackLive UID 102)"]


# Sending to Gundi

def gundi_error(status):
    return GundiAPIError(status, "rejected")


def one_batch(mocker, size=2):
    """Positions sent as one batch, posted in requests of `size`."""
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", size)
    mocker.patch.object(handlers, "_batches", lambda positions: iter([positions] if positions else []))


@pytest.mark.asyncio
async def test_an_observation_gundi_rejects_alone_is_skipped(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    for minute in (3, 2, 1):
        api.add_position(101, NOW_MS - minute * MINUTE)
    bad = iso(NOW_MS - 2 * MINUTE)

    async def gundi(observations, **kwargs):
        if any(o["recorded_at"] == bad for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    result = await pull(integration)
    assert result["observations_sent"] == 2 and result["observations_rejected"] == 1
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - MINUTE


@pytest.mark.asyncio
async def test_a_batch_gundi_rejects_whole_is_sent_again_next_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)
    api.add_position(102, NOW_MS - MINUTE)

    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "101":
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 5 * MINUTE
    assert titles(warnings)[0].startswith("Could not read 1 vehicle this run")


@pytest.mark.asyncio
async def test_a_gundi_failure_for_every_vehicle_ends_the_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_position(101, NOW_MS - MINUTE)
    sent.side_effect = gundi_error(401)
    with pytest.raises(GundiAPIError):
        await pull(integration)


@pytest.mark.asyncio
async def test_every_vehicle_rejected_by_gundi_does_not_blame_itracklive(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.add_position(101, NOW_MS - MINUTE)
    sent.side_effect = gundi_error(422)
    with pytest.raises(IntegrationError, match="Gundi rejected the observations of every vehicle") as error:
        await pull(integration)
    assert not isinstance(error.value, (IntegrationBadResponseError, IntegrationAuthError))


@pytest.mark.asyncio
async def test_a_lone_position_gundi_keeps_rejecting_is_skipped_after_a_day(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(101)
    api.add_vehicle(102)  # healthy, so the run itself doesn't fail
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)

    async def gundi(observations, **kwargs):
        if any(o["recorded_at"] == iso(NOW_MS - MINUTE) for o in observations):
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 5 * MINUTE
    assert state.vehicle(integration, 101)["held_since"] == NOW

    api.now += 12 * 3600  # held for under a day: tried again, the cursor still before it
    await pull(integration)
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 5 * MINUTE

    api.now += 12 * 3600  # after a day it's skipped, and newer positions flow again
    api.add_position(101, NOW_MS + DAY - MINUTE)
    result = await pull(integration)
    assert result["observations_rejected"] == 1 and result["observations_sent"] == 1
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS + DAY - MINUTE
    assert "held_since" not in state.vehicle(integration, 101)


@pytest.mark.asyncio
async def test_a_rejected_request_that_cant_be_split_further_is_held_not_dropped(api, state, sent, warnings,
                                                                               integration, mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 0)
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    one_batch(mocker)
    api.add_vehicle(101)
    api.add_vehicle(102)  # healthy, so the run itself doesn't fail
    await up_to_date(state, integration, 101, 102)
    for minute in (4, 3, 2, 1):
        api.add_position(101, NOW_MS - minute * MINUTE)
    calls = []

    async def gundi(observations, **kwargs):
        calls.append(len(observations))
        if len(calls) == 2:  # the second request of vehicle 101's batch holds a bad position
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    result = await pull(integration)

    assert result["observations_rejected"] == 0
    assert result["observations_sent"] == 2
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 3 * MINUTE
    assert state.vehicle(integration, 101)["held_since"] == NOW


@pytest.mark.asyncio
async def test_a_damaged_held_since_is_replaced(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    api.add_position(101, NOW_MS - MINUTE)
    await state.set_state(str(integration.id), "pull_observations",
                          {"cursor": NOW_MS - 5 * MINUTE, "held_since": "2026-12-01"}, source_id="vehicle:101")
    await up_to_date(state, integration, 102)

    async def gundi(observations, **kwargs):
        if observations[0]["source"] == "101":
            raise gundi_error(422)
        return {}

    sent.side_effect = gundi
    await pull(integration)
    assert state.vehicle(integration, 101)["held_since"] == NOW  # so its 24 h can run out


@pytest.mark.asyncio
async def test_time_running_out_mid_batch_keeps_what_gundi_accepted(api, state, sent, warnings, integration,
                                                                    mocker):
    one_batch(mocker)
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    stamps = [NOW_MS - m * MINUTE for m in (4, 3, 2, 1)]
    for stamp in stamps:
        api.add_position(101, stamp)

    async def gundi(observations, **kwargs):
        # send-by passes once the first request is in
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    result = await pull(integration)

    assert result["observations_sent"] == 2
    assert state.vehicle(integration, 101)["cursor"] == stamps[1]

    sent.side_effect, api.clock = None, 0.0
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(stamps[2]), iso(stamps[3])]  # only the part not sent before


@pytest.mark.asyncio
async def test_time_running_out_mid_batch_never_resends_what_gundi_accepted(api, state, sent, warnings, integration,
                                                                           mocker):
    """Requests are cut only where the time changes, so a send stopped between them keeps all Gundi accepted."""
    one_batch(mocker)
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    t = NOW_MS - 4 * MINUTE
    # Requests of about 2, never splitting a time: [t, t+1, t+1 elsewhere], then [t+2].
    api.add_position(101, t)
    api.add_position(101, t + MINUTE)
    api.add_position(101, t + MINUTE, lat=-33.4)
    api.add_position(101, t + 2 * MINUTE)

    async def gundi(observations, **kwargs):
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    result = await pull(integration)
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [3]
    assert state.vehicle(integration, 101)["cursor"] == t + MINUTE
    assert result["observations_sent"] == 3

    sent.side_effect, api.clock = None, 0.0
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(t + 2 * MINUTE)]  # nothing Gundi took is sent again


@pytest.mark.asyncio
async def test_a_batch_being_sent_when_another_vehicle_ends_the_run_keeps_its_cursor(api, state, sent, warnings,
                                                                                     integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)
    api.fail(102, 429)  # iTrackLive rate limits the run, so it stops

    async def slow_gundi(observations, **kwargs):
        # Still sending vehicle 101's batch when vehicle 102's error (after its retries) ends the run.
        for _ in range(2000):
            if sum(1 for request in api.data_requests if request[0] == "102") >= 3:
                break
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.02)
        return {}

    sent.side_effect = slow_gundi
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - MINUTE  # not sent again next run


@pytest.mark.asyncio
async def test_a_batch_held_after_its_worker_was_cancelled_is_still_recorded(api, state, sent, warnings,
                                                                           integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)
    api.fail(102, 429)

    async def gundi(observations, **kwargs):
        for _ in range(2000):
            if sum(1 for request in api.data_requests if request[0] == "102") >= 3:
                break
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.02)
        raise gundi_error(422)  # vehicle 101's lone position, rejected after vehicle 102's error ended the run

    sent.side_effect = gundi
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    saved = state.vehicle(integration, 101)
    assert saved["held_since"] == NOW and saved["failures"] == 1
    assert any(t.startswith("Could not read 1 vehicle this run") for t in titles(warnings))


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["gundi_fails", "time_runs_out"])
async def test_a_rejected_request_is_halved_where_the_time_changes_so_nothing_accepted_is_resent(
        api, state, sent, warnings, integration, stop):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    t = NOW_MS - 4 * MINUTE
    api.add_position(101, t)
    api.add_position(101, t + MINUTE)
    api.add_position(101, t + MINUTE, lat=-33.4)  # a twin across the middle: halving by index would split them
    api.add_position(101, t + 2 * MINUTE)
    requests = []

    async def gundi(observations, **kwargs):
        requests.append([o["recorded_at"] for o in observations])
        if len(requests) == 1:
            raise gundi_error(422)
        if stop == "gundi_fails" and len(requests) == 3:
            raise gundi_error(503)
        if stop == "time_runs_out":
            api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME - handlers.STOP_SENDING_BEFORE_LIMIT_SECONDS + 1
        return {}

    sent.side_effect = gundi
    try:
        await pull(integration)
    except GundiAPIError:
        assert stop == "gundi_fails"  # Gundi failing ends the run
    assert requests[1] == [iso(t)]  # halved where the time changes, not through the twins
    assert state.vehicle(integration, 101)["cursor"] == t

    sent.side_effect, api.clock = None, 0.0
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(t + MINUTE), iso(t + MINUTE), iso(t + 2 * MINUTE)]  # t isn't sent again


def test_a_request_all_at_one_time_is_halved_at_its_middle():
    chunk = [{"recorded_at": "2026-12-11T12:00:00+00:00"}] * 5
    assert handlers._split_point(chunk) == 2


@pytest.mark.asyncio
async def test_a_split_send_failing_after_gundi_took_its_first_half_keeps_that_half(api, state, sent, warnings,
                                                                                   integration, mocker):
    one_batch(mocker, size=4)
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    stamps = [NOW_MS - m * MINUTE for m in (4, 3, 2, 1)]
    for stamp in stamps:
        api.add_position(101, stamp)
    # The batch is rejected and split; Gundi takes the first half, then fails on the second.
    sent.side_effect = [gundi_error(422), {}, gundi_error(503)]

    with pytest.raises(Exception):
        await pull(integration)
    assert state.vehicle(integration, 101)["cursor"] == stamps[1]

    sent.side_effect = None
    sent.reset_mock()
    api.now += 600
    await pull(integration)
    assert sent_times(sent) == [iso(stamps[2]), iso(stamps[3])]  # only the half Gundi didn't take


@pytest.mark.asyncio
async def test_a_batch_held_while_its_cancelled_worker_unwinds_is_still_recorded(api, state, sent, warnings,
                                                                                integration, mocker):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)
    api.fail(102, 429)  # ends the run while vehicle 101's batch is with Gundi
    release = asyncio.Event()

    async def gundi(observations, **kwargs):
        await release.wait()
        raise gundi_error(422)  # vehicle 101's lone position: the batch is held

    pull_vehicle = handlers._ObservationsPuller.pull_vehicle

    async def unwinding_slowly(self, vehicle):
        try:
            await pull_vehicle(self, vehicle)
        except asyncio.CancelledError:
            # The batch ends while its cancelled worker is still unwinding, before run() looks for it.
            release.set()
            for _ in range(20):
                await asyncio.sleep(0)
            raise

    sent.side_effect = gundi
    mocker.patch.object(handlers._ObservationsPuller, "pull_vehicle", unwinding_slowly)
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)

    saved = state.vehicle(integration, 101)
    assert saved["held_since"] == NOW and saved["failures"] == 1


# Time and overlap

@pytest.mark.asyncio
async def test_a_slow_run_does_not_overlap_the_next(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await state.set_if_absent(str(integration.id), "pull_observations", ttl_seconds=600,
                              source_id=handlers.RUN_LOCK_SOURCE_ID)
    result = await pull(integration)
    assert "skipped" in result and api.data_requests == []


@pytest.mark.asyncio
async def test_the_lock_expires_before_the_next_scheduled_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await pull(integration)
    ttl = state.ttls[(str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID)]
    assert handlers.settings.MAX_ACTION_EXECUTION_TIME < ttl < 600  # the schedule is every 10 minutes


@pytest.mark.asyncio
async def test_a_send_still_in_flight_at_the_hard_stop_is_cut_off_and_sent_next_run(api, state, sent, warnings,
                                                                                   integration, mocker):
    """send-by only stops new sends; one Gundi request can take minutes, so it is cut off before the limit."""
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", 0.5)  # a hard stop ~0.43 s away
    _, send_by, hard_stop = handlers._deadlines(0.0)
    assert 0 < send_by < hard_stop < 0.5
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.add_position(101, NOW_MS - MINUTE)

    async def hangs(**kwargs):
        await asyncio.sleep(30)

    sent.side_effect = hangs
    result = await asyncio.wait_for(pull(integration), 10)

    assert result["observations_sent"] == 0 and result["vehicles_left_for_next_run"] == 1
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 5 * MINUTE  # so it is sent again next run


@pytest.mark.asyncio
async def test_a_run_where_iTrackLive_times_out_for_every_vehicle_is_a_connection_error(api, state, sent,
                                                                                         warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.fail(101, httpx.ReadTimeout("slow"))
    api.fail(102, httpx.ReadTimeout("slow"))
    with pytest.raises(IntegrationConnectionError, match="every vehicle"):
        await pull(integration)


@pytest.mark.asyncio
async def test_a_cancelled_run_still_reports_the_vehicles_it_skipped(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.add_position(101, NOW_MS - MINUTE)
    api.fail(102, 500)
    gundi_called = asyncio.Event()

    async def hangs(**kwargs):
        gundi_called.set()
        await asyncio.sleep(30)

    sent.side_effect = hangs
    task = asyncio.ensure_future(pull(integration))
    await asyncio.wait_for(gundi_called.wait(), 5)
    for _ in range(200):  # until vehicle 102's failure is recorded
        if state.vehicle(integration, 102).get("failures"):
            break
        await asyncio.sleep(0.001)
    task.cancel()  # the runner's limit
    with pytest.raises(asyncio.CancelledError):
        await task

    assert any(t.startswith("Could not read 1 vehicle this run") for t in titles(warnings))


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run(api, state, sent, warnings, integration):
    api.add_vehicle(101)
    await pull(integration)
    assert (str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID) not in state.values


@pytest.mark.asyncio
async def test_vehicles_left_when_time_runs_out_go_first_next_run(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "VEHICLE_CONCURRENCY", 1)
    for uid in (101, 102, 103):
        api.add_vehicle(uid)
        api.add_position(uid, NOW_MS - MINUTE)
    await up_to_date(state, integration, 101, 102, 103)
    api.time_runs_out_after = "101"

    result = await pull(integration)

    assert {o["source"] for o in observations(sent)} == {"101"}  # read in time, so still sent
    assert result["vehicles_left_for_next_run"] == 2
    assert titles(warnings) == []  # counts, not rows
    api.data_requests.clear()
    api.clock, api.time_runs_out_after = 0.0, None
    await pull(integration)
    assert [r[0] for r in api.data_requests] == ["102", "103", "101"]


@pytest.mark.asyncio
async def test_time_running_out_between_windows_leaves_the_vehicle_for_next_run(api, state, sent, warnings,
                                                                                integration):
    api.add_vehicle(101)
    await state.set_cursor(integration, 101, NOW_MS - 3 * DAY)
    api.add_position(101, NOW_MS - 3 * DAY + MINUTE)
    api.time_runs_out_after = "101"

    result = await pull(integration)

    assert api.data_requests == windows(101, NOW_MS - 3 * DAY, 1)
    assert sent_times(sent) == [iso(NOW_MS - 3 * DAY + MINUTE)]
    assert result["vehicles_left_for_next_run"] == 1
    assert state.vehicle(integration, 101)["cursor"] == NOW_MS - 3 * DAY + MINUTE


@pytest.mark.asyncio
async def test_a_vehicle_itracklive_doesnt_know_is_reported_as_such_not_as_refused(api, state, sent, warnings,
                                                                                 integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.fail(102, 404)
    await pull(integration)
    [data] = warning_data(warnings, "1 vehicle can't be pulled")
    assert data["vehicles"][0]["reason"].startswith("iTrackLive doesn't know this vehicle (HTTP 404)")


@pytest.mark.asyncio
async def test_every_vehicle_failing_for_different_reasons_doesnt_blame_one_side(api, state, sent, warnings,
                                                                                integration):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 101, 102)
    api.fail(101, 500)
    api.fail(102, httpx.ReadTimeout("slow"))
    with pytest.raises(IntegrationError, match="for different reasons") as raised:
        await pull(integration)
    assert type(raised.value) is IntegrationError


@pytest.mark.asyncio
async def test_every_vehicle_failing_on_itracklives_answers_is_a_bad_response(api, state, sent, warnings,
                                                                             integration):
    api.add_vehicle(101)
    await up_to_date(state, integration, 101)
    api.fail(101, 500)
    with pytest.raises(IntegrationBadResponseError, match="iTrackLive's answers"):
        await pull(integration)


@pytest.mark.asyncio
async def test_a_failure_to_clear_a_recovered_vehicles_count_doesnt_end_the_run(api, state, sent, warnings,
                                                                               integration, mocker):
    api.add_vehicle(101)
    api.add_vehicle(102)
    await up_to_date(state, integration, 102)
    await state.set_state(str(integration.id), "pull_observations",
                          {"cursor": NOW_MS - 5 * MINUTE, "failures": 2, "failing_since": NOW - 1200},
                          source_id="vehicle:101")
    api.add_position(102, NOW_MS - MINUTE)
    set_state = state.set_state

    async def redis_blips_for_101(integration_id, action_id, value, source_id="no-source"):
        if source_id == "vehicle:101":
            raise ConnectionError("Redis timed out")
        await set_state(integration_id, action_id, value, source_id=source_id)

    mocker.patch.object(state, "set_state", side_effect=redis_blips_for_101)
    result = await pull(integration)  # vehicle 101 reads nothing new, then its count can't be cleared
    assert sent_times(sent, "102") == [iso(NOW_MS - MINUTE)]
    assert result["vehicles_skipped"] == 0
