"""iTrackLive actions: check the API key, and pull every vehicle's positions into Gundi.

Built to plan.md and itracklive_v2_migration.feature (CONNECTORS-835), kept with the v1 code in
PADAS/gundi-integration-itracklive-v1. The run machinery (batched sends, held batches, the run lock and
deadlines, the three-warning report) follows the Gestfrota connector, which follows Druid's.
"""
import asyncio
import functools
import logging
import time
import zlib
from collections import deque
from datetime import datetime, timezone
from typing import Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import urlparse

import httpx
import pydantic
import stamina
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import find_config_for_action
from . import client
from .client import (
    ITrackLiveBadResponse,
    ITrackLiveConnectionError,
    ITrackLiveError,
    ITrackLiveForbidden,
    ITrackLiveInvalidURL,
    ITrackLiveNotFound,
    ITrackLiveRateLimited,
    ITrackLiveRequestRejected,
    ITrackLiveUnauthorized,
    Position,
    Vehicle,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   "vehicle:<UID>"           {"cursor": <epoch ms of the newest position sent>} and, while the vehicle fails,
#                             "failures": <runs in a row>, "failing_since": <epoch s>, "last_error": <text>,
#                             and while it is silent, "late_data_read_at": <epoch s> (see LATE_DATA_REREAD_SECONDS)
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   RESUME_SOURCE_ID          {"vehicle": <UID>}: the first vehicle a run didn't finish
#   "__reported__:<problem>:<UID>"  set for REPORT_EVERY_SECONDS once a vehicle is reported
#   UNREADABLE_REPORT_SOURCE_ID  {"at": <epoch s>, "count": n}: the last report of unreadable positions
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
RESUME_SOURCE_ID = "__pull_observations_resume__"
REPORTED_SOURCE_ID = "__reported__"
UNREADABLE_REPORT_SOURCE_ID = "__unreadable_data_report__"

# Retries within a run, for failures that may pass: iTrackLive unreachable, throttling, server errors.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

VEHICLE_CONCURRENCY = 4
OBSERVATIONS_BATCH_SIZE = 200
MS_PER_DAY = 24 * 3600 * 1000
# History is read at most this much at a time, as v1 does since GUNDI-6026, so a backlog is never one huge
# request held in memory.
WINDOW_MS = MS_PER_DAY
# A tracker out of coverage uploads its positions when it's back, dated when they were taken. An empty window
# is moved past (the cursor saved at its end) only once it is this old, so positions uploaded up to a week late
# are still read; v1 moved past any empty window in the past, and lost them. As EzyTrack's LATE_DATA_GRACE.
LATE_DATA_GRACE_MS = 7 * MS_PER_DAY
# A vehicle reads at most this many windows a run, so one vehicle's backlog never holds up the others (v1
# finished each vehicle's backlog before starting the next): it catches up over the following runs. A silent
# vehicle's cursor stays up to LATE_DATA_GRACE_MS (and a window) back, so a full read covers that much: two
# windows more than the grace let it still reach now. That also covers a new vehicle's default lookback (7 days).
WINDOWS_PER_VEHICLE_PER_RUN = LATE_DATA_GRACE_MS // WINDOW_MS + 2
# A silent vehicle (nothing sent for over a window, its cursor within the grace) has its grace read in full only
# this often, not every run: a full read is one request a day of the grace, about 8 where v1 made 1 (PR #1
# review). Late uploads are then read up to this much later, and a vehicle that has never sent anything (no
# cursor, so read from its lookback) may miss one dated within this much of its lookback's start. The runs in
# between read only the newest window; if it has a position to send, the vehicle is back and its grace is read
# in full at once, so the cursor never moves past what it uploaded late before its new positions. Unreadable
# records and positions that would be dropped (at 0,0, say) don't count: they're counted at the full read.
# A 429 still ends the run (_is_systemic); this only makes one less likely.
LATE_DATA_REREAD_SECONDS = 3600
# A run starts a few seconds earlier or later than the last one: the full read is due this much early, so it
# comes once an hour rather than slipping to the run after.
LATE_DATA_REREAD_SLACK_SECONDS = 300
# Runs are this far apart (the schedule below, as v1's), which the first full reads are spread over.
RUN_EVERY_SECONDS = 600
# A read time saved this little in the future is a runner's clock running ahead, not damage.
LATE_DATA_REREAD_CLOCK_TOLERANCE_SECONDS = 60
# A vehicle silent for longer than this is read back no further: v1 had no limit (plan.md section 0).
MAX_CATCH_UP_DAYS = 30

# The activity log (the portal's Logs tab) gets at most three warnings a run, whatever the number of
# vehicles or positions (plan.md section 3, "Logging"): one for the vehicles that failed this run, one for
# those that can't be pulled, and one for positions that couldn't be read.
# A vehicle failing on an error that may pass is listed in its run's warning for this many runs in a
# row; after that it is reported as one that can't be pulled, at most once every REPORT_EVERY_SECONDS.
FAILED_RUNS_BEFORE_DAILY_REPORT = 3
REPORT_EVERY_SECONDS = 24 * 3600
# Unreadable positions are reported once every REPORT_EVERY_SECONDS, or sooner when a run finds this
# many times as many as the last report did.
UNREADABLE_REPORT_JUMP = 10
# The end-of-run report gets this long in all (kept in hand by STOP_SENDING_BEFORE_LIMIT_SECONDS), and
# Redis this long for each check of what was reported.
REPORT_TIMEOUT_SECONDS = 20
REPORT_STATE_TIMEOUT_SECONDS = 5

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room
# for the Gundi retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run
# report, and the cursor and resume-point saves.
# The runner's clock starts before the handler does: the activity logger first publishes the run's start,
# which may take up to its 20 s timeout. The run's deadlines are measured from the handler's start, so
# that much more is kept in hand.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No iTrackLive call is started later than this before the runner's limit. A call in flight then ends
# within one retry budget, so well before the limit.
STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# A send to Gundi still in flight this long before the runner's limit is cut off (its batch is sent again next
# run), so it can't eat the time kept for the report and the saves: one request may take GUNDI_API_RETRY's
# timeout, which send-by alone doesn't bound. As Zeek GPS does.
SEND_HARD_STOP_BEFORE_LIMIT_SECONDS = REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30
# When the runner cancels a run, the report of the vehicles it skipped gets this long, as in CarTrack.
CANCELLED_REPORT_TIMEOUT_SECONDS = 10
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock
# never expires and a run never releases a lock a later run has taken. It expires before the next scheduled
# run (every 600 s), so a lock a cancelled run couldn't release never costs that run.
RUN_LOCK_TTL_MARGIN_SECONDS = 30
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Connection failures that mean iTrackLive itself can't be reached, as opposed to one slow response.
UNREACHABLE = (httpx.ConnectError, httpx.ConnectTimeout)

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is
# split in halves and sent again, so only the observations Gundi refuses are rejected. Then, for one batch:
#   - some of it accepted, and the rest refused one by one: those are bad data, skipped and counted.
#   - all of it refused, or a rejected request that can't be split further this run (the split budget is
#     spent): that may be Gundi's fault rather than the data's, and the good can't be told from the bad.
#     The batch is held: the vehicle fails for the run and its cursor stays before the batch, so it is
#     sent again next run. A batch held for SKIP_HELD_BATCH_AFTER_SECONDS is skipped, so one bad position
#     (a vehicle's newest, say, alone in its batch) can't stop the vehicle for good.
# Any other Gundi failure is the same for every vehicle, so it ends the run.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50
SKIP_HELD_BATCH_AFTER_SECONDS = 24 * 3600

# Why a position is not sent, as counted in the run's result. A position dated after now (a tracker's clock
# running fast) waits: it is sent by the first run that reaches its time. Sent now, it would stay after the
# cursor, which never passes now, and be sent again every run.
ZERO_POSITION, OUT_OF_RANGE, AT_OR_BEFORE_CURSOR, DUPLICATE, IN_THE_FUTURE = (
    "zero_position", "out_of_range", "at_or_before_cursor", "duplicate", "in_the_future")
# How far past now a saved cursor may be and still be used (capped at now): only a cursor further out is
# damaged. A cursor is never saved past now, but runners' clocks may differ a little.
CURSOR_CLOCK_TOLERANCE_MS = 3600 * 1000
# Why a vehicle can't be pulled, in the daily report.
REFUSED, UNKNOWN, KEEPS_FAILING = "refused", "unknown", "keeps_failing"
# Where a vehicle's failure came from, to name the cause when every vehicle a run reached failed.
FROM_ITRACKLIVE, REFUSED_BY_ITRACKLIVE, UNKNOWN_TO_ITRACKLIVE, ITRACKLIVE_UNREACHABLE, REJECTED_BY_GUNDI = (
    "itracklive", "refused", "unknown", "unreachable", "gundi")

# iTrackLive answers a wrong API key with HTTP 200 and an empty vehicle list, just as it would an account
# without vehicles (checked against itl7.itracklive.co.za, 2026-12-14), so an empty list is reported as a
# likely wrong key: either way there is nothing to pull.
NO_VEHICLES_MESSAGE = ("iTrackLive listed no vehicles for this API key. It answers a wrong key this way, so check "
                       "the connection's API key (or add vehicles to the iTrackLive account).")


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float, float]:
    """When a run stops starting iTrackLive calls, when it stops sending to Gundi, and when it cuts off a send.

    When MAX_ACTION_EXECUTION_TIME is under twice the time a run keeps in hand, both margins shrink to
    fit in half of it, so the run still pulls vehicles.
    """
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_STARTING_VEHICLES_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - SEND_HARD_STOP_BEFORE_LIMIT_SECONDS * scale)


class Credentials(NamedTuple):
    base_url: str
    api_key: str


def _base_url(endpoint: str) -> str:
    """The iTrackLive API root, from the Connection URL in the Authentication settings, checked before any request.

    Every live v1 integration uses DEFAULT_ENDPOINT's host; another address is only needed for another iTrackLive
    host. The connection's general base URL is not read: the portal doesn't offer it for this type.
    """
    base_url = (endpoint or "").strip() or DEFAULT_ENDPOINT
    if "@" in base_url:
        # A user name or password (user:pass@host). iTrackLive takes its key as the form field `auth`, never in the
        # URL, and httpx logs every request's URL (at INFO, the template's default), so they would be written to
        # the logs on every request. Checked on the whole text, first: urlparse misses them when the password holds
        # "#", "/" or "?", and an API root has no other use for "@". The message doesn't repeat them.
        raise IntegrationConfigurationError(
            "The iTrackLive API URL must not contain a user name or password (the API key goes in the connection's "
            "Authentication settings): check the Connection URL.")
    parsed = urlparse(base_url)
    # Every request carries the API key, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            "The iTrackLive API URL must be a full URL starting with https:// (for example "
            f"{DEFAULT_ENDPOINT}): check the Connection URL.")
    if parsed.query or parsed.fragment:
        # Endpoint paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            "The iTrackLive API URL must be the API root, without a ?query or #fragment: check the "
            "Connection URL.")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(base_url)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(
            "The iTrackLive API URL has an invalid host or port: check the Connection URL.")
    return base_url


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root and key for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no iTrackLive API key: set it in the connection's Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the key included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(base_url=_base_url(auth_config.endpoint), api_key=auth_config.api_key.get_secret_value())


def _as_integration_error(error: ITrackLiveError) -> IntegrationError:
    """The template's error type for an iTrackLive client error, so the portal shows the right category."""
    status_code = getattr(error, "status_code", None)
    if isinstance(error, (ITrackLiveUnauthorized, ITrackLiveForbidden)):
        return IntegrationAuthError(str(error), status_code=status_code)
    if isinstance(error, ITrackLiveRateLimited):
        return IntegrationRateLimitError(str(error), status_code=status_code)
    if isinstance(error, ITrackLiveConnectionError):
        return IntegrationConnectionError(str(error))
    if isinstance(error, ITrackLiveInvalidURL):
        return IntegrationConfigurationError(str(error))
    if isinstance(error, (ITrackLiveBadResponse, ITrackLiveRequestRejected)):
        return IntegrationBadResponseError(str(error), status_code=status_code)
    return IntegrationError(str(error))


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the iTrackLive API key by listing the account's vehicles, for the portal's connection test."""
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        listed = await client.list_units(credentials.base_url, credentials.api_key)
    except (ITrackLiveUnauthorized, ITrackLiveForbidden) as e:
        return {"valid_credentials": False,
                "error": f"iTrackLive refused the API key (HTTP {e.status_code}). Check the key."}
    except ITrackLiveInvalidURL as e:
        return {"valid_credentials": False, "error": str(e)}
    except ITrackLiveNotFound:
        return {"valid_credentials": False,
                "error": "iTrackLive's API wasn't found at this address (HTTP 404): check the Connection URL "
                         f"(the API root, such as {DEFAULT_ENDPOINT})."}
    except ITrackLiveError as e:
        # iTrackLive could not say either way (unreachable, rate limited, a server error, an answer that isn't
        # iTrackLive's): report the failure rather than call the key invalid.
        raise _as_integration_error(e) from e
    if not listed and not listed.unreadable:
        return {"valid_credentials": False, "error": NO_VEHICLES_MESSAGE}
    return {"valid_credentials": True}


# Pull observations

def _is_retryable(error: Exception) -> bool:
    if isinstance(error, (ITrackLiveConnectionError, ITrackLiveRateLimited)):
        return True
    return type(error) is ITrackLiveRequestRejected and error.status_code >= 500


def _is_systemic(error: ITrackLiveError) -> bool:
    """Whether a failure affects every vehicle, so the run stops rather than skipping one vehicle."""
    if isinstance(error, ITrackLiveRateLimited):
        return True
    return isinstance(error, ITrackLiveConnectionError) and isinstance(error.error, UNREACHABLE)


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is sent next run."""


class _BatchRejected(Exception):
    """Gundi rejected a whole batch of a vehicle's observations."""

    def __init__(self, error: Exception):
        self.error = error
        self.status_code = source_status_code(error)
        # Set by _send_batch, so a batch whose worker was cancelled can still be recorded (see run()).
        self.vehicle: Optional[Vehicle] = None
        self.state: Optional[dict] = None
        super().__init__(f"Gundi rejected the vehicle's observations: {error}")


class _Api:
    """iTrackLive calls for one run: the connection's API root and key, and one HTTP client, so calls reuse
    its connections rather than opening one each."""

    def __init__(self, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.credentials = credentials
        self.http = http

    async def call(self, func, *args, **kwargs):
        kwargs.setdefault("http", self.http)
        return await _with_retries(func, self.credentials.base_url, self.credentials.api_key, *args, **kwargs)


def _drop_reason(position: Position) -> Optional[str]:
    if position.latitude == 0 and position.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= position.latitude <= 90.0 and -180.0 <= position.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(vehicle: Vehicle, position: Position, subject_type: str) -> dict:
    """A position as a Gundi observation, laid out as v1 sent it, with the subject type v1 got from its settings."""
    return {
        "source": vehicle.id,
        # v1 sent no name for a vehicle without one, and EarthRanger named the subject after its device id.
        "source_name": vehicle.name or vehicle.id,
        # v1's connector sent none, but Gundi v1 filled one in from its device-group settings before routing; v2
        # doesn't, so the connection's setting is sent. EarthRanger applies it to new subjects only.
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": position.recorded_at.isoformat(),
        "location": {"lat": position.latitude, "lon": position.longitude},
        # Exactly v1's, capitalised keys included (plan.md section 0); one iTrackLive sent none of, or one that
        # couldn't be read, is left out (v1 dropped the position).
        "additional": {key: value for key, value in (("Direction", position.direction), ("Speed", position.speed))
                       if value is not None},
    }


def _batches(positions: List[Position]):
    """Positions, oldest first, in batches of about OBSERVATIONS_BATCH_SIZE, cut only where the time changes.

    The cursor is a time, and positions at or before it are not sent again, so a batch never ends partway
    through the positions that share a time.
    """
    batch: List[Position] = []
    for position in positions:
        if len(batch) >= OBSERVATIONS_BATCH_SIZE and position.timestamp_ms != batch[-1].timestamp_ms:
            yield batch
            batch = []
        batch.append(position)
    if batch:
        yield batch


def _split_point(chunk: List[dict]) -> int:
    """Where to halve a rejected request: at the time change nearest its middle, as batches and requests are cut,
    so a send stopped between the halves keeps all Gundi accepted. Only a request whose positions all share one
    time is halved at its middle (the cursor is a time, so that one moment is sent again if the send stops)."""
    middle = len(chunk) // 2
    changes = [i for i in range(1, len(chunk)) if chunk[i]["recorded_at"] != chunk[i - 1]["recorded_at"]]
    return min(changes, key=lambda i: (abs(i - middle), i)) if changes else middle


def _as_time(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _vehicle_state_id(vehicle: Vehicle) -> str:
    return f"vehicle:{vehicle.id}"


def _reported_source_id(problem: str, vehicle: Vehicle) -> str:
    return f"{REPORTED_SOURCE_ID}:{problem}:{vehicle.id}"


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object: older or damaged state may hold anything."""
    value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    return value if isinstance(value, dict) else {}


def _cursor(state: dict, till_ms: int) -> Optional[int]:
    """The vehicle's cursor, at most `till_ms`; None if it's unusable: not a time, or so far past now that it's
    damaged (see CURSOR_CLOCK_TOLERANCE_MS), as trusting it would read nothing until that time came."""
    cursor = state.get("cursor")
    if not isinstance(cursor, int) or isinstance(cursor, bool) or cursor > till_ms + CURSOR_CLOCK_TOLERANCE_MS:
        return None
    return min(cursor, till_ms)


def _late_data_reread_due(state: dict, now_s: int) -> bool:
    """Whether a silent vehicle's grace is due a full read: never read yet, last read at least
    LATE_DATA_REREAD_SECONDS less the slack ago, or the saved time is unusable (not a time, or after now beyond
    the clock tolerance)."""
    read_at = state.get("late_data_read_at")
    if not _is_time(read_at):
        return True
    elapsed = now_s - read_at
    return not -LATE_DATA_REREAD_CLOCK_TOLERANCE_SECONDS <= elapsed < LATE_DATA_REREAD_SECONDS - LATE_DATA_REREAD_SLACK_SECONDS


def _still_silent(state: dict, till_ms: int) -> bool:
    """Whether a vehicle read in full still has nothing sent within its newest window, so it stays silent."""
    cursor = _cursor(state, till_ms)
    return cursor is None or cursor < till_ms - WINDOW_MS


def _late_data_read_at(state: dict, uid: str, now_s: int) -> int:
    """The time saved for a full read. The first one is dated back by a part of the hour set by the vehicle's
    UID, so vehicles that went silent together (a new connection's, say) are read in full in different runs
    rather than all in one, which would bring back that run's burst of requests. By less than a read is due less a
    run, so none is read in full again the very next run: the next full reads fall over the five runs after it."""
    if _is_time(state.get("late_data_read_at")):
        return now_s
    spread = LATE_DATA_REREAD_SECONDS - LATE_DATA_REREAD_SLACK_SECONDS - RUN_EVERY_SECONDS
    return now_s - zlib.crc32(uid.encode()) % spread


def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool): older or damaged state may hold anything."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


class _Progress:
    """How far through a batch's observations Gundi has answered: accepted, or rejected one by one."""

    def __init__(self):
        self.answered = 0
        self.accepted = 0
        self.rejected_at: List[int] = []  # positions, in the batch, of observations rejected one by one


class _Problem(NamedTuple):
    vehicle: Vehicle
    kind: str            # REFUSED, UNKNOWN or KEEPS_FAILING
    error: Optional[str]
    status_code: Optional[int]
    failing_since: Optional[float]


class _ObservationsPuller:
    def __init__(self, integration_id: str, api: _Api, config: PullObservationsConfig, deadline: float,
                 send_by: float, hard_stop: float):
        self.integration_id = integration_id
        self.api = api
        self.config = config
        # After this, no further iTrackLive call is made; the rest waits for the next run.
        self.deadline = deadline
        # After this, no further batch is sent to Gundi; the positions not sent are read again next run.
        self.send_by = send_by
        # A send still in flight at this time is cut off (see SEND_HARD_STOP_BEFORE_LIMIT_SECONDS).
        self.hard_stop = hard_stop
        self.shared_names: set = set()  # vehicle names more than one vehicle has
        self.sent = 0
        self.rejected = 0  # observations Gundi rejected one by one, skipped as bad data
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.dropped = {ZERO_POSITION: 0, OUT_OF_RANGE: 0, AT_OR_BEFORE_CURSOR: 0, DUPLICATE: 0, IN_THE_FUTURE: 0}
        self.unreadable = 0  # positions that could not be read
        self.unreadable_by_vehicle: Dict[str, int] = {}
        self.unreadable_sample: Optional[str] = None
        # Reported at the end of the run, in at most three warnings (see _report).
        self.failed_this_run: Dict[Tuple[str, Optional[int]], List[Vehicle]] = {}  # (error, status) -> vehicles
        self.problems: List[_Problem] = []
        self.skipped: set = set()  # UIDs of vehicles that sent nothing this run because they failed
        self.causes: Dict[str, Tuple[str, Optional[int]]] = {}  # UID -> (where it failed, status)
        self.timed_out: set = set()  # those cut off by the run's time, pulled first next run
        self.behind: set = set()  # those that read their WINDOWS_PER_VEHICLE_PER_RUN without reaching now
        self.in_flight: set = set()  # batches sent to Gundi whose outcome no worker has taken (see _send)

    def _time_is_up(self) -> bool:
        return _clock() >= self.deadline

    def label(self, vehicle: Vehicle) -> str:
        """A vehicle's name, with its UID when it has none or shares it with another vehicle."""
        if not vehicle.name:
            return f"iTrackLive UID {vehicle.id}"
        return f"{vehicle.name} (iTrackLive UID {vehicle.id})" if vehicle.name in self.shared_names else vehicle.name

    async def _warn(self, title: str, **data) -> bool:
        """Log a warning and publish it to the activity log; whether it was published."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await log_action_activity(integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID,
                                      title=title, level=LogLevel.WARNING, data=data or None)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the vehicle or the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return False
        return True

    # Sending

    async def _post(self, observations: List[dict], progress: "_Progress") -> Tuple[int, Optional[Exception]]:
        """Post observations in requests of about OBSERVATIONS_BATCH_SIZE; how many Gundi rejected, and why.

        Requests are cut only where the time changes, as _batches cuts batches: a send stopped between two
        requests then never splits the positions that share a time, so what Gundi accepted is kept rather than
        rolled back and sent again (see _save_accepted_part). `progress` follows how far through `observations`
        Gundi has answered.
        """
        rejected, error, start = 0, None, 0
        while start < len(observations):
            end = min(start + OBSERVATIONS_BATCH_SIZE, len(observations))
            while end < len(observations) and observations[end]["recorded_at"] == observations[end - 1]["recorded_at"]:
                end += 1
            chunk_rejected, chunk_error = await self._post_chunk(observations[start:end], progress)
            rejected += chunk_rejected
            error = chunk_error or error
            start = end
        return rejected, error

    async def _post_chunk(self, chunk: List[dict], progress: "_Progress") -> Tuple[int, Optional[Exception]]:
        # Checked before every request: STOP_SENDING_BEFORE_LIMIT_SECONDS leaves room for one request only.
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await asyncio.wait_for(send_observations_to_gundi(observations=chunk, integration_id=self.integration_id),
                                   timeout=max(self.hard_stop - _clock(), 0))
        except asyncio.TimeoutError:
            # Cut off at the hard stop: not known to be accepted, so it is sent again next run.
            raise _SendTimeUp() from None
        except Exception as e:
            if source_status_code(e) not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) == 1:
                progress.rejected_at.append(progress.answered)
                progress.answered += 1
                return 1, e
            if self.split_requests_left < 2:
                # The bad observations can't be told from the good ones this run: hold the batch.
                raise _BatchRejected(e)
            self.split_requests_left -= 2
            half = _split_point(chunk)
            first, first_error = await self._post_chunk(chunk[:half], progress)
            second, second_error = await self._post_chunk(chunk[half:], progress)
            return first + second, second_error or first_error
        self.sent += len(chunk)
        progress.answered += len(chunk)
        progress.accepted += len(chunk)
        return 0, None

    async def _send(self, vehicle: Vehicle, positions: List[Position], state: dict, till_ms: int) -> bool:
        """Send the positions, saving the cursor after each batch Gundi accepts; False if send-by came first.

        Raises _BatchRejected when Gundi holds a batch (see GUNDI_REJECTED_DATA_STATUSES): the cursor stays
        before it, so it is sent again next run.

        Each batch is sent as a task of its own, shielded from cancellation: when another vehicle's error ends
        the run, a batch Gundi is already taking still has its cursor saved (run() waits for it), rather than
        being sent again next run.
        """
        for batch in _batches(positions):
            task = asyncio.ensure_future(self._send_batch(vehicle, batch, state, till_ms))
            # Kept until this worker has the outcome, not just until the task ends: a batch ending while its
            # cancelled worker unwinds is still in the set when run() looks, so a held batch is recorded.
            self.in_flight.add(task)
            try:
                sent = await asyncio.shield(task)
            except asyncio.CancelledError:
                raise  # the worker is cancelled, the batch carries on: run() takes its outcome
            except BaseException:
                self.in_flight.discard(task)
                raise
            self.in_flight.discard(task)
            if not sent:
                return False
        return True

    async def _send_batch(self, vehicle: Vehicle, batch: List[Position], state: dict, till_ms: int) -> bool:
        observations = [_observation(vehicle, position, self.config.subject_type) for position in batch]
        progress = _Progress()
        try:
            rejected, error = await self._post(observations, progress)
            if rejected == len(observations):
                raise _BatchRejected(error)
        except _SendTimeUp:
            await self._save_accepted_part(vehicle, batch, progress, state, till_ms)
            return False
        except _BatchRejected as held:
            held.vehicle, held.state = vehicle, state
            if not self._held_long_enough(state):
                if not _is_time(state.get("held_since")):
                    state["held_since"] = _now()
                # What Gundi took before the batch was held isn't sent again: only the rest is held.
                if not await self._save_accepted_part(vehicle, batch, progress, state, till_ms):
                    await self._save_state(vehicle, state)  # held_since, even when the run then ends
                raise
            rejected, error = len(observations) - progress.accepted, held.error
            logger.warning("Skipped %s observations of vehicle %s that Gundi has rejected for %s h: %s "
                           "(integration %s)", rejected, self.label(vehicle),
                           SKIP_HELD_BATCH_AFTER_SECONDS // 3600, error, self.integration_id)
        except Exception:
            # Any other failure ends the run (Gundi unavailable, say). Gundi may have taken part of the batch
            # first, in a split send: that part isn't sent again. Saving it must not hide the failure.
            try:
                await self._save_accepted_part(vehicle, batch, progress, state, till_ms)
            except Exception:
                logger.exception("Could not save vehicle %s's cursor (integration %s)", self.label(vehicle),
                                 self.integration_id)
            raise
        state.pop("held_since", None)
        if rejected:
            # Gundi took the rest of the batch, so these are bad data; sent again, they'd be rejected again.
            self.rejected += rejected
            logger.warning("Gundi rejected %s of %s observations of vehicle %s; skipped: %s (integration %s)",
                           rejected, len(observations), self.label(vehicle), error, self.integration_id)
        await self._save_cursor(vehicle, state, batch[-1].timestamp_ms, till_ms)
        return True

    async def _save_state(self, vehicle: Vehicle, state: dict):
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_vehicle_state_id(vehicle))
        except Exception:
            logger.exception("Could not save vehicle %s's state (integration %s)", self.label(vehicle),
                             self.integration_id)

    async def _save_cursor(self, vehicle: Vehicle, state: dict, timestamp_ms: int, till_ms: int):
        # Only after Gundi has accepted the positions, so a failure reads them again rather than losing them.
        # Never past the end of the window read: a position dated in the future would otherwise push the next
        # window past now, and nothing would be read until that time came.
        state["cursor"] = min(timestamp_ms, till_ms)
        await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                      source_id=_vehicle_state_id(vehicle))

    async def _save_accepted_part(self, vehicle: Vehicle, batch: List[Position], progress: "_Progress",
                                  state: dict, till_ms: int) -> bool:
        """Keep the part of a batch Gundi answered before the send stopped, so it isn't sent again; whether kept.

        The send stops when send-by comes, or when Gundi holds the batch partway (see GUNDI_REJECTED_DATA_STATUSES).
        Requests go out in time order, so Gundi has answered a leading part of the batch. The cursor moves to
        the last time all of whose positions are in that part: positions at or before the cursor are not read
        again, so it never stops partway through the positions that share a time. Nothing is kept unless Gundi
        accepted some of the kept part (a part it only rejected may be Gundi's fault). The run's counts take
        only the kept part: the rest is sent again next run.
        """
        answered = progress.answered
        kept = answered
        if 0 < answered < len(batch) and batch[answered].timestamp_ms == batch[answered - 1].timestamp_ms:
            shared = batch[answered].timestamp_ms
            kept = next(i for i, position in enumerate(batch) if position.timestamp_ms == shared)
        rejected_kept = sum(1 for at in progress.rejected_at if at < kept)
        accepted_kept = kept - rejected_kept
        self.sent -= progress.accepted - accepted_kept  # sent again next run, and counted then
        if not accepted_kept:
            return False
        self.rejected += rejected_kept
        await self._save_cursor(vehicle, state, batch[kept - 1].timestamp_ms, till_ms)
        return True

    @staticmethod
    def _held_long_enough(state: dict) -> bool:
        since = state.get("held_since")
        return _is_time(since) and _now() - since >= SKIP_HELD_BATCH_AFTER_SECONDS

    # Reading

    def _new_positions(self, positions: List[Position], cursor: Optional[int], window_end_ms: int,
                       till_ms: int) -> List[Position]:
        """The positions to send, oldest first: not sent before, not repeated, in this window, with a usable
        location. A position past the window's end but not past now is left for the window that covers it."""
        new, seen = [], set()
        for position in positions:
            if cursor is not None and position.timestamp_ms <= cursor:
                reason = AT_OR_BEFORE_CURSOR
            elif position.timestamp_ms > till_ms:
                reason = IN_THE_FUTURE
            elif position.timestamp_ms > window_end_ms:
                continue  # read again, and counted, with the next window
            elif (position.timestamp_ms, position.latitude, position.longitude) in seen:
                reason = DUPLICATE
            else:
                reason = _drop_reason(position)
            if reason:
                self.dropped[reason] += 1
                continue
            seen.add((position.timestamp_ms, position.latitude, position.longitude))
            new.append(position)
        new.sort(key=lambda position: position.timestamp_ms)
        return new

    def _start(self, cursor: Optional[int], till_ms: int) -> int:
        """Where a vehicle's reading starts this run.

        From its cursor, so positions a vehicle uploads late are still read, but no further back than
        MAX_CATCH_UP_DAYS; a vehicle seen for the first time starts initial_lookback_days back, as in v1.
        """
        if cursor is None:
            return till_ms - self.config.initial_lookback_days * MS_PER_DAY
        return max(cursor, till_ms - MAX_CATCH_UP_DAYS * MS_PER_DAY)

    async def pull_vehicle(self, vehicle: Vehicle):
        if self._time_is_up():
            self.timed_out.add(vehicle.id)
            return
        state = await _saved_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, _vehicle_state_id(vehicle))
        # iTrackLive's times are in whole seconds.
        till_ms = int(_now()) * 1000
        cursor = _cursor(state, till_ms)
        if cursor is None and state.get("cursor") is not None:
            # Read again from the lookback: positions sent twice are dropped downstream, skipped ones are lost.
            # Cleared from the state, so this is logged once rather than every run.
            logger.warning("Ignored vehicle %s's saved cursor %r: it isn't a time up to now (integration %s)",
                           self.label(vehicle), state.pop("cursor"), self.integration_id)
            await self._save_state(vehicle, state)
        window_start = self._start(cursor, till_ms)
        now_s = till_ms // 1000
        # Silent: more than a window to read, from no further back than the grace and a window, which a full read
        # leaves its cursor within, plus the re-read interval, as now moves on while the cursor waits for the next
        # full read. A longer catch-up is read in full every run.
        silent = (till_ms - LATE_DATA_GRACE_MS - WINDOW_MS - LATE_DATA_REREAD_SECONDS * 1000
                  <= window_start < till_ms - WINDOW_MS)
        windows = 0
        try:
            if (silent and not _late_data_reread_due(state, now_s)
                    and not await self._is_back(vehicle, cursor, till_ms)):
                window_start = till_ms  # nothing to read this run: late uploads wait for the next full read
                silent = False
            # As v1 since GUNDI-6026: at most WINDOW_MS at a time, each window sent and its cursor saved before
            # the next is read, so memory stays flat and an interrupted run loses nothing it sent.
            while window_start < till_ms and windows < WINDOWS_PER_VEHICLE_PER_RUN:
                if self._time_is_up():
                    self.timed_out.add(vehicle.id)
                    return
                window_end = min(window_start + WINDOW_MS, till_ms)
                positions = await self.api.call(client.get_positions, vehicle.uid, _as_time(window_start),
                                                _as_time(window_end))
                if positions.unreadable:
                    self.unreadable += positions.unreadable
                    label = self.label(vehicle)
                    self.unreadable_by_vehicle[label] = self.unreadable_by_vehicle.get(label, 0) + positions.unreadable
                    self.unreadable_sample = positions.sample
                    logger.warning("Could not read %s positions of vehicle %s (integration %s)", positions.unreadable,
                                   label, self.integration_id)
                new = self._new_positions(positions, cursor, window_end, till_ms)
                if not await self._send(vehicle, new, state, window_end):
                    self.timed_out.add(vehicle.id)  # the next run carries on from the saved cursor
                    return
                gap_end = window_end - 1000
                if not new and window_end <= till_ms - LATE_DATA_GRACE_MS and (cursor is None or cursor < gap_end):
                    # Nothing to send in a window older than LATE_DATA_GRACE_MS: move past it, so a long silent
                    # gap isn't read on every run. To a second before its end, so a position at the end itself is
                    # still read with the next window, whether or not "to" is inclusive.
                    await self._save_cursor(vehicle, state, gap_end, till_ms)
                cursor = _cursor(state, till_ms)
                window_start = window_end
                windows += 1
            if window_start < till_ms:
                self.behind.add(vehicle.id)
            elif silent and _still_silent(state, till_ms):
                state["late_data_read_at"] = _late_data_read_at(state, vehicle.uid, now_s)
                await self._save_state(vehicle, state)
            elif silent and state.pop("late_data_read_at", None) is not None:
                await self._save_state(vehicle, state)  # it's back: dated afresh if it goes silent again
        except _BatchRejected as e:
            await self._failed(vehicle, state, str(e), e.status_code, REJECTED_BY_GUNDI)
            return
        except ITrackLiveError as e:
            if _is_systemic(e):
                raise
            if isinstance(e, (ITrackLiveUnauthorized, ITrackLiveForbidden)):
                cause = REFUSED_BY_ITRACKLIVE
            elif isinstance(e, ITrackLiveNotFound):
                cause = UNKNOWN_TO_ITRACKLIVE  # the vehicle, not the key: reported as one that can't be pulled
            elif isinstance(e, ITrackLiveConnectionError):
                cause = ITRACKLIVE_UNREACHABLE  # timed out, say: one slow vehicle doesn't end the run
            else:
                cause = FROM_ITRACKLIVE
            await self._failed(vehicle, state, str(e), getattr(e, "status_code", None), cause)
            return
        if state.get("failures"):
            for key in ("failures", "failing_since", "last_error", "held_since"):
                state.pop(key, None)
            # Guarded: the vehicle was pulled, so a failure to clear its count mustn't end the run.
            await self._save_state(vehicle, state)

    async def _is_back(self, vehicle: Vehicle, cursor: Optional[int], till_ms: int) -> bool:
        """Whether a silent vehicle has a position to send in its newest window, so it's back and its grace is read
        in full. Unreadable records and positions that would be dropped don't count, or a tracker that keeps
        sending them (at 0,0 without a fix, say) would be read in full every run; they're counted at the full read."""
        positions = await self.api.call(client.get_positions, vehicle.uid, _as_time(till_ms - WINDOW_MS),
                                        _as_time(till_ms))
        return any((cursor is None or position.timestamp_ms > cursor) and position.timestamp_ms <= till_ms
                   and _drop_reason(position) is None for position in positions)

    async def _failed(self, vehicle: Vehicle, state: dict, error: str, status_code: Optional[int], cause: str):
        """Record a vehicle's failure; it's reported at the end of the run (see _report)."""
        logger.warning("Skipped vehicle %s this run: %s (integration %s)", self.label(vehicle), error,
                       self.integration_id)
        self.skipped.add(vehicle.id)
        self.causes[vehicle.id] = (cause, status_code)
        # Reported at once, as they won't pass on their own: refused (the key's access) or unknown (HTTP 404).
        kind = {REFUSED_BY_ITRACKLIVE: REFUSED, UNKNOWN_TO_ITRACKLIVE: UNKNOWN}.get(cause)
        failures = state.get("failures")
        state["failures"] = (failures if isinstance(failures, int) and not isinstance(failures, bool) else 0) + 1
        since = state.get("failing_since")
        state["failing_since"] = since if _is_time(since) else _now()
        state["last_error"] = error
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                          source_id=_vehicle_state_id(vehicle))
        except Exception:
            logger.exception("Could not save vehicle %s's failure count (integration %s)", self.label(vehicle),
                             self.integration_id)
        if kind:
            self.problems.append(_Problem(vehicle, kind, error, status_code, state["failing_since"]))
        elif state["failures"] > FAILED_RUNS_BEFORE_DAILY_REPORT:
            self.problems.append(_Problem(vehicle, KEEPS_FAILING, error, status_code, state["failing_since"]))
        else:
            self.failed_this_run.setdefault((error, status_code), []).append(vehicle)

    # Reporting: at most three warnings a run

    async def _report(self):
        """The run's warnings: the vehicles that failed this run, those that can't be pulled, unreadable data.

        The first needs no Redis, so it goes first: a slow Redis can't hold it back. The others are
        throttled through Redis; when Redis fails or is slow they are reported rather than hidden.
        """
        if self.failed_this_run:
            await self._report_failed_this_run()
        if self.problems:
            await self._report_problems()
        if self.unreadable:
            await self._report_unreadable()

    async def _report_failed_this_run(self):
        vehicles = sum(len(group) for group in self.failed_this_run.values())
        groups = sorted(self.failed_this_run.items(), key=lambda item: (item[0][0], item[0][1] or 0))
        title = f"Could not read {_plural(vehicles, 'vehicle')} this run; they are read again next run"
        if len(groups) == 1:
            title += f": {groups[0][0][0]}"
        await self._warn(title, vehicles=vehicles, errors=[
            {"error": error, "status_code": status_code, "vehicles": sorted(map(self.label, group))}
            for (error, status_code), group in groups])

    async def _report_problems(self):
        due = await self._not_reported(self.problems)
        if not due:
            return
        reasons = {
            REFUSED: "iTrackLive refuses to give its positions",
            UNKNOWN: "iTrackLive doesn't know this vehicle (HTTP 404), though it lists it",
            KEEPS_FAILING: f"failed {FAILED_RUNS_BEFORE_DAILY_REPORT} runs or more in a row",
        }
        title = f"{_plural(len(due), 'vehicle')} can't be pulled"
        if len(due) < len(self.problems):
            title += (f"; {len(self.problems) - len(due)} more were reported in the last "
                      f"{REPORT_EVERY_SECONDS // 3600} h")
        details = []
        for problem in sorted(due, key=lambda p: (p.kind, self.label(p.vehicle))):
            detail = {"vehicle": self.label(problem.vehicle), "reason": reasons[problem.kind]}
            if problem.error:
                detail.update(error=problem.error, status_code=problem.status_code)
            if problem.failing_since is not None:
                detail["failing_since"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(problem.failing_since))
            details.append(detail)
        if await self._warn(title, vehicles=details,
                            reported=f"once every {REPORT_EVERY_SECONDS // 3600} h per vehicle, and on the run "
                                     "that first finds it",
                            action="Check these vehicles in iTrackLive (for a refusal, the API key's access), or "
                                   "remove them from the account if they are no longer tracked."):
            await self._mark_reported(due)

    async def _not_reported(self, problems: List[_Problem]) -> List[_Problem]:
        """The problems not reported within REPORT_EVERY_SECONDS. Should Redis fail or be slow, all of them."""
        async def reported(problem: _Problem) -> bool:
            try:
                return bool(await state_manager.get_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                    source_id=_reported_source_id(problem.kind, problem.vehicle)))
            except Exception:
                logger.exception("Could not check when vehicle %s was last reported (integration %s); "
                                 "reporting it.", self.label(problem.vehicle), self.integration_id)
                return False

        try:
            flags = await asyncio.wait_for(asyncio.gather(*map(reported, problems)), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out checking which vehicles were reported (integration %s); reporting all.",
                           self.integration_id)
            return list(problems)
        return [problem for problem, flag in zip(problems, flags) if not flag]

    async def _mark_reported(self, problems: List[_Problem]):
        """Mark problems reported for REPORT_EVERY_SECONDS; any not marked are reported again next run."""
        try:
            results = await asyncio.wait_for(asyncio.gather(
                *(state_manager.set_if_absent(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                              ttl_seconds=REPORT_EVERY_SECONDS,
                                              source_id=_reported_source_id(problem.kind, problem.vehicle))
                  for problem in problems), return_exceptions=True), REPORT_STATE_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            logger.warning("Timed out marking vehicles reported (integration %s); they are reported again next run.",
                           self.integration_id)
            return
        for problem, result in zip(problems, results):
            if isinstance(result, Exception):
                logger.error("Could not mark vehicle %s reported (integration %s); it is reported again next run.",
                             self.label(problem.vehicle), self.integration_id, exc_info=result)

    async def _report_unreadable(self):
        try:
            last = await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=UNREADABLE_REPORT_SOURCE_ID),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when unreadable positions were last reported (integration %s); "
                             "reporting them.", self.integration_id)
            last = {}
        if not isinstance(last, dict):
            last = {}
        at, count = last.get("at"), last.get("count")
        recent = _is_time(at) and 0 <= _now() - at < REPORT_EVERY_SECONDS
        jumped = isinstance(count, int) and self.unreadable >= UNREADABLE_REPORT_JUMP * max(count, 1)
        if recent and not jumped:
            return
        title = (f"iTrackLive sent {_plural(self.unreadable, 'position')} v2 couldn't read; they were skipped, "
                 "and the rest of each vehicle's positions were sent")
        if await self._warn(title, positions=self.unreadable,
                            by_vehicle=dict(sorted(self.unreadable_by_vehicle.items())),
                            sample=self.unreadable_sample,
                            reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h, sooner if the count "
                                     f"grows {UNREADABLE_REPORT_JUMP}-fold"):
            try:
                await asyncio.wait_for(state_manager.set_state(
                    self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"at": _now(), "count": self.unreadable},
                    source_id=UNREADABLE_REPORT_SOURCE_ID), REPORT_STATE_TIMEOUT_SECONDS)
            except Exception:
                logger.exception("Could not record the unreadable-positions report (integration %s)",
                                 self.integration_id)

    # The run

    async def _save_resume_point(self, vehicles: List[Vehicle], finished: set):
        """Record the first vehicle not finished, so the next run starts with it; kept even when the run fails."""
        resume = next((vehicle.id for vehicle in vehicles if vehicle.id not in finished), None)
        try:
            await state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, {"vehicle": resume},
                                          source_id=RESUME_SOURCE_ID)
        except Exception:
            logger.exception("Could not save where integration %s's pull stopped; the next run starts from the top.",
                             self.integration_id)

    async def run(self, vehicles: List[Vehicle]) -> dict:
        queue = deque(vehicles)
        started: set = set()
        finished: set = set()

        async def worker():
            while queue and not self._time_is_up():
                vehicle = queue.popleft()
                started.add(vehicle.id)
                await self.pull_vehicle(vehicle)
                if vehicle.id not in self.timed_out:
                    finished.add(vehicle.id)

        try:
            tasks = [asyncio.ensure_future(worker()) for _ in range(min(VEHICLE_CONCURRENCY, len(vehicles)) or 1)]
            try:
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
            except asyncio.CancelledError:
                # The runner's limit: nothing more is waited for, batches being sent included.
                for task in [*tasks, *self.in_flight]:
                    task.cancel()
                # Let them unwind before the resume point is saved and the lock released.
                await asyncio.gather(*tasks, *self.in_flight, return_exceptions=True)
                # The vehicles skipped so far are still reported, briefly: the run is over its limit.
                try:
                    await asyncio.wait_for(self._report(), CANCELLED_REPORT_TIMEOUT_SECONDS)
                except Exception:
                    logger.exception("Could not report the skipped vehicles of a cancelled run (integration %s)",
                                     self.integration_id)
                raise
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # One vehicle's error ended the run: the batches other vehicles were sending finish and save their
            # cursors (their workers no longer wait for them), so Gundi doesn't get them again next run.
            orphaned = list(self.in_flight)
            for result in await asyncio.gather(*orphaned, return_exceptions=True):
                # A batch Gundi held after its worker was cancelled: recorded as the worker would have.
                if isinstance(result, _BatchRejected) and result.vehicle is not None:
                    await self._failed(result.vehicle, result.state, str(result), result.status_code,
                                       REJECTED_BY_GUNDI)
            # Every failed worker's error is read, so asyncio doesn't report the others as never retrieved.
            errors = [task.exception() for task in done if not task.cancelled() and task.exception()]
            # Reported even when the run then fails, as those vehicles were skipped all the same.
            try:
                await asyncio.wait_for(self._report(), REPORT_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                logger.warning("Ran out of time reporting the skipped vehicles (integration %s); vehicles not yet "
                               "reported are reported on a later run.", self.integration_id)
            except Exception:
                # The report is about the run; it must not fail it, or hide the error that ended it.
                logger.exception("Could not report the skipped vehicles (integration %s)", self.integration_id)
            if errors:
                raise errors[0]
        finally:
            await self._save_resume_point(vehicles, finished)

        reached = started - self.timed_out
        if reached and reached <= self.skipped:
            self._fail_every_vehicle(reached, len(vehicles))
        return {
            "vehicles": len(vehicles),
            "observations_sent": self.sent,
            "observations_rejected": self.rejected,
            "dropped": dict(self.dropped),
            "unreadable_positions": self.unreadable,
            "vehicles_skipped": len(self.skipped),
            "vehicles_behind": len(self.behind),
            "vehicles_left_for_next_run": len(vehicles) - len(finished),
        }

    def _fail_every_vehicle(self, reached: set, vehicles: int):
        """Fail a run in which every vehicle it reached failed, naming where the failures came from.

        Such a run sends nothing, so it fails visibly, as Druid's does. A refusal by iTrackLive is the API
        key's access, and a rejection by Gundi isn't iTrackLive's fault, so neither is reported as a bad
        response from iTrackLive.
        """
        causes = {self.causes.get(vehicle_id, (FROM_ITRACKLIVE, None)) for vehicle_id in reached}
        kinds = {cause for cause, _ in causes}
        counted = f"{len(reached)} of {vehicles}"
        if kinds == {REFUSED_BY_ITRACKLIVE}:
            status_codes = sorted({status for _, status in causes if status})
            raise IntegrationAuthError(
                f"iTrackLive refuses the positions of every vehicle this run reached ({counted}): check the API "
                "key's access in iTrackLive.", status_code=status_codes[0] if len(status_codes) == 1 else None)
        if kinds == {UNKNOWN_TO_ITRACKLIVE}:
            raise IntegrationBadResponseError(
                f"iTrackLive answered HTTP 404 for every vehicle this run reached ({counted}), though it listed "
                "them; see the warnings above.", status_code=404)
        if kinds == {ITRACKLIVE_UNREACHABLE}:
            raise IntegrationConnectionError(
                f"iTrackLive's answer didn't come for every vehicle this run reached ({counted}); see the warnings "
                "above.")
        if kinds == {REJECTED_BY_GUNDI}:
            raise IntegrationError(f"Gundi rejected the observations of every vehicle this run reached ({counted}); "
                                   "see the warnings above.")
        if kinds == {FROM_ITRACKLIVE}:
            raise IntegrationBadResponseError(
                f"Every vehicle this run reached failed on iTrackLive's answers ({counted}); see the warnings above.")
        # Mixed causes: no one side to blame.
        raise IntegrationError(f"Every vehicle this run reached failed ({counted}), for different reasons; see the "
                               "warnings above.")


def _in_resume_order(vehicles: List[Vehicle], resume: Optional[str]) -> List[Vehicle]:
    """The vehicles, starting with the one an earlier run didn't finish."""
    ids = [vehicle.id for vehicle in vehicles]
    if resume not in ids:
        return list(vehicles)
    start = ids.index(resume)
    return vehicles[start:] + vehicles[:start]


def _unique(vehicles: List[Vehicle]) -> List[Vehicle]:
    """Each UID once: two records with one UID would share a cursor, and read and send the same positions twice."""
    seen, unique = set(), []
    for vehicle in vehicles:
        if vehicle.id not in seen:
            seen.add(vehicle.id)
            unique.append(vehicle)
    return unique


def _shared_names(vehicles: List[Vehicle]) -> set:
    names: Dict[str, int] = {}
    for vehicle in vehicles:
        if vehicle.name:
            names[vehicle.name] = names.get(vehicle.name, 0) + 1
    return {name for name, count in names.items() if count > 1}


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float, hard_stop: float) -> dict:
    # A stale pooled connection fails as ITrackLiveConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        return await _pull_with(_Api(credentials, http), integration_id, config, deadline, send_by, hard_stop)


async def _pull_with(api: _Api, integration_id: str, config: PullObservationsConfig, deadline: float,
                     send_by: float, hard_stop: float) -> dict:
    puller = _ObservationsPuller(integration_id, api, config, deadline, send_by, hard_stop)
    try:
        try:
            listed = await api.call(client.list_units)
        except (ITrackLiveUnauthorized, ITrackLiveForbidden) as e:
            # v1 logged this and reported success; v2 fails visibly (plan.md section 2).
            raise IntegrationAuthError(
                f"iTrackLive refused the API key when listing the vehicles (HTTP {e.status_code}): check the "
                "connection's API key.", status_code=e.status_code) from e
        if not listed and not listed.unreadable:
            # Fails visibly, every run, rather than completing with nothing sent (v1 did). Not as an auth error:
            # a wrong key and an account without vehicles look the same, and the message names both.
            raise IntegrationError(NO_VEHICLES_MESSAGE)
        if listed.unreadable:
            logger.warning("Skipped %s vehicle records without a UID (integration %s)", listed.unreadable,
                           integration_id)
        vehicles = _unique(list(listed))
        puller.shared_names = _shared_names(vehicles)
        resume = (await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, RESUME_SOURCE_ID)).get("vehicle")
        result = await puller.run(_in_resume_order(vehicles, resume))
        return {**result, "vehicle_records_unreadable": listed.unreadable}
    except ITrackLiveError as e:
        raise _as_integration_error(e) from e


@action_title("Pull Observations")
@crontab_schedule("*/10 * * * *")  # as v1's live Cloud Scheduler job (itracklive-production-schedule)
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the positions of every vehicle on the iTrackLive account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by, hard_stop = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by, hard_stop)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run
            # may hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
