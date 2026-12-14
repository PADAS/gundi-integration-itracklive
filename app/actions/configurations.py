from pydantic import Field, SecretStr, validator

from app.services.utils import GlobalUISchemaOptions
from .core import AuthActionConfiguration, ExecutableActionMixin, PullActionConfiguration

# How far back a vehicle's track is read the first time it is seen, as in Gundi v1.
DEFAULT_LOOKBACK_DAYS = 7
# Support could set v1's window per integration; 30 days is the most a v2 connection reads back.
MAX_LOOKBACK_DAYS = 30


class AuthenticateConfig(AuthActionConfiguration, ExecutableActionMixin):
    api_key: SecretStr = Field(
        ...,
        title="API key",
        description="The iTrackLive API key of the account the vehicles are registered to.",
        format="password",
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["api_key"],
    )

    @validator("api_key")
    def api_key_is_not_blank(cls, value: SecretStr) -> SecretStr:
        key = value.get_secret_value().strip()
        if not key:
            raise ValueError("the API key must not be blank")
        # A key pasted with a space or a newline at either end would be refused as a wrong key.
        return SecretStr(key)


# v1 got a subject type from Gundi v1's device-group settings, filled in by routing; v2 routing doesn't, so without
# one EarthRanger makes new subjects rangers. iTrackLive tracks vehicles. (As CarTrack, gundi-integration-cartrack#2.)
DEFAULT_SUBJECT_TYPE = "truck"
SUBJECT_TYPE_MAX_LENGTH = 40  # EarthRanger's SubjectSubType.value; a longer one fails at EarthRanger, not in the form


class PullObservationsConfig(PullActionConfiguration):
    initial_lookback_days: int = Field(
        DEFAULT_LOOKBACK_DAYS,
        title="Days of history for new vehicles",
        ge=1,
        le=MAX_LOOKBACK_DAYS,
        description=(
            "The first time a vehicle is seen, how many days of its track to bring in. After that, each run "
            "reads on from the vehicle's newest position."
        ),
    )

    subject_type: str = Field(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        max_length=SUBJECT_TYPE_MAX_LENGTH,
        description=(
            "The EarthRanger subject type given to vehicles seen for the first time, for example car or truck. "
            "Defaults to truck. Vehicles already in EarthRanger keep their type."
        ),
    )

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days", "subject_type"],
    )

    @validator("subject_type", pre=True, always=True)
    def blank_subject_type_is_the_default(cls, value):
        # The portal saves a cleared field as "", and Gundi drops an empty subject type, which would leave
        # new subjects as EarthRanger's default (rangers) again.
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SUBJECT_TYPE
        # EarthRanger's subtype values are lowercase slugs, and it creates a missing one on demand from the exact
        # value, so "Truck" would make new vehicles a separate, unconfigured subtype rather than trucks.
        return value.strip().lower() if isinstance(value, str) else value
