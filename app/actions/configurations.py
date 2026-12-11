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

    ui_global_options: GlobalUISchemaOptions = GlobalUISchemaOptions(
        order=["run_on_schedule", "initial_lookback_days"],
    )
