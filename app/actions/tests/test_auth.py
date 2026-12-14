"""Tests for the iTrackLive settings models and the Authentication action."""
import uuid
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import pydantic
import pytest
import respx

from app.actions import handlers
from app.actions.configurations import AuthenticateConfig, PullObservationsConfig
from app.services.errors import IntegrationBadResponseError, IntegrationConfigurationError, \
    IntegrationConnectionError, IntegrationRateLimitError

BASE_URL = "https://itracklive.example.test/itl/api/"
UNIT_LIST_URL = f"{BASE_URL}unit_list"
KEY = "k3ySECRET"
AUTH = {"api_key": KEY}


def make_integration(base_url=BASE_URL, auth_data=AUTH):
    configurations = []
    if auth_data is not None:
        configurations.append(SimpleNamespace(action=SimpleNamespace(value="auth"), data=auth_data))
    return SimpleNamespace(id=uuid.uuid4(), base_url=base_url, configurations=configurations)


# Settings models

def test_the_api_key_is_a_masked_secret():
    config = AuthenticateConfig.parse_obj(AUTH)
    assert isinstance(config.api_key, pydantic.SecretStr)
    assert KEY not in repr(config) and KEY not in str(config.dict())
    assert AuthenticateConfig.schema()["properties"]["api_key"]["format"] == "password"


@pytest.mark.parametrize("data", [{"api_key": ""}, {"api_key": "  \n"}, {}])
def test_a_blank_or_missing_api_key_is_invalid(data):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig.parse_obj(data)


def test_an_api_key_pasted_with_spaces_is_trimmed():
    assert AuthenticateConfig.parse_obj({"api_key": f" {KEY}\n"}).api_key.get_secret_value() == KEY


def test_pull_config_defaults_to_7_days_like_v1():
    assert PullObservationsConfig().initial_lookback_days == 7


@pytest.mark.parametrize("days", [0, 31])
def test_pull_config_lookback_is_bounded(days):
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(initial_lookback_days=days)


# The API root

@pytest.mark.parametrize("base_url", [None, "", "   "])
def test_a_connection_without_a_base_url_uses_the_host_every_live_customer_uses(base_url):
    assert handlers._get_credentials(make_integration(base_url=base_url)).base_url == \
        "https://itl7.itracklive.co.za/api/"


def test_v1s_plain_http_endpoint_is_refused_naming_the_https_one():
    with pytest.raises(IntegrationConfigurationError, match="https://itl7.itracklive.co.za/api/"):
        handlers._get_credentials(make_integration(base_url="http://itl7.itracklive.co.za/api/"))


@pytest.mark.parametrize("base_url", [
    "http://itracklive.example.test/itl/api/", "itracklive.example.test/itl/api/", "https://",
    "https://x.test/itl/api/?a=1", "https://x.test/itl/api/#top",
])
def test_the_base_url_must_be_a_plain_https_api_root(base_url):
    with pytest.raises(IntegrationConfigurationError):
        handlers._get_credentials(make_integration(base_url=base_url))


@pytest.mark.parametrize("base_url", [
    "https://itracklive.example.test:abc/api/", "https://itracklive.example.test:99999/api/",
    "https://itracklive.example.test:0/api/", "https://:443/api/",
    "https://itracklive example.test/api/",
])
def test_the_base_url_needs_a_valid_host_and_port(base_url):
    with pytest.raises(IntegrationConfigurationError, match="invalid host or port"):
        handlers._get_credentials(make_integration(base_url=base_url))


@pytest.mark.parametrize("base_url", [
    "https://bob@itracklive.example.test/itl/api/", "https://:s3cretPW@itracklive.example.test/itl/api/",
    "https://bob:s3cretPW@itracklive.example.test:8443/itl/api/", "https://user@/api/",
    # urlparse finds no user name or password in these, as the password holds "#", "/" or "?"
    "https://bob:s3cret#PW@itracklive.example.test/itl/api/", "https://bob:s3cret/PW@itracklive.example.test/itl/api/",
    "https://bob:s3cret?PW@itracklive.example.test/itl/api/",
])
def test_a_base_url_with_a_user_name_or_password_is_refused_without_repeating_them(base_url):
    """httpx logs every request's URL, so credentials in it would be written to the logs on every request."""
    with pytest.raises(IntegrationConfigurationError, match="must not contain a user name or password") as raised:
        handlers._get_credentials(make_integration(base_url=base_url))
    assert "bob" not in str(raised.value) and "s3cret" not in str(raised.value)


@pytest.mark.asyncio
async def test_a_base_url_with_credentials_fails_the_connection_test_before_any_request():
    with respx.mock(assert_all_called=False) as mock:
        # Matched by host: a request's URL would start with the user name and password, not the host.
        route = mock.post(host="itracklive.example.test").mock(
            return_value=httpx.Response(200, json=[{"UID": 1}]))
        result = await check(make_integration(base_url="https://bob:s3cretPW@itracklive.example.test/itl/api/"))
    assert result["valid_credentials"] is False and "user name or password" in result["error"]
    assert "s3cretPW" not in result["error"] and not route.called


@pytest.mark.parametrize("base_url", ["https://itracklive.example.test:8443/itl/api/", "https://10.0.0.5/itl/api/"])
def test_a_base_url_with_a_port_or_an_ip_is_accepted(base_url):
    assert handlers._get_credentials(make_integration(base_url=base_url)).base_url == base_url


def test_invalid_stored_settings_name_the_fields_not_the_values():
    with pytest.raises(IntegrationConfigurationError) as error:
        handlers._get_credentials(make_integration(auth_data={"api_key": "   "}))
    assert "api_key" in error.value.message


def test_a_connection_without_an_api_key_is_a_configuration_error():
    with pytest.raises(IntegrationConfigurationError, match="API key"):
        handlers._get_credentials(make_integration(auth_data=None))


# The Authentication action

async def check(integration=None, data=AUTH):
    return await handlers.action_auth(integration=integration or make_integration(),
                                      action_config=AuthenticateConfig.parse_obj(data))


@pytest.mark.asyncio
async def test_a_valid_key_lists_the_vehicles():
    with respx.mock:
        route = respx.post(UNIT_LIST_URL).mock(return_value=httpx.Response(200, json=[{"UID": 1}]))
        assert await check() == {"valid_credentials": True}
    assert parse_qs(route.calls.last.request.content.decode())["auth"] == [KEY]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_a_refused_key(status):
    with respx.mock:
        respx.post(UNIT_LIST_URL).mock(return_value=httpx.Response(status))
        result = await check()
    assert result["valid_credentials"] is False
    assert "refused the API key" in result["error"] and KEY not in result["error"]


@pytest.mark.asyncio
async def test_an_http_base_url_is_reported_as_invalid_settings():
    result = await check(make_integration(base_url="http://itl7.itracklive.co.za/api/"))
    assert result["valid_credentials"] is False and "https://" in result["error"]


@pytest.mark.asyncio
async def test_a_connection_without_a_base_url_is_checked_against_the_default_host():
    with respx.mock:
        route = respx.post("https://itl7.itracklive.co.za/api/unit_list").mock(
            return_value=httpx.Response(200, json=[{"UID": 1}]))
        assert await check(make_integration(base_url=None)) == {"valid_credentials": True}
    assert route.called


@pytest.mark.asyncio
async def test_a_bad_port_is_reported_as_invalid_settings_not_a_crash():
    result = await check(make_integration(base_url="https://itracklive.example.test:abc/api/"))
    assert result["valid_credentials"] is False and "invalid host or port" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize("response, error", [
    (httpx.ConnectError("refused"), IntegrationConnectionError),
    (httpx.Response(429), IntegrationRateLimitError),
    (httpx.Response(503), IntegrationBadResponseError),
    (httpx.Response(200, json={"error": "invalid auth"}), IntegrationBadResponseError),
    (httpx.Response(200, content=b""), IntegrationBadResponseError),  # says nothing either way: not a pass
])
async def test_failures_that_say_nothing_about_the_key_fail_the_check(response, error):
    with respx.mock:
        route = respx.post(UNIT_LIST_URL)
        route.mock(side_effect=response) if isinstance(response, Exception) else route.mock(return_value=response)
        with pytest.raises(error) as raised:
            await check()
    assert KEY not in str(raised.value)


@pytest.mark.asyncio
async def test_an_api_url_httpx_cant_send_to_is_reported_as_invalid_settings():
    with respx.mock:
        respx.post(UNIT_LIST_URL).mock(side_effect=httpx.InvalidURL("bad host"))
        result = await check()
    assert result["valid_credentials"] is False and "base URL" in result["error"]
    assert KEY not in result["error"]


@pytest.mark.asyncio
async def test_no_vehicles_is_reported_as_a_likely_wrong_key():
    """iTrackLive answers a wrong key with HTTP 200 and [] (checked on itl7.itracklive.co.za, 2026-12-14)."""
    with respx.mock:
        respx.post(UNIT_LIST_URL).mock(return_value=httpx.Response(200, json=[]))
        result = await check()
    assert result["valid_credentials"] is False and "check the connection's API key" in result["error"]


@pytest.mark.asyncio
async def test_records_without_a_uid_still_show_the_key_works():
    with respx.mock:
        respx.post(UNIT_LIST_URL).mock(return_value=httpx.Response(200, json=[{"Name": "no UID"}]))
        assert await check() == {"valid_credentials": True}


@pytest.mark.asyncio
async def test_a_base_url_without_the_api_path_is_reported_as_invalid_settings():
    with respx.mock:
        respx.post(UNIT_LIST_URL).mock(return_value=httpx.Response(404))
        result = await check()
    assert result["valid_credentials"] is False and "check the connection's base URL" in result["error"]
    assert KEY not in result["error"]
