from contextlib import asynccontextmanager

from actions.requesturl import NoDelay, RequestData, RequestUrlConfig, RequestUrlHandler, RequestUrlProxy, RequestUrlUnexpectedError, ResponseData
from expression import Result
from shared.utils.parse import PositiveInt
from shared.validation import ValueInvalid


async def _unused_proxy(request_data: RequestData) -> Result[ResponseData, RequestUrlUnexpectedError]:
    # Satisfies RequestUrlProxy (a coroutine function); never invoked by these tests.
    return Result.Error(RequestUrlUnexpectedError("unused"))


@asynccontextmanager
async def _unused_creator():
    # Satisfies RequestUrlCreator (AbstractAsyncContextManager[RequestUrlProxy]);
    # the yielded proxy is never invoked by these tests.
    proxy: RequestUrlProxy = _unused_proxy
    yield proxy


def make_handler() -> RequestUrlHandler:
    # creator is only referenced inside handle(); these tests pin validate_config.
    return RequestUrlHandler(creator=_unused_creator)


class TestRequestUrlConfigFromDict:
    """Tests for RequestUrlConfig.from_dict delay_between_requests parsing."""

    def test_missing_delay_defaults_to_no_delay_sentinel(self):
        """Should default delay_between_requests to the NoDelay sentinel when the key is absent."""
        result = RequestUrlConfig.from_dict({})

        assert result.is_ok()
        assert result.ok.delay_between_requests == NoDelay()

    def test_positive_int_delay_is_accepted(self):
        """Should accept a positive int delay as a PositiveInt."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": 5})

        assert result.is_ok()
        assert result.ok.delay_between_requests == 5
        assert isinstance(result.ok.delay_between_requests, PositiveInt)

    def test_negative_delay_is_error(self):
        """Should report ValueInvalid for a negative delay."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": -1})

        assert result.is_error()
        assert result.error == ValueInvalid("delay_between_requests", -1)

    def test_bool_delay_is_error(self):
        """Should reject a bool delay (bool is a subclass of int)."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": True})

        assert result.is_error()
        assert result.error == ValueInvalid("delay_between_requests", True)

    def test_fractional_float_delay_is_error(self):
        """Should reject a fractional float delay."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": 5.5})

        assert result.is_error()
        assert result.error == ValueInvalid("delay_between_requests", 5.5)

    def test_whole_float_delay_is_accepted(self):
        """Should accept a whole float delay (PositiveInt.parse converts it)."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": 5.0})

        assert result.is_ok()
        assert result.ok.delay_between_requests == 5

    def test_numeric_string_delay_is_accepted(self):
        """Should accept a numeric string delay (PositiveInt.parse converts it)."""
        result = RequestUrlConfig.from_dict({"delay_between_requests": "5"})

        assert result.is_ok()
        assert result.ok.delay_between_requests == 5


class TestRequestUrlValidateConfig:
    """Tests for RequestUrlHandler.validate_config (H-3 error formatting)."""

    def test_empty_config_is_valid(self):
        """Should accept an empty config dict (delay defaults to the NoDelay sentinel)."""
        result = make_handler().validate_config({})

        assert result.is_ok()
        assert isinstance(result.ok, RequestUrlConfig)
        assert result.ok.delay_between_requests == NoDelay()

    def test_valid_config_returns_config(self):
        """Should return the parsed config for a valid raw config."""
        result = make_handler().validate_config({"delay_between_requests": 3})

        assert result.is_ok()
        assert isinstance(result.ok, RequestUrlConfig)
        assert result.ok.delay_between_requests == 3

    def test_invalid_delay_returns_formatted_string(self):
        """Should format the single ValueErr via the H-3 path (wrap to tuple, format_value_errors)."""
        result = make_handler().validate_config({"delay_between_requests": -1})

        assert result.is_error()
        assert isinstance(result.error, str)
        assert result.error == "'delay_between_requests' value -1 is invalid"