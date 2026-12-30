import pytest
from contextlib import asynccontextmanager
from expression import Result

from actions.requesturl import NoDelay, RequestData, RequestUrlConfig, RequestUrlHandler, RequestUrlProxy, RequestUrlUnexpectedError, ResponseData
from shared.pipeline.actionhandler import DataDto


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
    # creator is only referenced inside handle(); these tests pin validate_input.
    return RequestUrlHandler(creator=_unused_creator)


class TestRequestUrlValidateInputMissingJson:
    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    def test_missing_json_is_valid(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange a minimal valid input DTO without the 'json' key at all.
        dto: DataDto = {
            "url": "https://example.com",
            "http_method": "GET",
        }

        # Act
        result = handler.validate_input(config, [dto])

        # Assert
        match result:
            case Result(tag="ok", ok=validated):
                assert len(validated) == 1
                assert validated[0].json is None

            case Result(tag="error", error=errors):
                pytest.fail(f"Expected valid input when json is missing, got errors: {errors}")

            case _:
                pytest.fail("Unexpected Result shape")

    def test_missing_json_and_missing_headers_is_valid(
        self, handler: RequestUrlHandler, config: RequestUrlConfig
    ):
        # Arrange a bare request DTO: neither 'json' nor 'headers' is present.
        dto: DataDto = {
            "url": "https://example.com",
            "http_method": "POST",
        }

        # Act
        result = handler.validate_input(config, [dto])

        # Assert
        match result:
            case Result(tag="ok", ok=validated):
                assert len(validated) == 1
                assert validated[0].json is None
                assert validated[0].headers is None

            case Result(tag="error", error=errors):
                pytest.fail(f"Expected valid input when json is missing, got errors: {errors}")

            case _:
                pytest.fail("Unexpected Result shape")


class TestRequestUrlValidateInputJsonRegression:
    """Behaviour that must stay unchanged while fixing the missing 'json' key case."""

    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    @staticmethod
    def _validate(handler: RequestUrlHandler, config: RequestUrlConfig, dto: DataDto):
        return handler.validate_input(config, [dto])

    def test_empty_json_object_is_valid(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": {}}

        # Act
        result = self._validate(handler, config, dto)

        # Assert
        assert result.is_ok()
        assert result.ok[0].json == {}

    def test_valid_json_object_is_valid(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": {"key": "value"}}

        # Act
        result = self._validate(handler, config, dto)

        # Assert
        assert result.is_ok()
        assert result.ok[0].json == {"key": "value"}

    def test_invalid_json_value_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange: a non-dict 'json' value is not a valid request body.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": "invalid"}

        # Act
        result = self._validate(handler, config, dto)

        # Assert
        assert result.is_error()

    def test_explicit_json_null_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # An explicit null is intentionally left out of scope for this fix and
        # must keep behaving exactly as before (a validation error).
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": None}

        result = self._validate(handler, config, dto)

        assert result.is_error()

    def test_present_headers_still_validated(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange: the optional 'headers' key keeps working when it is provided.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "headers": {"a": "b"}}

        result = self._validate(handler, config, dto)

        assert result.is_ok()
        assert result.ok[0].headers == {"a": "b"}

    def test_missing_url_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Arrange: a required field is still reported as an error.
        dto: DataDto = {"http_method": "GET"}

        result = self._validate(handler, config, dto)

        assert result.is_error()

    def test_empty_input_list_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        result = handler.validate_input(config, [])

        assert result.is_error()


class TestRequestUrlValidateInputHeaders:
    """Tests for the optional 'headers' field validation lanes."""

    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    def test_non_dict_headers_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # A non-dict 'headers' value fails the dict check.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "headers": "x"}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].headers' value 'x' is invalid"

    def test_non_str_header_key_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Header keys must be str.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "headers": {1: "b"}}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].headers' value {1: 'b'} is invalid"

    def test_non_str_header_value_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Header values must be str.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "headers": {"a": 1}}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].headers' value {'a': 1} is invalid"

    def test_explicit_headers_null_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # An explicit null headers value is not a dict and fails validation.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "headers": None}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].headers' value None is invalid"


class TestRequestUrlValidateInputJsonKeys:
    """Tests for the 'json' field key/value validation lanes."""

    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    def test_non_str_json_key_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # JSON object keys must be str.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": {1: "v"}}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].json' value {1: 'v'} is invalid"

    def test_non_str_json_values_are_valid(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Only keys are type-checked; JSON values may be any type.
        dto: DataDto = {"url": "https://example.com", "http_method": "GET", "json": {"a": 1, "b": [True, None]}}

        result = handler.validate_input(config, [dto])

        assert result.is_ok()
        assert result.ok[0].json == {"a": 1, "b": [True, None]}


class TestRequestUrlValidateInputUrlAndMethod:
    """Tests for the required 'url' and 'http_method' value lanes."""

    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    def test_invalid_url_value_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # A non-http(s) URL fails Url.parse.
        dto: DataDto = {"url": "ftp://example.com", "http_method": "GET"}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].url' value 'ftp://example.com' is invalid"

    def test_invalid_http_method_value_is_error(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # An unknown method fails HttpMethod.parse.
        dto: DataDto = {"url": "https://example.com", "http_method": "PUT"}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == "'input_data[0].http_method' value 'PUT' is invalid"


class TestRequestUrlValidateInputErrorAccumulation:
    """Tests for multi-error accumulation and input_data[{idx}] prefixes (H-3)."""

    @pytest.fixture
    def handler(self) -> RequestUrlHandler:
        return make_handler()

    @pytest.fixture
    def config(self) -> RequestUrlConfig:
        return RequestUrlConfig(delay_between_requests=NoDelay())

    def test_single_dto_accumulates_all_field_errors(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # All four fields fail: url and http_method are missing, headers and json are invalid.
        dto: DataDto = {"headers": "x", "json": "y"}

        result = handler.validate_input(config, [dto])

        assert result.is_error()
        assert result.error == (
            "'input_data[0].url' is missing, "
            "'input_data[0].http_method' is missing, "
            "'input_data[0].headers' value 'x' is invalid, "
            "'input_data[0].json' value 'y' is invalid"
        )

    def test_two_dtos_report_per_index_prefixes(self, handler: RequestUrlHandler, config: RequestUrlConfig):
        # Both dtos miss 'url'; errors carry the input_data[0]/input_data[1] prefixes.
        dto_list: list[DataDto] = [{"http_method": "POST"}, {"http_method": "GET"}]

        result = handler.validate_input(config, dto_list)

        assert result.is_error()
        assert result.error == (
            "'input_data[0].url' is missing, 'input_data[1].url' is missing"
        )
