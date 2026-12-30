import sys

from expression import Result

from actions.requesturl import (
    HttpMethod,
    NoDelay,
    RequestUrlConfig,
    RequestUrlHandler,
    RequestUrlInput,
    RequestUrlUnexpectedError,
    ResponseData,
    Url,
)
from shared.completedresult import CompletedWith
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import PositiveInt


class FakeProxy:
    """Duck-typed RequestUrlProxy contract (no mocks).

    ``__call__`` receives the RequestData the handler passes and returns the
    Result the proxy contract promises (Ok(ResponseData) or Error). The
    timeout/connector lanes return Result.Error here because the default
    adapter's lane formatting is pinned separately in test_aiohttpproxy.py;
    the generic lane keeps raising so the action-level async_ex_to_error_result
    wrapper is pinned.
    """

    def __init__(self, responder):
        self._responder = responder

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def __call__(self, request_data):
        return self._responder(request_data)


class DelayRecordingProxy:
    """Duck-typed RequestUrlProxy that records the delay_before_request each request observed.

    The delay is a local of the ``_request_data`` frame that awaits this proxy, so the
    fake walks its caller frames to observe it. This pins the stagger contract
    (delays 0, d, 2d, ...) and the NoDelay sentinel through the public handle
    boundary, without reaching into the handler's private scheduling helper.
    """

    def __init__(self, responder):
        self._responder = responder
        self.observed_delays: list[int] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def __call__(self, request_data):
        frame = sys._getframe(1)
        while frame is not None and "delay_before_request" not in frame.f_locals:
            frame = frame.f_back
        assert frame is not None
        self.observed_delays.append(frame.f_locals["delay_before_request"])
        return self._responder(request_data)


def make_config(delay: PositiveInt | NoDelay = NoDelay()) -> RequestUrlConfig:
    return RequestUrlConfig(delay_between_requests=delay)


def make_input(dto: DataDto | None = None, url: str = "https://example.com") -> RequestUrlInput:
    parsed_url = Url.parse(url)
    assert parsed_url is not None
    return RequestUrlInput(parsed_url, HttpMethod.GET, None, None, dto if dto is not None else {"a": 1})


def make_handler(responder) -> RequestUrlHandler:
    return RequestUrlHandler(creator=lambda: FakeProxy(responder))


class TestRequestUrlHandleSuccess:
    """Tests for the all-success lane of handle (merged response shape)."""

    async def test_success_merges_response_into_input_data(self):
        """Should merge req/resp headers and response fields into the input dto."""
        response_data = ResponseData(
            status_code=200,
            content_type="application/json",
            content='{"ok": true}',
            request_headers={"X-Req": "1"},
            response_headers={"X-Resp": "2"},
        )
        handler = make_handler(lambda request_data: Result.Ok(response_data))

        result = await handler.handle(make_config(), [make_input({"a": 1})])

        assert type(result) is CompletedWith.Data
        assert result.data == [{
            "a": 1,
            "req. headers": {"X-Req": "1"},
            "resp. headers": {"X-Resp": "2"},
            "status_code": 200,
            "content_type": "application/json",
            "content": '{"ok": true}',
        }]

    async def test_response_fields_take_precedence_over_input_data(self):
        """Quirk: later | operands win — response fields override colliding input keys."""
        response_data = ResponseData(
            status_code=201,
            content_type="text/plain",
            content="body",
            request_headers={"k": "req"},
            response_headers={"k": "resp"},
        )
        handler = make_handler(lambda request_data: Result.Ok(response_data))
        input_item = make_input({"resp. headers": "old", "status_code": 999, "content": "old"})

        result = await handler.handle(make_config(), [input_item])

        assert type(result) is CompletedWith.Data
        assert result.data == [{
            "resp. headers": {"k": "resp"},
            "req. headers": {"k": "req"},
            "status_code": 201,
            "content_type": "text/plain",
            "content": "body",
        }]


class TestRequestUrlHandleTimeout:
    """Tests for the timeout lane of _request_data (via handle)."""

    async def test_timeout_message(self):
        """Proxy contract: the timeout lane yields 'Request timeout 15 seconds'."""
        def responder(request_data):
            return Result.Error(RequestUrlUnexpectedError("Request timeout 15 seconds"))

        handler = make_handler(responder)

        result = await handler.handle(make_config(), [make_input()])

        assert type(result) is CompletedWith.Error
        assert result.message == "[0]: Request timeout 15 seconds"


class TestRequestUrlHandleConnectorError:
    """Tests for the connector lane of _request_data (via handle)."""

    async def test_connector_error_message(self):
        """Proxy contract: the connector lane yields 'Cannot connect to {url} ({method})'."""
        def responder(request_data):
            return Result.Error(
                RequestUrlUnexpectedError("Cannot connect to https://example.com (GET)")
            )

        handler = make_handler(responder)

        result = await handler.handle(make_config(), [make_input()])

        assert type(result) is CompletedWith.Error
        assert result.message == "[0]: Cannot connect to https://example.com (GET)"


class TestRequestUrlHandleGenericError:
    """Tests for the generic Exception lane and all-fail aggregation (via handle)."""

    async def test_generic_exception_message(self):
        """Safety net: a raising proxy becomes str(ex) via Error.from_exception, indexed."""
        def responder(request_data):
            raise Exception("boom")

        handler = make_handler(responder)

        result = await handler.handle(make_config(), [make_input()])

        assert type(result) is CompletedWith.Error
        assert result.message == "[0]: boom"

    async def test_all_fail_joins_indexed_messages(self):
        """Should join all-fail '[idx]: msg' messages with ', '."""
        def responder(request_data):
            raise Exception(f"fail-{request_data.url.value}")

        handler = make_handler(responder)
        input_list = [make_input(url="https://a.example"), make_input(url="https://b.example")]

        result = await handler.handle(make_config(), input_list)

        assert type(result) is CompletedWith.Error
        assert result.message == "[0]: fail-https://a.example, [1]: fail-https://b.example"


class TestRequestUrlHandleEmptyInput:
    """Tests for the empty-input-list lane of handle."""

    async def test_empty_input_returns_nodata(self):
        """H-2 contract: an empty aggregated result yields NoData (not Data([]))."""
        response_data = ResponseData(200, "text/plain", "x", {}, {})
        handler = make_handler(lambda request_data: Result.Ok(response_data))

        result = await handler.handle(make_config(), [])

        assert type(result) is CompletedWith.NoData


class TestRequestUrlHandleStaggeredDelay:
    """Tests for the staggered delay scheduling of handle (via handle).

    Pins handle's stagger contract (delays 0, d, 2d, ...) and the NoDelay sentinel
    through the public handle boundary: a duck-typed proxy records the
    delay_before_request each request observed, so no test reaches into the private
    scheduling helper. The real asyncio.sleep means the positive-delay test takes ~d seconds.
    """

    async def test_positive_delay_staggers_requests(self):
        """Should schedule delays 0, d, 2d for three requests."""
        response_data = ResponseData(200, "text/plain", "x", {}, {})
        proxy = DelayRecordingProxy(lambda request_data: Result.Ok(response_data))
        handler = RequestUrlHandler(creator=lambda: proxy)

        result = await handler.handle(make_config(PositiveInt(1)), [make_input(), make_input(), make_input()])

        assert type(result) is CompletedWith.Data
        assert proxy.observed_delays == [0, 1, 2]

    async def test_single_request_has_zero_delay(self):
        """Should schedule delay 0 for a single request."""
        response_data = ResponseData(200, "text/plain", "x", {}, {})
        proxy = DelayRecordingProxy(lambda request_data: Result.Ok(response_data))
        handler = RequestUrlHandler(creator=lambda: proxy)

        result = await handler.handle(make_config(PositiveInt(7)), [make_input()])

        assert type(result) is CompletedWith.Data
        assert proxy.observed_delays == [0]

    async def test_no_delay_sentinel_schedules_zero_delays(self):
        """NoDelay sentinel should schedule delay 0 for every request."""
        response_data = ResponseData(200, "text/plain", "x", {}, {})
        proxy = DelayRecordingProxy(lambda request_data: Result.Ok(response_data))
        handler = RequestUrlHandler(creator=lambda: proxy)
        config = RequestUrlConfig(delay_between_requests=NoDelay())

        result = await handler.handle(config, [make_input(), make_input(), make_input()])

        assert type(result) is CompletedWith.Data
        assert proxy.observed_delays == [0, 0, 0]


class TestRequestUrlHandlePartialSuccess:
    """Tests for the partial-success branch of handle's response aggregation (via handle)."""

    async def test_partial_success_drops_failures(self):
        """Quirk: with at least one success, failures are silently dropped."""
        response_data = ResponseData(200, "text/plain", "x", {}, {})

        def responder(request_data):
            if request_data.url.value == "https://b.example":
                raise Exception("boom")
            return Result.Ok(response_data)

        handler = make_handler(responder)
        input_list = [
            make_input({"a": 1}, url="https://a.example"),
            make_input({"a": 2}, url="https://b.example"),
            make_input({"a": 3}, url="https://c.example"),
        ]

        result = await handler.handle(make_config(), input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == [
            {"a": 1, "req. headers": {}, "resp. headers": {}, "status_code": 200, "content_type": "text/plain", "content": "x"},
            {"a": 3, "req. headers": {}, "resp. headers": {}, "status_code": 200, "content_type": "text/plain", "content": "x"},
        ]