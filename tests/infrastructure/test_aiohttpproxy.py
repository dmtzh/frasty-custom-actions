import asyncio
from collections.abc import Callable
from types import SimpleNamespace
from typing import cast

import aiohttp
from aiohttp.client_exceptions import ClientConnectorError
from aiohttp.client_reqrep import ConnectionKey

from actions.requesturl import HttpMethod, RequestData, RequestUrlUnexpectedError, ResponseData, Url
from infrastructure.aiohttpproxy import AioHttpProxy


class FakeResponse:
    """Duck-typed stand-in for aiohttp.ClientResponse (no mocks)."""

    def __init__(self, text: str, status: int, content_type: str, request_info_headers: dict, headers: dict):
        self._text = text
        self.status = status
        self.content_type = content_type
        self.request_info = SimpleNamespace(headers=request_info_headers)
        self.headers = headers

    async def text(self) -> str:
        return self._text

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class FakeSession:
    """Duck-typed stand-in for aiohttp.ClientSession; request() delegates to a responder."""

    def __init__(self, responder):
        self._responder = responder
        self.closed = False

    def request(self, **kwargs):
        return self._responder(**kwargs)

    async def close(self):
        self.closed = True


def make_proxy(responder) -> tuple[AioHttpProxy, FakeSession]:
    session = FakeSession(responder)
    factory = cast("Callable[..., aiohttp.ClientSession]", lambda: session)
    return AioHttpProxy(session_factory=factory), session


def make_request_data(url: str = "https://example.com") -> RequestData:
    parsed_url = Url.parse(url)
    assert parsed_url is not None
    return RequestData(HttpMethod.GET, parsed_url, None, None, 15)


class TestAioHttpProxySuccess:
    """Tests for the success lane of AioHttpProxy.request."""

    async def test_success_returns_response_data(self):
        """Should return Ok(ResponseData) with the five transport fields."""
        response = FakeResponse(
            text='{"ok": true}',
            status=200,
            content_type="application/json",
            request_info_headers={"X-Req": "1"},
            headers={"X-Resp": "2"},
        )
        proxy, _ = make_proxy(lambda **kwargs: response)

        async with proxy:
            res = await proxy(make_request_data())

        assert res.is_ok()
        assert res.ok == ResponseData(
            status_code=200,
            content_type="application/json",
            content='{"ok": true}',
            request_headers={"X-Req": "1"},
            response_headers={"X-Resp": "2"},
        )


class TestAioHttpProxyTimeout:
    """Tests for the asyncio.TimeoutError lane of AioHttpProxy.request."""

    async def test_timeout_message(self):
        """Should report 'Request timeout {timeout.total} seconds'."""
        def responder(**kwargs):
            raise asyncio.TimeoutError()

        proxy, _ = make_proxy(responder)

        async with proxy:
            res = await proxy(make_request_data())

        assert res.is_error()
        assert res.error == RequestUrlUnexpectedError("Request timeout 15 seconds")


class TestAioHttpProxyConnectorError:
    """Tests for the ClientConnectorError lane of AioHttpProxy.request."""

    async def test_connector_error_message(self):
        """Should report 'Cannot connect to {url} ({method})'."""
        def responder(**kwargs):
            raise ClientConnectorError(
                ConnectionKey("example.com", 443, True, True, None, None, None),
                OSError("connection refused"),
            )

        proxy, _ = make_proxy(responder)

        async with proxy:
            res = await proxy(make_request_data())

        assert res.is_error()
        assert res.error == RequestUrlUnexpectedError(
            "Cannot connect to https://example.com (GET)"
        )


class TestAioHttpProxyGenericError:
    """Tests for the generic Exception lane of AioHttpProxy.request."""

    async def test_generic_exception_message(self):
        """Should report str(ex) via Error.from_exception."""
        def responder(**kwargs):
            raise Exception("boom")

        proxy, _ = make_proxy(responder)

        async with proxy:
            res = await proxy(make_request_data())

        assert res.is_error()
        assert res.error == RequestUrlUnexpectedError("boom")


class TestAioHttpProxySessionLifecycle:
    """Tests for the session lifecycle of AioHttpProxy."""

    async def test_session_closed_on_aexit(self):
        """Should close the session when leaving the async-with block."""
        response = FakeResponse("x", 200, "text/plain", {}, {})
        proxy, session = make_proxy(lambda **kwargs: response)

        async with proxy:
            pass

        assert session.closed
