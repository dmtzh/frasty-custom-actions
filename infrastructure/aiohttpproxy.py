import asyncio
from collections.abc import Callable

import aiohttp
from expression import Result

from actions.requesturl import HttpMethod, RequestData, RequestUrlUnexpectedError, ResponseData


class AioHttpProxy:
    """Default RequestUrlProxy adapter: the only place aiohttp is called.

    Owns the aiohttp session lifecycle and the three failure lanes (timeout,
    connector, generic), returning a Result-typed response so the handler path
    never touches aiohttp objects or exceptions. Usable as
    ``async with creator() as proxy`` — ``__aenter__`` yields ``self`` and
    ``__call__`` performs a single request for a RequestData.
    """

    def __init__(self, session_factory: Callable[..., aiohttp.ClientSession] = aiohttp.ClientSession) -> None:
        # DEC-2: the session factory is injectable so proxy tests can supply a
        # fake session without mocks; the default preserves production behavior.
        self._session_factory = session_factory
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> "AioHttpProxy":
        self._session = self._session_factory()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        assert self._session is not None
        await self._session.close()
        return False

    async def __call__(
        self,
        request_data: RequestData,
    ) -> Result[ResponseData, RequestUrlUnexpectedError]:
        assert self._session is not None
        method: HttpMethod = request_data.method
        url: str = request_data.url.value
        timeout = aiohttp.ClientTimeout(total=request_data.timeout_seconds)
        try:
            async with self._session.request(
                method=method,
                url=url,
                headers=request_data.headers,
                json=request_data.json,
                timeout=timeout,
            ) as response:
                content = await response.text()
                return Result.Ok(ResponseData(
                    status_code=response.status,
                    content_type=response.content_type,
                    content=content,
                    request_headers=dict(response.request_info.headers),
                    response_headers=dict(response.headers),
                ))
        except asyncio.TimeoutError:
            # Domain-specific: the request exceeded the configured timeout.
            return Result.Error(
                RequestUrlUnexpectedError(f"Request timeout {timeout.total} seconds")
            )
        except aiohttp.client_exceptions.ClientConnectorError:
            # Domain-specific: the target host is unreachable or refused the connection.
            return Result.Error(
                RequestUrlUnexpectedError(f"Cannot connect to {url} ({method})")
            )
        except Exception as ex:
            return Result.Error(RequestUrlUnexpectedError.from_exception(ex))


def create_aiohttp_proxy() -> AioHttpProxy:
    """Default creator: returns a fresh AioHttpProxy (production behavior)."""
    return AioHttpProxy()