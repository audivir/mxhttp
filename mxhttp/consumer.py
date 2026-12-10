"""Base classes for the declarative HTTP consumers."""

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING, ClassVar

from typing_extensions import Self, override

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

    import httpx

    from mxhttp.endpoint import ResolvedEndpointKwargs
    from mxhttp.types import AnyC_T


def validate_scheme(url: str) -> str:
    """Ensures url has an http:// or https:// scheme."""
    cleaned = url.rstrip("/")
    scheme = urllib.parse.urlsplit(cleaned).scheme
    if scheme not in ("http", "https"):
        raise ValueError(f"base_url must start with 'http://' or 'https://', got: {url!r}")
    return cleaned


def base_url(url: str) -> Callable[[type[AnyC_T]], type[AnyC_T]]:
    """Class decorator setting the default base URL for the consumer class."""
    validated = validate_scheme(url)

    def decorate(cls: type[AnyC_T]) -> type[AnyC_T]:
        cls._base_url = validated
        return cls

    return decorate


class BaseConsumer:
    """Base class for the sync and async declarative API client."""

    _base_url: str | None = None
    _class_endpoint_kwargs: ClassVar[ResolvedEndpointKwargs] = {}

    def __init__(  # noqa: PLR0913
        self,
        base_url: str | None = None,
        *,
        use_async: bool = False,
        timeout: float | httpx.Timeout = 5.0,
        auth: httpx.Auth | tuple[str, str] | None = None,
        follow_redirects: bool = False,
        system_certs: bool = True,
    ) -> None:
        """Initializes the client.

        Args:
            base_url: Sets the base URL for this instance only, overriding the class-level
                `@base_url` (if any). Prefer `@base_url` for a URL shared by every instance.
            use_async: Whether to use an `httpx.AsyncClient` instead of `httpx.Client`.
            timeout: Default timeout for every request.
            auth: `httpx` authentication to attach to every request. Use `BearerAuth` for a
                bearer token, or a `(username, password)` tuple for HTTP Basic auth.
            follow_redirects: Whether to follow 3xx responses for every request, including
                streaming and download endpoints.
            system_certs: Whether to verify certificates against the operating system's store
                instead of the Mozilla roots bundled with `certifi`. `SSL_CERT_FILE` and
                `SSL_CERT_DIR` take precedence over both. Proxies come from `HTTP_PROXY`,
                `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`, as in `httpx`.
        """
        import httpx

        from mxhttp.tls import resolve_verify

        if base_url is not None:
            self._base_url = validate_scheme(base_url)
        client = httpx.AsyncClient if use_async else httpx.Client
        self._session = client(
            timeout=timeout,
            auth=auth,
            follow_redirects=follow_redirects,
            verify=resolve_verify(system_certs=system_certs),
        )

    @override
    def __repr__(self) -> str:  # pragma: no cover
        return f"{type(self).__name__}<{self._base_url}>"

    @property
    def session(self) -> httpx.Client | httpx.AsyncClient:
        """The HTTP client used for outbound requests."""
        return self._session


class SyncConsumer(BaseConsumer):
    """Base class for the synchronous declarative API client."""

    def __init__(
        self,
        *,
        timeout: float | httpx.Timeout = 5.0,
        auth: httpx.Auth | tuple[str, str] | None = None,
        base_url: str | None = None,
        follow_redirects: bool = False,
        system_certs: bool = True,
    ) -> None:
        """Initializes the synchronous client."""
        super().__init__(
            use_async=False,
            timeout=timeout,
            auth=auth,
            base_url=base_url,
            follow_redirects=follow_redirects,
            system_certs=system_certs,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.session.close()

    if TYPE_CHECKING:

        @override
        @property
        def session(self) -> httpx.Client:
            """The synchronous HTTP client."""
            return self._session  # type: ignore[return-value]


class AsyncConsumer(BaseConsumer):
    """Base class for the asynchronous declarative API client."""

    def __init__(
        self,
        *,
        timeout: float | httpx.Timeout = 5.0,
        auth: httpx.Auth | tuple[str, str] | None = None,
        base_url: str | None = None,
        follow_redirects: bool = False,
        system_certs: bool = True,
    ) -> None:
        """Initializes the asynchronous client."""
        super().__init__(
            use_async=True,
            timeout=timeout,
            auth=auth,
            base_url=base_url,
            follow_redirects=follow_redirects,
            system_certs=system_certs,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.session.aclose()

    if TYPE_CHECKING:

        @override
        @property
        def session(self) -> httpx.AsyncClient:
            """The asynchronous HTTP client."""
            return self._session  # type: ignore[return-value]
