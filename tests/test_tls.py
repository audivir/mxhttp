"""Tests for certificate verification through the system store."""

from __future__ import annotations

import pytest
import truststore

from mxhttp import AsyncConsumer, SyncConsumer
from mxhttp.tls import resolve_verify


@pytest.fixture
def no_cert_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)


@pytest.mark.usefixtures("no_cert_env")
def test_system_store_by_default() -> None:
    assert isinstance(resolve_verify(), truststore.SSLContext)


@pytest.mark.usefixtures("no_cert_env")
def test_bundled_roots_without_system_certs() -> None:
    assert resolve_verify(system_certs=False) is True


@pytest.mark.usefixtures("no_cert_env")
@pytest.mark.parametrize("var", ["SSL_CERT_FILE", "SSL_CERT_DIR"])
def test_cert_env_takes_precedence(monkeypatch: pytest.MonkeyPatch, var: str) -> None:
    monkeypatch.setenv(var, "/some/path")
    # left to httpx, which reads the variable itself
    assert resolve_verify() is True


@pytest.mark.usefixtures("no_cert_env")
@pytest.mark.parametrize("cls", [SyncConsumer, AsyncConsumer], ids=["sync", "async"])
def test_consumer_session_uses_system_store(cls: type[SyncConsumer | AsyncConsumer]) -> None:
    session = cls().session
    ssl_context = session._transport._pool._ssl_context  # type: ignore[union-attr]  # noqa: SLF001
    assert isinstance(ssl_context, truststore.SSLContext)
