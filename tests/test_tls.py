"""Tests for certificate verification through the system store."""

from __future__ import annotations

import ssl
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pytest
import truststore
import truststore._openssl

from mxhttp import AsyncConsumer, SyncConsumer
from mxhttp.tls import resolve_verify, system_store_available

if TYPE_CHECKING:
    from pathlib import Path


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


@pytest.fixture
def empty_linux_store(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[str]:
    """A Linux system whose OpenSSL defaults hold no certificates, with no known bundle files."""
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(
        ssl, "get_default_verify_paths", lambda: SimpleNamespace(cafile=None, capath=str(tmp_path))
    )
    candidates: list[str] = []
    monkeypatch.setattr(truststore._openssl, "_CA_FILE_CANDIDATES", candidates)  # noqa: SLF001
    return candidates


@pytest.mark.usefixtures("no_cert_env", "empty_linux_store")
def test_certifi_when_linux_has_no_certificates() -> None:
    assert not system_store_available()
    assert resolve_verify() is True


@pytest.mark.usefixtures("no_cert_env")
def test_system_store_when_a_bundle_file_exists(
    empty_linux_store: list[str], tmp_path: Path
) -> None:
    bundle = tmp_path / "ca-certificates.crt"
    bundle.touch()
    empty_linux_store.append(str(bundle))
    assert isinstance(resolve_verify(), truststore.SSLContext)


@pytest.mark.parametrize("platform", ["darwin", "win32"])
def test_macos_and_windows_always_have_a_store(
    monkeypatch: pytest.MonkeyPatch, platform: str
) -> None:
    monkeypatch.setattr(sys, "platform", platform)
    assert system_store_available()
