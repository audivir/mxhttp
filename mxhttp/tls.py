"""Certificate verification that trusts the operating system's certificate store."""

from __future__ import annotations

import os
import ssl
import sys
from pathlib import Path


def resolve_verify(*, system_certs: bool = True) -> ssl.SSLContext | bool:
    """Returns the `verify` argument for an `httpx` client.

    `SSL_CERT_FILE` or `SSL_CERT_DIR`, when set, replace every other source, as in `httpx`, `uv`
    and OpenSSL; `httpx` reads them itself. Otherwise `system_certs` selects the operating
    system's store through `truststore`, which also holds certificate authorities added by an
    administrator, instead of the Mozilla roots bundled with `certifi`. A Linux system without
    any certificates, such as a slim container without `ca-certificates`, falls back to
    `certifi`, as before `truststore` support.
    """
    if not system_certs or os.environ.get("SSL_CERT_FILE") or os.environ.get("SSL_CERT_DIR"):
        return True
    if not system_store_available():
        return True
    import truststore

    context: ssl.SSLContext = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    return context


def system_store_available() -> bool:
    """Whether the system has certificates `truststore` can load.

    macOS and Windows always have a store. Elsewhere `truststore` reads OpenSSL's default
    locations, then a list of known bundle files, and silently trusts nothing if all are empty;
    the same places are checked here.
    """
    # a plain variable, so that mypy checks both branches on every platform
    platform: str = sys.platform
    if platform in {"darwin", "win32"}:
        return True
    from truststore._openssl import _CA_FILE_CANDIDATES, _capath_contains_certs

    defaults = ssl.get_default_verify_paths()
    return bool(
        defaults.cafile
        or (defaults.capath and _capath_contains_certs(defaults.capath))
        or any(Path(cafile).is_file() for cafile in _CA_FILE_CANDIDATES)
    )
