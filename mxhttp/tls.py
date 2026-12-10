"""Certificate verification that trusts the operating system's certificate store."""

from __future__ import annotations

import os
import ssl


def resolve_verify(*, system_certs: bool = True) -> ssl.SSLContext | bool:
    """Returns the `verify` argument for an `httpx` client.

    `SSL_CERT_FILE` or `SSL_CERT_DIR`, when set, replace every other source, as in `httpx`, `uv`
    and OpenSSL; `httpx` reads them itself. Otherwise `system_certs` selects the operating
    system's store through `truststore`, which also holds certificate authorities added by an
    administrator, instead of the Mozilla roots bundled with `certifi`.
    """
    if not system_certs or os.environ.get("SSL_CERT_FILE") or os.environ.get("SSL_CERT_DIR"):
        return True
    import truststore

    context: ssl.SSLContext = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    return context
