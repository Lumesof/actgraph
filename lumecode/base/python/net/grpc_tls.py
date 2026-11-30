from __future__ import annotations

import ssl
from typing import Any

try:
    from grpclib.client import Channel
except ImportError:
    Channel = None

from lumecode.base.python.net.target_parser import NetTarget


def buildServerSslContext(*, certPath: str, keyPath: str) -> ssl.SSLContext:
    cleanedCertPath = certPath.strip()
    cleanedKeyPath = keyPath.strip()
    if not cleanedCertPath:
        raise ValueError("certPath must be provided for tls:// listeners")
    if not cleanedKeyPath:
        raise ValueError("keyPath must be provided for tls:// listeners")
    sslContext = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    sslContext.load_cert_chain(cleanedCertPath, cleanedKeyPath)
    sslContext.set_alpn_protocols(["h2"])
    return sslContext


def buildClientSslContext(*, caCertPath: str) -> ssl.SSLContext:
    """Build a client context, trusting the public web PKI unless told otherwise.

    An empty `caCertPath` means the system trust store, because that is what a peer
    outside the cluster presents -- a Cloud Run front door, say, whose certificate a
    public CA issued. A caller that dials a cluster peer passes the path of the CA
    bundle its deployment gave it.

    The system store rather than a vendored bundle: `certifi` is not in every
    consumer's lock, and importing it here would break each one that lacks it. The
    about API already reaches the same Cloud Run peers this way, so the base image
    demonstrably carries the roots.

    This default used to be the private root, which silently made every `tls://`
    target a cluster peer. Four of the five callers already named their bundle, so
    the fallback only ever served one of them -- and it made the first non-actgraph
    caller fail verification against a root that could never have issued the
    certificate it was checking.
    """
    cleanedCaCertPath = caCertPath.strip()
    sslContext = (
        ssl.create_default_context(cafile=cleanedCaCertPath)
        if cleanedCaCertPath
        else ssl.create_default_context()
    )
    sslContext.set_alpn_protocols(["h2"])
    return sslContext


def _requireChannelCtor() -> Any:
    if Channel is None:
        raise ImportError("grpclib is required to build gRPC channels")
    return Channel


def buildChannelForTarget(target: str, *, caCertPath: str = "") -> Any:
    parsedTarget = NetTarget.parseTarget(target)
    udsPath = parsedTarget.getPath()
    if udsPath is not None:
        return _requireChannelCtor()(path=udsPath)

    host = parsedTarget.getHost()
    port = parsedTarget.getPort()
    if host is None or port is None:
        raise ValueError(f"target must include host and port: {target}")
    if parsedTarget.isTls():
        return _requireChannelCtor()(
            host=host,
            port=port,
            ssl=buildClientSslContext(caCertPath=caCertPath),
        )
    return _requireChannelCtor()(host=host, port=port)
