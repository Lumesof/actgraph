"""Guarded GETs to the public web (APP_DESIGN.md section 2.6), shared by `fetch` and frontier's robots.txt.

A start URL comes from a chat user, and links and redirects from crawled
pages, so neither `fetch` nor `frontier` may become a way into the network it
runs in. `GuardedHttp.async_get` makes every request -- the first and each
redirect hop -- only after these checks:

- The URL is http or https, and its port is 80, 443 or one of the caller's
  allowed ports.
- Its host resolves (or is an address literal) and every address is globally
  routable (`_isGlobalAddress`): no private, loopback, link-local -- the
  metadata server included --, shared (CGNAT), multicast, reserved,
  unspecified or IPv6 site-local address, an IPv4-mapped IPv6 address judged
  by its IPv4.
- The request goes to that vetted address itself, with the original host in
  `Host` and, for https, as the TLS server name, so a second DNS answer cannot
  move the connection elsewhere.

Redirects are followed here, never by httpx, so each hop is checked again,
and only for a caller that asks (`maxRedirects`): `fetch` follows none and
hands a redirect back to `frontier`; robots.txt and sitemap reads follow a
few, each hop vetted like the first. The client (`newGuardedClient`) follows no redirect, ignores the proxy
environment and keeps no idle connection: a pinned request's URL names the
vetted address, so a pool would key connections by address alone and hand one
host's TLS session, verified for its name, to the next host on that address.

A refused target raises `RefusedTarget`, whose text says why; no request is
sent for it.

**Reading a body (`readBody`).** httpx decodes `Content-Encoding` without a
bound before any caller sees a byte, and a chain (`gzip, gzip`) multiplies the
ratio: a few hundred bytes on the wire can decode to gigabytes. So no caller
reads `aiter_bytes`: `readBody` reads the raw bytes and decodes them itself
with a `zlib` decompressor whose output is bounded by the caller's cap, so no
more than the cap (plus one decoder step of at most the cap) is ever held. It
accepts no encoding, `identity`, or a single `gzip` (`x-gzip`) or `deflate`
(zlib or raw); any other value -- a chain, `br`, `zstd`, an unknown one --
raises `UnsupportedEncoding`. A body over the cap raises `OversizeBody`, or with
`truncate` is cut at the cap. Requests ask for `gzip, deflate` unless the
caller names its own `Accept-Encoding`.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import zlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Optional, Sequence
from urllib.parse import urljoin, urlsplit

import httpx

#: The ports a URL may name without the caller's allowed ports.
DEFAULT_PORTS = frozenset({80, 443})
REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_REDIRECT_STATUSES = REDIRECT_STATUSES
_SCHEME_PORTS = {"http": 80, "https": 443}

#: Resolves (host, port) to the addresses a connection could reach.
Resolver = Callable[[str, int], Awaitable[Sequence[str]]]


async def resolveHost(host: str, port: int) -> list[str]:
    """The system resolver's addresses for `host`."""

    infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return [info[4][0] for info in infos]


def newGuardedClient() -> httpx.AsyncClient:
    """The client `GuardedHttp` sends with: no redirects, no proxy environment, no idle connection."""

    return httpx.AsyncClient(
        follow_redirects=False,
        trust_env=False,
        limits=httpx.Limits(max_keepalive_connections=0),
    )


def parsePorts(value: str) -> list[int]:
    """The comma-separated ports of an `--allowed_ports` flag."""

    ports = [int(part) for part in value.split(",") if part.strip()]
    for port in ports:
        if not 0 < port < 65536:
            raise ValueError(f"not a port: {port}")
    return ports


def _isGlobalAddress(address: str) -> bool:
    """Whether `address` is globally routable: never private, loopback, link-local, shared, multicast or reserved."""

    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return (
        ip.is_global
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_unspecified
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_private
        and not (isinstance(ip, ipaddress.IPv6Address) and ip.is_site_local)
    )


class RefusedTarget(Exception):
    """The URL, or a redirect hop of it, may not be requested; the text says why."""


class UnreadableBody(Exception):
    """The response's body is not read; the text says why."""


class OversizeBody(UnreadableBody):
    """The body, decoded, is over the caller's cap."""


class UnsupportedEncoding(UnreadableBody):
    """The response's `Content-Encoding` is not none, identity, or one gzip or deflate."""


#: The encodings `readBody` decodes, by `Content-Encoding` token.
_DECODED_ENCODINGS = frozenset({"gzip", "x-gzip", "deflate"})
#: What a request asks for unless the caller names its own `Accept-Encoding`.
ACCEPT_ENCODING = "gzip, deflate"


class _BoundedDecoder:
    """One gzip or deflate stream decoded into `body`, never past `limit` + 1 bytes."""

    def __init__(self, encoding: str) -> None:
        self._encoding = encoding
        self._decompressor: object = None
        self._done = False
        # deflate's first byte, held until a second arrives to tell zlib from raw deflate.
        self._held = b""

    def feed(self, data: bytes, body: bytearray, limit: int) -> None:
        if self._done or not data:
            return
        if self._decompressor is None:
            if self._encoding == "deflate":
                data = self._held + data
                if len(data) < 2:
                    self._held = data
                    return
                self._held = b""
                # RFC 9110 deflate is zlib-wrapped (a 2-byte header: method 8, a multiple
                # of 31); some servers send raw deflate.
                wrapped = data[0] & 0x0F == 8 and ((data[0] << 8) | data[1]) % 31 == 0
                self._decompressor = zlib.decompressobj(zlib.MAX_WBITS if wrapped else -zlib.MAX_WBITS)
            else:
                self._decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        decompressor = self._decompressor
        while data:
            try:
                piece = decompressor.decompress(data, limit + 1 - len(body))
            except zlib.error as error:
                raise UnreadableBody(f"bad {self._encoding} body: {error}") from None
            body.extend(piece)
            if len(body) > limit:
                return
            if decompressor.eof:
                # Bytes after the stream's end (another gzip member, trailing junk) are not read.
                self._done = True
                return
            data = decompressor.unconsumed_tail

    def finish(self, body: bytearray, limit: int) -> None:
        """The body ended: a deflate body of one byte is raw deflate."""

        if self._held and self._decompressor is None:
            held, self._held = self._held, b""
            self._decompressor = zlib.decompressobj(-zlib.MAX_WBITS)
            self.feed(held, body, limit)


def _encodingOf(response: httpx.Response) -> str:
    """The one encoding `readBody` decodes, or "" for none; raises `UnsupportedEncoding`."""

    header = response.headers.get("content-encoding", "")
    tokens = [token.strip().lower() for token in header.split(",")]
    tokens = [token for token in tokens if token and token != "identity"]
    if not tokens:
        return ""
    if len(tokens) > 1 or tokens[0] not in _DECODED_ENCODINGS:
        raise UnsupportedEncoding(f"Content-Encoding {header!r} is not one gzip or deflate")
    return tokens[0]


async def readBody(response: httpx.Response, maxBytes: int, *, truncate: bool = False) -> bytes:
    """The decoded body of a streamed `response`, at most `maxBytes` (module docstring).

    Raises `OversizeBody` past `maxBytes` (unless `truncate`, which returns the
    first `maxBytes`), `UnsupportedEncoding`, or `UnreadableBody` for a corrupt
    stream or a response already read (httpx decodes those without a bound);
    httpx's errors propagate.
    """

    if maxBytes < 0:
        raise ValueError(f"maxBytes must not be negative, got {maxBytes}")
    encoding = _encodingOf(response)
    decoder = _BoundedDecoder(encoding) if encoding else None
    body = bytearray()
    try:
        async for raw in response.aiter_raw():
            if decoder is None:
                body.extend(raw[: maxBytes + 1 - len(body)])
            else:
                decoder.feed(raw, body, maxBytes)
            if len(body) > maxBytes:
                break
        else:
            if decoder is not None:
                decoder.finish(body, maxBytes)
    except httpx.StreamConsumed:
        # Already read, so httpx decoded it without a bound: never a response from
        # `GuardedHttp.async_get`, which streams every one.
        raise UnreadableBody("the response was read before readBody; only a streamed response is read") from None
    if len(body) > maxBytes:
        if truncate:
            return bytes(body[:maxBytes])
        raise OversizeBody(f"over the {maxBytes}-byte limit")
    return bytes(body)


@dataclass(frozen=True)
class _Target:
    url: str
    scheme: str
    host: str
    port: int


class GuardedHttp:
    """GETs public http(s) URLs through one vetted address per hop."""

    def __init__(
        self,
        *,
        httpClient: httpx.AsyncClient,
        allowedPorts: Iterable[int] = (),
        resolver: Resolver = resolveHost,
    ) -> None:
        """`httpClient` must not follow redirects; `newGuardedClient` also ignores the proxy environment."""

        self._httpClient = httpClient
        self._allowedPorts = DEFAULT_PORTS | frozenset(allowedPorts)
        self._resolver = resolver

    @asynccontextmanager
    async def async_get(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        timeout: float,
        maxRedirects: Optional[int] = None,
    ) -> AsyncIterator[tuple[str, httpx.Response]]:
        """(final URL, streamed response) of `url`, closed on exit.

        `maxRedirects` None (the default): no redirect is followed, and the
        first response is yielded whatever its status, a redirect included
        (`fetch`, which hands a redirect's target back to `frontier`).
        Otherwise up to `maxRedirects` redirects are followed, each hop vetted
        like the first, and the response yielded is not a redirect. Raises
        `RefusedTarget` for a refused URL or hop, a followed redirect without a
        usable `Location`, and more than `maxRedirects` redirects; httpx's own
        errors propagate.
        """

        requestedUrl = url
        target = self._parse(url)
        follow = maxRedirects is not None
        for _ in range((maxRedirects or 0) + 1):
            request = await self._async_pinnedRequest(target, headers, timeout)
            response = await self._httpClient.send(request, stream=True)
            try:
                if follow and response.status_code in _REDIRECT_STATUSES:
                    location = response.headers.get("location")
                    if not location:
                        raise RefusedTarget(f"HTTP {response.status_code} redirect without a Location from {target.url}")
                    try:
                        nextUrl = urljoin(target.url, location.strip())
                    except ValueError as error:
                        raise RefusedTarget(f"malformed redirect from {target.url} to {location!r}: {error}") from None
                    target = self._parse(nextUrl)
                    continue
                yield target.url, response
                return
            finally:
                await response.aclose()
        raise RefusedTarget(f"more than {maxRedirects} redirects fetching {requestedUrl}")

    def _parse(self, url: str) -> _Target:
        try:
            parts = urlsplit(url)
            port = parts.port
        except ValueError as error:
            raise RefusedTarget(f"malformed URL {url!r}: {error}") from None
        scheme = parts.scheme.lower()
        if scheme not in _SCHEME_PORTS or not parts.hostname:
            raise RefusedTarget(f"not an http(s) URL: {url}")
        target = _Target(url=url, scheme=scheme, host=parts.hostname.lower(), port=port or _SCHEME_PORTS[scheme])
        if target.port not in self._allowedPorts:
            raise RefusedTarget(f"port {target.port} is not allowed: {url}")
        return target

    async def _async_pinnedRequest(self, target: _Target, headers: Mapping[str, str], timeout: float) -> httpx.Request:
        """A request to one vetted address of the target's host, carrying the host name for `Host` and SNI."""

        try:
            ipaddress.ip_address(target.host)
            addresses: Sequence[str] = [target.host]
            literal = True
        except ValueError:
            literal = False
            try:
                addresses = await self._resolver(target.host, target.port)
            except (OSError, UnicodeError, ValueError) as error:
                # getaddrinfo raises UnicodeError, not OSError, for a name with an empty or over-long label.
                raise RefusedTarget(f"cannot resolve {target.host}: {error}") from None
        if not addresses:
            raise RefusedTarget(f"{target.host} resolves to no address")
        refused = sorted({address for address in addresses if not _isGlobalAddress(address)})
        if refused:
            raise RefusedTarget(f"{target.host} resolves to a non-public address {', '.join(refused)}: {target.url}")
        address = addresses[0].split("%", 1)[0]
        try:
            original = httpx.URL(target.url)
            pinned = original.copy_with(host=address)
            return self._httpClient.build_request(
                "GET",
                pinned,
                headers={
                    **({} if any(name.lower() == "accept-encoding" for name in headers) else {"Accept-Encoding": ACCEPT_ENCODING}),
                    **headers,
                    "Host": original.netloc.decode("ascii"),
                },
                extensions={"sni_hostname": target.host} if target.scheme == "https" and not literal else {},
                timeout=timeout,
            )
        except (httpx.InvalidURL, ValueError) as error:
            raise RefusedTarget(f"malformed URL {target.url!r}: {error}") from None
