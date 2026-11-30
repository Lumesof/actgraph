"""robots.txt for the crawl (APP_DESIGN.md section 2.6): fetched once per origin, cached, honoured.

Outcomes follow RFC 9309 section 2.3.1: a 2xx answer is parsed; a 4xx answer
(no robots.txt) allows everything. A 5xx answer, a network failure, a URL httpx
cannot request, or a fetch that outlasts its deadline is *unreachable*, a third
outcome the caller decides on: RFC 9309 makes it a complete disallow, and
`frontier` applies that only after retrying the message (its module
docstring). A parsed or 4xx answer is cached for a day; an unreachable one is
not cached, so a retry asks the origin again. At most `MAX_BYTES` of the file
are read, and the whole fetch -- redirects and body included -- has one
deadline.

Every request, the first and each redirect hop, goes through
`safe_http.GuardedHttp`, the address guard `fetch` uses: an origin or a
redirect target that resolves to a non-public address, or names a port outside
80, 443 and the allowed ports, is refused before any request and its
robots.txt is unreachable. Redirects may leave the origin (RFC 9309 section
2.3.1.2) and are followed at most `MAX_REDIRECTS` times.

**Which rules apply (RFC 9309 section 2.2).** `parseRobotsTxt` splits the file
into groups: one or more consecutive `User-agent` lines and the `Allow` and
`Disallow` rules after them. The crawl's product token
(`crawl_constants.PRODUCT_TOKEN`) selects the groups whose user-agent equals
it as a whole token, case-insensitively, merged when several do; when none
does, the `*` groups apply, and when there is none of those either, everything
is allowed. `urllib.robotparser` is not used: it applies a group whenever the
group's name is a substring of the crawler's (`User-agent: DOC` refused every
page of a crawl named `doc_search`), and it takes the first matching rule.
Here the rule matching the most octets of the URL's path and query wins, and
an `Allow` wins a tie with a `Disallow` (the least restrictive rule). Rules
support the `*` wildcard and the `$` end anchor; percent-encoding is
normalised on both sides, so `/a%3Ab` and `/a:b` match alike. Matching is a
linear scan (`wildcardMatch`), never a regular expression: robots.txt is the
crawled site's text, and a backtracking match of `/*a*a*a*a*a*a*b` against a
long path would hold `frontier`'s event loop for minutes. An empty
`Disallow` is no rule, and `/robots.txt` itself is always allowed. The
file's `Sitemap:` lines are kept for `frontier`'s sitemap read
(`async_sitemaps`).
"""

from __future__ import annotations

import asyncio
import enum
import logging
import re
import time
from dataclasses import dataclass
from typing import Callable, Iterable, Optional
from urllib.parse import quote, unquote, urlsplit

import httpx

from lumecode.test_apps.doc_search.crawl_constants import HTTP_USER_AGENT, PRODUCT_TOKEN
from lumecode.test_apps.doc_search.safe_http import (
    GuardedHttp,
    RefusedTarget,
    Resolver,
    UnreadableBody,
    readBody,
    resolveHost,
)

LOG = logging.getLogger(__name__)

MAX_BYTES = 512 * 1024
#: httpx's per-phase timeout (connect, each read); the deadline bounds the whole fetch.
FETCH_TIMEOUT_SECONDS = 30.0
DEFAULT_DEADLINE_SECONDS = 20.0
CACHE_SECONDS = 24 * 3600.0
#: RFC 9309 section 2.3.1.2: at least five consecutive redirects are followed.
MAX_REDIRECTS = 5


class RobotsVerdict(enum.Enum):
    ALLOWED = "allowed"
    DISALLOWED = "disallowed"
    #: The origin's robots.txt could not be read (5xx, network, invalid URL, refused address, deadline).
    UNREACHABLE = "unreachable"


# Characters a path or rule keeps unescaped when percent-encoding is normalised:
# RFC 3986's reserved and unreserved ones, so `%3A` and `:` compare equal while
# a literal `%` of an invalid escape stays `%25` on both sides.
_SAFE = "/?#[]@!$&'()*+,;=:~-._"
_TOKEN_CHARS = re.compile(r"[A-Za-z_-]+")


def _normalize(text: str) -> str:
    return quote(unquote(text, errors="replace"), safe=_SAFE)


def wildcardMatch(pieces: tuple[str, ...], anchored: bool, target: str) -> tuple[bool, int]:
    """Whether `target` matches the rule `pieces[0]*pieces[1]*...` (`$`-anchored when `anchored`).

    Also returns the scans made: at most one per piece, each a substring search
    over `target`, so a match takes O(len(target) x len(pattern)) whatever the
    number of wildcards. No backtracking: with `*` the only wildcard, taking
    each middle piece at its leftmost place after the previous one leaves the
    most room for the rest, so if any placement matches, this one does.
    """

    scans = 1
    if not target.startswith(pieces[0]):
        return False, scans
    if len(pieces) == 1:
        return (not anchored or target == pieces[0]), scans
    position = len(pieces[0])
    for piece in pieces[1:-1]:
        scans += 1
        found = target.find(piece, position)
        if found < 0:
            return False, scans
        position = found + len(piece)
    last = pieces[-1]
    scans += 1
    if anchored:
        return len(target) - len(last) >= position and target.endswith(last), scans
    return target.find(last, position) >= 0, scans


@dataclass(frozen=True)
class _Rule:
    allow: bool
    # The rule's normalised pattern; its length ranks the match (RFC 9309 section 2.2.2).
    pattern: str
    # The pattern split at `*`; matched by `wildcardMatch`, never a regular expression.
    pieces: tuple[str, ...]
    anchored: bool

    @staticmethod
    def of(allow: bool, value: str) -> "_Rule":
        anchored = value.endswith("$")
        body = value[:-1] if anchored else value
        pieces = tuple(_normalize(piece) for piece in body.split("*"))
        pattern = "*".join(pieces) + ("$" if anchored else "")
        return _Rule(allow=allow, pattern=pattern, pieces=pieces, anchored=anchored)

    def matches(self, target: str) -> bool:
        return wildcardMatch(self.pieces, self.anchored, target)[0]


@dataclass(frozen=True)
class RobotsRules:
    """The `Allow` and `Disallow` rules of the groups that apply to the crawl; none allows everything.

    `sitemaps` are the file's `Sitemap:` URLs (RFC 9309 section 2.2.4), which belong to no group.
    """

    rules: tuple[_Rule, ...]
    sitemaps: tuple[str, ...] = ()

    def allows(self, url: str) -> bool:
        """Whether the rules allow `url`: the longest matching rule decides, `Allow` winning ties."""

        parts = urlsplit(url)
        path = parts.path or "/"
        if path == "/robots.txt":
            return True
        target = _normalize(path + (f"?{parts.query}" if parts.query else ""))
        best: Optional[_Rule] = None
        for rule in self.rules:
            if not rule.matches(target):
                continue
            if best is None or len(rule.pattern) > len(best.pattern) or (
                len(rule.pattern) == len(best.pattern) and rule.allow and not best.allow
            ):
                best = rule
        return best is None or best.allow


def _agentToken(value: str) -> str:
    """The product token a `User-agent` value names: its leading letters, `_` and `-` (`*` for the wildcard)."""

    value = value.strip()
    if value.startswith("*"):
        return "*"
    match = _TOKEN_CHARS.match(value)
    return match.group(0).lower() if match else ""


def parseRobotsTxt(text: str, productToken: str = PRODUCT_TOKEN) -> RobotsRules:
    """The rules robots.txt `text` sets for the crawler named `productToken` (RFC 9309 section 2.2)."""

    groups: list[tuple[set[str], list[_Rule]]] = []
    agents: Optional[set[str]] = None
    rules: list[_Rule] = []
    sitemaps: list[str] = []
    inRules = False
    for rawLine in text.lstrip("\ufeff").splitlines():
        line = rawLine.split("#", 1)[0].strip()
        if ":" not in line:
            continue
        key, value = (part.strip() for part in line.split(":", 1))
        key = key.lower()
        if key == "sitemap":
            if urlsplit(value).scheme in ("http", "https") and value not in sitemaps:
                sitemaps.append(value)
        elif key == "user-agent":
            if agents is None or inRules:
                agents, rules, inRules = set(), [], False
                groups.append((agents, rules))
            agents.add(_agentToken(value))
        elif key in ("allow", "disallow"):
            if agents is None:
                # A rule before any User-agent line belongs to no group.
                continue
            inRules = True
            if value:
                rules.append(_Rule.of(key == "allow", value))
    token = productToken.lower()
    chosen = [groupRules for groupAgents, groupRules in groups if token in groupAgents]
    if not chosen:
        chosen = [groupRules for groupAgents, groupRules in groups if "*" in groupAgents]
    return RobotsRules(rules=tuple(rule for groupRules in chosen for rule in groupRules), sitemaps=tuple(sitemaps))


@dataclass(frozen=True)
class _Rules:
    # None: everything is allowed (no robots.txt).
    rules: Optional[RobotsRules]
    expiresAt: float

    def allows(self, url: str) -> bool:
        return self.rules is None or self.rules.allows(url)


class RobotsTxt:
    """Answers whether the crawl may fetch a URL, fetching each origin's robots.txt once per cache period."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        clock: Callable[[], float] = time.monotonic,
        deadlineSeconds: float = DEFAULT_DEADLINE_SECONDS,
        allowedPorts: Iterable[int] = (),
        resolver: Resolver = resolveHost,
    ) -> None:
        """`client` must not follow redirects (`safe_http.newGuardedClient`); `GuardedHttp` vets each hop."""

        if deadlineSeconds <= 0:
            raise ValueError(f"deadlineSeconds must be positive, got {deadlineSeconds}")
        self._http = GuardedHttp(httpClient=client, allowedPorts=allowedPorts, resolver=resolver)
        self._clock = clock
        self._deadlineSeconds = deadlineSeconds
        self._rules: dict[str, _Rules] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    async def async_allows(self, url: str) -> bool:
        """Whether robots.txt of `url`'s origin lets the crawl fetch `url`; unreachable disallows (RFC 9309)."""

        return (await self.async_verdict(url)) is RobotsVerdict.ALLOWED

    async def async_verdict(self, url: str) -> RobotsVerdict:
        """robots.txt's verdict on `url` (an absolute http or https URL)."""

        return (await self.async_verdicts([url]))[url]

    async def async_verdicts(self, urls: Iterable[str]) -> dict[str, RobotsVerdict]:
        """The verdict on each of `urls`; an origin not in the cache is fetched at most once per call."""

        rulesByOrigin: dict[str, Optional[_Rules]] = {}
        verdicts: dict[str, RobotsVerdict] = {}
        for url in urls:
            parts = urlsplit(url)
            origin = f"{parts.scheme}://{parts.netloc}"
            if origin not in rulesByOrigin:
                rulesByOrigin[origin] = await self._async_rules(origin)
            rules = rulesByOrigin[origin]
            if rules is None:
                verdicts[url] = RobotsVerdict.UNREACHABLE
            else:
                verdicts[url] = RobotsVerdict.ALLOWED if rules.allows(url) else RobotsVerdict.DISALLOWED
        return verdicts

    async def async_sitemaps(self, url: str) -> list[str]:
        """The `Sitemap:` URLs of the robots.txt of `url`'s origin; none when it has no file or is unreachable."""

        parts = urlsplit(url)
        rules = await self._async_rules(f"{parts.scheme}://{parts.netloc}")
        if rules is None or rules.rules is None:
            return []
        return list(rules.rules.sitemaps)

    async def _async_rules(self, origin: str) -> Optional[_Rules]:
        """The origin's cached or freshly fetched rules; None when its robots.txt is unreachable."""

        rules = self._rules.get(origin)
        if rules is not None and rules.expiresAt > self._clock():
            return rules
        async with self._locks.setdefault(origin, asyncio.Lock()):
            rules = self._rules.get(origin)
            if rules is not None and rules.expiresAt > self._clock():
                return rules
            rules = await self._async_fetch(origin)
            if rules is not None:
                self._rules[origin] = rules
            return rules

    async def _async_fetch(self, origin: str) -> Optional[_Rules]:
        robotsUrl = f"{origin}/robots.txt"
        try:
            async with asyncio.timeout(self._deadlineSeconds):
                async with self._http.async_get(
                    robotsUrl,
                    headers={"User-Agent": HTTP_USER_AGENT},
                    timeout=FETCH_TIMEOUT_SECONDS,
                    maxRedirects=MAX_REDIRECTS,
                ) as (_, response):
                    status = response.status_code
                    body = b""
                    if 200 <= status < 300:
                        body = await readBody(response, MAX_BYTES, truncate=True)
        except TimeoutError:
            LOG.info(f"robots.txt unreachable url={robotsUrl}: no answer within {self._deadlineSeconds} s")
            return None
        except RefusedTarget as exc:
            LOG.info(f"robots.txt unreachable url={robotsUrl}: refused: {exc}")
            return None
        except UnreadableBody as exc:
            LOG.info(f"robots.txt unreachable url={robotsUrl}: unreadable body: {exc}")
            return None
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            LOG.info(f"robots.txt unreachable url={robotsUrl} error={exc!r}")
            return None
        if 200 <= status < 300:
            rules = parseRobotsTxt(bytes(body).decode("utf-8", errors="replace"))
            LOG.info(f"robots.txt read url={robotsUrl} status={status} bytes={len(body)} rules={len(rules.rules)}")
            return _Rules(rules=rules, expiresAt=self._clock() + CACHE_SECONDS)
        if 400 <= status < 500:
            LOG.info(f"robots.txt absent url={robotsUrl} status={status}: allowing the origin")
            return _Rules(rules=None, expiresAt=self._clock() + CACHE_SECONDS)
        LOG.info(f"robots.txt unreachable url={robotsUrl} status={status}")
        return None
