"""In-process response cache for the read-only REST API.

The API is one uvicorn process on one event loop, and its slow routes are
CPU work in that loop: without a cache, N concurrent requests for a slow
route take N times as long and delay every other route. The data changes
rarely and only in OTHER processes (CLI, celery workers), so entries expire
by time; nothing in this process can know about a write.

`ResponseCache` stores the finished response bytes and gives three
guarantees:

- single-flight: concurrent requests for one key share one computation;
- stale-while-revalidate: an entry older than `ttl` is still served, at
  once, for `stale` more seconds while ONE background task replaces it;
- stale-if-error: a refresh that fails keeps the old entry.

`CachedRoute` applies it to every route of a router, so the handlers do
not change. The cache is per app instance (`app.state.cache`); None turns
it off.
"""

import asyncio
import hashlib
import logging
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from dataclasses import dataclass
from functools import cached_property
from typing import Literal

from fastapi import HTTPException, Request, Response
# FastAPI internals, the same two that FastAPI reads the query string with.
# The pin is `^0.115`; `TestCacheKey` in tests/test_api_cache.py fails if
# an upgrade changes what they give.
from fastapi._compat import is_sequence_field
from fastapi.dependencies.utils import (
    _get_flat_fields_from_params,
    get_flat_dependant,
)
from fastapi.routing import APIRoute

from .deps import AuthorizedRoute, authorize

logger = logging.getLogger(__name__)

CacheState = Literal['hit', 'stale', 'miss']


@dataclass(frozen=True)
class CacheEntry:
    body: bytes
    content_type: str
    etag: str
    born: float     # value of the cache clock when the entry was stored


class ResponseCache:
    """Single-flight LRU of `200` responses with stale-while-revalidate.

    Only for a single event loop: no locks, the dict operations between
    two awaits are atomic. `clock` is injectable so tests control time.
    """

    def __init__(self, ttl: float = 60, stale: float = 600,
                 max_entries: int = 4096,
                 clock: Callable[[], float] = time.monotonic):
        # The config schema refuses these values too (`ApiCacheConfig`).
        # With max_entries < 1 the eviction loop would empty the dict and
        # then fail on every store.
        if max_entries < 1:
            raise ValueError(f'max_entries must be at least 1: {max_entries}')
        if ttl < 0 or stale < 0:
            raise ValueError(
                f'ttl and stale must not be negative: {ttl}, {stale}'
            )
        self.ttl = ttl
        self.stale = stale
        self.max_entries = max_entries
        self.clock = clock
        self._entries: OrderedDict[Hashable, CacheEntry] = OrderedDict()
        # Also the strong reference that keeps a background task alive.
        self._inflight: dict[Hashable, asyncio.Task] = {}
        # Counters since the start of the process, for `stats`.
        self._counts: dict[str, int] = {
            'hits': 0, 'stale': 0, 'misses': 0, 'refresh_errors': 0,
        }

    def __len__(self) -> int:
        return len(self._entries)

    def stats(self) -> dict[str, int]:
        """Counters since the start of the process, and the current sizes.
        `hits`, `stale` and `misses` are the three results of `get`: one of
        them counts for each request. `refresh_errors` are background
        refreshes that failed (the old entry was kept)."""
        return {
            **self._counts,
            'entries': len(self._entries),
            'in_flight': len(self._inflight),
        }

    def age(self, entry: CacheEntry) -> float:
        return self.clock() - entry.born

    async def get(
        self, key: Hashable,
        produce: Callable[[], Awaitable[Response]],
        *, force: bool = False,
    ) -> tuple[CacheEntry | Response, CacheState]:
        """The entry for `key`, computed with `produce` when needed.

        `produce` returns the response of the route. A `200` is stored and
        comes back as a `CacheEntry`; any other response comes back as it
        is and is not stored. An exception from `produce` (a 404
        `HTTPException` included) reaches every request that waits on it.
        `force` skips the stored entry; it still joins a computation that
        is already in flight.
        """
        entry = None if force else self._entries.get(key)
        if entry is not None:
            age = self.age(entry)
            if age < self.ttl:
                self._entries.move_to_end(key)
                self._counts['hits'] += 1
                return entry, 'hit'
            if age < self.ttl + self.stale:
                self._entries.move_to_end(key)
                self._start(key, produce, background=True)
                self._counts['stale'] += 1
                return entry, 'stale'
            del self._entries[key]

        # shield: a client that disconnects must not cancel the computation
        # other requests wait on (and that fills the cache).
        self._counts['misses'] += 1
        task = self._start(key, produce, background=False)
        return await asyncio.shield(task), 'miss'

    def _start(self, key, produce, *, background: bool) -> asyncio.Task:
        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._run(key, produce, background))
            self._inflight[key] = task
            task.add_done_callback(lambda t: self._finish(key, t))
        return task

    def _finish(self, key, task: asyncio.Task) -> None:
        if self._inflight.get(key) is task:
            del self._inflight[key]
        # Mark the exception as retrieved; a background refresh has no
        # waiter, and `_run` already logged it.
        if not task.cancelled():
            task.exception()

    async def _run(self, key, produce, background: bool):
        try:
            response = await produce()
        except HTTPException:
            # The route answered, and the answer is not a 200 (the user was
            # deleted, for example). The old entry is wrong, not stale.
            self._entries.pop(key, None)
            raise
        except Exception:
            if background:
                # stale-if-error: the old entry stays until ttl + stale.
                self._counts['refresh_errors'] += 1
                logger.warning('cache refresh failed for %r', key,
                               exc_info=True)
            raise
        body = getattr(response, 'body', None)
        if response.status_code != 200 or body is None:
            self._entries.pop(key, None)
            return response
        entry = CacheEntry(
            body=bytes(body),
            content_type=response.headers.get('content-type',
                                              'application/json'),
            etag='"' + hashlib.blake2b(body, digest_size=16).hexdigest() + '"',
            born=self.clock(),
        )
        self._entries[key] = entry
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)
        return entry

    def clear(self) -> None:
        self._entries.clear()

    async def drain(self) -> None:
        """Wait until no computation is in flight (errors are ignored).
        For shutdown, and for tests that must see a background refresh."""
        while self._inflight:
            await asyncio.gather(*self._inflight.values(),
                                 return_exceptions=True)
            # Let the done callbacks remove the finished tasks.
            await asyncio.sleep(0)


def _etag_matches(header: str, etag: str) -> bool:
    if header.strip() == '*':
        return True
    return etag in (
        candidate.strip().removeprefix('W/')
        for candidate in header.split(',')
    )


def _cached_response(request: Request, cache: ResponseCache,
                     entry: CacheEntry, state: CacheState) -> Response:
    age = max(0.0, cache.age(entry))
    headers = {
        'ETag': entry.etag,
        # private: the response depends on the API key, so a shared proxy
        # must not store it. max-age: how long the entry stays fresh here.
        'Cache-Control': f'private, max-age={max(0, int(cache.ttl - age))}',
        'Age': str(int(age)),
        'X-Cache': state,
    }
    if _etag_matches(request.headers.get('if-none-match', ''), entry.etag):
        return Response(status_code=304, headers=headers)
    headers['Content-Type'] = entry.content_type
    return Response(content=entry.body, headers=headers)


class CachedRoute(AuthorizedRoute):
    """An `AuthorizedRoute` whose `GET` responses go through
    `app.state.cache`.

    Use it as `APIRouter(route_class=CachedRoute)`. The API key and its
    scopes are checked on every request, with the cache on or off and
    before the lookup (`deps.authorize`): a stored response is never an
    answer to a request the route would refuse, and a route that declares
    no scope refuses every request even if it has no `requires(...)`
    dependency to run the check. A request with `Cache-Control: no-cache`
    computes a new response.

    The key is built from what the ROUTER matched: this route, its path
    parameters, and the query parameters that the route declares
    (`cache_key`). A parameter the route does not declare cannot change the
    response, so it must not make a new entry: `?x=1`, `?x=2`, ... would
    fill the cache with copies of one body. A handler that reads
    `request.query_params` itself must declare what it reads.

    Never build the key from
    `request.url`. Starlette rebuilds that from the client's `Host` header
    and the percent-decoded path and parses the result again, so a `?` or
    `#` in either one cuts `url.path` short: `GET /sites` with
    `Host: x/sites/farm/users?` has the `url.path` `/sites/farm/users`. A
    key from it would let a request that passed the scope check of one
    route read, or overwrite, the entry of another. With the route in the
    key, two routes cannot share an entry.

    `required_scopes` (from `AuthorizedRoute`) are read here because the
    dependencies do not run on a cache hit.

    The wrapped handler can run in a task that outlives the request (the
    background refresh). That is safe here: FastAPI's handler opens its own
    exit stack, a GET reads no body, and no dependency of the API uses
    `yield`. Keep it that way, or compute such a route outside the cache.
    """

    @cached_property
    def query_fields(self) -> tuple[tuple[str, bool], ...]:
        """The query parameters this route declares, as (name, takes a
        list), sorted. The name is the alias, which is what the client
        sends. The parameters of the dependencies (`Depends(...)`, at any
        depth) and the fields of a query-parameter model are included."""
        flat = get_flat_dependant(self.dependant, skip_repeats=True)
        fields = _get_flat_fields_from_params(flat.query_params)
        return tuple(sorted(
            {field.alias: is_sequence_field(field) for field in fields}.items()
        ))

    def cache_key(self, request: Request) -> tuple:
        """The identity of the response to `request`, which this route
        matched. `self.path` is the route template with its prefix
        (`/sites/{site}/users`), unique per route; the scopes are there so
        that an entry can never outlive a change of its route's scope.

        Of the query string, only the declared parameters count, and each
        with the value that FastAPI gives to the handler: every value, in
        the order sent, for a list parameter, and the LAST value for any
        other (`?site=a&site=b` is `site=b`). The order of two different
        parameters does not matter."""
        sent = request.query_params
        query = tuple(
            (name, tuple(sent.getlist(name)) if many else sent.get(name))
            for name, many in self.query_fields
            if name in sent
        )
        return (
            self.path,
            self.required_scopes,
            tuple(sorted(request.path_params.items())),
            query,
        )

    def get_route_handler(self):
        # The plain FastAPI handler, not the one of `AuthorizedRoute`:
        # this class calls `authorize` itself, once, before the lookup,
        # and what the cache computes is the route alone.
        handler = APIRoute.get_route_handler(self)

        async def cached_handler(request: Request) -> Response:
            # Before anything else, and for every method. With the cache
            # off this is the only check of a route that declares no
            # `requires(...)`. `authorize` keeps its result on the request,
            # so the dependency in `handler` does not look the key up again.
            await authorize(request, self.required_scopes)
            cache = getattr(request.app.state, 'cache', None)
            if cache is None or request.method != 'GET':
                return await handler(request)

            key = self.cache_key(request)
            force = 'no-cache' in request.headers.get('cache-control',
                                                      '').lower()
            result, state = await cache.get(
                key, lambda: handler(request), force=force,
            )
            if isinstance(result, Response):
                return result
            return _cached_response(request, cache, result, state)

        return cached_handler
