"""The two routes that need no API key: `/version` and `/health`.

A monitoring check (Icinga `check_http`) must work with no key, and it
must still work when the key lookup itself cannot: the keys are in MongoDB,
and MongoDB down is the main thing a health check has to find. So this
router is a plain `APIRouter`: no `AuthorizedRoute`, no cache. Both routes
show nothing about a user, a group or a site. Keep it that way; a test
(`NO_KEY_PATHS` in `cheeto/tests/test_api_keys.py`) names the open paths.
"""

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import APIRouter, Request, Response

from ... import __version__
from ...queries.daemon_status import read_probe
from ..schemas import HealthOut, VersionOut

logger = logging.getLogger(__name__)

router = APIRouter(tags=['meta'])

# Seconds the database read of `/health` can take. Keep the timeout of the
# monitoring check above this value.
HEALTH_TIMEOUT = 2.0
# Seconds a result is used again.
HEALTH_MEMO = 2.0


class HealthProbe:
    """The database read behind `/health`, with a limit on how often it
    runs.

    `/health` is the one route where a client with no key makes the API
    talk to MongoDB. While the database is down, each read holds a pool
    connection until the timeout and then closes it. So the requests share
    the work: one read at a time (the others wait for its result), and a
    result is used again for `memo` seconds. A burst of requests costs one
    read.

    One instance per app (`app.state.health`), one event loop. `probe` and
    `clock` are injectable for the tests.
    """

    def __init__(self,
                 probe: Callable[[], Awaitable[None]] = read_probe,
                 timeout: float = HEALTH_TIMEOUT,
                 memo: float = HEALTH_MEMO,
                 clock: Callable[[], float] = time.monotonic):
        self.probe = probe
        self.timeout = timeout
        self.memo = memo
        self.clock = clock
        self._last: tuple[float, bool] | None = None
        self._task: asyncio.Task | None = None

    async def ok(self) -> bool:
        if self._last is not None and self.clock() - self._last[0] < self.memo:
            return self._last[1]
        if self._task is None:
            self._task = asyncio.create_task(self._run())
        # shield: a client that disconnects must not cancel the read that
        # other requests wait on.
        return await asyncio.shield(self._task)

    async def _run(self) -> bool:
        try:
            await asyncio.wait_for(self.probe(), self.timeout)
            ok = True
        except Exception:
            # TimeoutError included. The cause goes to the log, never to
            # the response: the client has no key.
            logger.warning('health check: the database read failed',
                           exc_info=True)
            ok = False
        finally:
            self._task = None
        self._last = (self.clock(), ok)
        return ok


@router.get('/version', response_model=VersionOut)
async def version():
    """The version of cheeto that runs this API. No key."""
    return VersionOut(name='cheeto', version=__version__)


@router.get(
    '/health',
    response_model=HealthOut,
    responses={503: {'model': HealthOut,
                     'description': 'The database read failed.'}},
)
async def health(request: Request, response: Response):
    """`200` if the API can read from its database, else `503`. No key.

    The read has a time limit of 2 seconds, and a result is used again for
    2 seconds. The response says only `ok` or `unavailable`; the cause is
    in the log of the API. For the state of the daemon tasks, see
    `/status`."""
    ok = await request.app.state.health.ok()
    response.headers['Cache-Control'] = 'no-store'
    if not ok:
        response.status_code = 503
    return HealthOut(status='ok' if ok else 'unavailable')
