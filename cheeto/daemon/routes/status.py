"""Status of the API process and of the daemon, for a monitoring system
(scope `status`).

`/status` is the overview and always answers `200`. The routes below it
are checks: each takes its limits as query parameters and answers `200`
(`status: ok`) or `503` (`status: critical`, with the reasons in
`problems`), with the same body. A plain HTTP check (Icinga `check_http`)
needs no JSON parser, and the limits are in the service definition of the
monitoring system, not in the config of cheeto. A limit that is not sent
is not checked.

None of these routes is cached (`deps.StatusRoute`): a status is the state
of this moment. No route here returns the text of an error (`TaskStatus.
error`, `HippoEvent.last_error`): that text was not written for a reader
outside the team and can hold a command line or a URL with a key.
"""

import platform
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Query, Request, Response

from ... import __version__
from ...constants import TASK_SPECS
from ...models.task_status import TaskStatus
from ...queries.daemon_status import (
    API_KEY_SOON_DAYS,
    ApiKeySummary,
    HippoQueue,
    LdapBacklog,
    api_key_problems,
    api_key_summary,
    aware_utc,
    database_status,
    hippo_problems,
    hippo_queue,
    ldap_backlog,
    ldap_problems,
    ldap_synced_sites,
    list_task_statuses,
    task_age,
    task_problems,
    task_takes_site,
)
from ...queries.site import find_site
from ..deps import StatusRoute, requires
from ..schemas import (
    ApiKeyCheckOut,
    ApiKeyExpiryOut,
    ApiKeySummaryOut,
    CacheOut,
    DatabaseOut,
    HippoCheckOut,
    HippoFailureOut,
    HippoQueueOut,
    LdapBacklogOut,
    LdapCheckOut,
    ProcessOut,
    StatusOut,
    TaskCheckOut,
    TaskStatusOut,
)

router = APIRouter(prefix='/status', tags=['status'],
                   route_class=StatusRoute,
                   dependencies=requires('status'))

# Window of the failed HiPPO events when the request gives none: one day.
HIPPO_FAILED_WINDOW = 86400


def _critical(model: type, description: str) -> dict:
    """The `responses=` of a check route: the 503 has the body of the 200."""
    return {503: {'model': model, 'description': description}}


def _verdict(response: Response, problems: list[str]) -> dict:
    """The `status` and `problems` fields of a check, and the HTTP code
    that goes with them."""
    if problems:
        response.status_code = 503
    return {'status': 'critical' if problems else 'ok', 'problems': problems}


def _seconds_since(when: datetime | None, now: datetime) -> float | None:
    if when is None:
        return None
    return round((now - when).total_seconds(), 1)


# ---------------------------------------------------------------------------
# Converters
# ---------------------------------------------------------------------------


def _task_out(row: TaskStatus, now: datetime) -> TaskStatusOut:
    age = task_age(row, now)
    return TaskStatusOut(
        task=row.task,
        site=row.sitename or None,
        state=row.state,
        started_at=aware_utc(row.started_at),
        finished_at=aware_utc(row.finished_at),
        duration_seconds=row.duration,
        last_success_at=aware_utc(row.last_success_at),
        age_seconds=None if age is None else round(age, 1),
        last_failure_at=aware_utc(row.last_failure_at),
        consecutive_failures=row.consecutive_failures,
        error_type=row.error_type,
        worker=row.worker,
    )


def _hippo_fields(queue: HippoQueue, now: datetime) -> dict:
    return dict(
        pending=queue.pending,
        oldest_pending_at=queue.oldest_pending_at,
        oldest_pending_seconds=_seconds_since(queue.oldest_pending_at, now),
        failed=queue.failed,
        failed_window=queue.failed_window,
        failures=[
            HippoFailureOut(
                hippo_id=f.hippo_id, action=f.action, site=f.site,
                n_tries=f.n_tries, completed_at=f.completed_at,
            )
            for f in queue.failures
        ],
    )


def _api_key_fields(summary: ApiKeySummary, now: datetime) -> dict:
    return dict(
        active=summary.active,
        expired=summary.expired,
        expiring=[
            ApiKeyExpiryOut(
                key_id=entry.key_id, name=entry.name,
                expires_at=entry.expires_at, expired=entry.expired,
                days_left=round(
                    (entry.expires_at - now).total_seconds() / 86400, 2,
                ),
            )
            for entry in summary.expiring
        ],
    )


def _ldap_out(backlog: LdapBacklog, now: datetime) -> LdapBacklogOut:
    return LdapBacklogOut(
        site=backlog.sitename,
        users=backlog.users,
        groups=backlog.groups,
        storages=backlog.storages,
        oldest_modified_at=backlog.oldest_modified_at,
        oldest_seconds=_seconds_since(backlog.oldest_modified_at, now),
    )


def _cache_out(request: Request) -> CacheOut:
    cache = request.app.state.cache
    if cache is None:
        return CacheOut(enabled=False)
    stats = cache.stats()
    return CacheOut(
        enabled=True, ttl=cache.ttl, stale=cache.stale,
        max_entries=cache.max_entries,
        entries=stats['entries'], in_flight=stats['in_flight'],
        hits=stats['hits'], stale_hits=stats['stale'],
        misses=stats['misses'], refresh_errors=stats['refresh_errors'],
    )


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------


@router.get('', response_model=StatusOut)
async def status(request: Request):
    """Overview: this API process, its database, its response cache, the
    API keys, the HiPPO event queue and the last run of each daemon task.
    Always `200`; nothing is judged here.

    The LDAP backlog is not included: it reads each record of a site.
    See `/status/ldap`."""
    now = datetime.now(timezone.utc)
    started_at = request.app.state.started_at
    database = await database_status(request.app.state.client)
    return StatusOut(
        process=ProcessOut(
            version=__version__,
            python=platform.python_version(),
            started_at=started_at,
            uptime_seconds=round((now - started_at).total_seconds(), 1),
        ),
        database=DatabaseOut(
            latency_ms=database.latency_ms,
            replica_set=database.replica_set,
            primary=database.primary,
            server_version=database.server_version,
        ),
        cache=_cache_out(request),
        api_keys=ApiKeySummaryOut(
            **_api_key_fields(await api_key_summary(now=now), now),
        ),
        hippo=HippoQueueOut(
            **_hippo_fields(await hippo_queue(HIPPO_FAILED_WINDOW, now), now),
        ),
        tasks=[_task_out(row, now) for row in await list_task_statuses()],
    )


@router.get('/tasks', response_model=list[TaskStatusOut])
async def tasks():
    """The last run of each daemon task, one entry for each (task, site)
    that ran at least one time. Always `200`."""
    now = datetime.now(timezone.utc)
    return [_task_out(row, now) for row in await list_task_statuses()]


@router.get(
    '/tasks/{task}',
    response_model=TaskCheckOut,
    responses=_critical(TaskCheckOut, 'The task is late or failed.'),
)
async def task_check(
    task: str,
    response: Response,
    site: str | None = Query(
        default=None,
        description='Site name, for a per-site task. Without it, each '
                    'site that the task ran for is checked; a site where '
                    'it never ran is then not seen.',
    ),
    max_age: float | None = Query(
        default=None, ge=0,
        description='Seconds. Critical if the last SUCCESS is older, or '
                    'if there is none. Use a few intervals of the task.',
    ),
):
    """Check one daemon task: `hippo_process`, `iam_sync`, `reap`,
    `ldap_sync`, `slurm_sync`, `sympa_export` or `puppet_sync`.

    With `max_age`, the last success must be at most that old. This also
    finds a task that does not run at all (no worker, no beat, no broker).
    Without `max_age`, the last finished run must not be a failure. A task
    with no recorded run is critical in both cases."""
    if task not in TASK_SPECS:
        raise HTTPException(status_code=404, detail=f'unknown task {task!r}')
    per_site = task_takes_site(task)
    if site is not None and not per_site:
        raise HTTPException(status_code=422,
                            detail=f'task {task!r} takes no site')

    now = datetime.now(timezone.utc)
    rows = await list_task_statuses(task, site if per_site else '')
    if rows:
        problems = [
            problem
            for row in rows
            for problem in task_problems(task, row.sitename, row,
                                         max_age=max_age, now=now)
        ]
    else:
        problems = task_problems(task, site or '', None)
    return TaskCheckOut(
        **_verdict(response, problems),
        tasks=[_task_out(row, now) for row in rows],
    )


@router.get(
    '/hippo',
    response_model=HippoCheckOut,
    responses=_critical(HippoCheckOut, 'A limit is exceeded.'),
)
async def hippo_check(
    response: Response,
    failed_window: int = Query(
        default=HIPPO_FAILED_WINDOW, ge=1,
        description='Seconds. Only the events that failed in this window '
                    'are counted.',
    ),
    max_failed: int | None = Query(
        default=None, ge=0,
        description='Critical if more events than this failed in the '
                    'window.',
    ),
    max_pending_age: float | None = Query(
        default=None, ge=0,
        description='Seconds. Critical if an event is pending for longer.',
    ),
):
    """The HiPPO events that this side received: the pending ones (tried
    again on each run of `hippo_process`) and the ones that failed for
    good in the window.

    Events that HiPPO holds and that were not fetched are not visible
    here. Check `/status/tasks/hippo_process` for that."""
    now = datetime.now(timezone.utc)
    queue = await hippo_queue(failed_window, now)
    problems = hippo_problems(queue, max_failed=max_failed,
                              max_pending_age=max_pending_age, now=now)
    return HippoCheckOut(**_verdict(response, problems),
                         **_hippo_fields(queue, now))


@router.get(
    '/api-keys',
    response_model=ApiKeyCheckOut,
    responses=_critical(ApiKeyCheckOut, 'A key ends too soon.'),
)
async def api_key_check(
    response: Response,
    min_days: float | None = Query(
        default=None, ge=0,
        description='Critical if a key that is not revoked has fewer '
                    'days left, or is expired.',
    ),
):
    """The API keys that end soon. An expired key stays a problem until
    it is revoked: the alert must not stop at the moment the client of the
    key stops working. The secrets and the scopes are not shown."""
    now = datetime.now(timezone.utc)
    summary = await api_key_summary(
        horizon_days=max(API_KEY_SOON_DAYS, min_days or 0), now=now,
    )
    problems = api_key_problems(summary, min_days=min_days, now=now)
    return ApiKeyCheckOut(**_verdict(response, problems),
                          **_api_key_fields(summary, now))


@router.get(
    '/ldap',
    response_model=LdapCheckOut,
    responses=_critical(LdapCheckOut, 'A record waits too long.'),
)
async def ldap_check(
    response: Response,
    site: str | None = Query(
        default=None,
        description='Site name, fqdn or alias. Without it: each site that '
                    'the `ldap_sync` task ran for.',
    ),
    max_age: float | None = Query(
        default=None, ge=0,
        description='Seconds. Critical if a waiting record was last '
                    'changed longer ago. Use a few sync intervals.',
    ),
):
    """The users, groups and storages that the next LDAP sync of a site
    has work for.

    A record that fails in each run stays in this list, and this is the
    only place where it shows: the sync counts the error and continues,
    and its task succeeds."""
    if site is not None:
        resolved = await find_site(site)
        if resolved is None:
            raise HTTPException(status_code=404,
                                detail=f'unknown site {site!r}')
        sites = [resolved]
    else:
        sites = await ldap_synced_sites()

    now = datetime.now(timezone.utc)
    backlogs = [await ldap_backlog(s) for s in sites]
    problems = [
        problem
        for backlog in backlogs
        for problem in ldap_problems(backlog, max_age=max_age, now=now)
    ]
    return LdapCheckOut(**_verdict(response, problems),
                        sites=[_ldap_out(b, now) for b in backlogs])
