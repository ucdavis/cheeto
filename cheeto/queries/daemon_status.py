"""Reads behind the `/health` and `/status` routes of the REST API
(`cheeto/daemon/routes/meta.py`, `routes/status.py`): the state of the
database, of the daemon tasks, of the HiPPO event queue, of the API keys
and of the LDAP sync.

"Status" in the rest of `queries/` is the account status of a user
(`access_status.py`); this module is about the services.

Each function reads and decides nothing about HTTP. The `*_problems`
functions turn a reading and the limits of the caller into a list of
sentences; an empty list means "ok". The datetimes that leave this module
are aware, in UTC (MongoDB gives them back naive).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from beanie.operators import In
from pymongo import AsyncMongoClient

from ..constants import TASK_SPECS
from ..models.base import link_target_id
from ..models.group import Group
from ..models.hippo import HippoEvent
from ..models.site import Site
from ..models.storage import Storage
from ..models.task_status import TaskStatus
from ..models.user import User
from ..models.user_site_info import UserSiteInfo
from .apikey import list_api_keys
from .group import site_present_group_ids

# How many failed HiPPO events `hippo_queue` lists.
HIPPO_FAILURES_MAX = 20
# `api_key_summary` lists the keys that expire in this many days, or more
# when the caller asks for more.
API_KEY_SOON_DAYS = 30
# The storage categories that `SyncSiteAutomounts` projects to LDAP.
_AUTOMOUNT_CATEGORIES = ('home', 'group', 'share')


def aware_utc(when: datetime | None) -> datetime | None:
    """Datetimes come back from MongoDB naive, in UTC."""
    if when is None or when.tzinfo is not None:
        return when
    return when.replace(tzinfo=timezone.utc)


def _now(now: datetime | None) -> datetime:
    return now if now is not None else datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------


async def read_probe() -> None:
    """One small read of the application database; raises if it fails.

    Not the `ping` command: MongoDB answers `ping` to a client that is not
    authenticated, so `ping` says nothing about the credentials or the
    database. This needs both, and it is what every route of the API does.
    The caller sets the time limit: the driver alone waits 30 seconds for a
    server.
    """
    await Site.get_pymongo_collection().find_one({}, {'_id': 1})


@dataclass
class DatabaseStatus:
    latency_ms: float
    replica_set: str | None
    primary: bool
    server_version: str | None


async def database_status(client: AsyncMongoClient) -> DatabaseStatus:
    started = time.perf_counter()
    await read_probe()
    latency = (time.perf_counter() - started) * 1000
    hello = await client.admin.command('hello')
    build = await client.admin.command('buildInfo')
    return DatabaseStatus(
        latency_ms=round(latency, 2),
        replica_set=hello.get('setName'),
        primary=bool(hello.get('isWritablePrimary')),
        server_version=build.get('version'),
    )


# ---------------------------------------------------------------------------
# Daemon tasks
# ---------------------------------------------------------------------------


async def list_task_statuses(
    task: str | None = None, sitename: str | None = None,
) -> list[TaskStatus]:
    """The `TaskStatus` rows, sorted by task and site. One find."""
    filters = {}
    if task is not None:
        filters['task'] = task
    if sitename is not None:
        filters['sitename'] = sitename
    return await TaskStatus.find(filters).sort('+task', '+sitename').to_list()


def task_label(task: str, sitename: str) -> str:
    return f'{task} {sitename}' if sitename else task


def task_age(row: TaskStatus, now: datetime | None = None) -> float | None:
    """Seconds since the last success of the task; None if it never had
    one."""
    if row.last_success_at is None:
        return None
    return (_now(now) - aware_utc(row.last_success_at)).total_seconds()


def task_problems(
    task: str, sitename: str, row: TaskStatus | None, *,
    max_age: float | None = None, now: datetime | None = None,
) -> list[str]:
    """Why the task at this site is not healthy; empty when it is.

    With `max_age`: the last SUCCESS must be at most that many seconds
    old. One failed run between two good ones is then no problem, and a
    task that stopped running at all (no worker, no beat, no broker, a run
    that hangs) is one. This is the check for a scheduled task.

    Without `max_age`: the last finished run must not be a failure.

    No row at all is a problem in both cases: the task never started.
    """
    label = task_label(task, sitename)
    if row is None:
        return [f'{label}: no run is recorded']
    if max_age is None:
        if row.consecutive_failures > 0:
            cause = f' ({row.error_type})' if row.error_type else ''
            return [f'{label}: the last {row.consecutive_failures} run(s) '
                    f'failed{cause}']
        return []
    age = task_age(row, now)
    if age is None:
        return [f'{label}: no successful run is recorded']
    if age > max_age:
        return [f'{label}: the last success was {int(age)} s ago '
                f'(limit {int(max_age)} s)']
    return []


def task_takes_site(task: str) -> bool:
    return TASK_SPECS[task][1]


# ---------------------------------------------------------------------------
# HiPPO event queue
# ---------------------------------------------------------------------------


@dataclass
class HippoFailure:
    hippo_id: int
    action: str
    site: str | None
    n_tries: int
    completed_at: datetime | None


@dataclass
class HippoQueue:
    pending: int
    oldest_pending_at: datetime | None
    failed: int
    failed_window: int
    failures: list[HippoFailure] = field(default_factory=list)


async def hippo_queue(failed_window: int,
                      now: datetime | None = None) -> HippoQueue:
    """The events this side still works on, and the ones it gave up on in
    the last `failed_window` seconds.

    A `Failed` event stays `Failed` forever, so the count has a window: a
    count over all time would be an alert nobody can clear. The window is
    on `completed_at` (when the event failed for good) and not on
    `updated_at`, which every later save of the record moves (`DeleteUser`
    saves the events of the user).

    Only the local records are read. Events that HiPPO holds and that this
    side did not fetch yet are not visible here; the age of the last
    `hippo_process` success is the signal for those.

    `last_error` (a traceback) and `raw` (the payload) are not read.
    """
    coll = HippoEvent.get_pymongo_collection()
    cursor = await coll.aggregate([
        {'$match': {'status': 'Pending'}},
        {'$group': {'_id': None, 'n': {'$sum': 1},
                    'oldest': {'$min': '$first_seen_at'}}},
    ])
    tally = await cursor.to_list()
    pending = tally[0]['n'] if tally else 0
    oldest = tally[0]['oldest'] if tally else None

    since = _now(now) - timedelta(seconds=failed_window)
    recent = {'status': 'Failed', 'completed_at': {'$gte': since}}
    failed = await coll.count_documents(recent)
    rows = await coll.find(
        recent,
        projection={'_id': 0, 'hippo_id': 1, 'action': 1, 'site': 1,
                    'cluster': 1, 'n_tries': 1, 'completed_at': 1},
    ).sort('completed_at', -1).limit(HIPPO_FAILURES_MAX).to_list()

    site_ids = {link_target_id(row.get('site')) for row in rows}
    site_ids.discard(None)
    site_names = {
        site.id: site.name
        for site in (
            await Site.find(In(Site.id, list(site_ids))).to_list()
            if site_ids else []
        )
    }
    return HippoQueue(
        pending=pending,
        oldest_pending_at=aware_utc(oldest),
        failed=failed,
        failed_window=failed_window,
        failures=[
            HippoFailure(
                hippo_id=row['hippo_id'],
                action=row['action'],
                # The cluster name of the event, when the site is unknown
                # here (or was removed).
                site=(site_names.get(link_target_id(row.get('site')))
                      or row.get('cluster') or None),
                n_tries=row.get('n_tries') or 0,
                completed_at=aware_utc(row.get('completed_at')),
            )
            for row in rows
        ],
    )


def hippo_problems(
    queue: HippoQueue, *,
    max_failed: int | None = None, max_pending_age: float | None = None,
    now: datetime | None = None,
) -> list[str]:
    problems = []
    if max_failed is not None and queue.failed > max_failed:
        problems.append(
            f'{queue.failed} HiPPO event(s) failed in the last '
            f'{queue.failed_window} s (limit {max_failed})'
        )
    if max_pending_age is not None and queue.oldest_pending_at is not None:
        age = (_now(now) - queue.oldest_pending_at).total_seconds()
        if age > max_pending_age:
            problems.append(
                f'a HiPPO event is pending for {int(age)} s '
                f'(limit {int(max_pending_age)} s)'
            )
    return problems


# ---------------------------------------------------------------------------
# API keys
# ---------------------------------------------------------------------------


@dataclass
class ApiKeyExpiry:
    key_id: str
    name: str
    expires_at: datetime
    expired: bool


@dataclass
class ApiKeySummary:
    active: int
    expired: int
    # Keys that are not revoked and whose end is before the horizon, the
    # expired ones included, the first to expire first.
    expiring: list[ApiKeyExpiry] = field(default_factory=list)


async def api_key_summary(horizon_days: float = API_KEY_SOON_DAYS,
                          now: datetime | None = None) -> ApiKeySummary:
    """Counts of the keys that are not revoked, and the ones somebody must
    act on. The collection is small (one key for each client), so this is
    one find and a loop."""
    now = _now(now)
    horizon = now + timedelta(days=horizon_days)
    summary = ApiKeySummary(active=0, expired=0)
    for key in await list_api_keys():
        expired = key.state(now) == 'expired'
        if expired:
            summary.expired += 1
        else:
            summary.active += 1
        expires_at = aware_utc(key.expires_at)
        if expires_at is not None and expires_at < horizon:
            summary.expiring.append(ApiKeyExpiry(
                key_id=key.key_id, name=key.name,
                expires_at=expires_at, expired=expired,
            ))
    summary.expiring.sort(key=lambda entry: entry.expires_at)
    return summary


def api_key_problems(summary: ApiKeySummary, *,
                     min_days: float | None = None,
                     now: datetime | None = None) -> list[str]:
    """A key that is not revoked must have at least `min_days` left.

    An EXPIRED key is a problem too, on purpose. If only the keys that are
    still active counted, the alert would clear at the moment the key
    expires, which is the moment its client stops working. To end the
    alert, issue a new key and revoke the old one.
    """
    if min_days is None:
        return []
    now = _now(now)
    limit = now + timedelta(days=min_days)
    problems = []
    for entry in summary.expiring:
        if entry.expires_at >= limit:
            continue
        if entry.expired:
            problems.append(
                f'API key {entry.key_id} ({entry.name}) is expired and '
                'not revoked'
            )
        else:
            days = (entry.expires_at - now).total_seconds() / 86400
            problems.append(
                f'API key {entry.key_id} ({entry.name}) expires in '
                f'{days:.1f} day(s) (limit {min_days:g})'
            )
    return problems


# ---------------------------------------------------------------------------
# LDAP backlog
# ---------------------------------------------------------------------------


@dataclass
class LdapBacklog:
    sitename: str
    users: int
    groups: int
    storages: int
    # `ldap.modified_at` of the dirty record that was changed the longest
    # time ago; None when nothing is dirty.
    oldest_modified_at: datetime | None


async def _dirty_tally(model, scope: dict,
                       sitename: str) -> tuple[int, datetime | None]:
    """(count, oldest `ldap.modified_at`) of the `model` records in `scope`
    that the LDAP sync of the site has work for: `LDAPInfo.needs_sync`, as
    a query. A record with no watermark for the site is dirty.

    `model.find(...)`, not the raw collection: for `Group` beanie adds the
    `_class_id` filter, which keeps the access, status and type groups
    out. The sync skips those and never gives them a watermark.

    `$expr` compares two fields of one document, so no index serves it;
    the scope is what limits the read.
    """
    rows = await model.find(
        scope,
        {'ldap.ignore': {'$ne': True}},
        {'$expr': {'$gt': [
            '$ldap.modified_at',
            {'$ifNull': [f'$ldap.synced.{sitename}', datetime(1970, 1, 1)]},
        ]}},
    ).aggregate([
        {'$group': {'_id': None, 'n': {'$sum': 1},
                    'oldest': {'$min': '$ldap.modified_at'}}},
    ]).to_list()
    if not rows:
        return 0, None
    return rows[0]['n'], rows[0]['oldest']


async def ldap_backlog(site: Site) -> LdapBacklog:
    """The records that wait for the LDAP sync of `site`.

    The scope is the scope of `operations.ldap.SyncSiteLDAP`, and it must
    stay the same: a record that the sync never visits never gets a
    watermark, and would count as dirty forever.

    - users: the ones with a `UserSiteInfo` at the site;
    - groups: the ones present at the site (`site_present_group_ids`),
      without the access, status and type groups;
    - storages: the ones of the site with an automount map, in the three
      categories that have a map in LDAP (`SyncSiteAutomounts`).

    Records with `ldap.ignore` are left out, as in the sync. Five reads.

    This is the only place where a record that fails in every sync run
    shows: the sync counts the error, continues, and the task succeeds.
    """
    rows = UserSiteInfo.get_pymongo_collection().find(
        {'site.$id': site.id}, projection={'user': 1, '_id': 0},
    )
    user_ids = {link_target_id(row.get('user')) async for row in rows}
    user_ids.discard(None)
    group_ids = await site_present_group_ids(site)

    users = await _dirty_tally(
        User, {'_id': {'$in': list(user_ids)}}, site.name,
    )
    groups = await _dirty_tally(
        Group, {'_id': {'$in': list(group_ids)}}, site.name,
    )
    storages = await _dirty_tally(
        Storage,
        {'site.$id': site.id,
         'category': {'$in': list(_AUTOMOUNT_CATEGORIES)},
         'automount_map': {'$ne': None}},
        site.name,
    )
    oldest = min(
        (when for _, when in (users, groups, storages) if when is not None),
        default=None,
    )
    return LdapBacklog(
        sitename=site.name,
        users=users[0], groups=groups[0], storages=storages[0],
        oldest_modified_at=aware_utc(oldest),
    )


async def ldap_synced_sites() -> list[Site]:
    """The sites that the daemon runs an LDAP sync for: the ones with a
    `TaskStatus` row of `ldap_sync`. At any other site every record is
    "dirty" (it has no watermark there) and nothing is wrong."""
    names = [row.sitename for row in await list_task_statuses('ldap_sync')]
    if not names:
        return []
    return await Site.find(In(Site.name, names)).sort('+name').to_list()


def ldap_problems(backlog: LdapBacklog, *, max_age: float | None = None,
                  now: datetime | None = None) -> list[str]:
    """The oldest dirty record must not be dirty for longer than
    `max_age` seconds. The age is counted from the last change of the
    record: a record that changes again while it waits looks younger than
    it is, so a limit of a few sync intervals is the useful one."""
    if max_age is None or backlog.oldest_modified_at is None:
        return []
    age = (_now(now) - backlog.oldest_modified_at).total_seconds()
    if age <= max_age:
        return []
    count = backlog.users + backlog.groups + backlog.storages
    return [
        f'{backlog.sitename}: {count} record(s) wait for the LDAP sync, '
        f'the oldest for {int(age)} s (limit {int(max_age)} s)'
    ]
