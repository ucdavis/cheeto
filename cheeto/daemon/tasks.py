#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# (c) Camille Scott, 2026
# (c) The Regents of the University of California, Davis, 2026
# File   : daemon/tasks.py
# License: Modified BSD
# Author : Camille Scott <cswel@ucdavis.edu>
# Date   : 10.06.2026

import asyncio
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from celery import current_task
from celery.exceptions import SoftTimeLimitExceeded
from pymongo import AsyncMongoClient

from .app import app, daemon_config
from ..config import Config
from ..constants import TASK_SPECS
from ..db import connect_beanie
from ..hippo import email_notifier
from ..iam_async import AsyncIAMAPI
from ..ldap_async import AsyncLDAPManager
from ..models import User
from ..models.task_status import TASK_ERROR_MAX, TaskStatus
from ..operations.hippo import HippoEventProcessor
from ..operations.iam import ReapOffboardedUsers, SyncAllUsersIAM
from ..operations.ldap import SyncSiteLDAP
from ..operations.puppet import SyncOldPuppet
from ..operations.site import ExportSympaEmails
from ..operations.slurm import SyncSlurm

logger = logging.getLogger(__name__)


class TaskIncomplete(RuntimeError):
    """A task body ran to its end, but a part of the work did not happen
    (the op caught the error and put it in its result). Raised so that the
    task is a FAILURE for celery and for `TaskStatus`."""


async def _record_status(task: str, sitename: str, update: dict) -> None:
    """Write to the `TaskStatus` row of (task, sitename). Best effort: a
    status write must never fail a task, and never replace the error of the
    task with its own."""
    try:
        await TaskStatus.get_pymongo_collection().update_one(
            {'task': task, 'sitename': sitename}, update, upsert=True,
        )
    except SoftTimeLimitExceeded:
        # The time limit of the TASK, delivered while this write ran. Not
        # an error of the write.
        raise
    except Exception:
        logger.warning('could not record the status of task %s %s',
                       task, sitename, exc_info=True)


async def _record_start(task: str, sitename: str,
                        worker: str | None, task_id: str | None) -> None:
    await _record_status(task, sitename, {
        '$set': {
            'state': 'running',
            'started_at': datetime.now(timezone.utc),
            'worker': worker,
            'task_id': task_id,
        },
        '$setOnInsert': {'consecutive_failures': 0},
    })


async def _record_end(task: str, sitename: str, started: float,
                      error: BaseException | None) -> None:
    """`started` is a `time.monotonic()` value. `consecutive_failures`
    is the result of the last finished run: the next start sets the state
    to `running`, and that count is what stays."""
    now = datetime.now(timezone.utc)
    fields = {
        'finished_at': now,
        'duration': round(time.monotonic() - started, 3),
    }
    if error is None:
        await _record_status(task, sitename, {'$set': {
            **fields,
            'state': 'success',
            'last_success_at': now,
            'consecutive_failures': 0,
            'error_type': None,
            'error': None,
        }})
        return
    await _record_status(task, sitename, {
        '$set': {
            **fields,
            'state': 'failure',
            'last_failure_at': now,
            'error_type': type(error).__name__,
            # A CancelledError has no text.
            'error': (str(error) or type(error).__name__)[:TASK_ERROR_MAX],
        },
        '$inc': {'consecutive_failures': 1},
    })


def run_op(task: str, coro_fn, *args):
    """Bridge an async op body into a sync celery task: run it in a fresh
    event loop with a fresh loop-bound beanie client (AsyncMongoClient must
    be created on the loop it is used from — never share one across task
    runs), resolving the daemon author user first.

    `task` is the key of the task in `TASK_SPECS`. The start and the end of
    the run go to its `TaskStatus` row, which the `/status` routes of the
    API read. A run that cannot connect to MongoDB records nothing; the age
    of the last success is the signal for that."""
    sitename = str(args[0]) if TASK_SPECS[task][1] else ''
    # Thread-local, so read it here and not on the new event loop. None
    # outside celery (a direct call in a test).
    request = current_task.request if current_task else None
    worker = getattr(request, 'hostname', None)
    task_id = getattr(request, 'id', None)

    async def _runner():
        config = daemon_config()
        client = await connect_beanie(config.mongo, quiet=True)
        try:
            author = await User.find_one(User.name == config.daemon.author)
            if author is None:
                logger.warning(
                    f'daemon author {config.daemon.author!r} not found; '
                    'History entries will have author=None'
                )
            started = time.monotonic()
            await _record_start(task, sitename, worker, task_id)
            try:
                result = await coro_fn(config, client, author, *args)
            except (Exception, asyncio.CancelledError) as error:
                # CancelledError: the soft time limit is raised by a signal
                # handler, most often while the loop waits for I/O. It then
                # leaves `asyncio.run`, which cancels this coroutine and
                # waits for it, so the write below still runs.
                await _record_end(task, sitename, started, error)
                raise
            await _record_end(task, sitename, started, None)
            return result
        finally:
            await client.close()
    return asyncio.run(_runner())


async def _hippo_process(config: Config,
                         client: AsyncMongoClient,
                         author: User | None) -> None:
    tcfg = config.daemon.tasks.hippo
    # The IAM client makes no request unless a CreateAccount event arrives
    # without a Mothra ID.
    async with AsyncIAMAPI(config.ucdiam) as iam_api:
        processor = HippoEventProcessor(client, config.hippo, author=author,
                                        iam_api=iam_api)
        await processor.process(post_back=tcfg.post_back)


async def _iam_sync(config: Config,
                    client: AsyncMongoClient,
                    author: User | None) -> dict[str, int]:
    tcfg = config.daemon.tasks.iam_sync
    async with AsyncIAMAPI(config.ucdiam) as iam_api:
        with email_notifier(config.hippo, db=client, author=author,
                            enabled=tcfg.notify) as notify:
            return await SyncAllUsersIAM.run(
                client, author,
                iam_api=iam_api,
                grace_days=config.ucdiam.grace_days,
                expiry_offset_days=config.ucdiam.expiry_offset_days,
                types=tcfg.types,
                max_users=tcfg.max_users,
                concurrency=tcfg.concurrency,
                notifier=notify,
            )


async def _reap(config: Config,
                client: AsyncMongoClient,
                author: User | None) -> list[str]:
    # reap may be enqueued without a configured task block; only notify when
    # the task is configured and opts in.
    tcfg = config.daemon.tasks.reap
    notify_enabled = tcfg.notify if tcfg is not None else False
    with email_notifier(config.hippo, db=client, author=author,
                        enabled=notify_enabled) as notify:
        return await ReapOffboardedUsers.run(client, author, notifier=notify)


async def _ldap_sync(config: Config,
                     client: AsyncMongoClient,
                     author: User | None,
                     sitename: str) -> dict:
    tcfg = config.daemon.tasks.ldap_sync
    async with AsyncLDAPManager(config.ldap, sitename=sitename) as ldap:
        result = await SyncSiteLDAP.run(
            client, author,
            sitename=sitename,
            ldap=ldap,
            force=tcfg.force,
            full=tcfg.full,
            concurrency=tcfg.concurrency,
            prune=tcfg.prune,
            max_deletions=tcfg.max_deletions,
        )
    _raise_if_ldap_sync_incomplete(sitename, result)
    return result


def _raise_if_ldap_sync_incomplete(sitename: str, result: dict) -> None:
    """`SyncSiteLDAP` catches the errors of its automount and prune steps
    and returns them in its result, so that one step cannot stop the
    others. The op and its `History` row are complete at this point; the
    TASK must still fail, or nothing tells an operator that a prune went
    over `max_deletions`. The per-record errors of users and groups are
    not checked here: those records stay dirty, and `/status/ldap` shows
    them."""
    problems = []
    pruned = result.get('pruned') or {}
    if pruned.get('aborted'):
        would_delete = pruned.get('would_delete') or {}
        count = sum(len(names) for names in would_delete.values())
        problems.append(
            f'the prune was aborted: it would delete {count} entries, '
            'more than max_deletions'
        )
    if 'error' in pruned:
        problems.append(f'the prune failed: {pruned["error"]}')
    automounts = result.get('automounts') or {}
    if 'error' in automounts:
        problems.append(f'the automount sync failed: {automounts["error"]}')
    if problems:
        raise TaskIncomplete(f'ldap_sync {sitename}: ' + '; '.join(problems))


async def _slurm_sync(config: Config,
                      client: AsyncMongoClient,
                      author: User | None,
                      sitename: str) -> dict:
    tcfg = config.daemon.tasks.slurm_sync
    return await SyncSlurm.run(
        client, author,
        sitename=sitename,
        sudo=tcfg.sudo,
        apply=tcfg.apply,
        concurrency=tcfg.concurrency,
        max_deletions=tcfg.max_deletions,
    )


async def _sympa_export(config: Config,
                        client: AsyncMongoClient,
                        author: User | None,
                        sitename: str) -> dict:
    tcfg = config.daemon.tasks.sympa
    text = await ExportSympaEmails.run(client, author,
                                       sitename=sitename,
                                       ignore=tcfg.ignore)
    outdir = Path(tcfg.output_dir)
    outdir.mkdir(parents=True, exist_ok=True)
    target = outdir / f'{sitename}.txt'
    tmp = outdir / f'.{sitename}.txt.tmp'
    tmp.write_text(text)
    os.replace(tmp, target)  # atomic: consumers never see a partial list
    return {'path': str(target),
            'emails': len(text.splitlines())}


async def _puppet_sync(config: Config,
                       client: AsyncMongoClient,
                       author: User | None,
                       sitename: str) -> dict:
    tcfg = config.daemon.tasks.puppet_sync
    return await SyncOldPuppet.run(
        client, author,
        sitename=sitename,
        repo=Path(tcfg.repo),
        base_branch=tcfg.base_branch,
        push=tcfg.push,
        write_keys=tcfg.write_keys,
        delete_branch=tcfg.delete_branch,
    )


# Explicit names so beat entries and queue routing are stable strings.
# The first argument of `run_op` is the key of the task in `TASK_SPECS`
# (a test compares the two).
#
# A sync whose deletion count exceeded max_deletions is a task FAILURE, in
# the mongodb result backend and in `TaskStatus`; that is the alerting
# signal. `SlurmSyncAborted` propagates from the op. The LDAP prune abort
# is caught by `SyncSiteLDAP`, so `_ldap_sync` raises `TaskIncomplete`.

@app.task(name='cheeto.hippo_process')
def hippo_process():
    return run_op('hippo_process', _hippo_process)


@app.task(name='cheeto.iam_sync')
def iam_sync():
    return run_op('iam_sync', _iam_sync)


@app.task(name='cheeto.reap')
def reap():
    return run_op('reap', _reap)


@app.task(name='cheeto.ldap_sync')
def ldap_sync(sitename: str):
    return run_op('ldap_sync', _ldap_sync, sitename)


@app.task(name='cheeto.slurm_sync')
def slurm_sync(sitename: str):
    return run_op('slurm_sync', _slurm_sync, sitename)


@app.task(name='cheeto.sympa_export')
def sympa_export(sitename: str):
    return run_op('sympa_export', _sympa_export, sitename)


@app.task(name='cheeto.puppet_sync')
def puppet_sync(sitename: str):
    return run_op('puppet_sync', _puppet_sync, sitename)
