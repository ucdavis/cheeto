"""Tests for the version, health and status routes of the REST API
(`cheeto/daemon/routes/meta.py`, `routes/status.py`,
`cheeto/queries/daemon_status.py`).

Uses the seeded site and the fixtures of `test_api.py`. The tripwires that
say which routes need no key and which scope `/status` needs are in
`test_api_keys.py`.
"""

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from pymongo.errors import ServerSelectionTimeoutError

from .. import __version__
from ..config import ApiCacheConfig
from ..daemon import deps
from ..daemon.api import create_api
from ..daemon.routes import status as status_routes
from ..daemon.routes.meta import HealthProbe
from ..models.apikey import ApiKey
from ..models.group import AccessGroup, Group
from ..models.group_site_info import GroupSiteInfo
from ..models.hippo import HippoEvent
from ..models.ldap_sync import utcnow_naive
from ..models.storage import Storage, StorageVolume
from ..models.task_status import TaskStatus
from ..models.user import User
from ..operations import CreateApiKey, RevokeApiKey
# The fixtures are used by name; pytest finds them in this namespace.
from .test_api import (  # noqa: F401
    KEY,
    SITE,
    _counter,
    _get,
    _user,
    api,
    beanie_client,
    clean_db,
    seeded,
)


def _client(app, **kwargs) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                             base_url='http://test', **kwargs)


def _ago(**kwargs) -> datetime:
    return datetime.now(timezone.utc) - timedelta(**kwargs)


async def _check(api, path, expect):  # noqa: F811
    """GET a check route. The HTTP code and the `status` field must agree."""
    resp = await api.get(path)
    assert resp.status_code == expect, (path, resp.status_code, resp.text)
    body = resp.json()
    assert body['status'] == {200: 'ok', 503: 'critical'}[expect], path
    assert bool(body['problems']) == (expect == 503), body
    assert resp.headers['cache-control'] == 'no-store'
    return body


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Probe:
    """A database read that the test controls."""

    def __init__(self, error: Exception | None = None):
        self.error = error
        self.calls = 0
        self.gate: asyncio.Event | None = None

    async def __call__(self) -> None:
        self.calls += 1
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error


# ---------------------------------------------------------------------------
# /version and /health: no key
# ---------------------------------------------------------------------------


class TestVersion:

    async def test_version_needs_no_key(self, beanie_client, config, seeded):  # noqa: F811
        async with _client(create_api(config, client=beanie_client)) as client:
            resp = await client.get('/version')
        assert resp.status_code == 200
        assert resp.json() == {'name': 'cheeto', 'version': __version__}

    async def test_schema_has_the_version(self, beanie_client, config):  # noqa: F811
        schema = create_api(config, client=beanie_client).openapi()
        assert schema['info']['version'] == __version__


class TestHealth:

    @pytest.mark.parametrize('prefix', ['', '/cheeto/api/v1'])
    async def test_ok_with_no_key(self, beanie_client, config, seeded,  # noqa: F811
                                  prefix):
        cfg = replace(config, api=replace(config.api, prefix=prefix))
        async with _client(create_api(cfg, client=beanie_client)) as client:
            resp = await client.get(f'{prefix}/health')
        assert resp.status_code == 200
        assert resp.json() == {'status': 'ok'}
        assert resp.headers['cache-control'] == 'no-store'

    async def test_failed_read_is_503_with_no_detail(self, beanie_client,
                                                     config, seeded):  # noqa: F811
        app = create_api(config, client=beanie_client)
        app.state.health = HealthProbe(
            probe=Probe(ServerSelectionTimeoutError('db1.secret.test:27017')),
        )
        async with _client(app) as client:
            resp = await client.get('/health')
        assert resp.status_code == 503
        assert resp.json() == {'status': 'unavailable'}
        assert 'secret' not in resp.text
        assert resp.headers['cache-control'] == 'no-store'

    async def test_read_that_hangs_is_503_after_the_time_limit(
        self, beanie_client, config, seeded,  # noqa: F811
    ):
        probe = Probe()
        probe.gate = asyncio.Event()       # never set: the read hangs
        app = create_api(config, client=beanie_client)
        app.state.health = HealthProbe(probe=probe, timeout=0.05)
        async with _client(app) as client:
            resp = await asyncio.wait_for(client.get('/health'), timeout=5)
        assert resp.status_code == 503
        assert resp.json() == {'status': 'unavailable'}

    async def test_health_is_not_cached(self, beanie_client, config, seeded):  # noqa: F811
        """With the response cache on, a stored `ok` would hide an outage
        for `ttl + stale` seconds."""
        cfg = replace(config, api=replace(config.api, cache=ApiCacheConfig()))
        app = create_api(cfg, client=beanie_client)
        clock = Clock()
        probe = Probe()
        app.state.health = HealthProbe(probe=probe, clock=clock)
        async with _client(app) as client:
            first = await client.get('/health')
            probe.error = RuntimeError('down')
            clock.now += 10                # past the memo of the probe
            second = await client.get('/health')
        assert (first.status_code, second.status_code) == (200, 503)
        assert 'x-cache' not in first.headers
        assert len(app.state.cache) == 0


class TestHealthProbe:

    async def test_concurrent_requests_share_one_read(self):
        probe = Probe()
        probe.gate = asyncio.Event()
        health = HealthProbe(probe=probe)
        waiters = [asyncio.create_task(health.ok()) for _ in range(20)]
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        probe.gate.set()
        assert await asyncio.gather(*waiters) == [True] * 20
        assert probe.calls == 1

    async def test_result_is_used_again_for_the_memo_time(self):
        clock = Clock()
        probe = Probe()
        health = HealthProbe(probe=probe, memo=2.0, clock=clock)
        assert await health.ok() is True
        clock.now += 1.9
        assert await health.ok() is True
        assert probe.calls == 1
        clock.now += 0.2
        assert await health.ok() is True
        assert probe.calls == 2

    async def test_a_failure_is_not_kept_past_the_memo_time(self):
        clock = Clock()
        probe = Probe(RuntimeError('down'))
        health = HealthProbe(probe=probe, memo=2.0, clock=clock)
        assert await health.ok() is False
        assert await health.ok() is False
        assert probe.calls == 1
        probe.error = None
        clock.now += 3
        assert await health.ok() is True

    async def test_cancelled_request_does_not_cancel_the_read(self):
        probe = Probe()
        probe.gate = asyncio.Event()
        health = HealthProbe(probe=probe)
        first = asyncio.create_task(health.ok())
        second = asyncio.create_task(health.ok())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        first.cancel()
        probe.gate.set()
        assert await second is True
        assert probe.calls == 1


# ---------------------------------------------------------------------------
# /status
# ---------------------------------------------------------------------------


class TestStatusOverview:

    async def test_overview(self, api):  # noqa: F811
        resp = await api.get('/status')
        assert resp.status_code == 200
        assert resp.headers['cache-control'] == 'no-store'
        body = resp.json()

        assert body['process']['version'] == __version__
        assert body['process']['uptime_seconds'] >= 0
        # Aware datetimes: the client needs no guess about the zone.
        assert body['process']['started_at'].endswith(('Z', '+00:00'))
        assert body['database']['replica_set'] == 'cheeto'
        assert body['database']['primary'] is True
        assert body['database']['latency_ms'] >= 0
        assert body['database']['server_version']
        assert body['cache'] == {
            'enabled': False, 'ttl': None, 'stale': None,
            'max_entries': None, 'entries': 0, 'in_flight': 0, 'hits': 0,
            'stale_hits': 0, 'misses': 0, 'refresh_errors': 0,
        }
        assert body['api_keys'] == {'active': 0, 'expired': 0,
                                    'expiring': []}
        assert body['hippo']['pending'] == 0
        assert body['hippo']['failed'] == 0
        assert [(t['task'], t['site'], t['state']) for t in body['tasks']] == [
            ('reap', None, 'success'),
        ]
        assert body['tasks'][0]['age_seconds'] >= 0
        assert body['tasks'][0]['last_success_at'].endswith(('Z', '+00:00'))

    async def test_cache_counters_and_no_cache_for_status(
        self, beanie_client, config, seeded,  # noqa: F811
    ):
        cfg = replace(config, api=replace(
            config.api, cache=ApiCacheConfig(ttl=60, stale=600,
                                             max_entries=128),
        ))
        async with _client(create_api(cfg, client=beanie_client),
                           headers=KEY) as client:
            await client.get('/sites')
            await client.get('/sites')
            first = await client.get('/status')
            second = await client.get('/status')
        for resp in (first, second):
            assert resp.status_code == 200
            assert 'x-cache' not in resp.headers
            assert 'etag' not in resp.headers
        cache = second.json()['cache']
        assert cache == {
            'enabled': True, 'ttl': 60, 'stale': 600, 'max_entries': 128,
            'entries': 1, 'in_flight': 0, 'hits': 1, 'stale_hits': 0,
            'misses': 1, 'refresh_errors': 0,
        }

    async def test_schema_shows_the_503_of_each_check(self, beanie_client,
                                                      config):  # noqa: F811
        """A generated client must know that a check can answer 503 with
        the body of the 200."""
        paths = create_api(config, client=beanie_client).openapi()['paths']
        for path in ('/status/tasks/{task}', '/status/hippo',
                     '/status/api-keys', '/status/ldap', '/health'):
            responses = paths[path]['get']['responses']
            assert (responses['503']['content']['application/json']['schema']
                    == responses['200']['content']['application/json']['schema']
                    ), path
        for path in ('/status', '/status/tasks', '/version'):
            assert '503' not in paths[path]['get']['responses'], path

    async def test_task_list(self, api):  # noqa: F811
        await TaskStatus(task='ldap_sync', sitename=SITE,
                         state='running', started_at=_ago(seconds=5)).insert()
        rows = await _get(api, '/status/tasks')
        assert [(r['task'], r['site'], r['state']) for r in rows] == [
            ('ldap_sync', SITE, 'running'), ('reap', None, 'success'),
        ]
        assert rows[0]['age_seconds'] is None      # it never succeeded


class TestStatusWhenTheDatabaseIsDown:
    """A status route is called when something is wrong. It must answer
    fast and say why, not wait for the driver and return a 500."""

    DOWN = {'status': 'critical', 'problems': ['database unavailable']}

    async def test_driver_error_is_503(self, api, monkeypatch):  # noqa: F811
        async def broken(*args, **kwargs):
            raise ServerSelectionTimeoutError('db1.secret.test:27017')

        monkeypatch.setattr(status_routes, 'list_task_statuses', broken)
        for path in ('/status', '/status/tasks', '/status/tasks/reap'):
            resp = await api.get(path)
            assert resp.status_code == 503, path
            assert resp.json() == self.DOWN
            assert resp.headers['cache-control'] == 'no-store'

    async def test_read_that_hangs_is_503_after_the_time_limit(
        self, api, monkeypatch,  # noqa: F811
    ):
        async def hang(*args, **kwargs):
            await asyncio.sleep(60)

        monkeypatch.setattr(status_routes, 'list_task_statuses', hang)
        monkeypatch.setattr(deps, 'STATUS_TIME_LIMIT', 0.05)
        resp = await asyncio.wait_for(api.get('/status/tasks'), timeout=5)
        assert resp.status_code == 503
        assert resp.json() == self.DOWN

    async def test_key_lookup_that_hangs_is_503(self, api, beanie_client,  # noqa: F811
                                                monkeypatch):
        _, token = await CreateApiKey.run(beanie_client, None, name='icinga',
                                          scopes=['status'])

        async def hang(key_id):
            await asyncio.sleep(60)

        monkeypatch.setattr(deps, 'find_api_key', hang)
        monkeypatch.setattr(deps, 'STATUS_TIME_LIMIT', 0.05)
        resp = await asyncio.wait_for(
            api.get('/status/tasks', headers={'X-API-Key': token}), timeout=5,
        )
        assert resp.status_code == 503
        assert resp.json() == self.DOWN

    async def test_refusals_are_not_changed(self, api, beanie_client):  # noqa: F811
        """The wrapper must pass a 401, a 403 and a 404 through."""
        _, token = await CreateApiKey.run(beanie_client, None, name='other',
                                          scopes=['users'])
        assert (await api.get('/status', headers={'X-API-Key': 'wrong'})
                ).status_code == 401
        assert (await api.get('/status', headers={'X-API-Key': token})
                ).status_code == 403
        assert (await api.get('/status/tasks/nope')).status_code == 404


# ---------------------------------------------------------------------------
# /status/tasks/{task}
# ---------------------------------------------------------------------------


async def _set_task(task, sitename='', **fields):
    await TaskStatus.get_pymongo_collection().update_one(
        {'task': task, 'sitename': sitename}, {'$set': fields}, upsert=True,
    )


class TestTaskCheck:

    async def test_unknown_task_is_404(self, api):  # noqa: F811
        assert (await api.get('/status/tasks/nope')).status_code == 404

    async def test_site_for_a_task_with_no_site_is_422(self, api):  # noqa: F811
        resp = await api.get(f'/status/tasks/reap?site={SITE}')
        assert resp.status_code == 422

    async def test_negative_limit_is_422(self, api):  # noqa: F811
        resp = await api.get('/status/tasks/reap?max_age=-1')
        assert resp.status_code == 422

    async def test_max_age(self, api):  # noqa: F811
        body = await _check(api, '/status/tasks/reap?max_age=3600', 200)
        assert [t['task'] for t in body['tasks']] == ['reap']

        await _set_task('reap', last_success_at=_ago(hours=2))
        body = await _check(api, '/status/tasks/reap?max_age=3600', 503)
        assert 'reap: the last success was' in body['problems'][0]
        assert '(limit 3600 s)' in body['problems'][0]
        assert 7190 < body['tasks'][0]['age_seconds'] < 7300
        # No limit sent: the age is not judged.
        await _check(api, '/status/tasks/reap', 200)
        await _check(api, '/status/tasks/reap?max_age=86400', 200)

    async def test_a_task_with_no_record_is_critical(self, api):  # noqa: F811
        for path in ('/status/tasks/iam_sync',
                     '/status/tasks/iam_sync?max_age=3600',
                     f'/status/tasks/ldap_sync?site={SITE}',
                     '/status/tasks/ldap_sync'):
            body = await _check(api, path, 503)
            assert body['tasks'] == []
            assert body['problems'][0].endswith('no run is recorded'), path

    async def test_a_task_that_never_succeeded(self, api):  # noqa: F811
        await _set_task('iam_sync', state='running',
                        started_at=_ago(seconds=3), consecutive_failures=0)
        # The first run is in progress: not a failure.
        await _check(api, '/status/tasks/iam_sync', 200)
        body = await _check(api, '/status/tasks/iam_sync?max_age=60', 503)
        assert body['problems'] == [
            'iam_sync: no successful run is recorded',
        ]

    async def test_last_run_failed(self, api):  # noqa: F811
        await _set_task(
            'reap', state='failure', consecutive_failures=2,
            last_failure_at=_ago(seconds=30), error_type='ErrorReturnCode_1',
            error='RAN: /usr/bin/secret --password hunter2',
        )
        resp = await api.get('/status/tasks/reap')
        assert resp.status_code == 503
        body = resp.json()
        assert body['problems'] == [
            'reap: the last 2 run(s) failed (ErrorReturnCode_1)',
        ]
        assert body['tasks'][0]['error_type'] == 'ErrorReturnCode_1'
        assert body['tasks'][0]['consecutive_failures'] == 2
        # The text of the error is for the worker log only.
        for path in ('/status/tasks/reap', '/status/tasks', '/status'):
            text = (await api.get(path)).text
            assert 'hunter2' not in text, path
            assert '/usr/bin/secret' not in text, path
        # A recent success is enough for the age check: one bad run
        # between two good ones is no alert.
        await _check(api, '/status/tasks/reap?max_age=3600', 200)

    async def test_a_new_start_does_not_hide_the_failure(self, api):  # noqa: F811
        """The start of a run sets the state to `running`. The verdict
        comes from the count of failures, which the start leaves alone."""
        await _set_task('reap', state='running', consecutive_failures=1,
                        error_type='ValueError')
        await _check(api, '/status/tasks/reap', 503)

    async def test_per_site_task(self, api):  # noqa: F811
        now = datetime.now(timezone.utc)
        await _set_task('slurm_sync', 'good', state='success',
                        last_success_at=now, consecutive_failures=0)
        await _set_task('slurm_sync', 'late', state='success',
                        last_success_at=_ago(hours=5), consecutive_failures=0)

        await _check(api, '/status/tasks/slurm_sync?site=good&max_age=600',
                     200)
        body = await _check(
            api, '/status/tasks/slurm_sync?site=late&max_age=600', 503,
        )
        assert body['problems'][0].startswith('slurm_sync late: ')
        # No site: every recorded site is checked, and one bad site is
        # enough.
        body = await _check(api, '/status/tasks/slurm_sync?max_age=600', 503)
        assert [t['site'] for t in body['tasks']] == ['good', 'late']
        assert len(body['problems']) == 1
        # A site where the task never ran is seen only when it is named.
        await _check(api, '/status/tasks/slurm_sync?site=never&max_age=600',
                     503)


# ---------------------------------------------------------------------------
# /status/hippo
# ---------------------------------------------------------------------------


async def _event(hippo_id, status, site=None, **fields):
    event = HippoEvent(
        hippo_id=hippo_id, hippo_endpoint='https://hippo.test',
        action='CreateAccount', status=status, site=site, **fields,
    )
    await event.insert()
    return event


class TestHippoCheck:

    async def _seed(self, site):
        await _event(1, 'Complete', site, completed_at=_ago(minutes=5))
        await _event(2, 'Pending', site, n_tries=2,
                     first_seen_at=_ago(hours=2),
                     last_error='Traceback: TRACEBACK-SECRET')
        await _event(3, 'Pending', site, first_seen_at=_ago(minutes=1))
        await _event(4, 'Failed', site, n_tries=3,
                     completed_at=_ago(hours=1),
                     last_error='Traceback: TRACEBACK-SECRET',
                     raw={'key': 'RAW-SECRET'})
        await _event(5, 'Failed', None, cluster='gonecluster', n_tries=3,
                     completed_at=_ago(days=3))

    async def test_counts_and_limits(self, api, seeded):  # noqa: F811
        await self._seed(seeded)
        resp = await api.get('/status/hippo')
        assert resp.status_code == 200
        body = resp.json()
        assert body['status'] == 'ok'
        assert body['pending'] == 2
        assert 7190 < body['oldest_pending_seconds'] < 7300
        assert body['failed'] == 1             # only the one in the window
        assert body['failed_window'] == 86400
        assert [(f['hippo_id'], f['site'], f['n_tries'])
                for f in body['failures']] == [(4, SITE, 3)]
        assert 'SECRET' not in resp.text

        await _check(api, '/status/hippo?max_failed=1', 200)
        body = await _check(api, '/status/hippo?max_failed=0', 503)
        assert body['problems'] == [
            '1 HiPPO event(s) failed in the last 86400 s (limit 0)',
        ]
        await _check(api, '/status/hippo?max_pending_age=86400', 200)
        body = await _check(api, '/status/hippo?max_pending_age=600', 503)
        assert body['problems'][0].startswith('a HiPPO event is pending for')
        body = await _check(
            api, '/status/hippo?max_failed=0&max_pending_age=600', 503,
        )
        assert len(body['problems']) == 2

    async def test_window(self, api, seeded):  # noqa: F811
        await self._seed(seeded)
        week = 7 * 86400
        body = await _check(
            api, f'/status/hippo?failed_window={week}&max_failed=1', 503,
        )
        assert body['failed'] == 2
        # Most recent first; an event with no site shows its cluster name.
        assert [(f['hippo_id'], f['site']) for f in body['failures']] == [
            (4, SITE), (5, 'gonecluster'),
        ]
        body = await _check(api, '/status/hippo?failed_window=60&max_failed=0',
                            200)
        assert body['failed'] == 0

    async def test_a_later_save_does_not_move_an_old_failure_into_the_window(
        self, api, seeded,  # noqa: F811
    ):
        """`DeleteUser` and `DeleteGroup` save the events of the record,
        which moves `updated_at`. The window is on `completed_at`."""
        old = await _event(9, 'Failed', seeded, completed_at=_ago(days=30))
        old.target_username = None
        await old.save()
        assert (await HippoEvent.get(old.id)).updated_at > utcnow_naive() \
            - timedelta(minutes=1)
        body = await _check(api, '/status/hippo?max_failed=0', 200)
        assert body['failed'] == 0

    async def test_empty_queue(self, api):  # noqa: F811
        body = await _check(
            api, '/status/hippo?max_failed=0&max_pending_age=0', 200,
        )
        assert body['pending'] == 0
        assert body['oldest_pending_at'] is None


# ---------------------------------------------------------------------------
# /status/api-keys
# ---------------------------------------------------------------------------


class TestApiKeyCheck:

    async def _seed(self, client):
        """Four keys: no end, 5 days left, expired, expired and revoked."""
        forever, _ = await CreateApiKey.run(
            client, None, name='forever', scopes=['users'],
        )
        soon, _ = await CreateApiKey.run(
            client, None, name='puppet', scopes=['puppet'],
            expires_at=datetime.now(timezone.utc) + timedelta(days=5),
        )
        expired, _ = await CreateApiKey.run(
            client, None, name='forgotten', scopes=['slurm'],
            expires_at=datetime.now(timezone.utc) + timedelta(days=1),
        )
        gone, _ = await CreateApiKey.run(
            client, None, name='gone', scopes=['slurm'],
            expires_at=datetime.now(timezone.utc) + timedelta(days=1),
        )
        for key in (expired, gone):
            await ApiKey.find_one(ApiKey.key_id == key.key_id).update(
                {'$set': {'expires_at': _ago(days=2)}},
            )
        await RevokeApiKey.run(client, None, key_id=gone.key_id)
        return forever, soon, expired, gone

    async def test_summary_and_limits(self, api, beanie_client):  # noqa: F811
        forever, soon, expired, gone = await self._seed(beanie_client)
        resp = await api.get('/status/api-keys')
        assert resp.status_code == 200
        body = resp.json()
        assert (body['active'], body['expired']) == (2, 1)
        assert [(k['key_id'], k['name'], k['expired'])
                for k in body['expiring']] == [
            (expired.key_id, 'forgotten', True),
            (soon.key_id, 'puppet', False),
        ]
        assert body['expiring'][0]['days_left'] < 0
        assert 4.9 < body['expiring'][1]['days_left'] <= 5
        # Nothing that is a secret, and nothing about what a key can read.
        for key in (forever, soon, expired, gone):
            assert key.secret_hash not in resp.text
        assert 'scopes' not in resp.text
        assert gone.key_id not in resp.text

        body = await _check(api, '/status/api-keys?min_days=3', 503)
        assert body['problems'] == [
            f'API key {expired.key_id} (forgotten) is expired and not '
            'revoked',
        ]
        body = await _check(api, '/status/api-keys?min_days=14', 503)
        assert len(body['problems']) == 2
        assert body['problems'][1].startswith(
            f'API key {soon.key_id} (puppet) expires in ',
        )

    async def test_revoke_ends_the_alert(self, api, beanie_client):  # noqa: F811
        """An expired key stays a problem: if it stopped being one when it
        expired, the alert would clear when the client breaks."""
        _, _, expired, _ = await self._seed(beanie_client)
        await _check(api, '/status/api-keys?min_days=0', 503)
        await RevokeApiKey.run(beanie_client, None, key_id=expired.key_id)
        await _check(api, '/status/api-keys?min_days=0', 200)
        await _check(api, '/status/api-keys?min_days=3', 200)

    async def test_horizon_follows_min_days(self, api, beanie_client):  # noqa: F811
        far, _ = await CreateApiKey.run(
            beanie_client, None, name='far', scopes=['users'],
            expires_at=datetime.now(timezone.utc) + timedelta(days=45),
        )
        body = await _check(api, '/status/api-keys', 200)
        assert body['expiring'] == []          # past the 30 days
        body = await _check(api, '/status/api-keys?min_days=60', 503)
        assert [k['key_id'] for k in body['expiring']] == [far.key_id]


# ---------------------------------------------------------------------------
# /status/ldap
# ---------------------------------------------------------------------------


async def _mark_synced(model, sitename, **filters):
    """What the LDAP sync does after a record is written: the watermark
    of the site becomes the `modified_at` of the record."""
    coll = model.get_pymongo_collection()
    async for row in coll.find(filters, {'ldap.modified_at': 1}):
        await coll.update_one(
            {'_id': row['_id']},
            {'$set': {f'ldap.synced.{sitename}': row['ldap']['modified_at']}},
        )


async def _sync_everything(sitename):
    for model in (User, Group, Storage):
        await _mark_synced(model, sitename)


class TestLdapCheck:

    PATH = f'/status/ldap?site={SITE}'

    async def _site(self, api):  # noqa: F811
        body = await _get(api, self.PATH)
        (site,) = body['sites']
        return site

    async def test_nothing_was_synced_yet(self, api):  # noqa: F811
        """The seeded site: 4 users with a UserSiteInfo (not `pi`), 4
        groups with a GroupSiteInfo (not `offsite`), 3 automount storages.
        No record has a watermark."""
        site = await self._site(api)
        assert (site['site'], site['users'], site['groups'],
                site['storages']) == (SITE, 4, 4, 3)
        assert 0 <= site['oldest_seconds'] < 300
        assert site['oldest_modified_at'].endswith(('Z', '+00:00'))

    async def test_all_synced(self, api):  # noqa: F811
        await _sync_everything(SITE)
        site = await self._site(api)
        assert (site['users'], site['groups'], site['storages']) == (0, 0, 0)
        assert site['oldest_modified_at'] is None
        assert site['oldest_seconds'] is None
        await _check(api, self.PATH + '&max_age=0', 200)

    async def test_a_record_that_waits_too_long(self, api):  # noqa: F811
        await _sync_everything(SITE)
        # Synced 4 hours ago, changed 3 hours ago, and not synced since.
        await User.get_pymongo_collection().update_one(
            {'name': 'bob'},
            {'$set': {
                f'ldap.synced.{SITE}': utcnow_naive() - timedelta(hours=4),
                'ldap.modified_at': utcnow_naive() - timedelta(hours=3),
            }},
        )
        await _check(api, self.PATH + '&max_age=86400', 200)
        body = await _check(api, self.PATH + '&max_age=3600', 503)
        assert body['sites'][0]['users'] == 1
        assert 10790 < body['sites'][0]['oldest_seconds'] < 10900
        assert body['problems'][0].startswith(
            f'{SITE}: 1 record(s) wait for the LDAP sync, the oldest for ',
        )
        assert body['problems'][0].endswith('(limit 3600 s)')

    async def test_watermark_of_another_site_does_not_count(self, api):  # noqa: F811
        await _sync_everything('othersite')
        site = await self._site(api)
        assert (site['users'], site['groups'], site['storages']) == (4, 4, 3)

    async def test_scope_is_the_scope_of_the_sync(self, api, seeded):  # noqa: F811
        """A record that the sync never visits never gets a watermark. If
        it counted, the check would be critical forever."""
        await _sync_everything(SITE)
        # Dirty again, all of them...
        late = utcnow_naive() + timedelta(seconds=1)
        for model in (User, Group, Storage):
            await model.get_pymongo_collection().update_many(
                {}, {'$set': {'ldap.modified_at': late}},
            )
        site = await self._site(api)
        assert (site['users'], site['groups'], site['storages']) == (4, 4, 3)

        # ...and the same count with records that are outside the scope:
        # an ignored user, an access group with a GroupSiteInfo, a storage
        # with no automount map, a user and a group that are not at the
        # site.
        await User.get_pymongo_collection().update_one(
            {'name': 'dave'}, {'$set': {'ldap.ignore': True}},
        )
        access = await AccessGroup.find_one()
        await GroupSiteInfo(group=access, site=seeded).insert()
        volume = await StorageVolume.find_one(StorageVolume.name == 'nas1')
        lab = await Group.find_one(Group.name == 'lab')
        pi = await User.find_one(User.name == 'pi')
        await Storage(name='scratch', site=seeded, category='group',
                      owner=pi, group=lab, volume=volume,
                      subpath='scratch').insert()
        site = await self._site(api)
        assert (site['users'], site['groups'], site['storages']) == (3, 4, 3)

    async def test_without_a_site_only_synced_sites_are_checked(self, api):  # noqa: F811
        """`othersite` has no LDAP sync: all its records are "dirty" and
        nothing is wrong there."""
        body = await _check(api, '/status/ldap?max_age=0', 200)
        assert body['sites'] == []

        await TaskStatus(task='ldap_sync', sitename=SITE).insert()
        await TaskStatus(task='slurm_sync', sitename='othersite').insert()
        body = await _check(api, '/status/ldap', 200)
        assert [s['site'] for s in body['sites']] == [SITE]
        await _check(api, '/status/ldap?max_age=0', 503)

    async def test_site_names(self, api):  # noqa: F811
        assert (await api.get('/status/ldap?site=nope')).status_code == 404
        by_alias = await _get(api, '/status/ldap?site=apis')
        assert by_alias['sites'][0]['site'] == SITE

    async def test_fixed_query_count(self, api, seeded):  # noqa: F811
        """The reads do not grow with the number of users at the site."""
        async def reads() -> int:
            _counter.count = 0
            _counter.active = True
            try:
                await _get(api, self.PATH)
            finally:
                _counter.active = False
            return _counter.count

        before = await reads()
        for n in range(5):
            await _user(f'extra{n}', 74000 + n, seeded)
        assert (await self._site(api))['users'] == 9
        assert await reads() == before
        # The site, then five reads (`queries.daemon_status.ldap_backlog`).
        assert before <= 6
