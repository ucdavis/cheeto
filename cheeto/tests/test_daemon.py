"""Tests for the cheeto daemon: config blocks, celery app and beat-schedule
construction, task body coroutines, and the FastAPI service.

Requires the session-scoped start_mongodb fixture from conftest.py. No
RabbitMQ is needed: celery wiring is exercised with task_always_eager, and
the task bodies are tested as plain coroutines against the test mongo.
"""

from dataclasses import replace
from datetime import datetime
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from beanie import init_beanie
from celery.schedules import crontab
from pymongo import AsyncMongoClient

import ssl

from ..config import BrokerSSLConfig, DaemonConfig, MongoConfig, get_config
from ..daemon.api import create_api
from ..daemon.app import (
    app,
    broker_use_ssl,
    configure_celery_app,
    daemon_config,
    mongo_result_backend,
)
from ..daemon.schedule import (
    build_beat_schedule,
    build_enqueue_entries,
    parse_schedule,
)
from ..daemon.tasks import _puppet_sync, _reap, _slurm_sync, _sympa_export
from ..models import ALL_MODELS
from ..models.history import History
from ..models.site import Site
from ..models.user import SshKey, User
from ..models.user_site_info import UserSiteInfo
from ..operations.iam import ReapOffboardedUsers
from ..operations.site import ExportRootSSHKeys, ExportSympaEmails
from ..queries.user import root_ssh_keys
from ..yaml import dumps as dumps_yaml, parse_yaml
from .conftest import (
    MONGODB_PORT,
    access_links,
    seed_access_status_groups,
    status_link,
)

BEANIE_TEST_DB = 'cheeto_daemon_test'


@pytest_asyncio.fixture(scope='session', loop_scope='session')
async def beanie_client(start_mongodb):
    client = AsyncMongoClient(f'127.0.0.1:{MONGODB_PORT}')
    await init_beanie(
        database=client[BEANIE_TEST_DB],
        document_models=ALL_MODELS,
    )
    yield client
    await client.close()


# NOT autouse (unlike test_beanie.py): this module mixes async DB tests with
# sync config/schedule tests that must not require the event-loop fixtures.
@pytest_asyncio.fixture(loop_scope='session')
async def clean_db(beanie_client):
    # Re-init first: the eager-mode celery test runs run_op, whose
    # connect_beanie rebinds beanie's global document state to a throwaway
    # client on its own asyncio.run loop. Rebinding back to the session
    # client here keeps the DB tests order-independent.
    await init_beanie(
        database=beanie_client[BEANIE_TEST_DB],
        document_models=ALL_MODELS,
    )
    for model in ALL_MODELS:
        await model.find_all().delete()
    await History.find_all().delete()
    await seed_access_status_groups()


# ---------------------------------------------------------------------------
# Config parsing
# ---------------------------------------------------------------------------


class TestDaemonConfig:

    def test_daemon_section_parses(self, config):
        d = config.daemon
        assert d is not None
        assert d.broker_url.startswith('amqp://')
        assert d.sites == ['test-site']
        assert d.author == 'cheeto-daemon'
        assert d.broker_use_ssl is None   # absent by default

    def test_broker_use_ssl_parses(self):
        d = DaemonConfig.Schema().load({
            'broker_url': 'amqps://u:p@host:5671//',
            'sites': ['farm'],
            'broker_use_ssl': {'ca_file': '/ca.pem', 'cert_reqs': 'required'},
        })
        assert d.broker_use_ssl is not None
        assert d.broker_use_ssl.ca_file == '/ca.pem'
        assert d.broker_use_ssl.cert_reqs == 'required'
        assert d.broker_use_ssl.cert_file is None   # mutual-TLS fields optional

    def test_schedule_types(self, config):
        tasks = config.daemon.tasks
        assert tasks.hippo.schedule == 300          # int stays int
        assert tasks.iam_sync.schedule == '0 2 * * *'  # crontab stays str
        assert tasks.iam_sync.concurrency == 2
        assert tasks.slurm_sync.max_deletions == 10

    def test_negative_max_deletions_means_no_cap(self):
        # The ops normalize the config value, so -1 reaches them as-is.
        from ..operations.base import normalize_max_deletions
        assert normalize_max_deletions(None) is None
        assert normalize_max_deletions(0) == 0
        assert normalize_max_deletions(50) == 50
        assert normalize_max_deletions(-1) is None

    def test_absent_tasks_disabled(self, config):
        assert config.daemon.tasks.ldap_sync is None
        assert config.daemon.tasks.reap is None

    def test_iam_sync_notify_defaults_true(self, config):
        # Not set in the test config, so this comes from the dataclass default.
        assert config.daemon.tasks.iam_sync.notify is True

    def test_reap_task_notify_default_true(self):
        # reap is absent from the test config; verify the dataclass default
        # that the daemon body relies on.
        from ..config import ReapTaskConfig
        assert ReapTaskConfig().notify is True

    def test_puppet_sync_config_parses(self, config):
        tcfg = config.daemon.tasks.puppet_sync
        assert tcfg.repo == '/tmp/cheeto-test-puppet'
        assert tcfg.schedule == 1800
        assert tcfg.base_branch == 'main'
        assert tcfg.push is True
        assert tcfg.write_keys is True
        assert tcfg.delete_branch is True

    def test_api_section_parses(self, config):
        assert config.api is not None
        assert config.api.port == 8810
        assert config.api.api_key == 'test-api-key'
        assert config.api.prefix == ''  # defaults when absent from config

    def test_config_without_daemon_sections_parses(self, config_file, tmp_path):
        data = parse_yaml(str(config_file))
        del data['daemon']
        del data['api']
        stripped = tmp_path / 'config-stripped.yaml'
        stripped.write_text(dumps_yaml(data))

        cfg = get_config(config_path=stripped)
        assert cfg is not None
        assert cfg.daemon is None
        assert cfg.api is None

    def test_profile_fallback_to_default(self, config_file):
        cfg = get_config(config_path=config_file, profile='nonexistent')
        assert cfg is not None
        assert cfg.daemon is not None
        assert cfg.daemon.sites == ['test-site']
        assert cfg.api is not None


# ---------------------------------------------------------------------------
# Schedule building
# ---------------------------------------------------------------------------


class TestParseSchedule:

    def test_interval(self):
        assert parse_schedule(300) == 300.0
        assert isinstance(parse_schedule(300), float)

    def test_crontab(self):
        sched = parse_schedule('0 2 * * *')
        assert sched == crontab(minute='0', hour='2')

    def test_bad_crontab_raises(self):
        with pytest.raises(ValueError, match='need 5 fields'):
            parse_schedule('0 2 * *')


class TestBuildBeatSchedule:

    def test_entries(self, config):
        sched = build_beat_schedule(config)
        assert set(sched) == {
            'hippo-process',
            'iam-sync',
            'slurm-sync-test-site',
            'sympa-export-test-site',
            'puppet-sync-test-site',
        }
        # disabled tasks (no config entry) produce no schedule entries
        assert not any(name.startswith('ldap-sync') for name in sched)
        assert 'reap-offboarded' not in sched

    def test_slurm_routed_to_site_queue(self, config):
        sched = build_beat_schedule(config)
        entry = sched['slurm-sync-test-site']
        assert entry['task'] == 'cheeto.slurm_sync'
        assert entry['args'] == ['test-site']
        assert entry['options']['queue'] == 'slurm.test-site'
        # everything else lands on the default queue
        for name in ('hippo-process', 'iam-sync', 'sympa-export-test-site',
                     'puppet-sync-test-site'):
            assert 'queue' not in sched[name]['options']

    def test_interval_entries_expire(self, config):
        sched = build_beat_schedule(config)
        assert sched['hippo-process']['options']['expires'] == 300.0
        assert sched['sympa-export-test-site']['options']['expires'] == 3600.0
        assert sched['puppet-sync-test-site']['options']['expires'] == 1800.0
        # crontab entries must not be silently dropped
        assert 'expires' not in sched['iam-sync']['options']

    def test_per_task_sites_override(self, config):
        tasks = replace(
            config.daemon.tasks,
            sympa=replace(config.daemon.tasks.sympa, sites=['a', 'b']),
        )
        cfg = replace(config, daemon=replace(config.daemon, tasks=tasks))
        sched = build_beat_schedule(cfg)
        assert 'sympa-export-a' in sched
        assert 'sympa-export-b' in sched
        assert 'sympa-export-test-site' not in sched


class TestBuildEnqueueEntries:

    def test_singleton_routes_to_default_queue(self, config):
        entries = build_enqueue_entries(config, 'reap')
        assert entries == [{
            'task': 'cheeto.reap', 'args': [],
            'options': {'queue': 'cheeto'},
        }]

    def test_slurm_routes_to_site_queue(self, config):
        entries = build_enqueue_entries(config, 'slurm_sync')
        assert entries == [{
            'task': 'cheeto.slurm_sync', 'args': ['test-site'],
            'options': {'queue': 'slurm.test-site'},
        }]

    def test_explicit_sites_fan_out(self, config):
        entries = build_enqueue_entries(
            config, 'sympa_export', sites=['a', 'b'],
        )
        assert [e['args'] for e in entries] == [['a'], ['b']]
        assert all(e['options']['queue'] == 'cheeto' for e in entries)

    def test_per_site_default_uses_task_sites_override(self, config):
        tasks = replace(
            config.daemon.tasks,
            sympa=replace(config.daemon.tasks.sympa, sites=['x']),
        )
        cfg = replace(config, daemon=replace(config.daemon, tasks=tasks))
        entries = build_enqueue_entries(cfg, 'sympa_export')
        assert [e['args'] for e in entries] == [['x']]

    def test_unconfigured_per_site_task_uses_daemon_sites(self, config):
        # ldap_sync has no daemon.tasks entry in the test config; an
        # explicit enqueue still resolves sites from the daemon defaults.
        entries = build_enqueue_entries(config, 'ldap_sync')
        assert [e['args'] for e in entries] == [['test-site']]

    def test_no_expiry_on_one_off_submissions(self, config):
        for task in ('reap', 'slurm_sync', 'sympa_export'):
            for entry in build_enqueue_entries(config, task):
                assert 'expires' not in entry['options']

    def test_singleton_rejects_site(self, config):
        with pytest.raises(ValueError, match='does not take a site'):
            build_enqueue_entries(config, 'iam_sync', sites=['a'])

    def test_unknown_task_rejected(self, config):
        with pytest.raises(ValueError, match='Unknown task'):
            build_enqueue_entries(config, 'frobnicate')

    def test_puppet_sync_routes_to_default_queue(self, config):
        entries = build_enqueue_entries(config, 'puppet_sync')
        assert entries == [{
            'task': 'cheeto.puppet_sync', 'args': ['test-site'],
            'options': {'queue': 'cheeto'},
        }]

    def test_all_enqueueable_tasks_registered(self, config):
        from ..daemon.schedule import TASK_SPECS
        for task in TASK_SPECS:
            sites = ['s'] if TASK_SPECS[task][1] else None
            for entry in build_enqueue_entries(config, task, sites=sites):
                assert entry['task'] in app.tasks


# ---------------------------------------------------------------------------
# Celery app construction
# ---------------------------------------------------------------------------


class TestCeleryApp:

    def test_mongo_result_backend_no_auth(self, config):
        url, settings = mongo_result_backend(config.mongo)
        assert url == f'mongodb://127.0.0.1:{MONGODB_PORT}/'
        assert settings == {'database': 'hpccf',
                            'taskmeta_collection': 'celery_taskmeta'}

    def test_mongo_result_backend_auth_tls(self):
        mongo = MongoConfig(
            uri='db.example.com', port=27017, tls=True,
            user='svc@user', password='p@ss:word', database='cheeto',
            tls_ca_file='/etc/ssl/ca.pem',
        )
        url, settings = mongo_result_backend(mongo)
        assert url == (
            'mongodb://svc%40user:p%40ss%3Aword@db.example.com:27017/'
            '?tls=true&tlsCAFile=%2Fetc%2Fssl%2Fca.pem'
        )
        assert settings['database'] == 'cheeto'

    def test_configure_celery_app(self, config):
        configured = configure_celery_app(config, app)
        assert configured.conf.broker_url == config.daemon.broker_url
        assert configured.conf.task_default_queue == 'cheeto'
        assert configured.conf.worker_concurrency == 1
        assert configured.conf.task_acks_late is False
        assert set(configured.conf.beat_schedule) == \
            set(build_beat_schedule(config))

    def test_all_scheduled_tasks_registered(self, config):
        # every task name beat schedules must be a registered celery task
        for entry in build_beat_schedule(config).values():
            assert entry['task'] in app.tasks

    def test_broker_use_ssl_maps_paths_and_cert_reqs(self):
        opts = broker_use_ssl(BrokerSSLConfig(
            ca_file='/ca.pem', cert_file='/client.pem', key_file='/client.key',
            cert_reqs='required',
        ))
        assert opts == {
            'cert_reqs': ssl.CERT_REQUIRED,
            'ca_certs': '/ca.pem',
            'certfile': '/client.pem',
            'keyfile': '/client.key',
        }

    def test_broker_use_ssl_server_only(self):
        # server verification, no client cert (no mutual TLS)
        opts = broker_use_ssl(BrokerSSLConfig(ca_file='/ca.pem', cert_reqs='optional'))
        assert opts == {'cert_reqs': ssl.CERT_OPTIONAL, 'ca_certs': '/ca.pem'}

    def test_broker_use_ssl_bad_cert_reqs_raises(self):
        with pytest.raises(ValueError, match='cert_reqs'):
            broker_use_ssl(BrokerSSLConfig(cert_reqs='bogus'))

    def test_configure_sets_broker_use_ssl_when_present(self, config):
        from celery import Celery
        ssl_cfg = BrokerSSLConfig(ca_file='/etc/cheeto/ca.pem', cert_reqs='required')
        cfg = replace(config, daemon=replace(config.daemon, broker_use_ssl=ssl_cfg))
        configured = configure_celery_app(cfg, Celery('cheeto-ssl-test'))
        assert configured.conf.broker_use_ssl == {
            'cert_reqs': ssl.CERT_REQUIRED, 'ca_certs': '/etc/cheeto/ca.pem',
        }

    def test_configure_no_broker_ssl_by_default(self, config):
        from celery import Celery
        assert config.daemon.broker_use_ssl is None
        configured = configure_celery_app(config, Celery('cheeto-nossl-test'))
        assert not configured.conf.broker_use_ssl


# ---------------------------------------------------------------------------
# Task bodies (plain coroutines against the test mongo — no broker)
# ---------------------------------------------------------------------------


def _with_sympa_outdir(config, outdir: Path):
    tasks = replace(
        config.daemon.tasks,
        sympa=replace(config.daemon.tasks.sympa, output_dir=str(outdir)),
    )
    return replace(config, daemon=replace(config.daemon, tasks=tasks))


def _with_puppet_repo(config, repo: Path):
    tasks = replace(
        config.daemon.tasks,
        puppet_sync=replace(config.daemon.tasks.puppet_sync, repo=str(repo)),
    )
    return replace(config, daemon=replace(config.daemon, tasks=tasks))


def _with_slurm_max_deletions(config, max_deletions: int):
    tasks = replace(
        config.daemon.tasks,
        slurm_sync=replace(config.daemon.tasks.slurm_sync,
                           max_deletions=max_deletions),
    )
    return replace(config, daemon=replace(config.daemon, tasks=tasks))


class _EmptySAcctMgr:
    """Stand-in for AsyncSAcctMgr over an empty controller: every plan is
    adds-only, and dispatch records the command instead of running it."""

    def __init__(self):
        self.dispatched: list[str] = []

    async def read_current_state(self):
        from ..slurm_sync import SlurmSyncState
        return SlurmSyncState()

    async def dispatch(self, spec):
        self.dispatched.append(str(spec))


@pytest.fixture
def puppet_repo(tmp_path):
    """Bare origin + working clone, like test_git_async.py's fixture."""
    import os
    import sh
    if os.getenv('GITHUB_ACTIONS') == 'true':
        sh.git('config', '--global', 'user.name', 'Test User')
        sh.git('config', '--global', 'user.email', 'test@example.com')
    origin = tmp_path / 'origin.git'
    sh.git('init', '--bare', '-b', 'main', str(origin))
    clone = tmp_path / 'repo'
    sh.git('clone', str(origin), str(clone))
    sh.git('commit', '--allow-empty', '-m', 'Root commit', _cwd=str(clone))
    sh.git('push', '-u', 'origin', 'main', _cwd=str(clone))
    return origin, clone


async def _seed_user(name, uid, *, type='user', status='active', site=None,
                     access=('login-ssh',), keys=()):
    user = User(
        name=name, email=f'{name}@x.test', uid=uid, gid=uid,
        fullname=name, home_directory=f'/home/{name}', type=type,
        status=await status_link(status),
        access=await access_links(list(access)),
    )
    await user.insert()
    if site is not None:
        await UserSiteInfo(
            user=user, site=site, status=await status_link(status),
        ).insert()
    for k in keys:
        await SshKey(key=k, user=user).insert()
    return user


class TestTaskBodies:

    async def test_sympa_export_writes_atomically(
        self, beanie_client, clean_db, config, tmp_path,
    ):
        site = Site(name='test-site', fqdn='test.site')
        await site.insert()
        await _seed_user('dm_alice', 70001, site=site)
        await _seed_user('dm_bob', 70002, type='admin', site=site)
        await _seed_user('dm_gone', 70003, status='inactive', site=site)

        cfg = _with_sympa_outdir(config, tmp_path)
        result = await _sympa_export(cfg, beanie_client, None, 'test-site')

        target = tmp_path / 'test-site.txt'
        assert result['path'] == str(target)
        assert result['emails'] == 2
        expected = await ExportSympaEmails.run(
            beanie_client, None, sitename='test-site',
        )
        assert target.read_text() == expected
        assert target.read_text() == 'dm_alice@x.test\ndm_bob@x.test\n'
        # the temp file was renamed away, not left behind
        assert list(tmp_path.iterdir()) == [target]

    async def test_reap_flips_expired_offboarding_users(
        self, beanie_client, clean_db, config,
    ):
        expired = User(
            name='dm_expired', email='e@x.test', uid=70010, gid=70010,
            fullname='Expired', home_directory='/home/dm_expired',
            type='user', status=await status_link('offboarding'),
            expires_at=datetime(2020, 1, 1),
        )
        await expired.insert()
        # A lingering per-site override that reaping must clear.
        site = Site(name='dm_reap_site', fqdn='reap.test')
        await site.insert()
        await UserSiteInfo(
            user=expired, site=site, status=await status_link('active'),
        ).insert()

        reaped = await _reap(config, beanie_client, None)
        assert reaped == ['dm_expired']

        fetched = await User.find_one(User.name == 'dm_expired',
                                      fetch_links=True, nesting_depth=1)
        assert fetched.status.status_name == 'inactive'
        usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == expired.id)
        assert usi.status is None

    @staticmethod
    async def _origin_show(origin: Path, path: str) -> str:
        import sh
        return str(await sh.git(
            'show', f'main:{path}',
            _cwd=str(origin), _async=True, _tty_out=False,
        ))

    async def test_puppet_sync_writes_yaml_and_keys(
        self, beanie_client, clean_db, config, puppet_repo,
    ):
        import sh
        from ..models.history import History
        from ..puppet import PuppetAccountMap
        from ..queries import site_to_puppet_legacy

        origin, clone = puppet_repo
        site = Site(name='test-site', fqdn='test.site')
        await site.insert()
        await _seed_user('dm_alice', 70001, site=site,
                         keys=('ssh-ed25519 AAAA alice',))
        await _seed_user('dm_bob', 70002, site=site)

        cfg = _with_puppet_repo(config, clone)
        result = await _puppet_sync(cfg, beanie_client, None, 'test-site')

        assert result['changed'] is True
        assert result['pushed'] is True
        assert result['users_with_keys'] == 1

        expected = PuppetAccountMap.Schema().dumps(
            await site_to_puppet_legacy(site)
        ) + '\n'
        yaml_on_origin = await self._origin_show(
            origin, 'domains/test.site/merged/all.yaml',
        )
        assert yaml_on_origin == expected
        key_file = await self._origin_show(origin, 'keys/dm_alice.pub')
        assert key_file == 'ssh-ed25519 AAAA alice\n'

        # No leftover branches on origin (the v1 accumulation bug).
        branches = str(await sh.git(
            'branch', '--format=%(refname:short)',
            _cwd=str(origin), _async=True, _tty_out=False,
        ))
        assert branches.split() == ['main']

        history = await History.find_one(History.op == 'sync_old_puppet')
        assert history is not None
        assert history.changes['branch'] == result['branch']

    async def test_puppet_sync_second_run_no_changes(
        self, beanie_client, clean_db, config, puppet_repo,
    ):
        import sh
        origin, clone = puppet_repo
        site = Site(name='test-site', fqdn='test.site')
        await site.insert()
        await _seed_user('dm_alice', 70001, site=site)

        cfg = _with_puppet_repo(config, clone)
        first = await _puppet_sync(cfg, beanie_client, None, 'test-site')
        assert first['changed'] is True

        rev = str(await sh.git('rev-parse', 'main', _cwd=str(origin),
                               _async=True, _tty_out=False)).strip()
        second = await _puppet_sync(cfg, beanie_client, None, 'test-site')
        assert second['changed'] is False
        assert second['pushed'] is False
        rev_after = str(await sh.git('rev-parse', 'main', _cwd=str(origin),
                                     _async=True, _tty_out=False)).strip()
        assert rev_after == rev

    async def test_puppet_sync_unknown_site_raises(
        self, beanie_client, clean_db, config, puppet_repo,
    ):
        _, clone = puppet_repo
        cfg = _with_puppet_repo(config, clone)
        with pytest.raises(ValueError, match='does not exist'):
            await _puppet_sync(cfg, beanie_client, None, 'nope')

    async def test_puppet_sync_missing_clone_raises(
        self, beanie_client, clean_db, config, tmp_path,
    ):
        site = Site(name='test-site', fqdn='test.site')
        await site.insert()
        cfg = _with_puppet_repo(config, tmp_path / 'not-a-repo')
        with pytest.raises(ValueError, match='not a git repository'):
            await _puppet_sync(cfg, beanie_client, None, 'test-site')

    async def test_slurm_sync_negative_max_deletions_disables_cap(
        self, beanie_client, clean_db, config, monkeypatch,
    ):
        """`max_deletions: -1` in the daemon config disables the cap, the
        same as `--max-deletions -1` on the CLI. The op used to compare
        `0 > -1` and abort every apply run, even with nothing to delete."""
        from ..operations import slurm as slurm_ops
        await Site(name='test-site', fqdn='test.site').insert()
        fake = _EmptySAcctMgr()
        monkeypatch.setattr(slurm_ops, 'AsyncSAcctMgr', lambda **kw: fake)

        cfg = _with_slurm_max_deletions(config, -1)
        result = await _slurm_sync(cfg, beanie_client, None, 'test-site')

        assert result['apply'] is True
        assert result['plan'] == {}
        assert fake.dispatched == []


class TestCeleryEagerSmoke:
    """End-to-end through the celery wrapper: env-var config loading,
    run_op's fresh event loop + fresh beanie client, and JSON-serializable
    results — without a broker."""

    def test_reap_task_eager(self, config_file, monkeypatch):
        from ..daemon import tasks

        monkeypatch.setenv('CHEETO_CONFIG', str(config_file))
        monkeypatch.setenv('CHEETO_PROFILE', 'default')
        daemon_config.cache_clear()
        old_eager = app.conf.task_always_eager
        app.conf.task_always_eager = True
        try:
            result = tasks.reap.delay()
            assert result.get() == []
        finally:
            app.conf.task_always_eager = old_eager
            daemon_config.cache_clear()


# ---------------------------------------------------------------------------
# Task status (the TaskStatus rows that run_op writes)
# ---------------------------------------------------------------------------


@pytest.fixture
def status_rows(config, config_file, monkeypatch):
    """The environment `run_op` needs, and the `task_status` collection it
    writes to, through a sync client: `run_op` owns its event loop, so
    these tests are not coroutines."""
    from pymongo import MongoClient

    monkeypatch.setenv('CHEETO_CONFIG', str(config_file))
    monkeypatch.setenv('CHEETO_PROFILE', 'default')
    daemon_config.cache_clear()
    client = MongoClient(f'127.0.0.1:{MONGODB_PORT}')
    rows = client[config.mongo.database]['task_status']
    rows.delete_many({})
    yield rows
    rows.delete_many({})
    client.close()
    daemon_config.cache_clear()


async def _ok_body(config, client, author, *args):
    return {'done': list(args)}


class TestTaskStatusWrites:

    def test_success(self, status_rows):
        from ..daemon import tasks

        assert tasks.run_op('reap', _ok_body) == {'done': []}

        (row,) = status_rows.find({})
        assert (row['task'], row['sitename']) == ('reap', '')
        assert row['state'] == 'success'
        assert row['consecutive_failures'] == 0
        assert row['error'] is None and row['error_type'] is None
        assert row['started_at'] <= row['finished_at']
        assert row['last_success_at'] == row['finished_at']
        assert row['duration'] >= 0
        # Not in a celery task: no worker and no task id.
        assert row['worker'] is None and row['task_id'] is None
        # The row is one that the model can read.
        from ..models.task_status import TaskStatus
        TaskStatus.model_validate({k: v for k, v in row.items()
                                   if k != '_id'})

    def test_per_site_task_has_one_row_for_each_site(self, status_rows):
        from ..daemon import tasks

        tasks.run_op('ldap_sync', _ok_body, 'farm')
        tasks.run_op('ldap_sync', _ok_body, 'hive')
        tasks.run_op('ldap_sync', _ok_body, 'farm')
        tasks.run_op('slurm_sync', _ok_body, 'farm')

        assert sorted((r['task'], r['sitename'])
                      for r in status_rows.find({})) == [
            ('ldap_sync', 'farm'), ('ldap_sync', 'hive'),
            ('slurm_sync', 'farm'),
        ]

    def test_failure_is_recorded_and_raised(self, status_rows):
        from ..daemon import tasks

        async def body(config, client, author):
            raise ValueError('boom ' + 'x' * 1000)

        with pytest.raises(ValueError, match='boom'):
            tasks.run_op('reap', body)
        (row,) = status_rows.find({})
        assert row['state'] == 'failure'
        assert row['error_type'] == 'ValueError'
        assert row['error'].startswith('boom xxx')
        assert len(row['error']) == 500
        assert row['consecutive_failures'] == 1
        assert row['last_failure_at'] == row['finished_at']
        assert 'last_success_at' not in row

        with pytest.raises(ValueError):
            tasks.run_op('reap', body)
        (row,) = status_rows.find({})
        assert row['consecutive_failures'] == 2
        failed_at = row['last_failure_at']

        # A success sets the count back and keeps the time of the failure.
        tasks.run_op('reap', _ok_body)
        (row,) = status_rows.find({})
        assert row['state'] == 'success'
        assert row['consecutive_failures'] == 0
        assert row['error'] is None and row['error_type'] is None
        assert row['last_failure_at'] == failed_at

    def test_a_start_keeps_the_failure_count(self, status_rows):
        """`running` replaces the state while a run is in progress. The
        failure count is what `/status/tasks/<task>` judges, and the start
        must not touch it."""
        from ..daemon import tasks

        seen = {}

        async def failing(config, client, author):
            raise RuntimeError('first run')

        async def looks(config, client, author):
            seen.update(status_rows.find_one({'task': 'reap'}))

        with pytest.raises(RuntimeError):
            tasks.run_op('reap', failing)
        tasks.run_op('reap', looks)

        assert seen['state'] == 'running'
        assert seen['consecutive_failures'] == 1
        assert seen['error_type'] == 'RuntimeError'

    def test_failed_status_write_does_not_fail_the_task(self, status_rows,
                                                        monkeypatch):
        from types import SimpleNamespace

        from ..daemon import tasks

        def broken(*args, **kwargs):
            raise RuntimeError('read-only database user')

        # Only the name that the status writes use: `connect_beanie` needs
        # the real class.
        monkeypatch.setattr(
            tasks, 'TaskStatus',
            SimpleNamespace(get_pymongo_collection=broken),
        )
        assert tasks.run_op('reap', _ok_body) == {'done': []}

        # And the error of the task is the one that is raised, not the
        # error of the write.
        async def body(config, client, author):
            raise ValueError('the real error')

        with pytest.raises(ValueError, match='the real error'):
            tasks.run_op('reap', body)
        assert status_rows.count_documents({}) == 0

    def test_soft_time_limit_is_recorded(self, status_rows):
        """celery raises SoftTimeLimitExceeded from a signal handler. While
        the task waits for I/O, the exception leaves `asyncio.run`, and
        the task body sees only a cancellation."""
        import asyncio
        import signal

        from celery.exceptions import SoftTimeLimitExceeded

        from ..daemon import tasks

        def on_alarm(signum, frame):
            raise SoftTimeLimitExceeded()

        async def body(config, client, author):
            signal.setitimer(signal.ITIMER_REAL, 0.1)
            await asyncio.sleep(30)

        old = signal.signal(signal.SIGALRM, on_alarm)
        try:
            with pytest.raises(SoftTimeLimitExceeded):
                tasks.run_op('reap', body)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)

        (row,) = status_rows.find({})
        assert row['state'] == 'failure'
        assert row['error_type'] == 'CancelledError'
        assert row['consecutive_failures'] == 1
        assert row['duration'] < 10

    def test_celery_task_records_its_worker_and_id(self, status_rows):
        from ..daemon import tasks

        old_eager = app.conf.task_always_eager
        app.conf.task_always_eager = True
        try:
            result = tasks.reap.delay()
            assert result.get() == []
        finally:
            app.conf.task_always_eager = old_eager

        (row,) = status_rows.find({})
        assert (row['task'], row['state']) == ('reap', 'success')
        assert row['task_id'] == result.id
        assert row['worker']

    def test_each_wrapper_passes_its_own_task_name(self, monkeypatch):
        """The first argument of `run_op` is the name of the status row.
        A wrong one would report the runs of one task as another."""
        from ..daemon import tasks
        from ..daemon.schedule import TASK_SPECS

        calls = []
        monkeypatch.setattr(
            tasks, 'run_op',
            lambda task, coro_fn, *args: calls.append((task, coro_fn, args)),
        )
        for task, (name, per_site) in TASK_SPECS.items():
            wrapper = getattr(tasks, task)
            assert wrapper.name == name
            wrapper(*(['farm'] if per_site else []))
            recorded, coro_fn, args = calls[-1]
            assert recorded == task
            assert args == (('farm',) if per_site else ())
        # Seven tasks, seven different bodies.
        assert len({coro_fn for _, coro_fn, _ in calls}) == len(TASK_SPECS)


class TestLdapSyncTaskFailsOnHiddenErrors:
    """`SyncSiteLDAP` catches the errors of its prune and automount steps
    and returns them. The task must still fail: that is the only alert for
    a prune that went over `max_deletions`."""

    CLEAN = {
        'users': {'updated': 2}, 'groups': {'no_op': 1},
        'automounts': {'home_automounts': 2}, 'pruned': {'users': []},
    }

    def test_clean_result_passes(self):
        from ..daemon.tasks import _raise_if_ldap_sync_incomplete
        _raise_if_ldap_sync_incomplete('farm', self.CLEAN)
        _raise_if_ldap_sync_incomplete('farm', {**self.CLEAN, 'pruned': {}})

    @pytest.mark.parametrize('change, message', [
        ({'pruned': {'aborted': True,
                     'would_delete': {'users': ['a', 'b'], 'groups': ['g']}}},
         'the prune was aborted: it would delete 3 entries'),
        ({'pruned': {'error': 'server down'}},
         'the prune failed: server down'),
        ({'automounts': {'error': 'no such map'}},
         'the automount sync failed: no such map'),
    ])
    def test_hidden_error_raises(self, change, message):
        from ..daemon.tasks import (
            TaskIncomplete,
            _raise_if_ldap_sync_incomplete,
        )
        with pytest.raises(TaskIncomplete, match=message) as excinfo:
            _raise_if_ldap_sync_incomplete('farm', {**self.CLEAN, **change})
        assert str(excinfo.value).startswith('ldap_sync farm: ')

    async def test_task_body_raises_after_the_op_ran(self, config,
                                                     monkeypatch):
        from ..daemon import tasks

        class FakeLDAP:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        ran = []

        async def fake_run(client, author, **kwargs):
            ran.append(kwargs['sitename'])
            return {**self.CLEAN,
                    'pruned': {'aborted': True,
                               'would_delete': {'users': ['a'] * 80}}}

        from ..config import LDAPSyncTaskConfig
        cfg = replace(config, daemon=replace(
            config.daemon,
            tasks=replace(config.daemon.tasks,
                          ldap_sync=LDAPSyncTaskConfig()),
        ))
        monkeypatch.setattr(tasks, 'AsyncLDAPManager', FakeLDAP)
        monkeypatch.setattr(tasks.SyncSiteLDAP, 'run', fake_run)
        with pytest.raises(tasks.TaskIncomplete,
                           match='would delete 80 entries'):
            await tasks._ldap_sync(cfg, None, None, 'test-site')
        assert ran == ['test-site']


# ---------------------------------------------------------------------------
# FastAPI service
# ---------------------------------------------------------------------------


def _api_client(api):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=api),
                             base_url='http://test')


class TestDaemonApi:

    @pytest_asyncio.fixture(loop_scope='session')
    async def rk_site(self, beanie_client, clean_db):
        site = Site(name='api-site', fqdn='api.test')
        await site.insert()
        await _seed_user(
            'api_admin', 70020, type='admin',
            access=('login-ssh', 'root-ssh'), site=site,
            keys=('ssh-ed25519 AAAAapi admin@laptop',),
        )
        return site

    async def test_root_keys_requires_api_key(self, beanie_client, config, rk_site):
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            resp = await client.get('/puppet/root-keys/api-site')
            assert resp.status_code == 401
            resp = await client.get('/puppet/root-keys/api-site',
                                    headers={'X-API-Key': 'wrong'})
            assert resp.status_code == 401

    async def test_root_keys_with_api_key(self, beanie_client, config, rk_site):
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            resp = await client.get('/puppet/root-keys/api-site',
                                    headers={'X-API-Key': 'test-api-key'})
        assert resp.status_code == 200
        blocks = await ExportRootSSHKeys.run(
            beanie_client, None, sitename='api-site',
        )
        assert resp.json() == {'root-ssh-public-keys': root_ssh_keys(blocks)}
        keys = resp.json()['root-ssh-public-keys']
        assert any('REMOTE_SSH_USER=api_admin' in k for k in keys)

    async def test_root_keys_unknown_site_falls_back_to_global(
        self, beanie_client, config, rk_site,
    ):
        """An unknown site returns the global key set (every admin with
        root-ssh), not a 404 — unlike the storage endpoint."""
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            resp = await client.get('/puppet/root-keys/nope',
                                    headers={'X-API-Key': 'test-api-key'})
        assert resp.status_code == 200
        global_blocks = await ExportRootSSHKeys.run(beanie_client, None)
        assert resp.json() == {
            'root-ssh-public-keys': root_ssh_keys(global_blocks),
        }
        # api_admin has global root-ssh, so it appears in the global set.
        keys = resp.json()['root-ssh-public-keys']
        assert any('REMOTE_SSH_USER=api_admin' in k for k in keys)

    async def test_endpoint_accepts_fqdn(self, beanie_client, config, rk_site):
        """`{site}` may be the site name or its fqdn; both resolve to the same
        canonical site."""
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            by_name = await client.get('/puppet/root-keys/api-site',
                                       headers={'X-API-Key': 'test-api-key'})
            by_fqdn = await client.get('/puppet/root-keys/api.test',
                                       headers={'X-API-Key': 'test-api-key'})
        assert by_name.status_code == 200
        assert by_fqdn.status_code == 200
        assert by_fqdn.json() == by_name.json()
        keys = by_fqdn.json()['root-ssh-public-keys']
        assert any('REMOTE_SSH_USER=api_admin' in k for k in keys)

    async def test_endpoint_accepts_alias(self, beanie_client, config, rk_site):
        """`{site}` may also be one of the site's aliases."""
        rk_site.aliases = ['api-alias']
        await rk_site.save()
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            by_alias = await client.get('/puppet/root-keys/api-alias',
                                        headers={'X-API-Key': 'test-api-key'})
            by_name = await client.get('/puppet/root-keys/api-site',
                                       headers={'X-API-Key': 'test-api-key'})
        assert by_alias.status_code == 200
        assert by_alias.json() == by_name.json()

    async def test_no_api_key_configured_is_open(
        self, beanie_client, config, rk_site,
    ):
        open_config = replace(config, api=replace(
            config.api, api_key=None, allow_anonymous=True,
        ))
        api = create_api(open_config, client=beanie_client)
        async with _api_client(api) as client:
            resp = await client.get('/puppet/root-keys/api-site')
        assert resp.status_code == 200
        assert 'api_admin' in resp.text

    async def test_export_endpoints_skip_history(
        self, beanie_client, config, rk_site,
    ):
        """The read-only export endpoints must not spam the History collection
        (they pass skip_history=True)."""
        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            rk = await client.get('/puppet/root-keys/api-site',
                                  headers={'X-API-Key': 'test-api-key'})
            st = await client.get('/puppet/storage/api-site',
                                  headers={'X-API-Key': 'test-api-key'})
        assert rk.status_code == 200
        assert st.status_code == 200
        assert await History.find_one(
            History.op == 'export_root_ssh_keys',
        ) is None
        assert await History.find_one(
            History.op == 'export_puppet_storage',
        ) is None

    async def test_router_prefix_mounts_routes(
        self, beanie_client, config, rk_site,
    ):
        """A configured prefix mounts the routes under it; the unprefixed
        paths 404. The prefix is normalized (trailing slash stripped)."""
        prefixed = replace(config, api=replace(config.api, prefix='/cheeto/'))
        api = create_api(prefixed, client=beanie_client)
        async with _api_client(api) as client:
            under = await client.get('/cheeto/puppet/root-keys/api-site',
                                     headers={'X-API-Key': 'test-api-key'})
            unprefixed = await client.get(
                '/puppet/root-keys/api-site',
                headers={'X-API-Key': 'test-api-key'},
            )
        assert under.status_code == 200
        assert 'root-ssh-public-keys' in under.json()
        assert unprefixed.status_code == 404

    async def test_puppet_storage(self, beanie_client, config, rk_site):
        from ..models.group import Group
        from ..models.storage import (
            NFSExportConfig,
            Storage,
            StorageAllocation,
            StorageVolume,
            ZFSConfig,
        )
        from ..operations.storage import ExportPuppetStorage

        owner = await User.find_one(User.name == 'api_admin')
        group = Group(name='api_admin', gid=70020)
        await group.insert()
        volume = StorageVolume(
            name='apigrp', site=rk_site, backend='zfs', zfs=ZFSConfig(),
            host='nas-9', host_path='/nas-9/apigrp',
            allocations=[StorageAllocation(quota='10T')],
            nfs_export=NFSExportConfig(
                export_options='rw,sync', export_ranges=['10.0.0.0/8'],
            ),
        )
        await volume.insert()
        await Storage(
            name='apigrp', site=rk_site, category='group',
            owner=owner, group=group, volume=volume,
        ).insert()

        api = create_api(config, client=beanie_client)
        async with _api_client(api) as client:
            resp = await client.get('/puppet/storage/api-site',
                                    headers={'X-API-Key': 'test-api-key'})
            unauth = await client.get('/puppet/storage/api-site')
            missing = await client.get('/puppet/storage/nope',
                                       headers={'X-API-Key': 'test-api-key'})

        assert unauth.status_code == 401
        assert missing.status_code == 404
        assert resp.status_code == 200
        data = resp.json()
        assert data == await ExportPuppetStorage.run(
            beanie_client, None, sitename='api-site',
        )
        assert data['zfs']['group'] == {'nas-9': [{
            'name': 'apigrp',
            'owner': 'api_admin',
            'group': 'api_admin',
            'path': '/nas-9/apigrp',
            'export_options': 'rw,sync',
            'export_ranges': ['10.0.0.0/8'],
            'quota': '10T',
            'permissions': '2770',
        }]}
