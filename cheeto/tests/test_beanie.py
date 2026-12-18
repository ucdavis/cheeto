"""Tests for beanie models and operations.

Requires the session-scoped start_mongodb fixture from conftest.py
which starts an ephemeral mongod with replica set support.
"""

import datetime
import os

import pytest
import pytest_asyncio
from pymongo import AsyncMongoClient
from beanie import init_beanie

# All async tests and fixtures share a single event loop for the session,
# so the AsyncMongoClient created in beanie_client remains valid across tests.

from ..models import ALL_MODELS
from ..models.history import History
from ..models.ldap_sync import LDAPInfo
from ..models.site import Site
from ..models.user import UCDIAMInfo, User, SshKey
from ..models.group import Group
from ..models.group_membership import GroupMembership
from ..models.group_site_info import GroupSiteInfo
from ..models.slurm import (
    SlurmAccount,
    SlurmAccountLimits,
    SlurmAllocation,
    SlurmAssociation,
    SlurmPartition,
    SlurmQOS,
    SlurmTRES,
)
from ..models.storage import (
    AutomountMap,
    MountOverrides,
    NFSExportConfig,
    QuobyteConfig,
    StaticMount,
    Storage,
    StorageAllocation,
    StorageVolume,
    ZFSConfig,
)
from ..models.hippo import HippoEvent
from ..models.host import Host, StorageHost
from ..models.user_site_info import UserSiteInfo
from ..operations import (
    AddGroupMember,
    AddGroupSlurmer,
    AddGroupSponsor,
    AddGroupSudoer,
    AddQOSAllocation,
    EditSlurmQOS,
    ProvisionSlurmAllocation,
    RemoveSlurmAssociation,
    RemoveSlurmPartition,
    RemoveSlurmQOS,
    AddSiteUser,
    BackfillUserSiteInfo,
    EditSlurmAllocation,
    AddUserAccess,
    AddUserComment,
    AddVolumeAllocation,
    CreateAutomountMap,
    CreateGroup,
    CreateGroupFromSponsor,
    CreateGroupStorage,
    CreateHomeStorage,
    EditVolumeAllocation,
    RehomeUser,
    RemoveVolumeAllocation,
    CreateSite,
    CreateSlurmAccount,
    CreateSlurmAssociation,
    CreateSlurmPartition,
    CreateSlurmQOS,
    EditSlurmAccount,
    CreateClassUsers,
    CreateSystemGroup,
    CreateSystemUser,
    CreateUser,
    DeleteGroup,
    DeleteUser,
    RemoveGroupMember,
    RemoveSiteUser,
    RemoveUserAccess,
    ClearOffboardingSiteStatuses,
    ClearRedundantSiteStatuses,
    ClearUserExpiry,
    SetUserPassword,
    SetUserShell,
    SetUserStatus,
    SetUserType,
    SetStorageMount,
    SetVolumeStorageMounts,
    SetSiteDefaultSlurmAccount,
    ClearSiteDefaultSlurmAccount,
    ExportPuppetStorage,
    ExportRootSSHKeys,
    ExportSympaEmails,
    AddSiteAlias,
    DeleteSite,
    RemoveSiteAlias,
    SyncGroupToLDAP,
    SyncSiteAutomounts,
    SyncSiteLDAP,
    SyncSlurm,
    SyncUserToLDAP,
)
from ..queries.storage import MountOptionResolver, effective_mount_options
from ..queries.user import root_authorized_keys_text, root_ssh_keys

from .conftest import (
    MONGODB_PORT,
    access_links,
    seed_access_status_groups,
    status_link,
    use_plain_console,
)


BEANIE_TEST_DB = 'cheeto_beanie_test'


@pytest_asyncio.fixture(scope='session', loop_scope="session")
async def beanie_client(start_mongodb):
    client = AsyncMongoClient(f'127.0.0.1:{MONGODB_PORT}')
    await init_beanie(
        database=client[BEANIE_TEST_DB],
        document_models=ALL_MODELS,
    )
    yield client
    await client.close()


@pytest_asyncio.fixture(autouse=True, loop_scope="session")
async def clean_db(beanie_client):
    """Delete all documents before each test (preserves indexes), then
    re-seed AccessGroup / StatusGroup records so operations that resolve
    Links via access_name/status_name find them."""
    for model in ALL_MODELS:
        await model.find_all().delete()
    await History.find_all().delete()
    await seed_access_status_groups()


# ---------------------------------------------------------------------------
# Model validation tests
# ---------------------------------------------------------------------------


class TestUserModel:

    @pytest_asyncio.fixture(loop_scope="session")
    async def user(self):
        u = User(
            name='testuser', email='test@ucdavis.edu',
            uid=10000, gid=10000, fullname='Test User',
            home_directory='/home/testuser',
        )
        await u.insert()
        return u

    async def test_create_user(self, beanie_client, user):
        fetched = await User.find_one(User.name == 'testuser')
        assert fetched is not None
        assert fetched.uid == 10000
        # Default User has no status/access Links assigned at construction.
        # Operations that care (CreateUser, SyncUserIAM) resolve them from
        # status_name / access_name strings.
        assert fetched.status is None
        assert fetched.shell == '/usr/bin/bash'
        assert fetched.access == []
        assert fetched.created_at is not None
        assert fetched.updated_at is not None

    async def test_create_user_duplicate_rejected_by_operation(self, beanie_client, user):
        with pytest.raises(ValueError, match='already exists'):
            await CreateUser.run(
                beanie_client, None,
                name='testuser', email='other@test.com', uid=20000,
                fullname='Other',
            )

    async def test_user_ssh_keys(self, beanie_client):
        u = User(
            name='keyuser', email='key@test.com',
            uid=10001, gid=10001, fullname='Key User',
            home_directory='/home/keyuser',
        )
        await u.insert()
        await SshKey(key='ssh-ed25519 AAAA test@host', user=u).insert()
        await SshKey(key='ssh-rsa BBBB other@host', user=u).insert()

        keys = await SshKey.find(SshKey.user.id == u.id).to_list()
        assert len(keys) == 2
        assert {k.key for k in keys} == {
            'ssh-ed25519 AAAA test@host',
            'ssh-rsa BBBB other@host',
        }
        # SshKey is a Document — gets created_at from BaseDocument and the
        # optional expires_at/provisioned_at from the Expirable mixin.
        assert keys[0].created_at is not None
        assert keys[0].expires_at is None
        assert keys[0].provisioned_at is None

    async def test_user_validation_bad_shell(self):
        with pytest.raises(Exception):
            User(
                name='x', email='x@test.com', uid=1, gid=1,
                fullname='X', home_directory='/x', shell='/bad',
            )

    async def test_user_validation_bad_type(self):
        with pytest.raises(Exception):
            User(
                name='x', email='x@test.com', uid=1, gid=1,
                fullname='X', home_directory='/x', type='invalid',
            )

    async def test_user_validation_bad_access(self):
        with pytest.raises(Exception):
            User(
                name='x', email='x@test.com', uid=1, gid=1,
                fullname='X', home_directory='/x', access=['bogus'],
            )


class TestExpirable:
    """Round-trip the Expirable mixin fields on documents that adopt it."""

    async def test_user_expirable_defaults(self, beanie_client):
        u = User(
            name='exp_u', email='e@test.com',
            uid=30000, gid=30000, fullname='Exp User',
            home_directory='/home/exp_u',
        )
        await u.insert()
        fetched = await User.find_one(User.name == 'exp_u')
        assert fetched is not None
        assert fetched.expires_at is None
        assert fetched.provisioned_at is None

    async def test_user_expirable_round_trip(self, beanie_client):
        from datetime import datetime, timedelta, timezone
        # Use naive UTC: the test mongo client is tz_aware=False, so reads come
        # back naive — match that on the input side to keep comparisons simple.
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        provisioned = now - timedelta(days=10)
        expires = now + timedelta(days=30)
        u = User(
            name='exp_u2', email='e2@test.com',
            uid=30001, gid=30001, fullname='Exp User 2',
            home_directory='/home/exp_u2',
            provisioned_at=provisioned,
            expires_at=expires,
        )
        await u.insert()
        fetched = await User.find_one(User.name == 'exp_u2')
        assert fetched.provisioned_at is not None
        assert fetched.expires_at is not None
        # Mongo strips sub-millisecond precision; compare with tolerance.
        assert abs((fetched.provisioned_at - provisioned).total_seconds()) < 1
        assert abs((fetched.expires_at - expires).total_seconds()) < 1

    async def test_user_site_info_expirable(self, beanie_client):
        from datetime import datetime, timedelta, timezone
        u = User(
            name='exp_usi', email='usi@test.com',
            uid=30002, gid=30002, fullname='USI Exp',
            home_directory='/home/exp_usi',
        )
        await u.insert()
        site = Site(name='exp_site', fqdn='exp.example.com')
        await site.insert()

        expires = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=14)
        usi = UserSiteInfo(user=u, site=site, expires_at=expires)
        await usi.insert()

        fetched = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == u.id,
            UserSiteInfo.site.id == site.id,
        )
        assert fetched.expires_at is not None
        assert abs((fetched.expires_at - expires).total_seconds()) < 1
        assert fetched.provisioned_at is None

    async def test_slurm_allocation_expirable(self, beanie_client):
        from datetime import datetime, timezone
        provisioned = datetime.now(timezone.utc).replace(tzinfo=None)
        alloc = SlurmAllocation(
            tres=SlurmTRES(cpus=8),
            comment='exp test',
            provisioned_at=provisioned,
        )
        await alloc.insert()
        fetched = await SlurmAllocation.get(alloc.id)
        assert fetched.provisioned_at is not None
        assert abs((fetched.provisioned_at - provisioned).total_seconds()) < 1


class TestSiteModel:

    async def test_create_site(self, beanie_client):
        site = Site(name='farm', fqdn='farm.hpc.ucdavis.edu')
        await site.insert()
        fetched = await Site.find_one(Site.name == 'farm')
        assert fetched is not None
        assert fetched.fqdn == 'farm.hpc.ucdavis.edu'
        assert fetched.created_at is not None

    async def test_site_unique_name(self, beanie_client):
        from pymongo.errors import DuplicateKeyError
        await Site(name='uniq', fqdn='a.com').insert()
        with pytest.raises(DuplicateKeyError):
            await Site(name='uniq', fqdn='b.com').insert()


class TestGroupModel:

    async def test_group_membership_edge_roundtrip(self, beanie_client):
        from cheeto.models.group_membership import GroupMembership

        user = User(
            name='gmember', email='gm@test.com',
            uid=20000, gid=20000, fullname='G Member',
            home_directory='/home/gmember',
        )
        await user.insert()
        site = Site(name='gmsite', fqdn='gm.test')
        await site.insert()

        group = Group(name='testgroup', gid=30000)
        await group.insert()

        edge = GroupMembership(
            user=user, group=group, site=site,
            roles=['member', 'sponsor'],
        )
        await edge.insert()

        fetched = await GroupMembership.find_one(
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site.id,
            fetch_links=True,
        )
        assert fetched is not None
        assert fetched.user.name == 'gmember'
        assert fetched.roles == ['member', 'sponsor']

    async def test_membership_roles_deduped_and_validated(self, beanie_client):
        from cheeto.models.group_membership import GroupMembership

        user = User(
            name='rolesuser', email='ru@test.com',
            uid=20009, gid=20009, fullname='Roles User',
            home_directory='/home/rolesuser',
        )
        await user.insert()
        site = Site(name='rolessite', fqdn='roles.test')
        await site.insert()
        group = Group(name='rolesgroup', gid=30009)
        await group.insert()

        # Duplicates collapse and roles sort into canonical order.
        edge = GroupMembership(
            user=user, group=group, site=site,
            roles=['slurmer', 'member', 'member'],
        )
        assert edge.roles == ['member', 'slurmer']

        # Unknown roles are rejected by the MembershipRole Literal itself.
        with pytest.raises(ValueError, match='member.*sponsor.*sudoer.*slurmer'):
            GroupMembership(
                user=user, group=group, site=site, roles=['bogus'],
            )

    async def test_user_memberships_backlink(self, beanie_client):
        from cheeto.models.group_membership import GroupMembership

        user = User(
            name='bluser', email='bl@test.com',
            uid=20001, gid=20001, fullname='BL User',
            home_directory='/home/bluser',
        )
        await user.insert()
        site = Site(name='blsite', fqdn='bl.test')
        await site.insert()

        g1 = Group(name='grp1', gid=30001)
        g2 = Group(name='grp2', gid=30002)
        await g1.insert()
        await g2.insert()
        await GroupMembership(user=user, group=g1, site=site, roles=['member']).insert()
        await GroupMembership(user=user, group=g2, site=site, roles=['member']).insert()

        fetched = await User.find_one(
            User.name == 'bluser', fetch_links=True,
        )
        assert len(fetched.memberships) == 2


class TestUserSiteInfoModel:

    async def test_create_user_site_info(self, beanie_client):
        user = User(
            name='usiuser', email='usi@test.com',
            uid=20010, gid=20010, fullname='USI User',
            home_directory='/home/usiuser',
        )
        await user.insert()
        site = Site(name='usisite', fqdn='usi.hpc.test')
        await site.insert()

        active = await status_link('active')
        usi = UserSiteInfo(
            user=user, site=site, status=active,
            access=await access_links(['login-ssh', 'slurm']),
        )
        await usi.insert()

        fetched = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, fetch_links=True,
        )
        assert fetched is not None
        assert fetched.status is not None
        assert fetched.status.status_name == 'active'
        assert {a.access_name for a in fetched.access} == {'login-ssh', 'slurm'}


async def _seed_storage_actors(prefix: str, uid: int):
    """User + personal group + site for storage tests."""
    user = User(
        name=prefix, email=f'{prefix}@test.com',
        uid=uid, gid=uid, fullname=prefix,
        home_directory=f'/home/{prefix}',
    )
    await user.insert()
    group = Group(name=prefix, gid=uid)
    await group.insert()
    site = Site(name=f'{prefix}site', fqdn=f'{prefix}.hpc.test')
    await site.insert()
    return user, group, site


async def _seed_volume(site, name='nas01vol', host='nas01',
                       host_path='/nas01/vol', backend='zfs', **kwargs):
    volume = StorageVolume(
        name=name, site=site, backend=backend,
        host=host, host_path=host_path,
        **({'zfs': ZFSConfig()} if backend == 'zfs'
           else {'quobyte': QuobyteConfig()}),
        **kwargs,
    )
    await volume.insert()
    return volume


async def _seed_storage_host(site, hostname='nas01', **kwargs):
    """A StorageHost record; the Create* storage ops resolve `host=` strictly
    against these."""
    host = StorageHost(hostname=hostname, site=site, **kwargs)
    await host.insert()
    return host


class TestStorageModel:

    async def test_volume_quota_sums_allocations(self, beanie_client):
        _, _, site = await _seed_storage_actors('storuser', 20020)
        await _seed_volume(
            site, allocations=[
                StorageAllocation(quota='100G', comment='initial'),
                StorageAllocation(quota='50G', comment='expansion'),
            ],
        )
        fetched = await StorageVolume.find_one(StorageVolume.name == 'nas01vol')
        assert fetched.quota == '150G'

    async def test_volume_quota_fractional_roundtrip(self, beanie_client):
        """Fractional quotas must render exactly: the float/int megs round
        trip turned 45.8T into 45.79999924T."""
        _, _, site = await _seed_storage_actors('fracq', 20026)
        volume = await _seed_volume(
            site, allocations=[StorageAllocation(quota='45.8T')],
        )
        assert volume.quota == '45.8T'

    async def test_root_vs_subpath_storage_quota(self, beanie_client):
        user, group, site = await _seed_storage_actors('subq', 20021)
        volume = await _seed_volume(
            site, allocations=[StorageAllocation(quota='70T')],
        )
        root = Storage(
            name='rootstor', site=site, category='group',
            owner=user, group=group, volume=volume, subpath='',
        )
        sub = Storage(
            name='substor', site=site, category='home',
            owner=user, group=group, volume=volume, subpath='subq',
        )
        await root.insert()
        await sub.insert()

        # `volume` is the fetched document on the in-memory objects.
        assert root.quota == '70T'
        assert sub.quota is None
        assert root.host_path == '/nas01/vol'
        assert sub.host_path == '/nas01/vol/subq'
        assert sub.host == 'nas01'

    async def test_unmounted_quobyte_storage(self, beanie_client):
        user, group, site = await _seed_storage_actors('qbuser', 20022)
        volume = await _seed_volume(
            site, name='qbvol', host='qb01', host_path='/qb/vol',
            backend='quobyte',
        )
        storage = Storage(
            name='qbuser', site=site, category='home',
            owner=user, group=group, volume=volume,
        )
        await storage.insert()
        assert volume.quota is None
        assert storage.mount_path == ''
        assert effective_mount_options(storage, host=None, site=site) == ([], {})

    async def test_backend_config_exclusivity(self, beanie_client):
        _, _, site = await _seed_storage_actors('bce', 20023)
        with pytest.raises(ValueError, match='QuobyteConfig'):
            StorageVolume(
                name='bad', site=site, backend='zfs',
                host='h', host_path='/p', quobyte=QuobyteConfig(),
            )
        with pytest.raises(ValueError, match='ZFSConfig'):
            StorageVolume(
                name='bad2', site=site, backend='quobyte',
                host='h', host_path='/p', zfs=ZFSConfig(),
            )
        # in-place mutation caught at save via before_event
        volume = await _seed_volume(site)
        volume.quobyte = QuobyteConfig()
        with pytest.raises(ValueError, match='QuobyteConfig'):
            await volume.save()

    async def test_mount_mechanism_exclusivity(self, beanie_client):
        user, group, site = await _seed_storage_actors('mme', 20024)
        volume = await _seed_volume(site)
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        smount = StaticMount(
            name='home', site=site, fstype='nfs4',
            volume=volume, mount_path='/home',
        )
        await smount.insert()

        with pytest.raises(ValueError, match='not both'):
            Storage(
                name='bad', site=site, category='home',
                owner=user, group=group, volume=volume,
                automount_map=amap, static_mount=smount,
            )
        with pytest.raises(ValueError, match='mount_name'):
            Storage(
                name='bad2', site=site, category='home',
                owner=user, group=group, volume=volume,
                static_mount=smount, mount_name='nope',
            )
        # mutate-then-save hole
        storage = Storage(
            name='ok', site=site, category='home',
            owner=user, group=group, volume=volume,
            automount_map=amap, mount_name='ok',
        )
        await storage.insert()
        storage.static_mount = smount
        with pytest.raises(ValueError, match='not both'):
            await storage.save()

    async def test_automount_mount_path_and_options(self, beanie_client):
        user, group, site = await _seed_storage_actors('amnt', 20025)
        volume = await _seed_volume(site)
        amap = AutomountMap(
            name='group', site=site, prefix='/group',
            options=['fstype=nfs', 'vers=4.2'],
        )
        await amap.insert()

        merged = Storage(
            name='merged', site=site, category='group',
            owner=user, group=group, volume=volume,
            automount_map=amap, mount_name='mergedmnt',
            mount_overrides=MountOverrides(
                add_options=['actimeo=60'], remove_options=['fstype=nfs'],
            ),
        )
        replaced = Storage(
            name='replaced', site=site, category='share',
            owner=user, group=group, volume=volume,
            automount_map=amap,
            mount_overrides=MountOverrides(options=['rw', 'nosuid']),
        )
        assert merged.mount_path == '/group/mergedmnt'
        options, sources = effective_mount_options(
            merged, host=None, site=site,
        )
        assert options == ['actimeo=60', 'vers=4.2']
        assert sources == {'vers=4.2': 'map', 'actimeo=60': 'storage'}
        assert replaced.mount_path == '/group/replaced'  # falls back to name
        # A full replacement keeps the order it was written in.
        assert effective_mount_options(
            replaced, host=None, site=site,
        )[0] == ['rw', 'nosuid']

    async def test_static_mount_path_math(self, beanie_client):
        user, group, site = await _seed_storage_actors('smath', 20026)
        central = await _seed_volume(
            site, name='home', host='192.168.211.74',
            host_path='/flash/export/home',
        )
        child = await _seed_volume(
            site, name='home/smath', host='192.168.211.74',
            host_path='/flash/export/home/smath',
            parent=central,
        )
        smount = StaticMount(
            name='home', site=site, fstype='nfs4',
            volume=central, mount_path='/home',
            options=['defaults', '_netdev', 'vers=4.2'],
        )
        await smount.insert()

        child_storage = Storage(
            name='smath', site=site, category='home',
            owner=user, group=group, volume=child,
            static_mount=smount,
        )
        assert child_storage.mount_path == '/home/smath'
        # Static options keep their fstab order.
        assert effective_mount_options(
            child_storage, host=None, site=site,
        )[0] == ['defaults', '_netdev', 'vers=4.2']

        # equal path → the mount path itself
        root_storage = Storage(
            name='homeroot', site=site, category='share',
            owner=user, group=group, volume=central,
            static_mount=smount,
        )
        assert root_storage.mount_path == '/home'

        # not under the mount → error
        elsewhere = await _seed_volume(
            site, name='other', host='192.168.211.74',
            host_path='/flash/export/scratch',
        )
        bad = Storage(
            name='bad', site=site, category='share',
            owner=user, group=group, volume=elsewhere,
            static_mount=smount,
        )
        with pytest.raises(ValueError, match='not under'):
            bad.mount_path

        # spec-only static mount → error
        cvmfs = StaticMount(
            name='cvmfs', site=site, fstype='cvmfs',
            spec='cvmfs-config.cern.ch',
            mount_path='/cvmfs/cvmfs-config.cern.ch',
        )
        await cvmfs.insert()
        specbad = Storage(
            name='specbad', site=site, category='share',
            owner=user, group=group, volume=central,
            static_mount=cvmfs,
        )
        with pytest.raises(ValueError, match='spec-only'):
            specbad.mount_path

    async def test_static_mount_validators(self, beanie_client):
        _, _, site = await _seed_storage_actors('smv', 20027)
        volume = await _seed_volume(site)

        with pytest.raises(ValueError, match='volume or spec'):
            StaticMount(name='neither', site=site, fstype='nfs4',
                        mount_path='/x')
        with pytest.raises(ValueError, match='mutually exclusive'):
            StaticMount(name='both', site=site, fstype='nfs4',
                        volume=volume, spec='spec', mount_path='/x')
        with pytest.raises(ValueError, match='requires volume'):
            StaticMount(name='subnospec', site=site, fstype='cvmfs',
                        spec='repo.cern.ch', subpath='sub', mount_path='/x')
        with pytest.raises(ValueError, match='Invalid mount fstype'):
            StaticMount(name='badfs', site=site, fstype='ext4',
                        volume=volume, mount_path='/x')
        # cvmfs spec mount is fine, and device_spec returns the raw spec
        ok = StaticMount(
            name='cvmfs', site=site, fstype='cvmfs',
            spec='cvmfs-config.cern.ch',
            mount_path='/cvmfs/cvmfs-config.cern.ch',
        )
        assert ok.device_spec == 'cvmfs-config.cern.ch'
        assert ok.host_path == ''
        # volume-backed device_spec
        vm = StaticMount(
            name='vmnt', site=site, fstype='nfs4',
            volume=volume, subpath='share', mount_path='/share',
        )
        assert vm.device_spec == 'nas01:/nas01/vol/share'

    async def test_require_fetched_raises_on_unfetched(self, beanie_client):
        user, group, site = await _seed_storage_actors('unf', 20028)
        volume = await _seed_volume(site)
        storage = Storage(
            name='unf', site=site, category='home',
            owner=user, group=group, volume=volume,
        )
        await storage.insert()
        # plain find (no fetch_links) leaves volume as a Link proxy
        fetched = await Storage.find_one(Storage.name == 'unf')
        with pytest.raises(RuntimeError, match='unfetched Link'):
            fetched.host
        # fetched query works
        resolved = await Storage.find_one(
            Storage.name == 'unf', fetch_links=True, nesting_depth=1,
        )
        assert resolved.host == 'nas01'

    async def test_legacy_farm_round_trip(self, beanie_client):
        """The acid test: one 70T group ZFS volume backing three storages —
        its root, a subdir group mount, and a subdir legacy home."""
        owner, group, site = await _seed_storage_actors('ajfinger', 20029)
        volume = await _seed_volume(
            site, name='ajfingergrp', host='nas-4-1',
            host_path='/nas-4-1/ajfingergrp',
            allocations=[StorageAllocation(quota='70T')],
        )
        group_map = AutomountMap(
            name='group', site=site, prefix='/group',
            options=['fstype=nfs', 'actimeo=60', 'vers=4.2'],
        )
        home_map = AutomountMap(
            name='home', site=site, prefix='/home',
            options=['fstype=nfs', 'vers=4.2', 'actimeo=60'],
        )
        await group_map.insert()
        await home_map.insert()

        root = Storage(
            name='ajfingerroot', site=site, category='group',
            owner=owner, group=group, volume=volume, subpath='',
            automount_map=group_map, mount_name='ajfingerroot',
        )
        subdir = Storage(
            name='ajfingergrp', site=site, category='group',
            owner=owner, group=group, volume=volume, subpath='ajfingergrp',
            automount_map=group_map, mount_name='ajfingergrp',
        )
        home = Storage(
            name='maccamp', site=site, category='home',
            owner=owner, group=group, volume=volume, subpath='maccamp',
            automount_map=home_map, mount_name='maccamp',
        )
        for s in (root, subdir, home):
            await s.insert()

        assert root.quota == '70T'
        assert root.host_path == '/nas-4-1/ajfingergrp'
        assert root.mount_path == '/group/ajfingerroot'

        assert subdir.quota is None
        assert subdir.host_path == '/nas-4-1/ajfingergrp/ajfingergrp'
        assert subdir.mount_path == '/group/ajfingergrp'

        assert home.quota is None
        assert home.host_path == '/nas-4-1/ajfingergrp/maccamp'
        assert home.mount_path == '/home/maccamp'


class TestSlurmModels:

    async def test_slurm_tres_validation(self):
        t = SlurmTRES(cpus=4, gpus=2, mem='10G')
        assert t.cpus == 4
        assert t.mem == '10G'

        with pytest.raises(Exception):
            SlurmTRES(mem='bad')

    async def test_slurm_tres_unlimited_defaults_to_none(self):
        # cpus/gpus default to None (= unlimited)
        t = SlurmTRES()
        assert t.cpus is None
        assert t.gpus is None
        assert t.mem is None
        # slurm_* properties translate None back to -1 for outbound rendering
        assert t.slurm_cpus == -1
        assert t.slurm_gpus == -1
        # to_slurm() emits the sacctmgr-friendly TRES string
        assert t.to_slurm() == 'cpu=-1,mem=-1,gres/gpu=-1'

    async def test_slurm_tres_normalizes_minus_one_to_none(self):
        # -1 (and the string '-1') on input is normalized to None for storage.
        t1 = SlurmTRES(cpus=-1, gpus=-1)
        assert t1.cpus is None
        assert t1.gpus is None
        t2 = SlurmTRES(cpus='-1', gpus='-1')
        assert t2.cpus is None
        assert t2.gpus is None
        # Concrete values are preserved.
        t3 = SlurmTRES(cpus=128, gpus=0)
        assert t3.cpus == 128
        assert t3.slurm_cpus == 128
        assert t3.gpus == 0
        assert t3.slurm_gpus == 0  # zero is a real limit, not unlimited

    async def test_slurm_tres_to_slurm_with_values(self):
        t = SlurmTRES(cpus=128, gpus=8, mem='1T')
        # 1T = 1024*1024 MB = 1048576
        assert t.to_slurm() == 'cpu=128,mem=1048576,gres/gpu=8'

    async def test_slurm_tres_mem_is_canonicalized(self):
        # The mem validator shares cheeto.tres.normalize_mem with the CLI.
        assert SlurmTRES(mem='16gb').mem == '16G'
        assert SlurmTRES(mem='16GiB').mem == '16G'
        assert SlurmTRES(mem='1.0T').mem == '1T'
        # Previously '16GB' passed the unanchored pattern and crashed later
        # in size_to_megs; now it renders.
        assert SlurmTRES(mem='16GB').to_slurm() == 'cpu=-1,mem=16384,gres/gpu=-1'
        # Stored forms are untouched on load.
        for stored in ('512000M', '1620G', '2.9296875T'):
            assert SlurmTRES(mem=stored).mem == stored

    async def test_slurm_tres_mem_unlimited_and_zero(self):
        assert SlurmTRES(mem=-1).mem is None
        assert SlurmTRES(mem='-1').mem is None
        assert SlurmTRES(mem='inf').mem is None
        assert SlurmTRES(mem='unlimited').mem is None
        # issue #92: a bare 0 is a real zero limit, not unlimited.
        t = SlurmTRES(mem='0')
        assert t.mem == '0M'
        assert t.to_slurm() == 'cpu=-1,mem=0,gres/gpu=-1'

    async def test_slurm_tres_rejects_bad_values(self):
        from pydantic import ValidationError
        with pytest.raises(ValidationError, match='unit'):
            SlurmTRES(mem='16')
        with pytest.raises(ValidationError):
            SlurmTRES(mem='1K')
        with pytest.raises(ValidationError):
            SlurmTRES(cpus=-5)
        with pytest.raises(ValidationError):
            SlurmTRES(gpus='abc')

    async def test_slurm_tres_count_unlimited_spellings(self):
        t = SlurmTRES(cpus='inf', gpus='unlimited')
        assert t.cpus is None
        assert t.gpus is None
        assert SlurmTRES(cpus='8').cpus == 8

    async def test_slurm_tres_from_parse_tres(self):
        from cheeto.tres import parse_tres
        # issue #91: the singular `gpu=` spelling must reach slurm.
        t = SlurmTRES(**parse_tres('cpus=256,mem=768G,gpu=8'))
        assert t.to_slurm() == 'cpu=256,mem=786432,gres/gpu=8'
        # gpus omitted -> 0, not unlimited.
        t = SlurmTRES(**parse_tres('cpus=256 mem=768G'))
        assert t.to_slurm() == 'cpu=256,mem=786432,gres/gpu=0'

    async def test_slurm_allocation(self):
        a = SlurmAllocation(
            tres=SlurmTRES(cpus=8), comment='test',
        )
        assert a.tres.cpus == 8
        assert a.comment == 'test'
        # SlurmAllocation is now a Document — it has BaseDocument timestamps
        assert a.created_at is not None
        assert a.updated_at is not None

    async def test_slurm_allocation_mem_normalized_on_load(self, beanie_client):
        # Beanie runs the SlurmTRES validators on every load, so a document
        # written by an older cheeto (or by hand) is canonicalized on read.
        from bson import ObjectId
        collection = SlurmAllocation.get_pymongo_collection()
        ids = {}
        for stored in ('1620G', '10g', '16GB', None):
            oid = ObjectId()
            await collection.insert_one({
                '_id': oid,
                'tres': {'cpus': 8, 'gpus': None, 'mem': stored},
                'comment': 'raw',
            })
            ids[stored] = oid
        for stored, expected in (('1620G', '1620G'), ('10g', '10G'),
                                 ('16GB', '16G'), (None, None)):
            fetched = await SlurmAllocation.get(ids[stored])
            assert fetched is not None
            assert fetched.tres.mem == expected
            assert fetched.tres.gpus is None

    async def test_storage_allocation_validation(self):
        a = StorageAllocation(quota='100G', comment='ok')
        assert a.quota == '100G'

        with pytest.raises(Exception):
            StorageAllocation(quota='bad')


# ---------------------------------------------------------------------------
# Operation tests
# ---------------------------------------------------------------------------


class TestCreateSiteOp:

    async def test_create_site(self, beanie_client):
        site = await CreateSite.run(
            beanie_client, None,
            name='opsite', fqdn='opsite.hpc.test',
        )
        assert site.name == 'opsite'

        fetched = await Site.find_one(Site.name == 'opsite')
        assert fetched is not None

        # History entry created
        hist = await History.find_one(History.op == 'create_site')
        assert hist is not None
        assert hist.changes['name'] == 'opsite'
        assert hist.author is None  # bootstrap, no author

    async def test_create_site_duplicate(self, beanie_client):
        await CreateSite.run(
            beanie_client, None, name='dup', fqdn='dup.test',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateSite.run(
                beanie_client, None, name='dup', fqdn='dup2.test',
            )


class TestSiteAliases:
    """`Site.aliases`, the `find_site` resolver, and the add/remove ops."""

    async def test_default_empty(self, beanie_client):
        site = await CreateSite.run(
            beanie_client, None, name='al_site', fqdn='al.test',
        )
        assert site.aliases == []

    async def test_find_site_resolves_name_fqdn_and_alias(self, beanie_client):
        from cheeto.queries import find_site

        site = Site(name='al_a', fqdn='al-a.test', aliases=['short', 'legacy'])
        await site.insert()

        for value in ('al_a', 'al-a.test', 'short', 'legacy'):
            resolved = await find_site(value)
            assert resolved is not None and resolved.name == 'al_a'
        assert await find_site('nope') is None

    async def test_add_alias_appends_and_idempotent(self, beanie_client):
        from cheeto.queries import find_site

        await CreateSite.run(beanie_client, None, name='al_b', fqdn='al-b.test')
        await AddSiteAlias.run(beanie_client, None, sitename='al_b', alias='bee')
        # re-adding is a no-op, not an error
        await AddSiteAlias.run(beanie_client, None, sitename='al_b', alias='bee')

        site = await Site.find_one(Site.name == 'al_b')
        assert site.aliases == ['bee']
        resolved = await find_site('bee')
        assert resolved is not None and resolved.name == 'al_b'

    async def test_add_alias_rejects_collision(self, beanie_client):
        await CreateSite.run(beanie_client, None, name='al_c', fqdn='al-c.test')
        await CreateSite.run(beanie_client, None, name='al_d', fqdn='al-d.test')
        await AddSiteAlias.run(beanie_client, None, sitename='al_c', alias='dup')

        # alias already used by al_c
        with pytest.raises(ValueError, match='already resolves'):
            await AddSiteAlias.run(
                beanie_client, None, sitename='al_d', alias='dup',
            )
        # alias equal to another site's name / fqdn
        with pytest.raises(ValueError, match='already resolves'):
            await AddSiteAlias.run(
                beanie_client, None, sitename='al_d', alias='al_c',
            )
        with pytest.raises(ValueError, match='already resolves'):
            await AddSiteAlias.run(
                beanie_client, None, sitename='al_d', alias='al-c.test',
            )

    async def test_remove_alias_and_idempotent(self, beanie_client):
        await CreateSite.run(beanie_client, None, name='al_e', fqdn='al-e.test')
        await AddSiteAlias.run(beanie_client, None, sitename='al_e', alias='eee')
        await RemoveSiteAlias.run(
            beanie_client, None, sitename='al_e', alias='eee',
        )
        site = await Site.find_one(Site.name == 'al_e')
        assert site.aliases == []
        # removing a missing alias is a no-op, not an error
        await RemoveSiteAlias.run(
            beanie_client, None, sitename='al_e', alias='eee',
        )

    async def test_alias_ops_unknown_site_error(self, beanie_client):
        with pytest.raises(ValueError, match='does not exist'):
            await AddSiteAlias.run(
                beanie_client, None, sitename='nope', alias='x',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await RemoveSiteAlias.run(
                beanie_client, None, sitename='nope', alias='x',
            )


class TestCreateUserOp:

    async def test_create_user(self, beanie_client):
        user, group = await CreateUser.run(
            beanie_client, None,
            name='opuser', email='op@test.com', uid=40000,
            fullname='Op User',
        )
        assert user.name == 'opuser'
        assert user.uid == 40000
        assert user.gid == 40000
        assert user.home_directory == '/home/opuser'
        assert group.name == 'opuser'
        assert group.gid == 40000
        assert group.type == 'user'

        hist = await History.find_one(History.op == 'create_user')
        assert hist is not None
        assert hist.changes['username'] == 'opuser'

    async def test_create_user_custom_gid(self, beanie_client):
        user, group = await CreateUser.run(
            beanie_client, None,
            name='giduser', email='gid@test.com', uid=40001,
            fullname='GID User', gid=50001,
        )
        assert user.gid == 50001
        assert group.gid == 50001

    async def test_create_user_duplicate(self, beanie_client):
        await CreateUser.run(
            beanie_client, None,
            name='dupuser', email='dup@test.com', uid=40002,
            fullname='Dup User',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateUser.run(
                beanie_client, None,
                name='dupuser', email='dup2@test.com', uid=40003,
                fullname='Dup User 2',
            )

    async def test_create_system_user(self, beanie_client):
        user, group = await CreateSystemUser.run(
            beanie_client, None,
            name='sysuser', email='sys@test.com', fullname='Sys User',
        )
        assert user.type == 'system'
        assert user.uid >= 4_000_000_000
        assert user.shell == '/usr/sbin/nologin'

    async def test_create_user_with_password_hashes(self, beanie_client):
        plaintext = 'initial-password'
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='pwuser', email='pw@test.com', uid=41500,
            fullname='PW User', password=plaintext,
        )
        assert user.password is not None
        assert user.password != plaintext
        assert user.password.startswith('$y$')

    async def test_create_system_user_with_password_hashes(self, beanie_client):
        plaintext = 'sys-init-password'
        user, _ = await CreateSystemUser.run(
            beanie_client, None,
            name='syspwuser', email='sys@test.com', fullname='Sys PW',
            password=plaintext,
        )
        assert user.password is not None
        assert user.password != plaintext
        assert user.password.startswith('$y$')

    async def test_create_user_with_ssh_key(self, beanie_client):
        key = 'ssh-ed25519 AAAA test@host'
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='keyopuser', email='key@test.com', uid=41600,
            fullname='Key Op User', ssh_key=key,
        )
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert len(keys) == 1
        assert keys[0].key == key

    async def test_create_user_without_ssh_key(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='nokeyuser', email='nokey@test.com', uid=41601,
            fullname='No Key User',
        )
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert keys == []

    async def test_create_user_blank_ssh_key_not_persisted(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='blankkeyuser', email='blank@test.com', uid=41602,
            fullname='Blank Key User', ssh_key='   ',
        )
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert keys == []


CLASS_EXPIRY = datetime.datetime(2027, 6, 30, tzinfo=datetime.timezone.utc)


class TestCreateClassUsersOp:

    async def _seed_class_site(self, beanie_client, *, name='clsite',
                               fqdn='cl.test'):
        """Site with a central home volume, home defaults, and a 'home'
        automount map: the batch op provisions a home per user."""
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name=name, fqdn=fqdn)
        await site.insert()
        await _seed_volume(site, name='home', host='flash01',
                           host_path='/flash/export/home')
        amap = AutomountMap(name='home', site=site, prefix='/home',
                            options=['fstype=nfs'])
        await amap.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=name,
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        return site

    async def test_happy_path(self, beanie_client):
        from cheeto.constants import MIN_CLASS_ID

        await self._seed_class_site(beanie_client)
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='ecl243', count=3, email='instructor@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        assert [u.name for u, _ in results] == [
            'ecl243-1', 'ecl243-2', 'ecl243-3',
        ]
        plaintexts = [pw for _, pw in results]
        assert all(plaintexts)
        assert len(set(plaintexts)) == 3

        for user, plaintext in results:
            assert user.type == 'class'
            assert user.gid == user.uid
            assert user.fullname == user.name
            assert user.home_directory == f'/home/{user.name}'
            assert user.password is not None
            assert user.password != plaintext
            assert user.password.startswith('$y$')
            assert user.status.status_name == 'active'
            assert {ag.access_name for ag in user.access} == {
                'login-ssh', 'slurm',
            }
            assert user.expires_at == CLASS_EXPIRY
            personal = await Group.find_one(Group.name == user.name)
            assert personal is not None
            assert personal.type == 'user'
            assert personal.gid == user.uid

            usi = await UserSiteInfo.find_one(
                UserSiteInfo.user.id == user.id,
                fetch_links=True, nesting_depth=1,
            )
            assert usi is not None
            assert usi.status.status_name == 'active'

            volume = await StorageVolume.find_one(
                StorageVolume.name == f'home/{user.name}',
                fetch_links=True, nesting_depth=1,
            )
            assert volume is not None
            assert volume.quota == '20G'
            assert volume.parent.name == 'home'
            storage = await Storage.find_one(
                Storage.name == user.name, fetch_links=True, nesting_depth=2,
            )
            assert storage is not None
            assert storage.category == 'home'
            assert storage.mount_path == f'/home/{user.name}'

        assert await GroupMembership.find_all().count() == 0

        uids = [u.uid for u, _ in results]
        assert uids == [MIN_CLASS_ID, MIN_CLASS_ID + 1, MIN_CLASS_ID + 2]

        hist = await History.find_one(History.op == 'create_class_users')
        assert hist is not None
        assert hist.changes['usernames'] == [u.name for u, _ in results]
        assert hist.changes['count'] == 3
        assert hist.changes['home_mechanism'] == 'automount:home'
        assert hist.changes['has_passwords'] is True
        for plaintext in plaintexts:
            assert plaintext not in repr(hist.changes)

    async def test_padding_width_two(self, beanie_client):
        await self._seed_class_site(beanie_client)
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='pad', count=10, email='pad@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        names = [u.name for u, _ in results]
        assert names[0] == 'pad-01'
        assert names[8] == 'pad-09'
        assert names[9] == 'pad-10'

    async def test_start_at_extends_existing_class(self, beanie_client):
        from cheeto.constants import MIN_CLASS_ID

        await self._seed_class_site(beanie_client)
        await CreateClassUsers.run(
            beanie_client, None,
            prefix='ext', count=3, email='ext@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='ext', count=2, start_at=4, email='ext@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        assert [u.name for u, _ in results] == ['ext-4', 'ext-5']
        assert [u.uid for u, _ in results] == [
            MIN_CLASS_ID + 3, MIN_CLASS_ID + 4,
        ]
        hists = await History.find(
            History.op == 'create_class_users',
        ).sort('+timestamp').to_list()
        assert len(hists) == 2
        assert hists[0].changes['start_at'] == 1
        assert hists[1].changes['start_at'] == 4

    async def test_start_at_padding_crosses_boundary(self, beanie_client):
        # Width comes from the largest generated number, not count.
        await self._seed_class_site(beanie_client)
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='xb', count=3, start_at=9, email='xb@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        assert [u.name for u, _ in results] == ['xb-09', 'xb-10', 'xb-11']

    async def test_start_at_overlap_rolls_back(self, beanie_client):
        await self._seed_class_site(beanie_client)
        await CreateClassUsers.run(
            beanie_client, None,
            prefix='ov', count=3, email='ov@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        with pytest.raises(ValueError, match=r'User\(s\) already exist: ov-3'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='ov', count=2, start_at=3, email='ov@test.com',
                expires_at=CLASS_EXPIRY, site_name='clsite',
            )
        assert await User.find_one(User.name == 'ov-4') is None

    async def test_start_at_zero_rejected(self, beanie_client):
        with pytest.raises(ValueError, match='start_at must be'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='sz', count=2, start_at=0, email='sz@test.com',
                expires_at=CLASS_EXPIRY, site_name='anysite',
            )
        assert await User.find_all().count() == 0
        assert await History.find_one(
            History.op == 'create_class_users') is None

    async def test_uid_blocks_are_sequential(self, beanie_client):
        from cheeto.constants import MIN_CLASS_ID

        await self._seed_class_site(beanie_client)
        first = await CreateClassUsers.run(
            beanie_client, None,
            prefix='blocka', count=3, email='a@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        second = await CreateClassUsers.run(
            beanie_client, None,
            prefix='blockb', count=2, email='b@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        assert [u.uid for u, _ in first] == [
            MIN_CLASS_ID, MIN_CLASS_ID + 1, MIN_CLASS_ID + 2,
        ]
        assert [u.uid for u, _ in second] == [
            MIN_CLASS_ID + 3, MIN_CLASS_ID + 4,
        ]

    async def test_uid_scan_ignores_system_range(self, beanie_client):
        # Pins the _get_next_id(MIN_CLASS_ID, MIN_LABGROUP_ID) cap: a system
        # uid above the class band must not become the scan's max.
        from cheeto.constants import MIN_CLASS_ID

        await self._seed_class_site(beanie_client)
        await User(
            name='sysabove', email='sys@test.com',
            uid=4_000_000_001, gid=4_000_000_001,
            fullname='Sys Above', home_directory='/home/sysabove',
        ).insert()
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='capped', count=2, email='cap@test.com',
            expires_at=CLASS_EXPIRY, site_name='clsite',
        )
        assert [u.uid for u, _ in results] == [
            MIN_CLASS_ID, MIN_CLASS_ID + 1,
        ]

    async def test_group_membership_edges(self, beanie_client):
        from cheeto.queries import group_members_at_site

        site = await self._seed_class_site(beanie_client)
        group = await CreateGroup.run(
            beanie_client, None, name='clgroup', gid=61234,
        )
        results = await CreateClassUsers.run(
            beanie_client, None,
            prefix='clgrp', count=3, email='clg@test.com',
            expires_at=CLASS_EXPIRY,
            site_name='clsite', group_name='clgroup',
        )
        roster = await group_members_at_site(group, site)
        assert roster['members'] == [u.name for u, _ in results]
        edges = await GroupMembership.find(
            GroupMembership.group.id == group.id,
        ).to_list()
        assert all(e.roles == ['member'] for e in edges)

        # Presence records: one for the class group, one per personal group.
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count() == 1
        for user, _ in results:
            personal = await Group.find_one(
                Group.name == user.name, Group.type == 'user',
            )
            assert await GroupSiteInfo.find(
                GroupSiteInfo.group.id == personal.id,
                GroupSiteInfo.site.id == site.id,
            ).count() == 1

    async def test_nonexistent_site_and_group(self, beanie_client):
        with pytest.raises(ValueError, match='Site .* does not exist'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='badsite', count=2, email='bs@test.com',
                expires_at=CLASS_EXPIRY, site_name='nope',
            )
        await Site(name='okgsite', fqdn='okg.test').insert()
        with pytest.raises(ValueError, match='Group .* does not exist'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='badgrp', count=2, email='bg@test.com',
                expires_at=CLASS_EXPIRY,
                site_name='okgsite', group_name='nope',
            )
        assert await User.find(User.type == 'class').count() == 0

    async def test_site_without_home_defaults_rolls_back(self, beanie_client):
        # Home provisioning fails mid-loop (after the first user insert);
        # the transaction must roll the whole batch back.
        await Site(name='nodefsite', fqdn='nodef.test').insert()
        with pytest.raises(ValueError, match='no default home volume'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='nodef', count=2, email='nd@test.com',
                expires_at=CLASS_EXPIRY, site_name='nodefsite',
            )
        assert await User.find_all().count() == 0
        assert await StorageVolume.find_all().count() == 0
        assert await History.find_one(
            History.op == 'create_class_users') is None

    async def test_invalid_construction_rejected(self, beanie_client):
        with pytest.raises(ValueError, match='count must be'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='zero', count=0, email='z@test.com',
                expires_at=CLASS_EXPIRY, site_name='anysite',
            )
        with pytest.raises(ValueError, match='require an expiration'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='noexp', count=2, email='ne@test.com',
                expires_at=None, site_name='anysite',
            )
        with pytest.raises(ValueError, match='Invalid prefix'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='Bad_Prefix', count=2, email='bp@test.com',
                expires_at=CLASS_EXPIRY, site_name='anysite',
            )
        with pytest.raises(ValueError, match='32 character'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='a' * 30, count=10, email='lg@test.com',
                expires_at=CLASS_EXPIRY, site_name='anysite',
            )
        assert await User.find_all().count() == 0
        assert await History.find_one(
            History.op == 'create_class_users') is None

    async def test_user_collision_rolls_back_batch(self, beanie_client):
        await self._seed_class_site(beanie_client)
        await CreateUser.run(
            beanie_client, None,
            name='cls-2', email='pre@test.com', uid=45000,
            fullname='Pre Existing',
        )
        with pytest.raises(ValueError, match=r'User\(s\) already exist: cls-2'):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='cls', count=3, email='c@test.com',
                expires_at=CLASS_EXPIRY, site_name='clsite',
            )
        assert await User.find_one(User.name == 'cls-1') is None
        assert await User.find_one(User.name == 'cls-3') is None
        assert await StorageVolume.find_one(
            StorageVolume.name == 'home/cls-1') is None
        assert await History.find_one(
            History.op == 'create_class_users') is None

    async def test_personal_group_collision_rejected(self, beanie_client):
        await self._seed_class_site(beanie_client)
        await Group(name='gcls-2', gid=62000, type='group').insert()
        with pytest.raises(
            ValueError, match=r'Group\(s\) already exist: gcls-2',
        ):
            await CreateClassUsers.run(
                beanie_client, None,
                prefix='gcls', count=3, email='g@test.com',
                expires_at=CLASS_EXPIRY, site_name='clsite',
            )
        assert await User.find_all().count() == 0


class TestUserMutationOps:

    @pytest_asyncio.fixture(loop_scope="session")
    async def user(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='mutuser', email='mut@test.com', uid=41000,
            fullname='Mut User',
        )
        return user

    async def test_set_user_status(self, beanie_client, user):
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='inactive', reason='testing',
        )
        fetched = await User.find_one(
            User.name == 'mutuser', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status is not None
        assert fetched.status.status_name == 'inactive'
        assert any('status=inactive' in c for c in fetched.comments)

    async def _site_with_usi(self, user, *, usi_status):
        site = Site(name='mut_site', fqdn='mut.test')
        await site.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link(usi_status) if usi_status else None,
        ).insert()
        return site

    async def test_set_user_status_site_redundant_cleared(
        self, beanie_client, user,
    ):
        # Global status is 'active'; setting the per-site status to 'active'
        # too is redundant, so it should be stored as None (fall back).
        site = await self._site_with_usi(user, usi_status='inactive')
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='active', reason='r', site='mut_site',
        )
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        )
        assert usi.status is None

    async def test_set_user_status_site_divergent_kept(
        self, beanie_client, user,
    ):
        # A per-site status that differs from the global one is a real
        # override and must be stored.
        site = await self._site_with_usi(user, usi_status='active')
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='disabled', reason='r', site='mut_site',
        )
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
            fetch_links=True, nesting_depth=1,
        )
        assert usi.status is not None
        assert usi.status.status_name == 'disabled'

    async def test_set_user_status_site_reset(self, beanie_client, user):
        from datetime import datetime as _dt
        site = await self._site_with_usi(user, usi_status='disabled')
        usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == user.id)
        usi.expires_at = _dt(2030, 1, 1)
        await usi.save()

        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', reason='r', site='mut_site', reset=True,
        )
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        )
        assert usi.status is None
        assert usi.expires_at is None

    async def _set_status_with_expiry(self, beanie_client, user, status):
        from datetime import datetime as _dt
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status=status, reason='seed',
        )
        fetched = await User.find_one(User.name == 'mutuser')
        fetched.expires_at = _dt(2020, 6, 1)
        await fetched.save()

    @pytest.mark.parametrize('prior', ['inactive', 'disabled', 'offboarding'])
    async def test_reactivation_clears_expiry(
        self, beanie_client, user, prior,
    ):
        # Reactivating from ANY non-active status must drop the stale
        # expiry, or it keeps projecting a past LDAP shadowExpire that
        # blocks login (the reaped-then-reactivated regression).
        await self._set_status_with_expiry(beanie_client, user, prior)
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='active', reason='back',
        )
        fetched = await User.find_one(
            User.name == 'mutuser', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == 'active'
        assert fetched.expires_at is None

    async def test_active_to_active_keeps_expiry(self, beanie_client, user):
        # A deliberately-set expiry on an already-active account (class
        # users) survives a redundant re-set to active.
        from datetime import datetime as _dt
        fetched = await User.find_one(User.name == 'mutuser')
        fetched.expires_at = _dt(2030, 6, 1)
        await fetched.save()
        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='active', reason='noop',
        )
        fetched = await User.find_one(User.name == 'mutuser')
        assert fetched.expires_at == _dt(2030, 6, 1)

    async def test_site_reactivation_clears_site_expiry(
        self, beanie_client, user,
    ):
        # Per-site mirror: explicit active override from a non-active
        # per-site status drops usi.expires_at; global expiry untouched.
        from datetime import datetime as _dt
        site = await self._site_with_usi(user, usi_status='disabled')
        usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == user.id)
        usi.expires_at = _dt(2020, 6, 1)
        await usi.save()
        fetched = await User.find_one(User.name == 'mutuser')
        fetched.expires_at = _dt(2030, 6, 1)
        await fetched.save()

        await SetUserStatus.run(
            beanie_client, None,
            name='mutuser', status='active', reason='r', site='mut_site',
        )
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        )
        assert usi.expires_at is None
        fetched = await User.find_one(User.name == 'mutuser')
        assert fetched.expires_at == _dt(2030, 6, 1)

    async def test_set_user_status_reset_requires_site(
        self, beanie_client, user,
    ):
        with pytest.raises(ValueError, match='reset requires a site'):
            await SetUserStatus.run(
                beanie_client, None,
                name='mutuser', reason='r', reset=True,
            )

    async def test_set_user_status_requires_status_without_reset(
        self, beanie_client, user,
    ):
        with pytest.raises(ValueError, match='status is required'):
            await SetUserStatus.run(
                beanie_client, None, name='mutuser', reason='r',
            )

    async def test_set_user_type(self, beanie_client, user):
        await SetUserType.run(
            beanie_client, None, name='mutuser', type='admin',
        )
        fetched = await User.find_one(User.name == 'mutuser')
        assert fetched.type == 'admin'

    async def test_set_user_shell(self, beanie_client, user):
        await SetUserShell.run(
            beanie_client, None, name='mutuser', shell='/bin/zsh',
        )
        fetched = await User.find_one(User.name == 'mutuser')
        assert fetched.shell == '/bin/zsh'

    async def test_add_remove_access(self, beanie_client, user):
        await AddUserAccess.run(
            beanie_client, None,
            name='mutuser', access='slurm',
        )
        fetched = await User.find_one(
            User.name == 'mutuser', fetch_links=True, nesting_depth=1,
        )
        assert 'slurm' in {ag.access_name for ag in fetched.access}

        await RemoveUserAccess.run(
            beanie_client, None,
            name='mutuser', access='slurm',
        )
        fetched = await User.find_one(
            User.name == 'mutuser', fetch_links=True, nesting_depth=1,
        )
        assert 'slurm' not in {ag.access_name for ag in fetched.access}

    async def test_add_comment(self, beanie_client, user):
        await AddUserComment.run(
            beanie_client, None,
            name='mutuser', comment='test comment',
        )
        fetched = await User.find_one(User.name == 'mutuser')
        assert 'test comment' in fetched.comments

    async def test_set_user_password_hashes(self, beanie_client, user):
        plaintext = 'correct-horse-battery-staple'
        await SetUserPassword.run(
            beanie_client, None,
            name='mutuser', password=plaintext,
        )
        fetched = await User.find_one(User.name == 'mutuser')
        assert fetched.password is not None
        assert fetched.password != plaintext
        assert fetched.password.startswith('$y$')

    async def test_set_user_password_differs_per_call(self, beanie_client, user):
        plaintext = 'same-password'
        await SetUserPassword.run(
            beanie_client, None, name='mutuser', password=plaintext,
        )
        first = (await User.find_one(User.name == 'mutuser')).password
        await SetUserPassword.run(
            beanie_client, None, name='mutuser', password=plaintext,
        )
        second = (await User.find_one(User.name == 'mutuser')).password
        # Same plaintext + random salt => different hashes
        assert first != second


class TestUserSetPasswordCmd:
    """`cheeto ng user set password` command body: several --user targets
    and the --file output, which uses the `user new class` file format."""

    async def _seed(self, beanie_client, names):
        for i, name in enumerate(names):
            await CreateUser.run(
                beanie_client, None,
                name=name, email=f'{name}@test.com', uid=42000 + i,
                fullname=f'Pw {name}',
            )

    async def _hashes(self, names):
        hashes = {}
        for name in names:
            user = await User.find_one(User.name == name)
            hashes[name] = None if user is None else user.password
        return hashes

    @staticmethod
    def _args(db, users, file=None):
        from types import SimpleNamespace
        return SimpleNamespace(db=db, author=None, user=list(users), file=file)

    @staticmethod
    async def _run(args):
        # @commands.register wraps the coroutine in a ponderosa SubCmd.
        from cheeto.cmds.ng.user import user_password
        return await user_password.func(args)

    @staticmethod
    def _read_credentials(path):
        lines = path.read_text().splitlines()
        return [tuple(line.split(' ', 1)) for line in lines]

    async def test_writes_file_for_all_users(self, beanie_client, tmp_path):
        import stat
        from cheeto.encrypt import get_mcf_hasher

        names = ['pwa', 'pwb']
        await self._seed(beanie_client, names)
        before = await self._hashes(names)
        path = tmp_path / 'class.pw'

        rc = await self._run(self._args(beanie_client, names, path))

        assert rc == 0
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        credentials = self._read_credentials(path)
        assert [name for name, _ in credentials] == names
        after = await self._hashes(names)
        hasher = get_mcf_hasher()
        for name, plaintext in credentials:
            assert plaintext
            assert after[name].startswith('$y$')
            assert after[name] != before[name]
            # Raises if the file's plaintext does not match the stored hash.
            hasher.compare(plaintext.encode(), after[name].encode())

    async def test_missing_user_does_not_block_others(self, beanie_client,
                                                      tmp_path):
        await self._seed(beanie_client, ['pwa'])
        before = await self._hashes(['pwa'])
        path = tmp_path / 'class.pw'

        rc = await self._run(
            self._args(beanie_client, ['pwa', 'nosuch'], path),
        )

        assert rc == 1
        credentials = self._read_credentials(path)
        assert [name for name, _ in credentials] == ['pwa']
        after = await self._hashes(['pwa'])
        assert after['pwa'] != before['pwa']

    async def test_all_missing_leaves_no_file(self, beanie_client, tmp_path):
        path = tmp_path / 'class.pw'
        rc = await self._run(
            self._args(beanie_client, ['nosuch', 'nosuch2'], path),
        )

        assert rc == 1
        assert not path.exists()

    async def test_unwritable_file_changes_nothing(self, beanie_client,
                                                   tmp_path):
        await self._seed(beanie_client, ['pwa'])
        before = await self._hashes(['pwa'])
        path = tmp_path / 'missing-dir' / 'class.pw'

        rc = await self._run(self._args(beanie_client, ['pwa'], path))

        assert rc == 1
        assert not path.exists()
        assert (await self._hashes(['pwa'])) == before

    async def test_console_output_without_file(self, beanie_client):
        names = ['pwa', 'pwb']
        await self._seed(beanie_client, names)
        before = await self._hashes(names)

        rc = await self._run(self._args(beanie_client, names))

        assert rc == 0
        after = await self._hashes(names)
        for name in names:
            assert after[name] != before[name]


class TestSiteUserOps:

    async def test_add_and_remove_site_user(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='siteuser', email='su@test.com', uid=42000,
            fullname='Site User',
        )
        await CreateSite.run(
            beanie_client, None, name='susite', fqdn='su.test',
        )

        usi = await AddSiteUser.run(
            beanie_client, None,
            user_name='siteuser', site_name='susite',
        )
        assert usi is not None

        fetched = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            fetch_links=True, nesting_depth=1,
        )
        assert fetched is not None
        assert fetched.status is not None
        assert fetched.status.status_name == 'active'

        # The personal group followed its owner onto the site.
        personal = await Group.find_one(
            Group.name == 'siteuser', Group.type == 'user',
        )
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == personal.id,
        ).count() == 1

        await RemoveSiteUser.run(
            beanie_client, None,
            user_name='siteuser', site_name='susite',
        )
        fetched = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
        )
        assert fetched is None
        # ...and left with them (no home storage at the site).
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == personal.id,
        ).count() == 0

    async def test_add_site_user_duplicate(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='dupsite', email='ds@test.com', uid=42001,
            fullname='Dup Site',
        )
        await CreateSite.run(
            beanie_client, None, name='dssite', fqdn='ds.test',
        )
        await AddSiteUser.run(
            beanie_client, None,
            user_name='dupsite', site_name='dssite',
        )
        with pytest.raises(ValueError, match='already on site'):
            await AddSiteUser.run(
                beanie_client, None,
                user_name='dupsite', site_name='dssite',
            )


    async def _remove_setup(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='rmsite', email='rm@test.com', uid=42010,
            fullname='Rm Site',
        )
        await Site(name='rmsite-a', fqdn='a.test').insert()
        await Site(name='rmsite-b', fqdn='b.test').insert()
        for site_name in ('rmsite-a', 'rmsite-b'):
            await AddSiteUser.run(
                beanie_client, None, user_name='rmsite', site_name=site_name,
            )
        await CreateGroup.run(beanie_client, None, name='rmgrp1', gid=62010)
        await CreateGroup.run(beanie_client, None, name='rmgrp2', gid=62011)
        for site_name in ('rmsite-a', 'rmsite-b'):
            await AddGroupMember.run(
                beanie_client, None, group_name='rmgrp1',
                user_name='rmsite', site_name=site_name,
            )
        await AddGroupSponsor.run(
            beanie_client, None, group_name='rmgrp2',
            user_name='rmsite', site_name='rmsite-a',
        )
        await AddGroupSudoer.run(
            beanie_client, None, group_name='rmgrp2',
            user_name='rmsite', site_name='rmsite-a',
        )
        for site_name in ('rmsite-a', 'rmsite-b'):
            await CreateSlurmAccount.run(
                beanie_client, None, site_name=site_name,
                group_name='rmgrp1', coordinators=['rmsite'],
            )
        return user

    @staticmethod
    async def _edges(user, site_name):
        site = await Site.find_one(Site.name == site_name)
        return await GroupMembership.find(
            GroupMembership.user.id == user.id,
            GroupMembership.site.id == site.id,
        ).to_list()

    @staticmethod
    async def _coordinator_ids(site_name):
        from ..models.base import link_target_id
        site = await Site.find_one(Site.name == site_name)
        acct = await SlurmAccount.find_one(SlurmAccount.site.id == site.id)
        return {link_target_id(c) for c in acct.coordinators}

    async def test_remove_site_user_cascades_site_references(
        self, beanie_client,
    ):
        from cheeto.queries import group_members_at_site
        user = await self._remove_setup(beanie_client)
        grp2 = await Group.find_one(Group.name == 'rmgrp2')
        dirty_before = (await Group.get(grp2.id)).ldap.modified_at

        result = await RemoveSiteUser.run(
            beanie_client, None, user_name='rmsite', site_name='rmsite-a',
        )
        assert result == {
            'memberships_deleted': 2,
            'coordinator_accounts': ['rmgrp1'],
        }
        # Every role at the site is gone, sponsor included...
        assert await self._edges(user, 'rmsite-a') == []
        site_a = await Site.find_one(Site.name == 'rmsite-a')
        roster = await group_members_at_site(grp2, site_a)
        assert 'rmsite' not in roster['sponsors']
        assert 'rmsite' not in roster['sudoers']
        assert user.id not in await self._coordinator_ids('rmsite-a')
        # ...and the other site is untouched.
        assert len(await self._edges(user, 'rmsite-b')) == 1
        assert user.id in await self._coordinator_ids('rmsite-b')
        # Per-document deletes fire the edge hook, re-dirtying the group.
        assert (await Group.get(grp2.id)).ldap.modified_at > dirty_before

        hist = await History.find_one(History.op == 'remove_site_user')
        assert hist.changes['memberships_deleted'] == 2
        assert hist.changes['coordinator_accounts'] == ['rmgrp1']

    async def test_remove_site_user_cleans_orphan_edges(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='orphan', email='or@test.com', uid=42011,
            fullname='Orphan',
        )
        site = Site(name='orsite', fqdn='or.test')
        await site.insert()
        group = await CreateGroup.run(
            beanie_client, None, name='orgrp', gid=62012,
        )
        # Pre-fix data: an edge with no UserSiteInfo.
        await GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        ).insert()

        result = await RemoveSiteUser.run(
            beanie_client, None, user_name='orphan', site_name='orsite',
        )
        assert result['memberships_deleted'] == 1
        assert await self._edges(user, 'orsite') == []

    async def test_remove_site_user_not_on_site(self, beanie_client):
        await CreateUser.run(
            beanie_client, None,
            name='nosite', email='ns@test.com', uid=42012,
            fullname='No Site',
        )
        await Site(name='nssite', fqdn='ns.test').insert()
        with pytest.raises(ValueError, match='not on site'):
            await RemoveSiteUser.run(
                beanie_client, None, user_name='nosite', site_name='nssite',
            )


class TestBackfillUserSiteInfo:

    async def _seed(self, beanie_client):
        site_a = Site(name='bfa', fqdn='bfa.test')
        site_b = Site(name='bfb', fqdn='bfb.test')
        await site_a.insert()
        await site_b.insert()
        group = await CreateGroup.run(
            beanie_client, None, name='bfgrp', gid=62020,
        )
        users = {}
        for i, name in enumerate(('bfmember', 'bfsponsor', 'bfpresent',
                                  'bfother')):
            users[name], _ = await CreateUser.run(
                beanie_client, None,
                name=name, email=f'{name}@test.com', uid=42020 + i,
                fullname=name,
            )
        await AddSiteUser.run(
            beanie_client, None, user_name='bfpresent', site_name='bfa',
        )
        # Raw inserts: the pre-fix state the membership ops used to leave.
        for name, roles, site in (
            ('bfmember', ['member'], site_a),
            ('bfsponsor', ['sponsor'], site_a),
            ('bfpresent', ['member'], site_a),
            ('bfother', ['slurmer'], site_b),
        ):
            await GroupMembership(
                user=users[name], group=group, site=site, roles=roles,
            ).insert()
        return users, site_a, site_b

    @staticmethod
    async def _usi_names(site):
        usis = await UserSiteInfo.find(
            UserSiteInfo.site.id == site.id, fetch_links=True,
        ).to_list()
        return sorted(u.user.name for u in usis)

    async def test_dry_run_writes_nothing(self, beanie_client):
        _, site_a, site_b = await self._seed(beanie_client)
        report = await BackfillUserSiteInfo.run(
            beanie_client, None, dry_run=True,
        )
        assert report['bfa'] == {'created': ['bfmember'], 'existing': 1}
        assert report['bfb'] == {'created': ['bfother'], 'existing': 0}
        assert await self._usi_names(site_a) == ['bfpresent']
        assert await self._usi_names(site_b) == []

    async def test_backfill_creates_missing_and_is_idempotent(
        self, beanie_client,
    ):
        _, site_a, site_b = await self._seed(beanie_client)
        await BackfillUserSiteInfo.run(beanie_client, None)
        # Sponsor-only edge is left alone.
        assert await self._usi_names(site_a) == ['bfmember', 'bfpresent']
        assert await self._usi_names(site_b) == ['bfother']
        created = await UserSiteInfo.find_one(
            UserSiteInfo.site.id == site_b.id,
        )
        assert created.status is None

        again = await BackfillUserSiteInfo.run(beanie_client, None)
        assert again['bfa']['created'] == []
        assert again['bfb']['created'] == []

    async def test_site_filter(self, beanie_client):
        _, site_a, site_b = await self._seed(beanie_client)
        report = await BackfillUserSiteInfo.run(
            beanie_client, None, site_name='bfb',
        )
        assert list(report) == ['bfb']
        assert await self._usi_names(site_a) == ['bfpresent']
        assert await self._usi_names(site_b) == ['bfother']


class TestGroupOps:

    async def test_create_group(self, beanie_client):
        group = await CreateGroup.run(
            beanie_client, None,
            name='opgroup', gid=60000,
        )
        assert group.name == 'opgroup'
        assert group.gid == 60000
        assert group.type == 'group'

    async def test_create_system_group(self, beanie_client):
        group = await CreateSystemGroup.run(
            beanie_client, None, name='sysgroup',
        )
        assert group.type == 'system'
        assert group.gid >= 4_000_000_000

    async def test_create_group_from_sponsor(self, beanie_client):
        from cheeto.queries import group_members_at_site

        user, _ = await CreateUser.run(
            beanie_client, None,
            name='sponsor', email='sp@test.com', uid=43000,
            fullname='Sponsor User',
        )
        site = Site(name='sponsorsite', fqdn='sponsor.test')
        await site.insert()
        group = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sponsorsite',
        )
        assert group.name == 'sponsorgrp'
        assert group.type == 'group'

        roster = await group_members_at_site(group, site)
        assert roster['members'] == ['sponsor']
        assert roster['sponsors'] == ['sponsor']

        # Original personal group is unchanged
        personal = await Group.find_one(Group.name == 'sponsor')
        assert personal.type == 'user'

    # -- exist_ok: attach an existing sponsor group to another site ---------

    async def _sponsor_and_sites(self, beanie_client, *site_names):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='sponsor', email='sp@test.com', uid=43000,
            fullname='Sponsor User',
        )
        sites = []
        for name in site_names:
            site = Site(name=name, fqdn=f'{name}.test')
            await site.insert()
            sites.append(site)
        return user, sites

    async def test_create_group_from_sponsor_duplicate_still_raises(
        self, beanie_client,
    ):
        await self._sponsor_and_sites(beanie_client, 'sitea')
        await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateGroupFromSponsor.run(
                beanie_client, None, sponsor_name='sponsor', site_name='sitea',
            )

    async def test_create_group_from_sponsor_exist_ok_attaches_second_site(
        self, beanie_client,
    ):
        from cheeto.queries import group_members_at_site

        _, (site_a, site_b) = await self._sponsor_and_sites(
            beanie_client, 'sitea', 'siteb',
        )
        first = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
        )
        second = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='siteb',
            exist_ok=True,
        )
        assert second.id == first.id
        assert second.gid == first.gid
        assert await Group.find(Group.name == 'sponsorgrp').count() == 1
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == first.id,
        ).count() == 2

        roster_b = await group_members_at_site(second, site_b)
        assert roster_b['members'] == ['sponsor']
        assert roster_b['sponsors'] == ['sponsor']
        # Site A is untouched.
        roster_a = await group_members_at_site(first, site_a)
        assert roster_a['members'] == ['sponsor']
        assert roster_a['sponsors'] == ['sponsor']

        rows = await History.find(
            History.op == 'create_group_from_sponsor',
        ).to_list()
        assert {r.changes['site']: r.changes['created'] for r in rows} == {
            'sitea': True, 'siteb': False,
        }
        assert all(r.changes['gid'] == first.gid for r in rows)

    async def test_create_group_from_sponsor_exist_ok_idempotent(
        self, beanie_client,
    ):
        _, (site,) = await self._sponsor_and_sites(beanie_client, 'sitea')
        group = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
            exist_ok=True,
        )
        again = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
            exist_ok=True,
        )
        assert again.id == group.id
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count() == 1
        edges = await GroupMembership.find(
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site.id,
        ).to_list()
        assert len(edges) == 1
        assert edges[0].roles == ['member', 'sponsor']

    async def test_create_group_from_sponsor_exist_ok_merges_roles(
        self, beanie_client,
    ):
        _, (_, site_b) = await self._sponsor_and_sites(
            beanie_client, 'sitea', 'siteb',
        )
        group = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
        )
        # Sponsor already a plain member at site B (added by hand).
        await AddGroupMember.run(
            beanie_client, None,
            group_name='sponsorgrp', user_name='sponsor', site_name='siteb',
        )
        await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='siteb',
            exist_ok=True,
        )
        edges = await GroupMembership.find(
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site_b.id,
        ).to_list()
        assert len(edges) == 1
        assert edges[0].roles == ['member', 'sponsor']

    async def test_create_group_from_sponsor_exist_ok_refuses_non_sponsor_group(
        self, beanie_client,
    ):
        await self._sponsor_and_sites(beanie_client, 'sitea')
        await Group(name='sponsorgrp', gid=61235, type='system').insert()
        with pytest.raises(ValueError, match='not a sponsor group'):
            await CreateGroupFromSponsor.run(
                beanie_client, None, sponsor_name='sponsor', site_name='sitea',
                exist_ok=True,
            )

    async def test_create_group_from_sponsor_exist_ok_keeps_gid(
        self, beanie_client,
    ):
        _, (site,) = await self._sponsor_and_sites(beanie_client, 'sitea')
        # e.g. a group migrated from v1 whose gid predates the derived scheme.
        await Group(name='sponsorgrp', gid=61234).insert()
        group = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='sponsor', site_name='sitea',
            exist_ok=True,
        )
        assert group.gid == 61234
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count() == 1


class TestGroupMembershipOps:

    @pytest_asyncio.fixture(loop_scope="session")
    async def setup(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='memuser', email='mem@test.com', uid=44000,
            fullname='Mem User',
        )
        group = await CreateGroup.run(
            beanie_client, None, name='memgroup', gid=61000,
        )
        site = Site(name='memsite', fqdn='mem.test')
        await site.insert()
        return user, group, site

    @staticmethod
    async def _roster(group, site):
        from cheeto.queries import group_members_at_site
        return await group_members_at_site(group, site)

    async def test_add_and_remove_member(self, beanie_client, setup):
        user, group, site = setup

        await AddGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert 'memuser' in (await self._roster(group, site))['members']

        await RemoveGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert 'memuser' not in (await self._roster(group, site))['members']

    async def test_remove_last_role_deletes_edge(self, beanie_client, setup):
        from cheeto.models.group_membership import GroupMembership
        user, group, site = setup

        await AddGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        await RemoveGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        edge = await GroupMembership.find_one(
            GroupMembership.user.id == user.id,
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site.id,
        )
        assert edge is None

    async def test_multiple_roles_share_one_edge(self, beanie_client, setup):
        from cheeto.models.group_membership import GroupMembership
        user, group, site = setup

        await AddGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        await AddGroupSponsor.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        edges = await GroupMembership.find(
            GroupMembership.user.id == user.id,
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site.id,
        ).to_list()
        assert len(edges) == 1
        assert edges[0].roles == ['member', 'sponsor']

    async def test_add_sponsor(self, beanie_client, setup):
        user, group, site = setup
        await AddGroupSponsor.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert 'memuser' in (await self._roster(group, site))['sponsors']

    async def test_add_sudoer(self, beanie_client, setup):
        user, group, site = setup
        await AddGroupSudoer.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert 'memuser' in (await self._roster(group, site))['sudoers']

    async def test_add_slurmer(self, beanie_client, setup):
        user, group, site = setup
        await AddGroupSlurmer.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert 'memuser' in (await self._roster(group, site))['slurmers']

    @staticmethod
    async def _usi(user, site):
        return await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            UserSiteInfo.site.id == site.id,
        )

    @pytest.mark.parametrize('opcls', [
        AddGroupMember, AddGroupSudoer, AddGroupSlurmer,
    ])
    async def test_site_role_adds_user_to_site(self, beanie_client, setup,
                                               opcls):
        user, group, site = setup
        assert await self._usi(user, site) is None

        added = await opcls.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert added is True
        usi = await self._usi(user, site)
        assert usi is not None
        # Implicit add inherits the global status rather than forcing active.
        assert usi.status is None
        # The personal group followed its owner onto the site.
        personal = await Group.find_one(
            Group.name == 'memuser', Group.type == 'user',
        )
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == personal.id,
            GroupSiteInfo.site.id == site.id,
        ).count() == 1
        hist = await History.find_one(History.op == opcls.op_name)
        assert hist.changes['added_to_site'] is True

    async def test_sponsor_does_not_add_user_to_site(self, beanie_client,
                                                     setup):
        user, group, site = setup
        added = await AddGroupSponsor.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert added is False
        assert await self._usi(user, site) is None

    async def test_existing_site_user_untouched(self, beanie_client, setup):
        user, group, site = setup
        before = await AddSiteUser.run(
            beanie_client, None, user_name='memuser', site_name='memsite',
        )
        added = await AddGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        assert added is False
        after = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            UserSiteInfo.site.id == site.id,
            fetch_links=True, nesting_depth=1,
        )
        assert after.id == before.id
        assert after.status.status_name == 'active'
        assert await UserSiteInfo.find(
            UserSiteInfo.user.id == user.id,
        ).count() == 1
        hist = await History.find_one(History.op == 'add_group_member')
        assert hist.changes['added_to_site'] is False

    async def test_member_add_reaches_ldap_group_members(self, beanie_client,
                                                         setup):
        # Regression: the member used to show in `group show` but was
        # dropped from the LDAP group for lack of a UserSiteInfo.
        user, group, site = setup
        await AddGroupMember.run(
            beanie_client, None,
            group_name='memgroup', user_name='memuser', site_name='memsite',
        )
        op = SyncGroupToLDAP(
            beanie_client, None,
            groupname='memgroup', sitename='memsite', ldap=None,
        )
        assert await op._members_at_site(group, site) == {'memuser'}

    async def test_create_group_from_sponsor_adds_sponsor_to_site(
        self, beanie_client, setup,
    ):
        user, _, site = setup
        await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='memuser', site_name='memsite',
        )
        assert await self._usi(user, site) is not None
        hist = await History.find_one(
            History.op == 'create_group_from_sponsor',
        )
        assert hist.changes['sponsor_added_to_site'] is True

    async def test_hippo_add_account_to_group_adds_user_to_site(
        self, beanie_client, setup,
    ):
        from ..config import HippoConfig
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        from ..operations.hippo import AddAccountToGroupHandler, HippoContext
        user, group, site = setup
        upstream = QueuedEventModel.from_dict({
            'id': 1, 'action': 'AddAccountToGroup', 'status': 'Pending',
            'data': {
                'groups': [{'name': 'memgroup'}],
                'accounts': [{'kerberos': 'memuser', 'name': 'Mem User',
                              'email': 'mem@test.com', 'iam': '1000000003',
                              'mothra': '00044000', 'key': '',
                              'accessTypes': ['SshKey']}],
                'cluster': 'memsite',
                'metadata': {},
            },
        })
        record = HippoEvent(hippo_id=1, hippo_endpoint='http://hippo.test',
                            action='AddAccountToGroup', status='Pending',
                            cluster='memsite')
        config = HippoConfig(api_key='x', base_url='http://hippo.test',
                             site_aliases={}, max_tries=3)
        context = HippoContext(client=beanie_client, hippo_client=None,
                               config=config, event_record=record, author=None)
        await AddAccountToGroupHandler().handle(
            upstream.data, context, notify=False,
        )
        assert 'memuser' in (await self._roster(group, site))['members']
        assert await self._usi(user, site) is not None


class TestSlurmOps:

    @pytest_asyncio.fixture(loop_scope="session")
    async def site(self, beanie_client):
        return await CreateSite.run(
            beanie_client, None, name='slurmsite', fqdn='slurm.test',
        )

    async def test_create_partition(self, beanie_client, site):
        part = await CreateSlurmPartition.run(
            beanie_client, None,
            name='high', site_name='slurmsite',
        )
        assert part.name == 'high'

        fetched = await SlurmPartition.find_one(
            SlurmPartition.name == 'high',
        )
        assert fetched is not None

    async def test_create_qos(self, beanie_client, site):
        qos = await CreateSlurmQOS.run(
            beanie_client, None,
            name='normal', site_name='slurmsite',
            priority=100,
        )
        assert qos.name == 'normal'
        assert qos.priority == 100
        assert qos.flags == ['DenyOnLimit']

    async def test_create_qos_with_allocations(self, beanie_client, site):
        allocs = [
            SlurmAllocation(tres=SlurmTRES(cpus=128), comment='initial'),
            SlurmAllocation(tres=SlurmTRES(cpus=256), comment='expansion'),
        ]
        qos = await CreateSlurmQOS.run(
            beanie_client, None,
            name='qalloc', site_name='slurmsite',
            group_limits=allocs,
        )
        # Allocations should have been inserted and received ids
        for a in allocs:
            assert a.id is not None

        fetched = await SlurmQOS.find_one(
            SlurmQOS.name == 'qalloc', fetch_links=True,
        )
        assert len(fetched.group_limits) == 2
        cpu_counts = sorted(l.tres.cpus for l in fetched.group_limits)
        assert cpu_counts == [128, 256]

    async def test_add_qos_allocation(self, beanie_client, site):
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qadd', site_name='slurmsite',
        )
        alloc = await AddQOSAllocation.run(
            beanie_client, None,
            qos_name='qadd', site_name='slurmsite',
            field='user_limits',
            tres=SlurmTRES(cpus=32, mem='64G'),
            comment='user cap',
        )
        assert alloc.id is not None

        fetched = await SlurmQOS.find_one(
            SlurmQOS.name == 'qadd', fetch_links=True,
        )
        assert len(fetched.user_limits) == 1
        assert fetched.user_limits[0].tres.cpus == 32
        assert fetched.user_limits[0].tres.mem == '64G'
        assert fetched.user_limits[0].comment == 'user cap'

    async def test_edit_slurm_allocation(self, beanie_client, site):
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qedit', site_name='slurmsite',
        )
        alloc = await AddQOSAllocation.run(
            beanie_client, None,
            qos_name='qedit', site_name='slurmsite',
            field='group_limits',
            tres=SlurmTRES(cpus=64),
            comment='original',
        )
        updated = await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id),
            tres=SlurmTRES(cpus=128, mem='1T'),
            comment='doubled',
        )
        assert updated.tres.cpus == 128
        assert updated.tres.mem == '1T'
        assert updated.comment == 'doubled'
        # created_at is preserved, updated_at is bumped
        assert updated.updated_at >= updated.created_at

    async def test_edit_slurm_allocation_partial_fields(self, beanie_client, site):
        from cheeto.models.history import History
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qpartial', site_name='slurmsite',
        )
        alloc = await AddQOSAllocation.run(
            beanie_client, None,
            qos_name='qpartial', site_name='slurmsite',
            field='group_limits',
            tres=SlurmTRES(cpus=256, gpus=8, mem='768G'),
        )
        # One field changes; the other two stay as stored.
        updated = await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id), cpus=128,
        )
        assert (updated.tres.cpus, updated.tres.gpus, updated.tres.mem) == (128, 8, '768G')
        # Unlimited and zero are both legal per-field values, and mem is
        # canonicalized through the model validator.
        updated = await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id), gpus=None, mem='1tb',
        )
        assert (updated.tres.cpus, updated.tres.gpus, updated.tres.mem) == (128, None, '1T')
        updated = await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id), mem='0',
        )
        assert updated.tres.mem == '0M'
        # History records only the changed fields.
        last = await History.find(
            History.op == 'edit_slurm_allocation',
        ).sort('-timestamp').first_or_none()
        assert last is not None
        assert last.changes['tres'] == {'mem': '0'}
        # The two forms are mutually exclusive.
        with pytest.raises(ValueError, match='cannot be combined'):
            await EditSlurmAllocation.run(
                beanie_client, None,
                allocation_id=str(alloc.id),
                tres=SlurmTRES(cpus=1, mem='1G'), gpus=2,
            )

    async def test_edit_slurm_allocation_expirable(self, beanie_client, site):
        from datetime import datetime, timedelta, timezone
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qexp', site_name='slurmsite',
        )
        alloc = await AddQOSAllocation.run(
            beanie_client, None,
            qos_name='qexp', site_name='slurmsite',
            field='group_limits',
            tres=SlurmTRES(cpus=8),
        )
        # Match the test client's tz_aware=False so reads round-trip cleanly.
        provisioned = datetime.now(timezone.utc).replace(tzinfo=None)
        expires = provisioned + timedelta(days=30)

        # Set both timestamps.
        await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id),
            provisioned_at=provisioned,
            expires_at=expires,
        )
        fetched = await SlurmAllocation.get(alloc.id)
        assert fetched.provisioned_at is not None
        assert fetched.expires_at is not None
        assert abs((fetched.provisioned_at - provisioned).total_seconds()) < 1
        assert abs((fetched.expires_at - expires).total_seconds()) < 1
        # Other fields untouched.
        assert fetched.tres.cpus == 8

        # Editing only one field should leave the other intact (UNSET sentinel).
        await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id),
            comment='still has dates',
        )
        fetched = await SlurmAllocation.get(alloc.id)
        assert fetched.comment == 'still has dates'
        assert fetched.expires_at is not None  # unchanged
        assert fetched.provisioned_at is not None

        # Passing None clears the field.
        await EditSlurmAllocation.run(
            beanie_client, None,
            allocation_id=str(alloc.id),
            expires_at=None,
        )
        fetched = await SlurmAllocation.get(alloc.id)
        assert fetched.expires_at is None
        assert fetched.provisioned_at is not None  # still untouched

    async def test_total_tres_sums_allocations(self, beanie_client, site):
        from cheeto.queries.slurm import total_tres

        # Empty list -> unlimited defaults (None for cpus/gpus, None for mem)
        empty = total_tres([])
        assert empty.cpus is None
        assert empty.gpus is None
        assert empty.mem is None

        # Two allocations with overlapping fields
        a1 = SlurmAllocation(tres=SlurmTRES(cpus=128, gpus=8, mem='1T'))
        a2 = SlurmAllocation(tres=SlurmTRES(cpus=64, gpus=4, mem='512G'))
        summed = total_tres([a1, a2])
        assert summed.cpus == 192
        assert summed.gpus == 12
        # 1T + 512G = 1.5T
        assert summed.mem == '1.5T'

        # Partial default -> unlimited fields don't contribute
        a3 = SlurmAllocation(tres=SlurmTRES(cpus=32))
        partial = total_tres([a1, a3])
        assert partial.cpus == 160
        assert partial.gpus == 8           # only from a1
        assert partial.mem == '1T'         # only from a1

        # Fractional sizes round-trip exactly (float arithmetic rendered
        # 45.8T as 45.79999924T)
        frac = total_tres([SlurmAllocation(tres=SlurmTRES(mem='45.8T'))])
        assert frac.mem == '45.8T'
        frac_sum = total_tres([
            SlurmAllocation(tres=SlurmTRES(mem='45.8T')),
            SlurmAllocation(tres=SlurmTRES(mem='204.8G')),
        ])
        assert frac_sum.mem == '46T'

    async def test_edit_slurm_qos_updates_priority_and_flags(self, beanie_client, site):
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qedit-top', site_name='slurmsite',
            priority=50, flags=['DenyOnLimit'],
        )
        updated = await EditSlurmQOS.run(
            beanie_client, None,
            name='qedit-top', site_name='slurmsite',
            priority=200, flags=['NoDecay', 'DenyOnLimit'],
        )
        assert updated.priority == 200
        assert set(updated.flags) == {'DenyOnLimit', 'NoDecay'}

    async def test_edit_slurm_qos_partial_update(self, beanie_client, site):
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='qedit-part', site_name='slurmsite',
            priority=10, flags=['DenyOnLimit'],
        )
        # Only priority, leave flags alone
        updated = await EditSlurmQOS.run(
            beanie_client, None,
            name='qedit-part', site_name='slurmsite',
            priority=99,
        )
        assert updated.priority == 99
        assert updated.flags == ['DenyOnLimit']

    async def test_remove_slurm_partition_refuses_without_force(
        self, beanie_client, site,
    ):
        import pytest as _pytest
        await CreateSlurmPartition.run(
            beanie_client, None, name='rmpart', site_name='slurmsite',
        )
        # Set up an association so remove is gated
        group = await CreateGroup.run(
            beanie_client, None, name='rmpart-grp', gid=64000,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmQOS.run(
            beanie_client, None, name='rmpart-qos', site_name='slurmsite',
        )
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmpart-grp',
            partition_name='rmpart', qos_name='rmpart-qos',
        )
        with _pytest.raises(ValueError, match='association'):
            await RemoveSlurmPartition.run(
                beanie_client, None,
                name='rmpart', site_name='slurmsite',
            )

    async def test_remove_slurm_partition_force_cascades(self, beanie_client, site):
        await CreateSlurmPartition.run(
            beanie_client, None, name='rmpartf', site_name='slurmsite',
        )
        group = await CreateGroup.run(
            beanie_client, None, name='rmpartf-grp', gid=64001,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmQOS.run(
            beanie_client, None, name='rmpartf-qos', site_name='slurmsite',
        )
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmpartf-grp',
            partition_name='rmpartf', qos_name='rmpartf-qos',
        )
        await RemoveSlurmPartition.run(
            beanie_client, None,
            name='rmpartf', site_name='slurmsite', force=True,
        )
        # Partition and its associations are gone
        remaining = await SlurmPartition.find_one(
            SlurmPartition.name == 'rmpartf',
        )
        assert remaining is None

    async def test_remove_slurm_qos_cleans_allocations(self, beanie_client, site):
        qos = await CreateSlurmQOS.run(
            beanie_client, None,
            name='rmqos', site_name='slurmsite',
            group_limits=[
                SlurmAllocation(tres=SlurmTRES(cpus=128), comment='a'),
                SlurmAllocation(tres=SlurmTRES(cpus=64), comment='b'),
            ],
        )
        alloc_ids = [a.id for a in qos.group_limits]

        await RemoveSlurmQOS.run(
            beanie_client, None, name='rmqos', site_name='slurmsite',
        )
        from cheeto.models.slurm import SlurmQOS as _SlurmQOS
        assert (await _SlurmQOS.find_one(_SlurmQOS.name == 'rmqos')) is None
        # Orphaned allocations should also be gone
        for aid in alloc_ids:
            assert (await SlurmAllocation.get(aid)) is None

    async def test_remove_slurm_association_specific(self, beanie_client, site):
        group = await CreateGroup.run(
            beanie_client, None, name='rmassoc-grp', gid=64100,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmPartition.run(
            beanie_client, None, name='rmassoc-part', site_name='slurmsite',
        )
        await CreateSlurmQOS.run(
            beanie_client, None, name='rmassoc-qos', site_name='slurmsite',
        )
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmassoc-grp',
            partition_name='rmassoc-part', qos_name='rmassoc-qos',
        )
        count = await RemoveSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmassoc-grp',
            partition_name='rmassoc-part', qos_name='rmassoc-qos',
        )
        assert count == 1

    async def test_remove_slurm_association_all_for_group(
        self, beanie_client, site,
    ):
        # Seed a group with two partitions and two associations on different
        # (partition, qos) combinations.
        group = await CreateGroup.run(
            beanie_client, None, name='rmbulk-grp', gid=64150,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        for part in ('rmbulk-part-a', 'rmbulk-part-b'):
            await CreateSlurmPartition.run(
                beanie_client, None, name=part, site_name='slurmsite',
            )
        for qos in ('rmbulk-qos-a', 'rmbulk-qos-b'):
            await CreateSlurmQOS.run(
                beanie_client, None, name=qos, site_name='slurmsite',
            )
        for part in ('rmbulk-part-a', 'rmbulk-part-b'):
            for qos in ('rmbulk-qos-a', 'rmbulk-qos-b'):
                await CreateSlurmAssociation.run(
                    beanie_client, None,
                    site_name='slurmsite',
                    account_group_name='rmbulk-grp',
                    partition_name=part, qos_name=qos,
                )

        # site + group only → removes all four
        count = await RemoveSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmbulk-grp',
        )
        assert count == 4

    async def test_remove_slurm_association_filter_by_partition(
        self, beanie_client, site,
    ):
        group = await CreateGroup.run(
            beanie_client, None, name='rmfilt-grp', gid=64160,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        for part in ('rmfilt-high', 'rmfilt-low'):
            await CreateSlurmPartition.run(
                beanie_client, None, name=part, site_name='slurmsite',
            )
        await CreateSlurmQOS.run(
            beanie_client, None, name='rmfilt-qos', site_name='slurmsite',
        )
        for part in ('rmfilt-high', 'rmfilt-low'):
            await CreateSlurmAssociation.run(
                beanie_client, None,
                site_name='slurmsite',
                account_group_name='rmfilt-grp',
                partition_name=part, qos_name='rmfilt-qos',
            )

        # Narrow to one partition — only the `rmfilt-high` one goes
        count = await RemoveSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='rmfilt-grp',
            partition_name='rmfilt-high',
        )
        assert count == 1

        # The `rmfilt-low` one is still there
        from cheeto.models.slurm import SlurmAssociation as _Assoc
        remaining = await _Assoc.find(
            _Assoc.site.id == site.id,
            _Assoc.account.id == acc.id,
        ).to_list()
        assert len(remaining) == 1

    async def test_remove_slurm_association_no_match_raises(
        self, beanie_client, site,
    ):
        import pytest as _pytest
        group = await CreateGroup.run(
            beanie_client, None, name='rmnomatch-grp', gid=64170,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        with _pytest.raises(ValueError, match='No matching'):
            await RemoveSlurmAssociation.run(
                beanie_client, None,
                site_name='slurmsite',
                account_group_name='rmnomatch-grp',
            )

    async def test_provision_creates_qos_and_association(self, beanie_client, site):
        group = await CreateGroup.run(
            beanie_client, None, name='prov-grp', gid=64200,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmPartition.run(
            beanie_client, None, name='prov-part', site_name='slurmsite',
        )

        assoc = await ProvisionSlurmAllocation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='prov-grp',
            partition_name='prov-part',
            group_limits_tres=SlurmTRES(cpus=128, mem='1T'),
            comment='initial',
            priority=100,
        )
        assert assoc.id is not None
        # Auto-generated QOS name
        from cheeto.models.slurm import SlurmQOS as _SlurmQOS
        qos = await _SlurmQOS.find_one(
            _SlurmQOS.name == 'prov-grp-prov-part-qos', fetch_links=True,
        )
        assert qos is not None
        assert qos.priority == 100
        assert len(qos.group_limits) == 1

    async def test_provision_idempotent_when_qos_exists(self, beanie_client, site):
        group = await CreateGroup.run(
            beanie_client, None, name='prov2-grp', gid=64300,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmPartition.run(
            beanie_client, None, name='prov2-part', site_name='slurmsite',
        )
        # Run twice; second call must not create a duplicate association
        assoc1 = await ProvisionSlurmAllocation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='prov2-grp',
            partition_name='prov2-part',
            qos_name='prov2-qos',
        )
        assoc2 = await ProvisionSlurmAllocation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='prov2-grp',
            partition_name='prov2-part',
            qos_name='prov2-qos',
        )
        assert assoc1.id == assoc2.id

    async def test_create_slurm_account(self, beanie_client, site):
        await CreateGroup.run(beanie_client, None, name='acct-grp', gid=64400)
        account = await CreateSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acct-grp',
        )
        assert account.id is not None

        from cheeto.models.slurm import SlurmAccount as _SA
        fetched = await _SA.find_one(_SA.id == account.id)
        assert fetched.limits.max_user_jobs == -1
        assert fetched.limits.max_group_jobs == -1
        assert fetched.limits.max_submit_jobs == -1
        assert fetched.limits.max_job_length == '-1'
        assert fetched.coordinators == []

        hist = await History.find_one(History.op == 'create_slurm_account')
        assert hist is not None
        assert hist.changes['group'] == 'acct-grp'
        assert hist.changes['site'] == 'slurmsite'

    async def test_create_slurm_account_with_limits_and_coordinators(
        self, beanie_client, site,
    ):
        await CreateGroup.run(beanie_client, None, name='acct2-grp', gid=64401)
        await User(
            name='coorduser', email='coord@test.com', uid=64500, gid=64500,
            fullname='Coord User', home_directory='/home/coorduser',
            type='user',
        ).insert()
        account = await CreateSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acct2-grp',
            max_user_jobs=10, max_group_jobs=50, max_submit_jobs=100,
            max_job_length='7-00:00:00', coordinators=['coorduser'],
        )
        from cheeto.models.slurm import SlurmAccount as _SA
        fetched = await _SA.find_one(
            _SA.id == account.id, fetch_links=True, nesting_depth=1,
        )
        assert fetched.limits.max_user_jobs == 10
        assert fetched.limits.max_group_jobs == 50
        assert fetched.limits.max_submit_jobs == 100
        assert fetched.limits.max_job_length == '7-00:00:00'
        assert [c.name for c in fetched.coordinators] == ['coorduser']

    async def test_create_slurm_account_duplicate_raises(self, beanie_client, site):
        await CreateGroup.run(beanie_client, None, name='acctdup-grp', gid=64402)
        await CreateSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acctdup-grp',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateSlurmAccount.run(
                beanie_client, None,
                site_name='slurmsite', group_name='acctdup-grp',
            )

    async def test_create_slurm_account_unknown_coordinator_raises(
        self, beanie_client, site,
    ):
        await CreateGroup.run(beanie_client, None, name='acctnc-grp', gid=64403)
        with pytest.raises(ValueError, match='does not exist'):
            await CreateSlurmAccount.run(
                beanie_client, None,
                site_name='slurmsite', group_name='acctnc-grp',
                coordinators=['ghostuser'],
            )

    async def test_edit_slurm_account(self, beanie_client, site):
        await CreateGroup.run(beanie_client, None, name='acctedit-grp', gid=64404)
        for uname, uid in (('c1', 64510), ('c2', 64511)):
            await User(
                name=uname, email=f'{uname}@test.com', uid=uid, gid=uid,
                fullname=uname, home_directory=f'/home/{uname}', type='user',
            ).insert()
        await CreateSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acctedit-grp',
            max_user_jobs=5, coordinators=['c1'],
        )
        # Partial limit update + coordinator replace; max_user_jobs untouched.
        await EditSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acctedit-grp',
            max_group_jobs=42, coordinators=['c2'],
        )
        group = await Group.find_one(Group.name == 'acctedit-grp')
        from cheeto.models.slurm import SlurmAccount as _SA
        fetched = await _SA.find_one(
            _SA.group.id == group.id, fetch_links=True, nesting_depth=1,
        )
        assert fetched.limits.max_user_jobs == 5    # unchanged
        assert fetched.limits.max_group_jobs == 42  # updated
        assert [c.name for c in fetched.coordinators] == ['c2']  # replaced

    async def test_edit_slurm_account_missing_raises(self, beanie_client, site):
        await CreateGroup.run(beanie_client, None, name='acctmiss-grp', gid=64405)
        with pytest.raises(ValueError, match='No SlurmAccount'):
            await EditSlurmAccount.run(
                beanie_client, None,
                site_name='slurmsite', group_name='acctmiss-grp',
                max_user_jobs=1,
            )

    async def test_provision_auto_creates_account(self, beanie_client, site):
        await CreateGroup.run(beanie_client, None, name='provauto-grp', gid=64406)
        await CreateSlurmPartition.run(
            beanie_client, None, name='provauto-part', site_name='slurmsite',
        )
        # No SlurmAccount seeded — provision must create it. Instantiate the op
        # directly so we can read `created_account`.
        op = ProvisionSlurmAllocation(
            beanie_client, None,
            site_name='slurmsite', account_group_name='provauto-grp',
            partition_name='provauto-part',
        )
        assoc = await op._run()
        assert assoc.id is not None
        assert op.created_account is True

        from cheeto.models.slurm import SlurmAccount as _SA
        group = await Group.find_one(Group.name == 'provauto-grp')
        account = await _SA.find_one(
            _SA.group.id == group.id, _SA.site.id == site.id,
        )
        assert account is not None

    async def test_provision_existing_account_not_recreated(
        self, beanie_client, site,
    ):
        group = await CreateGroup.run(
            beanie_client, None, name='provexist-grp', gid=64407,
        )
        from cheeto.models.slurm import SlurmAccount as _SA, SlurmAccountLimits
        await _SA(group=group, site=site, limits=SlurmAccountLimits()).insert()
        await CreateSlurmPartition.run(
            beanie_client, None, name='provexist-part', site_name='slurmsite',
        )
        op = ProvisionSlurmAllocation(
            beanie_client, None,
            site_name='slurmsite', account_group_name='provexist-grp',
            partition_name='provexist-part',
        )
        await op._run()
        assert op.created_account is False

    async def test_slurm_account_at_site_query(self, beanie_client, site):
        from cheeto.queries.slurm import slurm_account_at_site
        group = await CreateGroup.run(
            beanie_client, None, name='acctq-grp', gid=64408,
        )
        # Miss before creation.
        assert await slurm_account_at_site(group, site) is None

        await User(
            name='qcoord', email='qcoord@test.com', uid=64520, gid=64520,
            fullname='Q Coord', home_directory='/home/qcoord', type='user',
        ).insert()
        await CreateSlurmAccount.run(
            beanie_client, None,
            site_name='slurmsite', group_name='acctq-grp',
            coordinators=['qcoord'],
        )
        # Hit; with fetch_links the coordinator User resolves.
        account = await slurm_account_at_site(group, site, fetch_links=True)
        assert account is not None
        assert [c.name for c in account.coordinators] == ['qcoord']

    async def test_list_qos_and_associations_at_site(self, beanie_client, site):
        from cheeto.queries.slurm import (
            list_qos_at_site, list_associations_at_site, qos_at_site,
        )
        # Two QOSes on this site
        await CreateSlurmQOS.run(
            beanie_client, None, name='q-alpha', site_name='slurmsite',
            priority=10,
        )
        await CreateSlurmQOS.run(
            beanie_client, None, name='q-beta', site_name='slurmsite',
            priority=20,
        )
        qoses = await list_qos_at_site(site)
        names = {q.name for q in qoses}
        assert {'q-alpha', 'q-beta'}.issubset(names)

        one = await qos_at_site(site, 'q-alpha')
        assert one is not None and one.priority == 10
        missing = await qos_at_site(site, 'does-not-exist')
        assert missing is None

        # Set up a group+account+assoc so list_associations returns something
        group = await CreateGroup.run(
            beanie_client, None, name='lsa-grp', gid=64400,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmPartition.run(
            beanie_client, None, name='lsa-part', site_name='slurmsite',
        )
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='lsa-grp',
            partition_name='lsa-part', qos_name='q-alpha',
        )
        assocs = await list_associations_at_site(site)
        assert any(
            a.partition.name == 'lsa-part' and a.qos.name == 'q-alpha'
            for a in assocs
        )
        # Filtered by group
        filtered = await list_associations_at_site(site, group=group)
        assert len(filtered) == 1

    async def test_partition_query_helpers(self, beanie_client, site):
        from cheeto.queries.slurm import (
            partition_at_site, list_partitions_at_site,
        )
        for name in ('pq-a', 'pq-b', 'pq-c'):
            await CreateSlurmPartition.run(
                beanie_client, None, name=name, site_name='slurmsite',
            )

        one = await partition_at_site(site, 'pq-a')
        assert one is not None and one.name == 'pq-a'

        missing = await partition_at_site(site, 'pq-nope')
        assert missing is None

        all_parts = await list_partitions_at_site(site)
        names = {p.name for p in all_parts}
        assert {'pq-a', 'pq-b', 'pq-c'}.issubset(names)

    async def test_list_partitions_filtered_by_group(self, beanie_client, site):
        from cheeto.queries.slurm import list_partitions_at_site
        # Two partitions exist; group has an association on only one of them
        await CreateSlurmPartition.run(
            beanie_client, None, name='pgf-yes', site_name='slurmsite',
        )
        await CreateSlurmPartition.run(
            beanie_client, None, name='pgf-no', site_name='slurmsite',
        )
        await CreateSlurmQOS.run(
            beanie_client, None, name='pgf-qos', site_name='slurmsite',
        )
        group = await CreateGroup.run(
            beanie_client, None, name='pgf-grp', gid=64500,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='pgf-grp',
            partition_name='pgf-yes', qos_name='pgf-qos',
        )

        scoped = await list_partitions_at_site(site, group=group)
        assert {p.name for p in scoped} == {'pgf-yes'}

    async def test_allocation_query_helpers(self, beanie_client, site):
        from cheeto.queries.slurm import (
            list_allocations_at_site, explode_qos_allocations,
        )
        # QOS with two group_limits and one user_limits allocation
        qos = await CreateSlurmQOS.run(
            beanie_client, None,
            name='aq-qos', site_name='slurmsite',
            group_limits=[
                SlurmAllocation(tres=SlurmTRES(cpus=128), comment='primary'),
                SlurmAllocation(tres=SlurmTRES(cpus=64), comment='extension'),
            ],
            user_limits=[
                SlurmAllocation(tres=SlurmTRES(cpus=16), comment='cap'),
            ],
        )
        # Re-fetch with allocations resolved before exploding
        from cheeto.queries.slurm import qos_at_site
        full = await qos_at_site(site, 'aq-qos')
        assert full is not None
        flat = explode_qos_allocations(full)
        assert len(flat) == 3
        assert {qa.field for qa in flat} == {'group_limits', 'user_limits'}

        narrowed = explode_qos_allocations(full, field='user_limits')
        assert len(narrowed) == 1 and narrowed[0].field == 'user_limits'

        # site-wide listing should include them
        all_at_site = await list_allocations_at_site(site)
        ids = {qa.allocation.id for qa in all_at_site if qa.qos.name == 'aq-qos'}
        assert len(ids) == 3

        # Narrow by qos
        only_aq = await list_allocations_at_site(site, qos=full)
        assert len(only_aq) == 3

    async def test_list_allocations_filtered_by_group(self, beanie_client, site):
        from cheeto.queries.slurm import list_allocations_at_site
        # Two QOSes — only one is reachable via the group's associations
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='afg-yes', site_name='slurmsite',
            group_limits=[
                SlurmAllocation(tres=SlurmTRES(cpus=8), comment='a'),
            ],
        )
        await CreateSlurmQOS.run(
            beanie_client, None,
            name='afg-no', site_name='slurmsite',
            group_limits=[
                SlurmAllocation(tres=SlurmTRES(cpus=8), comment='b'),
            ],
        )
        await CreateSlurmPartition.run(
            beanie_client, None, name='afg-part', site_name='slurmsite',
        )
        group = await CreateGroup.run(
            beanie_client, None, name='afg-grp', gid=64600,
        )
        from cheeto.models.slurm import SlurmAccount, SlurmAccountLimits
        acc = SlurmAccount(group=group, site=site, limits=SlurmAccountLimits())
        await acc.insert()
        await CreateSlurmAssociation.run(
            beanie_client, None,
            site_name='slurmsite',
            account_group_name='afg-grp',
            partition_name='afg-part', qos_name='afg-yes',
        )

        scoped = await list_allocations_at_site(site, group=group)
        # Only the yes-QOS contributes
        assert {qa.qos.name for qa in scoped} == {'afg-yes'}
        assert len(scoped) == 1


class TestHistoryTracking:

    async def test_operations_create_history(self, beanie_client):
        await CreateSite.run(
            beanie_client, None, name='histsite', fqdn='hist.test',
        )
        await CreateUser.run(
            beanie_client, None,
            name='histuser', email='hist@test.com', uid=49000,
            fullname='Hist User',
        )
        await CreateGroup.run(
            beanie_client, None, name='histgroup', gid=69000,
        )

        entries = await History.find_all().to_list()
        ops = {e.op for e in entries}
        assert 'create_site' in ops
        assert 'create_user' in ops
        assert 'create_group' in ops

    async def test_history_with_author(self, beanie_client):
        author, _ = await CreateUser.run(
            beanie_client, None,
            name='author', email='auth@test.com', uid=49001,
            fullname='Author User',
        )

        await CreateSite.run(
            beanie_client, author,
            name='authsite', fqdn='auth.test',
        )

        hist = await History.find_one(
            History.op == 'create_site',
            History.changes.name == 'authsite',
            fetch_links=True,
        )
        assert hist is not None
        assert hist.author is not None
        assert hist.author.name == 'author'

    async def test_failed_operation_no_history(self, beanie_client):
        await CreateSite.run(
            beanie_client, None, name='failsite', fqdn='fail.test',
        )
        count_before = await History.find(
            History.op == 'create_site',
        ).count()

        with pytest.raises(ValueError):
            await CreateSite.run(
                beanie_client, None, name='failsite', fqdn='fail2.test',
            )

        count_after = await History.find(
            History.op == 'create_site',
        ).count()
        assert count_after == count_before


class TestHippoEventModel:

    async def test_create_hippo_event(self, beanie_client):
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='hippouser', email='hp@test.com', uid=45000,
            fullname='Hippo User',
        )
        site = await CreateSite.run(
            beanie_client, None, name='hsite', fqdn='hsite.test',
        )

        event = HippoEvent(
            hippo_id=42,
            hippo_endpoint='https://hippo.test',
            action='CreateAccount',
            cluster='caesfarm',
            site=site,
            target_username='hippouser',
            target_user=user,
            target_groupnames=['grp-a', 'grp-b'],
            raw={'foo': 'bar'},
        )
        await event.insert()

        fetched = await HippoEvent.find_one(
            HippoEvent.hippo_id == 42,
            HippoEvent.hippo_endpoint == 'https://hippo.test',
            fetch_links=True,
        )
        assert fetched is not None
        assert fetched.action == 'CreateAccount'
        assert fetched.status == 'Pending'
        assert fetched.n_tries == 0
        assert fetched.site.name == 'hsite'
        assert fetched.target_user.name == 'hippouser'
        assert fetched.target_groupnames == ['grp-a', 'grp-b']
        assert fetched.raw == {'foo': 'bar'}
        assert fetched.first_seen_at is not None

    async def test_invalid_action_rejected(self, beanie_client):
        with pytest.raises(Exception):
            HippoEvent(
                hippo_id=1,
                hippo_endpoint='x',
                action='NotARealAction',
            )

    async def test_invalid_status_rejected(self, beanie_client):
        with pytest.raises(Exception):
            HippoEvent(
                hippo_id=1,
                hippo_endpoint='x',
                action='CreateAccount',
                status='Bogus',
            )

    async def test_query_by_status(self, beanie_client):
        await HippoEvent(
            hippo_id=100, hippo_endpoint='e', action='CreateAccount',
        ).insert()
        await HippoEvent(
            hippo_id=101, hippo_endpoint='e', action='UpdateSshKey',
            status='Complete',
        ).insert()

        pending = await HippoEvent.find(
            HippoEvent.status == 'Pending',
        ).to_list()
        assert len(pending) == 1
        assert pending[0].hippo_id == 100


class TestUserActiveSites:
    """`user_active_sites` lists the sites where a user is effectively active:
    the per-site status override if set, else the global `User.status`."""

    async def test_lists_effectively_active_sites(self, beanie_client):
        from cheeto.queries import user_active_sites

        user = User(
            name='as_user', email='as@test.com', uid=910001, gid=910001,
            fullname='AS User', home_directory='/home/as_user',
            status=await status_link('active'),
        )
        await user.insert()
        # no override -> inherits global active
        site_a = Site(name='as_a', fqdn='as-a.test')
        await site_a.insert()
        await UserSiteInfo(user=user, site=site_a).insert()
        # explicit active override
        site_b = Site(name='as_b', fqdn='as-b.test')
        await site_b.insert()
        await UserSiteInfo(
            user=user, site=site_b, status=await status_link('active'),
        ).insert()
        # inactive override -> excluded despite global active
        site_c = Site(name='as_c', fqdn='as-c.test')
        await site_c.insert()
        await UserSiteInfo(
            user=user, site=site_c, status=await status_link('inactive'),
        ).insert()

        assert await user_active_sites(user) == ['as_a', 'as_b']

    async def test_global_inactive_with_active_override(self, beanie_client):
        from cheeto.queries import user_active_sites

        user = User(
            name='as_inact', email='asi@test.com', uid=910002, gid=910002,
            fullname='AS Inact', home_directory='/home/as_inact',
            status=await status_link('inactive'),
        )
        await user.insert()
        # no override -> inherits global inactive -> excluded
        site_x = Site(name='as_x', fqdn='as-x.test')
        await site_x.insert()
        await UserSiteInfo(user=user, site=site_x).insert()
        # active override -> included
        site_y = Site(name='as_y', fqdn='as-y.test')
        await site_y.insert()
        await UserSiteInfo(
            user=user, site=site_y, status=await status_link('active'),
        ).insert()

        assert await user_active_sites(user) == ['as_y']

    async def test_no_sites_yields_empty(self, beanie_client):
        from cheeto.queries import user_active_sites

        user = User(
            name='as_none', email='asn@test.com', uid=910003, gid=910003,
            fullname='AS None', home_directory='/home/as_none',
            status=await status_link('active'),
        )
        await user.insert()
        assert await user_active_sites(user) == []


class TestEffectiveStatusNamesAtSite:
    """`effective_status_names_at_site` maps every at-site user id to the
    status that applies there: the UserSiteInfo override when set, else the
    global User.status; None when neither resolves."""

    async def _user(self, name, uid, status):
        user = User(
            name=name, email=f'{name}@esn.test', uid=uid, gid=uid,
            fullname=name, home_directory=f'/home/{name}',
            status=await status_link(status) if status else None,
        )
        await user.insert()
        return user

    async def test_override_global_and_missing(self, beanie_client):
        from cheeto.queries import effective_status_names_at_site
        site = Site(name='esnsite', fqdn='esn.test')
        await site.insert()
        other = Site(name='esnother', fqdn='esn2.test')
        await other.insert()
        empty = Site(name='esnempty', fqdn='esn3.test')
        await empty.insert()

        overridden = await self._user('esn_over', 76001, 'active')
        inherited = await self._user('esn_inh', 76002, 'inactive')
        statusless = await self._user('esn_none', 76003, None)
        elsewhere = await self._user('esn_else', 76004, 'active')

        await UserSiteInfo(
            user=overridden, site=site, status=await status_link('disabled'),
        ).insert()
        await UserSiteInfo(user=inherited, site=site).insert()
        await UserSiteInfo(user=statusless, site=site).insert()
        await UserSiteInfo(user=elsewhere, site=other).insert()

        assert await effective_status_names_at_site(site) == {
            overridden.id: 'disabled',
            inherited.id: 'inactive',
            statusless.id: None,
        }
        assert await effective_status_names_at_site(empty) == {}


class TestUserSiteOverrides:
    """`user_site_overrides` reports per-site status/access overrides, with
    None/[] marking 'inherit from global'."""

    async def test_overrides_and_inherit(self, beanie_client):
        from cheeto.queries import user_site_overrides

        user = User(
            name='so_user', email='so@test.com', uid=911001, gid=911001,
            fullname='SO User', home_directory='/home/so_user',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        # divergent overrides
        site_a = Site(name='so_a', fqdn='so-a.test')
        await site_a.insert()
        await UserSiteInfo(
            user=user, site=site_a,
            status=await status_link('disabled'),
            access=await access_links(['login-ssh', 'compute-ssh']),
        ).insert()
        # no overrides -> inherit
        site_b = Site(name='so_b', fqdn='so-b.test')
        await site_b.insert()
        await UserSiteInfo(user=user, site=site_b).insert()

        rows = await user_site_overrides(user)
        assert rows == [
            {'site': 'so_a', 'status': 'disabled',
             'access': ['login-ssh', 'compute-ssh']},
            {'site': 'so_b', 'status': None, 'access': []},
        ]

    async def test_empty_when_no_sites(self, beanie_client):
        from cheeto.queries import user_site_overrides

        user = User(
            name='so_none', email='son@test.com', uid=911002, gid=911002,
            fullname='SO None', home_directory='/home/so_none',
            status=await status_link('active'),
        )
        await user.insert()
        assert await user_site_overrides(user) == []


class TestOperationRegistry:
    """The op_name -> Operation registry populated via __init_subclass__."""

    async def test_lookup_and_names(self):
        from cheeto.operations import (
            AddVolumeAllocation,
            EditVolumeAllocation,
            RehomeUser,
            RemoveVolumeAllocation,
            get_operation,
            operation_names,
        )
        names = operation_names()
        assert 'set_user_status' in names
        assert 'create_user' in names
        assert get_operation('set_user_status') is SetUserStatus
        assert get_operation('does_not_exist') is None
        assert get_operation('rehome_user') is RehomeUser
        assert get_operation('add_volume_allocation') is AddVolumeAllocation
        assert get_operation('remove_volume_allocation') \
            is RemoveVolumeAllocation
        assert get_operation('edit_volume_allocation') is EditVolumeAllocation

    async def test_op_names_unique_and_consistent(self):
        from cheeto.operations.base import OPERATIONS, Operation, operation_names

        # Under lazy imports the op modules execute on demand; load them all so
        # the __subclasses__ walk below is independent of test order.
        operation_names()

        def subclasses(cls):
            for sub in cls.__subclasses__():
                yield sub
                yield from subclasses(sub)

        seen: dict[str, str] = {}
        for cls in subclasses(Operation):
            op_name = cls.__dict__.get('op_name')
            if not op_name:
                continue
            assert op_name not in seen, (
                f'{op_name!r} on both {seen[op_name]} and {cls.__name__}'
            )
            seen[op_name] = cls.__name__
        # every own-op_name class is in the registry under its own name
        for op_name, name in seen.items():
            assert OPERATIONS[op_name].__name__ == name


class TestFindHistory:
    """`find_history` filtering by op / date range / limit, newest first."""

    async def _seed(self):
        from datetime import datetime, timezone
        from cheeto.models.history import History
        await History(op='create_user', changes={},
                      timestamp=datetime(2026, 1, 15, tzinfo=timezone.utc)).insert()
        await History(op='set_user_status', changes={},
                      timestamp=datetime(2026, 6, 15, tzinfo=timezone.utc)).insert()
        await History(op='set_user_status', changes={},
                      timestamp=datetime(2026, 12, 15, tzinfo=timezone.utc)).insert()

    async def test_newest_first_and_op_filter(self, beanie_client):
        from cheeto.queries import find_history
        await self._seed()
        all_entries = await find_history()
        assert [e.timestamp.month for e in all_entries] == [12, 6, 1]
        sus = await find_history(op='set_user_status')
        assert {e.op for e in sus} == {'set_user_status'}
        assert len(sus) == 2

    async def test_date_bounds_and_limit(self, beanie_client):
        from datetime import datetime, timezone
        from cheeto.queries import find_history
        await self._seed()
        since = datetime(2026, 6, 1, tzinfo=timezone.utc)
        until = datetime(2026, 7, 1, tzinfo=timezone.utc)
        assert [e.timestamp.month for e in await find_history(since=since)] == [12, 6]
        assert [e.timestamp.month for e in await find_history(until=until)] == [6, 1]
        windowed = await find_history(since=since, until=until)
        assert [e.timestamp.month for e in windowed] == [6]
        assert len(await find_history(limit=1)) == 1


class TestAccessOverrideSemantics:
    """Override (not union) semantics for User.access vs UserSiteInfo.access.

    Contract: when `usi.access` is non-empty, it replaces `user.access`
    entirely for that site. An empty `usi.access` falls through to the
    global `user.access`.
    """

    async def test_effective_access_links_empty_usi_uses_global(
        self, beanie_client,
    ):
        from cheeto.queries import effective_access_links

        user = User(
            name='effa1', email='effa1@test.com', uid=900001, gid=900001,
            fullname='Effa One', home_directory='/home/effa1',
            access=await access_links(['login-ssh', 'sudo']),
        )
        await user.insert()
        site = Site(name='effa_site', fqdn='effa.test')
        await site.insert()
        usi = UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
            access=[],
        )
        await usi.insert()

        result = effective_access_links(user, usi)
        assert {a.access_name for a in result} == {'login-ssh', 'sudo'}

    async def test_effective_access_links_nonempty_usi_overrides(
        self, beanie_client,
    ):
        from cheeto.queries import effective_access_links

        user = User(
            name='effa2', email='effa2@test.com', uid=900002, gid=900002,
            fullname='Effa Two', home_directory='/home/effa2',
            access=await access_links(['login-ssh', 'sudo']),
        )
        await user.insert()
        site = Site(name='effa2_site', fqdn='effa2.test')
        await site.insert()
        # usi overrides global completely: only compute-ssh applies here.
        usi = UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
            access=await access_links(['compute-ssh']),
        )
        await usi.insert()

        result = effective_access_links(user, usi)
        assert {a.access_name for a in result} == {'compute-ssh'}
        # sudo is in global but NOT in the override, so it's dropped:
        assert 'sudo' not in {a.access_name for a in result}

    async def test_effective_access_links_none_usi_uses_global(
        self, beanie_client,
    ):
        from cheeto.queries import effective_access_links

        user = User(
            name='effa3', email='effa3@test.com', uid=900003, gid=900003,
            fullname='Effa Three', home_directory='/home/effa3',
            access=await access_links(['login-ssh']),
        )
        await user.insert()

        result = effective_access_links(user, None)
        assert {a.access_name for a in result} == {'login-ssh'}


class TestFindUsersAccessSiteOverride:
    """`find_users(access=..., site=...)` should honor the override
    semantics rather than the older union semantics."""

    async def test_site_scoped_access_filter_with_override(
        self, beanie_client,
    ):
        from cheeto.queries import find_users

        site = Site(name='ovrsite', fqdn='ovr.test')
        await site.insert()

        # User A: global has sudo, no override → effective at site = sudo
        a = User(
            name='ovr_a', email='a@ovr.test', uid=901001, gid=901001,
            fullname='A', home_directory='/home/ovr_a',
            access=await access_links(['sudo']),
        )
        await a.insert()
        await UserSiteInfo(
            user=a, site=site,
            status=await status_link('active'),
            access=[],
        ).insert()

        # User B: global has sudo, but override is [login-ssh] →
        # effective at site = login-ssh (override drops sudo)
        b = User(
            name='ovr_b', email='b@ovr.test', uid=901002, gid=901002,
            fullname='B', home_directory='/home/ovr_b',
            access=await access_links(['sudo']),
        )
        await b.insert()
        await UserSiteInfo(
            user=b, site=site,
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        ).insert()

        # User C: global has login-ssh only, but override grants sudo →
        # effective at site = sudo
        c = User(
            name='ovr_c', email='c@ovr.test', uid=901003, gid=901003,
            fullname='C', home_directory='/home/ovr_c',
            access=await access_links(['login-ssh']),
        )
        await c.insert()
        await UserSiteInfo(
            user=c, site=site,
            status=await status_link('active'),
            access=await access_links(['sudo']),
        ).insert()

        # User D: has global sudo but NO usi at this site → not at site,
        # should be excluded from a site-scoped filter regardless.
        d = User(
            name='ovr_d', email='d@ovr.test', uid=901004, gid=901004,
            fullname='D', home_directory='/home/ovr_d',
            access=await access_links(['sudo']),
        )
        await d.insert()

        users = await find_users(access='sudo', site='ovrsite')
        names = {u.name for u in users}
        assert names == {'ovr_a', 'ovr_c'}, names

    async def test_global_access_filter_unaffected_by_overrides(
        self, beanie_client,
    ):
        """Without a site filter, only global User.access is consulted —
        per-site overrides don't show up."""
        from cheeto.queries import find_users

        site = Site(name='gblsite', fqdn='gbl.test')
        await site.insert()

        # Global doesn't have slurm; per-site override grants it. Without
        # --site, the user should NOT match `--access slurm`.
        u = User(
            name='gbl_x', email='x@gbl.test', uid=902001, gid=902001,
            fullname='X', home_directory='/home/gbl_x',
            access=await access_links(['login-ssh']),
        )
        await u.insert()
        await UserSiteInfo(
            user=u, site=site,
            status=await status_link('active'),
            access=await access_links(['slurm']),
        ).insert()

        users = await find_users(access='slurm')
        assert all(usr.name != 'gbl_x' for usr in users)


class TestFindUsersStatusSiteOverride:
    """`find_users(status=..., site=...)` filters on the effective status
    at the site: the `UserSiteInfo.status` override if set, else the global
    `User.status`. It is not the union of the two."""

    SITE = 'stsite'

    async def _seed(self):
        site = Site(name=self.SITE, fqdn='st.test')
        await site.insert()
        other = Site(name='stother', fqdn='st2.test')
        await other.insert()

        async def user(name, uid, status, *, at=None, override=None):
            u = User(
                name=name, email=f'{name}@st.test', uid=uid, gid=uid,
                fullname=name, home_directory=f'/home/{name}',
                status=await status_link(status) if status else None,
            )
            await u.insert()
            if at is not None:
                await UserSiteInfo(
                    user=u, site=at,
                    status=await status_link(override) if override else None,
                ).insert()
            return u

        # Global active, disabled at the site.
        await user('st_over_dis', 903001, 'active',
                   at=site, override='disabled')
        # Global disabled, active at the site.
        await user('st_over_act', 903002, 'disabled',
                   at=site, override='active')
        # No override: the global status decides.
        await user('st_inh_act', 903003, 'active', at=site)
        await user('st_inh_dis', 903004, 'disabled', at=site)
        # No status at all, and no override.
        await user('st_none', 903005, None, at=site)
        # Not at the site. The override at the other site must not leak.
        await user('st_absent', 903006, 'active')
        await user('st_elsewhere', 903007, 'active',
                   at=other, override='disabled')

    async def _names(self, **filters):
        from cheeto.queries import find_users
        return [u.name for u in await find_users(**filters)]

    async def test_override_replaces_the_global_status(self, beanie_client):
        await self._seed()
        assert await self._names(status='active', site=self.SITE) == [
            'st_inh_act', 'st_over_act',
        ]
        assert await self._names(status='disabled', site=self.SITE) == [
            'st_inh_dis', 'st_over_dis',
        ]

    async def test_user_matches_at_most_one_status_at_a_site(
        self, beanie_client,
    ):
        from cheeto.constants import USER_STATUSES
        await self._seed()
        seen: list[str] = []
        for status in USER_STATUSES:
            seen += await self._names(status=status, site=self.SITE)
        # `st_none` has no effective status and matches no status name.
        assert sorted(seen) == [
            'st_inh_act', 'st_inh_dis', 'st_over_act', 'st_over_dis',
        ]

    async def test_user_absent_from_the_site_never_matches(
        self, beanie_client,
    ):
        await self._seed()
        for status in ('active', 'disabled'):
            names = await self._names(status=status, site=self.SITE)
            assert 'st_absent' not in names
            assert 'st_elsewhere' not in names
        assert await self._names(status='disabled', site='stother') == [
            'st_elsewhere',
        ]
        assert await self._names(status='active', site='stother') == []

    async def test_status_without_site_is_the_global_status(
        self, beanie_client,
    ):
        await self._seed()
        assert await self._names(status='active') == [
            'st_absent', 'st_elsewhere', 'st_inh_act', 'st_over_dis',
        ]
        assert await self._names(status='disabled') == [
            'st_inh_dis', 'st_over_act',
        ]

    async def test_unknown_site_or_status_matches_nobody(self, beanie_client):
        await self._seed()
        assert await self._names(status='active', site='nonesuch') == []
        assert await self._names(status='nonesuch', site=self.SITE) == []
        assert await self._names(status='nonesuch') == []

    async def test_site_scopes_the_status_filter_under_or(
        self, beanie_client,
    ):
        """With a site, the status ids are a subset of the site population,
        so OR does not pull in users of other sites that have the status
        globally (`st_absent`, `st_elsewhere`)."""
        await self._seed()
        assert await self._names(
            status='active', site=self.SITE, operator='OR',
        ) == ['st_inh_act', 'st_inh_dis', 'st_none', 'st_over_act',
              'st_over_dis']


class TestSiteStickyValidation:
    """`SiteSlurmSettings.default_account` must appear in `sticky`."""

    async def _seed(self):
        site = Site(name='vsf', fqdn='vsf.test')
        await site.insert()
        group = Group(name='gvalsticky', gid=42424)
        await group.insert()
        account = SlurmAccount(group=group, site=site)
        await account.insert()
        return site, group, account

    async def test_default_must_be_in_sticky(self, beanie_client):
        from cheeto.models.site import SiteSlurmSettings
        _, _, account = await self._seed()
        with pytest.raises(ValueError, match='default_account'):
            SiteSlurmSettings(sticky=[], default_account=account)

    async def test_default_in_sticky_validates(self, beanie_client):
        from cheeto.models.site import SiteSlurmSettings
        _, _, account = await self._seed()
        settings = SiteSlurmSettings(sticky=[account], default_account=account)
        assert settings.default_account is not None

    async def test_in_place_mutation_caught_at_save(self, beanie_client):
        from cheeto.models.site import SiteSlurmSettings
        site, _, account = await self._seed()
        site.slurm = SiteSlurmSettings(
            sticky=[account], default_account=account,
        )
        await site.save()

        # Mutate in place: drop sticky out from under default_account.
        site.slurm.sticky.clear()
        with pytest.raises(ValueError, match='default_account'):
            await site.save()


class TestEffectiveGroupMembers:
    """`effective_group_members(group, site)` unions in users at the site
    when the group is in `site.group.sticky`."""

    async def test_non_sticky_returns_only_direct_members(self, beanie_client):
        from cheeto.queries.group import effective_group_members
        site = Site(name='egmsiteA', fqdn='a.test')
        await site.insert()

        u_member = User(
            name='egm_direct', email='d@x.test',
            uid=51001, gid=51001, fullname='Direct',
            home_directory='/home/d',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        u_at_site = User(
            name='egm_at_site', email='s@x.test',
            uid=51002, gid=51002, fullname='At Site',
            home_directory='/home/s',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await u_member.insert()
        await u_at_site.insert()
        await UserSiteInfo(
            user=u_at_site, site=site,
            status=await status_link('active'),
        ).insert()

        group = Group(name='egm_grp', gid=52000)
        await group.insert()
        await GroupMembership(
            user=u_member, group=group, site=site, roles=['member'],
        ).insert()

        ids = await effective_group_members(group, site)
        assert ids == {u_member.id}

    async def test_sticky_unions_in_users_at_site(self, beanie_client):
        from cheeto.queries.group import effective_group_members
        site = Site(name='egmsiteB', fqdn='b.test')
        await site.insert()

        u_direct = User(
            name='egmB_direct', email='d@x.test',
            uid=51003, gid=51003, fullname='Direct',
            home_directory='/home/d',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        u_at_site = User(
            name='egmB_at_site', email='s@x.test',
            uid=51004, gid=51004, fullname='At Site',
            home_directory='/home/s',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await u_direct.insert()
        await u_at_site.insert()
        await UserSiteInfo(
            user=u_at_site, site=site,
            status=await status_link('active'),
        ).insert()
        # u_direct has no USI at this site; only via direct membership.

        group = Group(name='egmB_grp', gid=52001)
        await group.insert()
        await GroupMembership(
            user=u_direct, group=group, site=site, roles=['member'],
        ).insert()

        # Make group sticky on the site.
        site.group.sticky = [group]
        await site.save()
        # Re-fetch to ensure sticky list reads back as Link references.
        site = await Site.find_one(Site.name == 'egmsiteB')

        ids = await effective_group_members(group, site)
        assert ids == {u_direct.id, u_at_site.id}


class TestUserSlurmAtSiteWithSticky:
    """A user at a site with no group memberships still gets accounts via
    `site.slurm.sticky` (role='sticky')."""

    async def test_sticky_account_appears_for_user_at_site(self, beanie_client):
        from cheeto.queries.slurm import user_slurm_at_site
        site = Site(name='usswsite', fqdn='uss.test')
        await site.insert()

        user = User(
            name='uss_user', email='u@x.test',
            uid=53001, gid=53001, fullname='U',
            home_directory='/home/u',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'slurm']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
        ).insert()

        sticky_group = Group(name='uss_sticky_grp', gid=54000)
        await sticky_group.insert()
        account = SlurmAccount(group=sticky_group, site=site)
        await account.insert()

        site.slurm.sticky = [account]
        await site.save()
        site = await Site.find_one(Site.name == 'usswsite')

        results = await user_slurm_at_site(user, site)
        assert len(results) == 1
        assert results[0].role == 'sticky'
        assert results[0].group.name == 'uss_sticky_grp'

    async def test_no_usi_means_no_sticky_rows(self, beanie_client):
        """User not at the site doesn't pick up sticky accounts even when
        they exist."""
        from cheeto.queries.slurm import user_slurm_at_site
        site = Site(name='usswsite2', fqdn='uss2.test')
        await site.insert()

        user = User(
            name='uss_outsider', email='o@x.test',
            uid=53002, gid=53002, fullname='Out',
            home_directory='/home/o',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        # NO UserSiteInfo at this site.

        sticky_group = Group(name='uss_sticky_grp2', gid=54001)
        await sticky_group.insert()
        account = SlurmAccount(group=sticky_group, site=site)
        await account.insert()
        site.slurm.sticky = [account]
        await site.save()

        results = await user_slurm_at_site(user, site)
        assert results == []

    async def test_sticky_group_account_surfaces_for_user_at_site(
        self, beanie_client,
    ):
        """A user at a site picks up the SlurmAccount of any group in
        `site.group.sticky` with role `sticky-member`."""
        from cheeto.queries.slurm import user_slurm_at_site
        site = Site(name='usswsite3', fqdn='uss3.test')
        await site.insert()

        user = User(
            name='uss_grp_user', email='g@x.test',
            uid=53003, gid=53003, fullname='Grp',
            home_directory='/home/g',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'slurm']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
        ).insert()

        sticky_group = Group(name='uss_sticky_grp3', gid=54002)
        await sticky_group.insert()
        account = SlurmAccount(group=sticky_group, site=site)
        await account.insert()

        site.group.sticky = [sticky_group]
        await site.save()
        site = await Site.find_one(Site.name == 'usswsite3')

        results = await user_slurm_at_site(user, site)
        assert len(results) == 1
        assert results[0].role == 'sticky-member'
        assert results[0].group.name == 'uss_sticky_grp3'
        assert results[0].slurm.account.id == account.id


async def access_links_to_names(links) -> list[str]:
    """Helper for tests: resolve a list of Link[AccessGroup] (or fetched
    AccessGroup) into access_name strings."""
    from cheeto.queries.access_status import resolve_access_names
    return await resolve_access_names(links)


async def _special_group_names() -> set[str]:
    from cheeto.models.group import AccessGroup, StatusGroup, TypeGroup
    return (
        {g.name for g in await AccessGroup.find_all().to_list()}
        | {g.name for g in await StatusGroup.find_all().to_list()}
        | {g.name for g in await TypeGroup.find_all().to_list()}
    )


class TestSiteToPuppetLegacy:
    """`site_to_puppet_legacy(site)` reproduces v1's site_to_puppet output
    shape from v2 data. Storage/share blocks are covered separately in
    TestSiteToPuppetLegacyStorage."""

    async def test_empty_site_yields_empty_maps(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy
        from cheeto.puppet import PuppetAccountMap

        site = Site(name='puppet_empty', fqdn='empty.test')
        await site.insert()

        result = await site_to_puppet_legacy(site)
        assert result.user == {}
        # Even an empty site exports the (global) special groups — v1
        # carried their SiteGroups everywhere.
        assert set(result.group.keys()) == await _special_group_names()
        assert result.share == {}
        # Marshmallow serialization is exercised in test_puppet.py;
        # here just verify the dump path doesn't choke.
        PuppetAccountMap.Schema().dumps(result)

    async def test_user_and_group_basic_fields(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_basic', fqdn='basic.test')
        await site.insert()

        user = User(
            name='puppet_alice', email='alice@x.test',
            uid=60001, gid=60001, fullname='Alice',
            home_directory='/home/alice', shell='/bin/zsh',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'sudo']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
        ).insert()
        # Primary group: same name as user, gid == uid → excluded from
        # both the user's `groups` list and the top-level `group:` map,
        # even when an explicit member edge points at it.
        primary = Group(name='puppet_alice', gid=60001)
        await primary.insert()
        await GroupMembership(
            user=user, group=primary, site=site, roles=['member'],
        ).insert()
        # Regular group: should land in user.groups and in the group: map.
        lab = Group(name='puppet_lab', gid=61000)
        await lab.insert()
        await GroupMembership(
            user=user, group=lab, site=site, roles=['member'],
        ).insert()
        # Presence is GSI-authoritative (production attach paths ensure
        # these; direct-seeded tests add them explicitly).
        await GroupSiteInfo(group=primary, site=site).insert()
        await GroupSiteInfo(group=lab, site=site).insert()

        result = await site_to_puppet_legacy(site)
        assert set(result.user.keys()) == {'puppet_alice'}
        rec = result.user['puppet_alice']
        assert rec.fullname == 'Alice'
        assert rec.email == 'alice@x.test'
        assert rec.uid == 60001
        assert rec.gid == 60001
        assert rec.shell == '/bin/zsh'
        assert rec.home == '/home/alice'
        assert rec.groups == ['puppet_lab']  # primary excluded
        assert rec.tag == ['sudo-tag']
        assert rec.slurm is None

        assert set(result.group.keys()) == (
            {'puppet_lab'} | await _special_group_names()
        )
        assert result.group['puppet_lab'].gid == 61000

    async def test_sticky_group_surfaces_in_user_groups(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_stickyg', fqdn='stickyg.test')
        await site.insert()

        user = User(
            name='pl_bob', email='b@x.test',
            uid=60002, gid=60002, fullname='Bob',
            home_directory='/home/b',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        sticky_g = Group(name='pl_sticky', gid=61001)
        await sticky_g.insert()  # bob is NOT in members
        await GroupSiteInfo(group=sticky_g, site=site).insert()

        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
        ).insert()

        site.group.sticky = [sticky_g]
        await site.save()
        site = await Site.find_one(Site.name == 'puppet_stickyg')

        result = await site_to_puppet_legacy(site)
        assert result.user['pl_bob'].groups == ['pl_sticky']

    async def test_sticky_slurm_account_in_user_slurm(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_stickys', fqdn='stickys.test')
        await site.insert()

        user = User(
            name='pl_carol', email='c@x.test',
            uid=60003, gid=60003, fullname='Carol',
            home_directory='/home/c',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'slurm']),
        )
        await user.insert()
        slurm_g = Group(name='pl_slurm_grp', gid=61002)
        await slurm_g.insert()
        account = SlurmAccount(group=slurm_g, site=site)
        await account.insert()

        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('active'),
        ).insert()
        site.slurm.sticky = [account]
        await site.save()
        site = await Site.find_one(Site.name == 'puppet_stickys')

        result = await site_to_puppet_legacy(site)
        assert result.user['pl_carol'].slurm is not None
        assert result.user['pl_carol'].slurm.account == ['pl_slurm_grp']

    async def test_user_slurm_accounts_from_slurmer_and_sticky_sources(
        self, beanie_client,
    ):
        """A user's slurm.account list = slurmer-role group accounts UNION
        sticky-group accounts (v1's sticky trigger adds every site user to
        global groups as member+slurmer) UNION the site's sticky accounts
        (site.slurm.sticky). A plain `member` and a `sponsor`-only edge do NOT
        contribute a slurm account."""
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_slurmedge', fqdn='slurmedge.test')
        await site.insert()

        user = User(
            name='pl_eve', email='e@x.test',
            uid=60007, gid=60007, fullname='Eve',
            home_directory='/home/e',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'slurm']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()

        groups = {}
        for name, gid, roles in (
            ('pl_acct_member', 61010, ['member']),    # plain member -> excluded
            ('pl_acct_slurmer', 61011, ['slurmer']),  # slurmer -> included
            ('pl_acct_sponsor', 61012, ['sponsor']),  # sponsor-only -> excluded
            ('pl_acct_stickygrp', 61013, []),         # sticky group -> included
            ('pl_acct_sticky', 61014, []),            # sticky account -> included
        ):
            g = Group(name=name, gid=gid)
            await g.insert()
            account = SlurmAccount(group=g, site=site)
            await account.insert()
            if roles:
                await GroupMembership(
                    user=user, group=g, site=site, roles=roles,
                ).insert()
            groups[name] = (g, account)

        site.group.sticky = [groups['pl_acct_stickygrp'][0]]
        site.slurm.sticky = [groups['pl_acct_sticky'][1]]
        await site.save()
        site = await Site.find_one(Site.name == 'puppet_slurmedge')

        result = await site_to_puppet_legacy(site)
        # slurmer + sticky-group + sticky-account surface; the plain-member and
        # sponsor-only accounts do not.
        assert result.user['pl_eve'].slurm is not None
        assert result.user['pl_eve'].slurm.account == [
            'pl_acct_slurmer', 'pl_acct_sticky', 'pl_acct_stickygrp',
        ]

    async def test_inactive_user_keeps_raw_shell(self, beanie_client):
        """v1 has dead-code shell translation; we match v1 verbatim and
        emit the raw shell even for inactive users."""
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_inactive', fqdn='inactive.test')
        await site.insert()

        user = User(
            name='pl_dave', email='d@x.test',
            uid=60004, gid=60004, fullname='Dave',
            home_directory='/home/d', shell='/bin/zsh',
            status=await status_link('inactive'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link('inactive'),
        ).insert()

        result = await site_to_puppet_legacy(site)
        assert result.user['pl_dave'].shell == '/bin/zsh'

    async def test_sponsor_not_at_site_still_resolves(self, beanie_client):
        """A group's sponsor doesn't have to have a UserSiteInfo at the
        site; sponsor names are emitted regardless."""
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_sponsor', fqdn='sponsor.test')
        await site.insert()

        sponsor = User(
            name='pl_sponsor', email='s@x.test',
            uid=60005, gid=60005, fullname='Sponsor',
            home_directory='/home/s',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await sponsor.insert()  # no USI at this site

        member = User(
            name='pl_member', email='m@x.test',
            uid=60006, gid=60006, fullname='Member',
            home_directory='/home/m',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await member.insert()
        await UserSiteInfo(
            user=member, site=site,
            status=await status_link('active'),
        ).insert()

        lab = Group(name='pl_lab', gid=61003)
        await lab.insert()
        await GroupSiteInfo(group=lab, site=site).insert()
        await GroupMembership(
            user=member, group=lab, site=site, roles=['member'],
        ).insert()
        # Sponsor edge at this site even though the sponsor has no USI here.
        await GroupMembership(
            user=sponsor, group=lab, site=site, roles=['sponsor'],
        ).insert()

        result = await site_to_puppet_legacy(site)
        assert 'pl_sponsor' not in result.user  # not at site
        assert result.group['pl_lab'].sponsors == ['pl_sponsor']

    async def test_slurm_account_group_appears_without_members(
        self, beanie_client,
    ):
        """A group whose only site presence is its slurm account must
        appear in the group map (v1 had a SiteGroup for every sponsor
        group with an account)."""
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_slacct', fqdn='slacct.test')
        await site.insert()
        other_site = Site(name='puppet_slacct_b', fqdn='slacctb.test')
        await other_site.insert()

        acct_grp = Group(name='pl_acctgrp', gid=61010)
        await acct_grp.insert()  # no membership edges anywhere
        await SlurmAccount(group=acct_grp, site=site).insert()

        elsewhere_grp = Group(name='pl_elsewhere', gid=61011)
        await elsewhere_grp.insert()
        await SlurmAccount(group=elsewhere_grp, site=other_site).insert()

        result = await site_to_puppet_legacy(site)
        assert 'pl_acctgrp' in result.group
        assert result.group['pl_acctgrp'].gid == 61010
        # Accounts at other sites don't leak in.
        assert 'pl_elsewhere' not in result.group

    async def test_special_groups_exported_with_gids(self, beanie_client):
        from cheeto.models.group import AccessGroup, StatusGroup
        from cheeto.queries import site_to_puppet_legacy

        site = Site(name='puppet_special', fqdn='special.test')
        await site.insert()

        result = await site_to_puppet_legacy(site)
        for g in (
            await AccessGroup.find_all().to_list()
            + await StatusGroup.find_all().to_list()
        ):
            assert g.name in result.group
            assert result.group[g.name].gid == g.gid
            assert result.group[g.name].sponsors is None


class TestSiteToPuppetLegacyStorage:
    """Storage blocks in the legacy export: user home autofs/zfs, group
    storage lists, and the share map (v1 user_to_puppet / group_to_puppet /
    share_to_puppet parity)."""

    async def _seed_base(self):
        site = Site(name='plstor', fqdn='plstor.test')
        await site.insert()
        user = User(
            name='pls_user', email='pls@x.test',
            uid=62001, gid=62001, fullname='Storage User',
            home_directory='/home/pls_user',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()
        primary = Group(name='pls_user', gid=62001)
        await primary.insert()
        lab = Group(name='pls_lab', gid=62100)
        await lab.insert()
        await GroupMembership(
            user=user, group=lab, site=site, roles=['member'],
        ).insert()
        await GroupSiteInfo(group=primary, site=site).insert()
        await GroupSiteInfo(group=lab, site=site).insert()
        return site, user, primary, lab

    @staticmethod
    async def _volume(site, name, host_path, quota=None, managed=True):
        vol = StorageVolume(
            name=name, site=site, backend='zfs',
            zfs=ZFSConfig() if managed else None,
            host='nas-1', host_path=host_path,
            allocations=(
                [StorageAllocation(quota=quota)] if quota else []
            ),
        )
        await vol.insert()
        return vol

    async def test_user_home_storage(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        amap = AutomountMap(
            name='home', site=site, prefix='/home',
            options=['fstype=nfs', 'nosuid'],
        )
        await amap.insert()
        vol = await self._volume(
            site, 'home-pls_user', '/export/home/pls_user', quota='1T',
        )
        await Storage(
            name='pls_user', site=site, category='home',
            owner=user, group=primary, volume=vol, automount_map=amap,
        ).insert()

        result = await site_to_puppet_legacy(site)
        storage = result.user['pls_user'].storage
        assert storage is not None
        assert storage.autofs.nas == 'nas-1'
        # v1 emits the PARENT of the storage path for user homes.
        assert storage.autofs.path == '/export/home'
        assert storage.zfs.quota == '1T'

    async def test_user_without_home_storage_omits_block(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, *_ = await self._seed_base()
        result = await site_to_puppet_legacy(site)
        assert result.user['pls_user'].storage is None

    async def test_subpath_home_renders_zfs_false(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        # Farm legacy shape: home carved out of a collection volume.
        vol = await self._volume(
            site, 'homes', '/export/home', quota='100T',
        )
        await Storage(
            name='pls_user', site=site, category='home',
            owner=user, group=primary, volume=vol, subpath='pls_user',
            automount_map=amap,
        ).insert()

        result = await site_to_puppet_legacy(site)
        storage = result.user['pls_user'].storage
        assert storage.autofs.path == '/export/home'
        assert storage.zfs is False  # subpath storages have no quota

    async def test_group_storage_list(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        amap = AutomountMap(
            name='group', site=site, prefix='/group',
            options=['fstype=nfs', 'noatime', 'nosuid'],
        )
        await amap.insert()
        vol = await self._volume(
            site, 'pls_lab', '/export/group/pls_lab', quota='10T',
        )
        await Storage(
            name='pls_lab', site=site, category='group',
            owner=user, group=lab, volume=vol, automount_map=amap,
            globus=True,
        ).insert()

        result = await site_to_puppet_legacy(site)
        rows = result.group['pls_lab'].storage
        assert len(rows) == 1
        row = rows[0]
        assert row.name == 'pls_lab'
        assert row.owner == 'pls_user'
        assert row.group == 'pls_lab'
        assert row.autofs.nas == 'nas-1'
        assert row.autofs.path == '/export/group/pls_lab'  # full path
        # fstype=nfs stripped; remaining options reverse-sorted (v1 parity).
        assert row.autofs.options == 'nosuid,noatime'
        assert row.zfs.quota == '10T'
        assert row.globus is True

    async def test_unmanaged_volume_renders_zfs_false(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        amap = AutomountMap(name='group', site=site, prefix='/group')
        await amap.insert()
        vol = await self._volume(
            site, 'pls_lab', '/export/group/pls_lab',
            quota='10T', managed=False,
        )
        await Storage(
            name='pls_lab', site=site, category='group',
            owner=user, group=lab, volume=vol, automount_map=amap,
        ).insert()

        result = await site_to_puppet_legacy(site)
        assert result.group['pls_lab'].storage[0].zfs is False

    async def test_storage_only_group_appears(self, beanie_client):
        """v1 exported every SiteGroup; a group with no membership edges
        but with storage at the site must still appear."""
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        loner = Group(name='pls_loner', gid=62200)
        await loner.insert()  # no GroupMembership edges
        amap = AutomountMap(name='group', site=site, prefix='/group')
        await amap.insert()
        vol = await self._volume(
            site, 'pls_loner', '/export/group/pls_loner', quota='5T',
        )
        await Storage(
            name='pls_loner', site=site, category='group',
            owner=user, group=loner, volume=vol, automount_map=amap,
        ).insert()

        result = await site_to_puppet_legacy(site)
        assert 'pls_loner' in result.group
        assert result.group['pls_loner'].gid == 62200
        assert result.group['pls_loner'].storage[0].zfs.quota == '5T'
        # Groups without storage emit an empty list (v1 parity).
        assert result.group['pls_lab'].storage == []

    async def test_share_map(self, beanie_client):
        from cheeto.queries import site_to_puppet_legacy

        site, user, primary, lab = await self._seed_base()
        amap = AutomountMap(name='share', site=site, prefix='/share')
        await amap.insert()
        vol = await self._volume(
            site, 'datashare', '/export/share/datashare', quota='20T',
        )
        await Storage(
            name='datashare', site=site, category='share',
            owner=user, group=lab, volume=vol, automount_map=amap,
        ).insert()

        result = await site_to_puppet_legacy(site)
        assert set(result.share.keys()) == {'datashare'}
        rec = result.share['datashare'].storage
        assert rec.owner == 'pls_user'
        assert rec.group == 'pls_lab'
        assert rec.autofs.nas == 'nas-1'
        assert rec.autofs.path == '/export/share/datashare'
        assert rec.zfs.quota == '20T'


class _FakeLDAPManager:
    """Minimal stand-in for AsyncLDAPManager covering what the per-record
    sync ops touch. Records every write call and serves a seeded
    current-membership set so we can assert reconcile and gate decisions
    without a live directory. Groups in `missing_groups` have no entry:
    membership writes to them raise LDAPNotFound until add_group creates
    them."""

    def __init__(
        self,
        current_memberships: set[str] = frozenset(),
        missing_groups: set[str] = frozenset(),
        added_classes: list[str] = (),
    ):
        self._current = set(current_memberships)
        self._missing = set(missing_groups)
        self._added_classes = list(added_classes)
        self.added: list[str] = []
        self.removed: list[str] = []
        self.user_writes: list[str] = []
        self.deleted_users: list[str] = []
        self.group_writes: list[str] = []
        self.deleted_groups: list[str] = []
        self.automount_writes: list[str] = []
        # '<map>:<mount>' -> the options token of the last write
        self.automount_options: dict[str, str] = {}

    def user_dn(self, username: str) -> str:
        return f'uid={username},ou=people'

    async def delete_user(self, username: str) -> None:
        self.deleted_users.append(username)

    async def update_user(self, record) -> list[str]:
        # Pretend the user already exists → 'updated' path. Reports the
        # object classes it "added" (seeded via `added_classes`).
        self.user_writes.append(record.username)
        return list(self._added_classes)

    async def add_user(self, record) -> None:
        self.user_writes.append(record.username)

    async def list_user_memberships(self, username: str) -> set[str]:
        return set(self._current)

    async def add_users_to_group(self, group, usernames, verify_users=True):
        from cheeto.ldap_async import LDAPNotFound
        if group in self._missing:
            raise LDAPNotFound(group)
        self.added.append(group)

    async def remove_users_from_group(self, group, usernames):
        self.removed.append(group)

    async def delete_group(self, groupname: str) -> None:
        self.deleted_groups.append(groupname)

    async def set_group_members(self, groupname, members) -> None:
        # Pretend the group already exists → 'membership_diffed' path.
        from cheeto.ldap_async import LDAPNotFound
        if groupname in self._missing:
            raise LDAPNotFound(groupname)
        self.group_writes.append(groupname)

    async def add_group(self, record) -> None:
        self._missing.discard(record.groupname)
        self.group_writes.append(record.groupname)

    async def upsert_automount(self, *, mountname, mapname, host, path,
                               options) -> None:
        self.automount_writes.append(f'{mapname}:{mountname}')
        self.automount_options[f'{mapname}:{mountname}'] = options

    @property
    def write_count(self) -> int:
        return (
            len(self.user_writes) + len(self.deleted_users)
            + len(self.group_writes) + len(self.deleted_groups)
            + len(self.automount_writes)
            + len(self.added) + len(self.removed)
        )


class TestSyncUserToLDAPMembership:
    """SyncUserToLDAP must keep the user in their per-site posix groups; a
    single-user sync previously stripped them because only access/status
    groups were in the target set."""

    async def _seed_user_on_site(self):
        user = User(
            name='ldapu', email='l@x.test',
            uid=70001, gid=70001, fullname='LDAP User',
            home_directory='/home/ldapu',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        site = Site(name='ldapsite', fqdn='ldap.test')
        await site.insert()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()
        lab = Group(name='labgrp', gid=71000)
        await lab.insert()
        await GroupSiteInfo(group=lab, site=site).insert()
        await GroupMembership(
            user=user, group=lab, site=site, roles=['member'],
        ).insert()
        return user, site, lab

    async def test_posix_membership_preserved(self, beanie_client):
        user, site, lab = await self._seed_user_on_site()
        # LDAP already has the user in their lab group and the login-ssh
        # access group; the status group is missing.
        ldap = _FakeLDAPManager({'labgrp', 'login-ssh-users'})

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        # The lab group must NOT be stripped, and the missing status group
        # gets added.
        assert 'labgrp' not in result.extra['removed_groups']
        assert ldap.removed == []
        assert 'active-users' in result.extra['added_groups']

    async def test_type_group_projected(self, beanie_client):
        user, site, lab = await self._seed_user_on_site()
        user.type = 'class'
        await user.save()
        ldap = _FakeLDAPManager({'labgrp', 'login-ssh-users', 'active-users'})

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.extra['added_groups'] == ['class-users']
        assert result.extra['removed_groups'] == []

    async def test_added_object_classes_reported(self, beanie_client):
        # A v1-era entry gains shadowAccount on update. That is a change
        # (not no_op) even when memberships already match, and it is
        # surfaced for the CLI and History.
        await self._seed_user_on_site()
        ldap = _FakeLDAPManager(
            {'labgrp', 'login-ssh-users', 'active-users', 'normal-users'},
            added_classes=['top', 'shadowAccount'],
        )

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.outcome == 'updated'
        assert result.extra['added_classes'] == ['top', 'shadowAccount']
        assert result.extra['added_groups'] == []
        assert result.extra['removed_groups'] == []

    async def test_type_change_moves_type_group(self, beanie_client):
        user, site, lab = await self._seed_user_on_site()
        ldap = _FakeLDAPManager(
            {'labgrp', 'login-ssh-users', 'active-users', 'normal-users'},
        )
        await SetUserType.run(beanie_client, None, name='ldapu', type='admin')

        # No force/full: the type change alone must re-dirty the user.
        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.outcome != 'skipped_clean'
        assert result.extra['added_groups'] == ['admin-users']
        assert result.extra['removed_groups'] == ['normal-users']

    async def test_missing_posix_group_marked_dirty(self, beanie_client):
        user, site, lab = await self._seed_user_on_site()
        from beanie.operators import Set
        # The group is clean at both sites, but its ldapsite entry is gone.
        lab = await Group.get(lab.id)
        stamp = lab.ldap.modified_at
        await Group.find_one(Group.id == lab.id).update(Set({
            'ldap.synced.ldapsite': stamp, 'ldap.synced.othersite': stamp,
        }))
        ldap = _FakeLDAPManager(
            {'login-ssh-users', 'active-users', 'normal-users'},
            missing_groups={'labgrp'},
        )

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.extra['missing_groups'] == ['labgrp']
        assert result.extra['added_groups'] == []
        lab = await Group.get(lab.id)
        assert lab.ldap.needs_sync('ldapsite')
        # Only this site's watermark is cleared.
        assert not lab.ldap.needs_sync('othersite')

    async def test_missing_special_group_warns(self, beanie_client, caplog):
        user, site, lab = await self._seed_user_on_site()
        ldap = _FakeLDAPManager(
            {'labgrp', 'login-ssh-users', 'active-users'},
            missing_groups={'normal-users'},
        )

        with caplog.at_level('WARNING'):
            result = await SyncUserToLDAP.run(
                beanie_client, None,
                username='ldapu', sitename='ldapsite', ldap=ldap,
            )

        assert result.extra['missing_groups'] == ['normal-users']
        assert 'ng ldap bootstrap' in caplog.text
        assert 'labgrp' not in caplog.text

    async def test_missing_type_group_skipped(self, beanie_client):
        from cheeto.models.group import TypeGroup
        user, site, lab = await self._seed_user_on_site()
        await TypeGroup.find_all().delete()
        ldap = _FakeLDAPManager({'labgrp', 'login-ssh-users', 'active-users'})

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.extra['added_groups'] == []
        assert result.extra['removed_groups'] == []

    async def test_stale_group_still_removed(self, beanie_client):
        user, site, lab = await self._seed_user_on_site()
        # LDAP has the user in a group they no longer belong to anywhere.
        ldap = _FakeLDAPManager(
            {'labgrp', 'login-ssh-users', 'active-users', 'oldgrp'},
        )

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.extra['removed_groups'] == ['oldgrp']
        assert 'labgrp' not in result.extra['removed_groups']

    async def test_detached_group_membership_removed(self, beanie_client):
        # The membership edge survives but the group's GroupSiteInfo is
        # gone: presence is authoritative, so the reconcile strips the
        # user's memberUid instead of fighting the eventual prune.
        user, site, lab = await self._seed_user_on_site()
        gsi = await GroupSiteInfo.find_one(
            GroupSiteInfo.group.id == lab.id,
            GroupSiteInfo.site.id == site.id,
        )
        await gsi.delete()
        ldap = _FakeLDAPManager(
            {'labgrp', 'login-ssh-users', 'active-users'},
        )

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert result.extra['removed_groups'] == ['labgrp']

    async def test_per_site_status_override_projected(self, beanie_client):
        # Global status 'active', per-site override 'disabled' → the user must
        # project into disabled-users, not active-users (the bug: the status
        # group came from the global User.status, ignoring the override).
        user, site, lab = await self._seed_user_on_site()
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        )
        usi.status = await status_link('disabled')
        await usi.save()
        ldap = _FakeLDAPManager({'labgrp', 'login-ssh-users', 'active-users'})

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert 'disabled-users' in result.extra['added_groups']
        assert 'active-users' in result.extra['removed_groups']

    async def test_status_falls_back_to_global_without_override(
        self, beanie_client,
    ):
        # No per-site override → effective status is the global one.
        user, site, lab = await self._seed_user_on_site()
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        )
        usi.status = None
        await usi.save()
        ldap = _FakeLDAPManager({'labgrp', 'login-ssh-users'})

        result = await SyncUserToLDAP.run(
            beanie_client, None,
            username='ldapu', sitename='ldapsite', ldap=ldap,
        )

        assert 'active-users' in result.extra['added_groups']


class TestSiteStatusMaintenance:
    """ClearOffboardingSiteStatuses backfill, plus the redundant per-site
    status query/clear (`find_redundant_site_statuses` /
    ClearRedundantSiteStatuses)."""

    async def _user(self, name, uid, *, status, site, usi_status):
        user = User(
            name=name, email=f'{name}@x.test', uid=uid, gid=uid,
            fullname=name, home_directory=f'/home/{name}',
            status=await status_link(status),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        await UserSiteInfo(
            user=user, site=site,
            status=await status_link(usi_status) if usi_status else None,
        ).insert()
        return user

    async def test_clear_offboarding_clears_only_offboarding(
        self, beanie_client,
    ):
        site = Site(name='ssm_site', fqdn='ssm.test')
        await site.insert()
        # offboarding user with a stale per-site 'active' override
        off = await self._user('ssm_off', 95001, status='offboarding',
                               site=site, usi_status='active')
        # active user with an 'active' override — must be untouched
        act = await self._user('ssm_act', 95002, status='active',
                               site=site, usi_status='active')

        result = await ClearOffboardingSiteStatuses.run(beanie_client, None)
        assert result == {'users': 1, 'cleared': 1}

        off_usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == off.id)
        act_usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == act.id)
        assert off_usi.status is None
        assert act_usi.status is not None

    async def test_redundant_lists_and_clears_only_duplicates(
        self, beanie_client,
    ):
        from cheeto.queries import find_redundant_site_statuses

        site_a = Site(name='ssm_a', fqdn='ssm_a.test')
        site_b = Site(name='ssm_b', fqdn='ssm_b.test')
        await site_a.insert()
        await site_b.insert()
        user = User(
            name='ssm_r', email='r@x.test', uid=95003, gid=95003,
            fullname='R', home_directory='/home/ssm_r',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        # redundant: per-site 'active' == global 'active'
        await UserSiteInfo(user=user, site=site_a,
                           status=await status_link('active')).insert()
        # divergent: per-site 'disabled' != global 'active' (like test-user)
        await UserSiteInfo(user=user, site=site_b,
                           status=await status_link('disabled')).insert()

        rows = await find_redundant_site_statuses()
        assert ('ssm_r', 'ssm_a', 'active') in rows
        assert all(sitename != 'ssm_b' for _, sitename, _ in rows)

        result = await ClearRedundantSiteStatuses.run(beanie_client, None)
        assert result == {'cleared': 1}

        a_usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            UserSiteInfo.site.id == site_a.id,
        )
        b_usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            UserSiteInfo.site.id == site_b.id,
        )
        assert a_usi.status is None       # redundant cleared
        assert b_usi.status is not None   # divergent preserved


# ---------------------------------------------------------------------------
# LDAPSyncable dirty tracking
# ---------------------------------------------------------------------------


class TestLDAPInfo:
    """Unit semantics of the embedded LDAPInfo model."""

    def test_needs_sync_per_site(self):
        info = LDAPInfo()
        watermark = info.modified_at
        assert info.needs_sync('a') and info.needs_sync('b')
        info.synced['a'] = watermark
        assert not info.needs_sync('a')
        assert info.needs_sync('b')

    def test_stale_watermark_stays_dirty(self):
        # A record mutated mid-sync: the op wrote the OLD modified_at as
        # the watermark, so the record must still read dirty.
        info = LDAPInfo()
        info.synced['a'] = info.modified_at
        info.modified_at = info.modified_at + datetime.timedelta(seconds=1)
        assert info.needs_sync('a')

    def test_datetimes_coerced_naive_utc(self):
        # The mongo client is tz-naive; aware inputs must coerce or the
        # needs_sync comparison raises TypeError.
        aware = datetime.datetime(2026, 6, 1, 12, tzinfo=datetime.timezone.utc)
        info = LDAPInfo(modified_at=aware, synced={'a': aware})
        assert info.modified_at.tzinfo is None
        assert info.synced['a'].tzinfo is None
        info.needs_sync('a')  # must not raise


class TestLDAPSyncableFingerprint:

    async def _user(self, name='fpuser', uid=73001):
        u = User(
            name=name, email=f'{name}@x.test',
            uid=uid, gid=uid, fullname='FP User',
            home_directory=f'/home/{name}',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await u.insert()
        return u

    async def _modified_at(self, model, doc_id):
        return (await model.get(doc_id, with_children=True)).ldap.modified_at

    async def test_insert_sets_fingerprint_and_dirty(self, beanie_client):
        u = await self._user()
        fetched = await User.get(u.id)
        assert fetched.ldap.fingerprint is not None
        assert fetched.ldap.synced == {}
        assert fetched.ldap.needs_sync('anysite')

    async def test_bookkeeping_save_does_not_redirty(self, beanie_client):
        # The nightly IAM sync saves every user just to advance
        # iam.iam_synced_at; that must NOT re-dirty LDAP state — this is
        # the regression the fingerprint exists for.
        u = await self._user()
        before = await self._modified_at(User, u.id)
        u.iam = UCDIAMInfo(
            iam_status='present',
            iam_synced_at=datetime.datetime(2026, 6, 1, 2, 0, 0),
        )
        await u.save()
        assert await self._modified_at(User, u.id) == before

    async def test_projected_field_change_redirties(self, beanie_client):
        u = await self._user()
        before = await self._modified_at(User, u.id)
        u.shell = '/usr/bin/zsh'
        await u.save()
        assert await self._modified_at(User, u.id) > before

    async def test_access_change_redirties(self, beanie_client):
        u = await self._user()
        before = await self._modified_at(User, u.id)
        u.access = await access_links(['login-ssh', 'sudo'])
        await u.save()
        assert await self._modified_at(User, u.id) > before

    async def test_type_change_redirties(self, beanie_client):
        u = await self._user()
        before = await self._modified_at(User, u.id)
        u.type = 'class'
        await u.save()
        assert await self._modified_at(User, u.id) > before

    async def test_fingerprint_link_fetch_invariant(self, beanie_client):
        u = await self._user()
        unfetched = await User.get(u.id)
        fetched = await User.get(u.id, fetch_links=True)
        assert unfetched.ldap_fingerprint() == fetched.ldap_fingerprint()

    async def test_group_gid_change_redirties(self, beanie_client):
        g = Group(name='fpgrp', gid=73100)
        await g.insert()
        before = await self._modified_at(Group, g.id)
        g.gid = 73101
        await g.save()
        assert await self._modified_at(Group, g.id) > before

    async def test_storage_own_field_change_redirties(self, beanie_client):
        owner, group, site = await _seed_storage_actors('fpstor', 73200)
        volume = await _seed_volume(site)
        storage = Storage(
            name='fpstor', site=site, category='group',
            owner=owner, group=group, volume=volume,
        )
        await storage.insert()
        before = await self._modified_at(Storage, storage.id)
        storage.mount_name = 'renamed'
        await storage.save()
        assert await self._modified_at(Storage, storage.id) > before


class TestLDAPSyncablePropagation:
    """Changes on relational documents must mark the documents whose LDAP
    projection they feed."""

    async def _modified_at(self, model, doc_id):
        return (await model.get(doc_id, with_children=True)).ldap.modified_at

    async def _seed(self):
        user = User(
            name='propu', email='p@x.test', uid=73301, gid=73301,
            fullname='Prop User', home_directory='/home/propu',
            status=await status_link('active'),
        )
        await user.insert()
        site = Site(name='propsite', fqdn='prop.test')
        await site.insert()
        return user, site

    async def test_ssh_key_insert_and_delete(self, beanie_client):
        user, _ = await self._seed()
        before = await self._modified_at(User, user.id)
        key = SshKey(key='ssh-ed25519 AAA', user=user)
        await key.insert()
        after_insert = await self._modified_at(User, user.id)
        assert after_insert > before
        await key.delete()
        assert await self._modified_at(User, user.id) > after_insert

    async def test_user_site_info_save(self, beanie_client):
        user, site = await self._seed()
        usi = UserSiteInfo(user=user, site=site)
        await usi.insert()
        before = await self._modified_at(User, user.id)
        usi.status = await status_link('inactive')
        await usi.save()
        assert await self._modified_at(User, user.id) > before

    async def test_group_membership_marks_both_edges(self, beanie_client):
        user, site = await self._seed()
        group = Group(name='propgrp', gid=73400)
        await group.insert()
        u_before = await self._modified_at(User, user.id)
        g_before = await self._modified_at(Group, group.id)
        edge = GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        )
        await edge.insert()
        u_after = await self._modified_at(User, user.id)
        g_after = await self._modified_at(Group, group.id)
        assert u_after > u_before and g_after > g_before
        await edge.delete()
        assert await self._modified_at(User, user.id) > u_after
        assert await self._modified_at(Group, group.id) > g_after

    async def test_volume_marks_only_its_storages(self, beanie_client):
        owner, group, site = await _seed_storage_actors('propstor', 73500)
        vol_a = await _seed_volume(site, name='vola', host_path='/nas/a')
        vol_b = await _seed_volume(site, name='volb', host_path='/nas/b')
        stor_a = Storage(
            name='stora', site=site, category='group',
            owner=owner, group=group, volume=vol_a,
        )
        stor_b = Storage(
            name='storb', site=site, category='group',
            owner=owner, group=group, volume=vol_b,
        )
        await stor_a.insert()
        await stor_b.insert()
        a_before = await self._modified_at(Storage, stor_a.id)
        b_before = await self._modified_at(Storage, stor_b.id)
        vol_a.allocations = [StorageAllocation(quota='10T')]
        await vol_a.save()
        assert await self._modified_at(Storage, stor_a.id) > a_before
        assert await self._modified_at(Storage, stor_b.id) == b_before

    async def test_automount_map_marks_its_storages(self, beanie_client):
        owner, group, site = await _seed_storage_actors('propmnt', 73600)
        volume = await _seed_volume(site)
        amap = AutomountMap(name='group', site=site, prefix='/group')
        await amap.insert()
        storage = Storage(
            name='mntstor', site=site, category='group',
            owner=owner, group=group, volume=volume, automount_map=amap,
        )
        await storage.insert()
        before = await self._modified_at(Storage, storage.id)
        amap.options = ['nosuid']
        await amap.save()
        assert await self._modified_at(Storage, storage.id) > before

    async def test_propagation_fires_once_per_save(self, beanie_client, monkeypatch):
        # Guards the Update-covers-Save assumption: save() routes through
        # self.update(), so subscribing Save too would double-fire the
        # cross-collection write. Count ldap_touch calls during one save.
        from ..models import user as user_module
        user, _ = await self._seed()
        key = SshKey(key='ssh-ed25519 AAA', user=user)
        await key.insert()

        calls = []
        real_touch = user_module.ldap_touch

        def counting_touch():
            calls.append(1)
            return real_touch()

        monkeypatch.setattr(user_module, 'ldap_touch', counting_touch)
        key.key = 'ssh-ed25519 BBB'
        await key.save()
        assert len(calls) == 1

    async def test_op_writing_parent_and_edge_defers_touch(
        self, beanie_client,
    ):
        # SetUserStatus(site=...) saves the USI (whose hook touches the
        # user) AND the user doc in one transaction. The touch must defer
        # past the commit instead of deadlocking against the transaction's
        # own user write (which previously stalled until mongod aborted
        # the txn at transactionLifetimeLimit).
        user, site = await self._seed()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()
        before = await self._modified_at(User, user.id)

        await SetUserStatus.run(
            beanie_client, None,
            name='propu', status='inactive', reason='testing',
            site='propsite',
        )

        assert await self._modified_at(User, user.id) > before


async def _seed_gate_site(sitename='gatesite', username='gateu', uid=74001):
    user = User(
        name=username, email=f'{username}@x.test',
        uid=uid, gid=uid, fullname='Gate User',
        home_directory=f'/home/{username}',
        status=await status_link('active'),
        access=await access_links(['login-ssh']),
    )
    await user.insert()
    site = Site(name=sitename, fqdn=f'{sitename}.test')
    await site.insert()
    await UserSiteInfo(
        user=user, site=site, status=await status_link('active'),
    ).insert()
    return user, site


class TestSyncUserToLDAPGate:

    async def _sync(self, client, ldap, **kwargs):
        return await SyncUserToLDAP.run(
            client, None,
            username='gateu', sitename='gatesite', ldap=ldap, **kwargs,
        )

    async def test_sync_writes_watermark_then_skips_clean(self, beanie_client):
        user, _ = await _seed_gate_site()
        ldap = _FakeLDAPManager()
        expected_watermark = (await User.get(user.id)).ldap.modified_at

        r1 = await self._sync(beanie_client, ldap)
        assert r1.outcome in ('updated', 'no_op')
        raw = await User.get(user.id)
        assert raw.ldap.synced['gatesite'] == expected_watermark
        # Watermark write must not re-dirty (query update bypasses hooks).
        assert raw.ldap.modified_at == expected_watermark
        assert not raw.ldap.needs_sync('gatesite')

        writes_after_first = ldap.write_count
        r2 = await self._sync(beanie_client, ldap)
        assert r2.outcome == 'skipped_clean'
        assert ldap.write_count == writes_after_first

    async def test_change_redirties_then_syncs(self, beanie_client):
        user, _ = await _seed_gate_site()
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, ldap)

        user = await User.get(user.id)
        user.shell = '/usr/bin/zsh'
        await user.save()
        r = await self._sync(beanie_client, ldap)
        assert r.outcome in ('updated', 'no_op')
        assert not (await User.get(user.id)).ldap.needs_sync('gatesite')

    async def test_force_bypasses_gate_and_recreates(self, beanie_client):
        await _seed_gate_site()
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, ldap)
        r = await self._sync(beanie_client, ldap, force=True)
        assert r.outcome == 'recreated'
        assert ldap.deleted_users == ['gateu']

    async def test_full_bypasses_gate_without_recreate(self, beanie_client):
        await _seed_gate_site()
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, ldap)
        r = await self._sync(beanie_client, ldap, full=True)
        assert r.outcome in ('updated', 'no_op')
        assert ldap.deleted_users == []

    async def test_ignore_beats_force(self, beanie_client):
        user, _ = await _seed_gate_site()
        user.ldap.ignore = True
        await user.save()
        ldap = _FakeLDAPManager()
        r = await self._sync(beanie_client, ldap, force=True)
        assert r.outcome == 'skipped_ignored'
        assert ldap.write_count == 0

    async def test_two_site_watermarks_independent(self, beanie_client):
        user, _ = await _seed_gate_site()
        site_b = Site(name='gatesiteb', fqdn='b.test')
        await site_b.insert()
        await UserSiteInfo(
            user=user, site=site_b, status=await status_link('active'),
        ).insert()

        await self._sync(beanie_client, _FakeLDAPManager())
        raw = await User.get(user.id)
        assert not raw.ldap.needs_sync('gatesite')
        assert raw.ldap.needs_sync('gatesiteb')


class TestSyncGroupToLDAPGate:

    async def _sync(self, client, ldap, groupname='gategrp', **kwargs):
        return await SyncGroupToLDAP.run(
            client, None,
            groupname=groupname, sitename='gatesite', ldap=ldap, **kwargs,
        )

    async def _seed_group_with_member(self):
        user, site = await _seed_gate_site()
        group = Group(name='gategrp', gid=74100)
        await group.insert()
        await GroupSiteInfo(group=group, site=site).insert()
        await GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        ).insert()
        return group

    async def test_sync_writes_watermark_then_skips_clean(self, beanie_client):
        group = await self._seed_group_with_member()
        ldap = _FakeLDAPManager()

        r1 = await self._sync(beanie_client, ldap)
        assert r1.outcome == 'membership_diffed'
        assert not (await Group.get(group.id)).ldap.needs_sync('gatesite')

        r2 = await self._sync(beanie_client, ldap)
        assert r2.outcome == 'skipped_clean'
        assert ldap.group_writes == ['gategrp']

    async def test_membership_change_redirties(self, beanie_client):
        group = await self._seed_group_with_member()
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, ldap)

        edge = await GroupMembership.find_one(
            GroupMembership.group.id == group.id,
        )
        await edge.delete()
        assert (await Group.get(group.id)).ldap.needs_sync('gatesite')

    async def test_not_on_site_writes_watermark(self, beanie_client):
        # No GroupSiteInfo at the site → presence-skipped (steady state,
        # watermark written so the second pass is clean).
        _, site = await _seed_gate_site()
        group = Group(name='gategrp', gid=74100)
        await group.insert()
        ldap = _FakeLDAPManager()

        r1 = await self._sync(beanie_client, ldap)
        assert r1.outcome == 'skipped_not_on_site'
        assert ldap.group_writes == []
        r2 = await self._sync(beanie_client, ldap)
        assert r2.outcome == 'skipped_clean'

    async def test_not_on_site_skipped_even_with_force(self, beanie_client):
        # force/full override dirtiness, never presence.
        _, site = await _seed_gate_site()
        await Group(name='gategrp', gid=74100).insert()
        ldap = _FakeLDAPManager()

        r = await self._sync(beanie_client, ldap, force=True)
        assert r.outcome == 'skipped_not_on_site'
        assert ldap.group_writes == []

    async def test_empty_group_written_when_on_site(self, beanie_client):
        # A present group (GroupSiteInfo) with zero members on the site is
        # written as an empty entry — the analogue of a user with a USI
        # and no group memberships.
        _, site = await _seed_gate_site()
        group = Group(name='gategrp', gid=74100)
        await group.insert()
        await GroupSiteInfo(group=group, site=site).insert()
        ldap = _FakeLDAPManager()

        r1 = await self._sync(beanie_client, ldap)
        assert r1.outcome == 'membership_diffed'
        assert 'gategrp' in ldap.group_writes
        assert r1.extra['member_count'] == 0
        r2 = await self._sync(beanie_client, ldap)
        assert r2.outcome == 'skipped_clean'

    async def test_user_group_synced_without_members(self, beanie_client):
        # A personal group (type='user') has no member edges, but is
        # projected wherever it has a GroupSiteInfo (created by
        # AddSiteUser/home provisioning for its owner's sites).
        user, site = await _seed_gate_site()
        personal = Group(name=user.name, gid=user.uid, type='user')
        await personal.insert()
        await GroupSiteInfo(group=personal, site=site).insert()
        ldap = _FakeLDAPManager()

        r1 = await self._sync(beanie_client, ldap, groupname=user.name)
        assert r1.outcome == 'membership_diffed'
        assert user.name in ldap.group_writes
        assert r1.extra['member_count'] == 0
        # second pass is clean (watermark written)
        r2 = await self._sync(beanie_client, ldap, groupname=user.name)
        assert r2.outcome == 'skipped_clean'

    async def test_user_group_skipped_when_owner_absent(self, beanie_client):
        # A personal group with no GroupSiteInfo at the site (owner never
        # added there) is presence-skipped.
        await _seed_gate_site()
        offsite = User(
            name='offsite_u', email='offsite_u@x.test', uid=74050, gid=74050,
            fullname='Offsite', home_directory='/home/offsite_u', type='user',
            status=await status_link('active'),
        )
        await offsite.insert()
        await Group(name='offsite_u', gid=74050, type='user').insert()
        ldap = _FakeLDAPManager()

        r = await self._sync(beanie_client, ldap, groupname='offsite_u')
        assert r.outcome == 'skipped_not_on_site'
        assert ldap.group_writes == []

    async def test_special_group_no_watermark(self, beanie_client):
        await _seed_gate_site()
        ldap = _FakeLDAPManager()
        r = await self._sync(
            beanie_client, ldap, groupname='login-ssh-users',
        )
        assert r.outcome == 'skipped_special'
        special = await Group.find_one(
            Group.name == 'login-ssh-users', with_children=True,
        )
        assert special.ldap.synced == {}

    async def test_type_group_skipped_special(self, beanie_client):
        await _seed_gate_site()
        ldap = _FakeLDAPManager()
        r = await self._sync(beanie_client, ldap, groupname='normal-users')
        assert r.outcome == 'skipped_special'
        assert ldap.group_writes == []


class TestSyncSiteAutomountsGate:

    async def _seed(self):
        owner, group, site = await _seed_storage_actors('amgate', 74200)
        volume = await _seed_volume(site)
        amap = AutomountMap(name='group', site=site, prefix='/group')
        await amap.insert()
        storage = Storage(
            name='amgstor', site=site, category='group',
            owner=owner, group=group, volume=volume, automount_map=amap,
        )
        await storage.insert()
        return storage, site

    async def test_upsert_then_skip_clean(self, beanie_client):
        storage, site = await self._seed()
        ldap = _FakeLDAPManager()

        r1 = await SyncSiteAutomounts.run(
            beanie_client, None, sitename=site.name, ldap=ldap,
        )
        assert r1['group_automounts'] == 1
        assert len(ldap.automount_writes) == 1

        r2 = await SyncSiteAutomounts.run(
            beanie_client, None, sitename=site.name, ldap=ldap,
        )
        assert r2['group_automounts'] == 0
        assert r2['skipped_clean'] == 1
        assert len(ldap.automount_writes) == 1

        # A volume change re-dirties the row via propagation.
        volume = await StorageVolume.find_one(StorageVolume.name == 'nas01vol')
        volume.host = 'nas02'
        await volume.save()
        r3 = await SyncSiteAutomounts.run(
            beanie_client, None, sitename=site.name, ldap=ldap,
        )
        assert r3['group_automounts'] == 1


class TestSyncSiteLDAPIncremental:

    async def _seed(self):
        user, site = await _seed_gate_site()
        other = User(
            name='gateu2', email='g2@x.test', uid=74002, gid=74002,
            fullname='Gate User Two', home_directory='/home/gateu2',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await other.insert()
        await UserSiteInfo(
            user=other, site=site, status=await status_link('active'),
        ).insert()
        group = Group(name='gategrp', gid=74100)
        await group.insert()
        await GroupSiteInfo(group=group, site=site).insert()
        await GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        ).insert()
        return user, other, group, site

    async def _run(self, client, ldap, **kwargs):
        return await SyncSiteLDAP.run(
            client, None,
            sitename='gatesite', ldap=ldap,
            scope=['users', 'groups'], **kwargs,
        )

    async def test_second_run_skips_everything(self, beanie_client):
        await self._seed()
        ldap = _FakeLDAPManager()

        r1 = await self._run(beanie_client, ldap)
        assert r1['users']['skipped_clean'] == 0
        assert (
            r1['users']['updated'] + r1['users']['no_op']
            + r1['users']['created'] == 2
        )
        writes_after_first = ldap.write_count

        r2 = await self._run(beanie_client, ldap)
        assert r2['users']['skipped_clean'] == 2
        assert r2['groups']['skipped_clean'] == 1
        # No per-record ops generated at all → no LDAP writes.
        assert ldap.write_count == writes_after_first

    async def test_missing_group_recreated_in_same_run(self, beanie_client):
        user, other, group, site = await self._seed()
        ldap = _FakeLDAPManager()
        await self._run(beanie_client, ldap)

        # Out-of-band: the group entry vanishes while beanie says it is
        # clean, and the user is dirtied by an unrelated change.
        ldap._missing.add('gategrp')
        user = await User.get(user.id)
        user.shell = '/usr/bin/zsh'
        await user.save()

        r = await self._run(beanie_client, ldap)
        assert r['groups']['created'] == 1
        assert 'gategrp' not in ldap._missing
        group = await Group.get(group.id)
        assert not group.ldap.needs_sync('gatesite')

    async def test_full_resyncs_clean_records(self, beanie_client):
        await self._seed()
        ldap = _FakeLDAPManager()
        await self._run(beanie_client, ldap)

        r = await self._run(beanie_client, ldap, full=True)
        assert r['users']['skipped_clean'] == 0
        assert r['groups']['skipped_clean'] == 0
        assert ldap.deleted_users == []

    async def test_ignored_user_never_synced(self, beanie_client):
        user, *_ = await self._seed()
        user.ldap.ignore = True
        await user.save()
        ldap = _FakeLDAPManager()

        r = await self._run(beanie_client, ldap, force=True)
        assert r['users']['skipped_ignored'] == 1
        assert 'gateu' not in ldap.user_writes

    async def test_only_dirty_user_synced(self, beanie_client):
        user, other, group, site = await self._seed()
        ldap = _FakeLDAPManager()
        await self._run(beanie_client, ldap)

        other = await User.get(other.id)
        other.shell = '/usr/bin/zsh'
        await other.save()

        r = await self._run(beanie_client, ldap)
        assert r['users']['skipped_clean'] == 1
        assert ldap.user_writes.count('gateu2') == 2
        assert ldap.user_writes.count('gateu') == 1


class TestBackfillLDAPInfo:

    async def _raw_insert_legacy_user(self):
        """Insert a user document the way it existed before LDAPSyncable:
        no `ldap` field stored."""
        coll = User.get_pymongo_collection()
        res = await coll.insert_one({
            'name': 'legacyu', 'email': 'legacy@x.test',
            'uid': 74900, 'gid': 74900, 'fullname': 'Legacy User',
            'home_directory': '/home/legacyu',
        })
        return res.inserted_id

    async def test_legacy_doc_mints_fresh_dirty_state_per_read(
        self, beanie_client,
    ):
        # Without a stored ldap subdocument, default_factory mints a new
        # modified_at on every read — the record can never go clean.
        doc_id = await self._raw_insert_legacy_user()
        first = await User.get(doc_id)
        second = await User.get(doc_id)
        assert first.ldap.fingerprint is None
        assert first.ldap.modified_at != second.ldap.modified_at
        assert first.ldap.needs_sync('anysite')

    async def test_backfill_persists_state_and_is_idempotent(
        self, beanie_client,
    ):
        doc_id = await self._raw_insert_legacy_user()
        from ..operations import BackfillLDAPInfo

        result = await BackfillLDAPInfo.run(beanie_client, None)
        # Seeded access/status groups were inserted through beanie, so
        # their ldap state is already stored; only the raw doc is touched.
        assert result == {'users': 1, 'groups': 0, 'storages': 0}

        first = await User.get(doc_id)
        second = await User.get(doc_id)
        assert first.ldap.fingerprint is not None
        assert first.ldap.modified_at == second.ldap.modified_at

        again = await BackfillLDAPInfo.run(beanie_client, None)
        assert again == {'users': 0, 'groups': 0, 'storages': 0}

    async def test_backfilled_doc_goes_clean_after_sync(self, beanie_client):
        await self._raw_insert_legacy_user()
        from ..operations import BackfillLDAPInfo
        await BackfillLDAPInfo.run(beanie_client, None)

        site = Site(name='legacysite', fqdn='legacy.test')
        await site.insert()
        user = await User.find_one(User.name == 'legacyu')
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()

        ldap = _FakeLDAPManager()
        r1 = await SyncUserToLDAP.run(
            beanie_client, None,
            username='legacyu', sitename='legacysite', ldap=ldap,
        )
        assert r1.outcome in ('updated', 'no_op')
        r2 = await SyncUserToLDAP.run(
            beanie_client, None,
            username='legacyu', sitename='legacysite', ldap=ldap,
        )
        assert r2.outcome == 'skipped_clean'


async def _seed_slurm_site(with_default=False, partition_name='hi',
                           extra_sticky_user=False, coordinators=()):
    """Seed a site with one group, a slurm account, partition, QOS, and an
    association, plus a slurm-eligible member (alice) and an ineligible one
    (bob, no slurm access). When `with_default`, mark the account sticky and
    set it as the site's default account. When `extra_sticky_user`, also add
    `sl_carol`: at the site and slurm-eligible, but NOT a member of the group —
    so she can only reach the account via `site.slurm.sticky`. `partition_name`
    lets the live integration test use a partition the controller actually has
    (e.g. 'cpu'). `coordinators` names seeded users (sl_alice, sl_bob,
    sl_carol) to place on the account's coordinator list. Returns the Site."""
    site = Site(name='slsite', fqdn='sl.test')
    await site.insert()

    group = Group(name='sllab', gid=72000)
    await group.insert()
    await GroupSiteInfo(group=group, site=site).insert()

    alice = User(
        name='sl_alice', email='a@sl.test', uid=72001, gid=72001,
        fullname='Alice', home_directory='/home/a',
        status=await status_link('active'),
        access=await access_links(['login-ssh', 'slurm']),
    )
    bob = User(
        name='sl_bob', email='b@sl.test', uid=72002, gid=72002,
        fullname='Bob', home_directory='/home/b',
        status=await status_link('active'),
        access=await access_links(['login-ssh']),  # no slurm
    )
    await alice.insert()
    await bob.insert()
    for u in (alice, bob):
        await UserSiteInfo(user=u, site=site, status=await status_link('active')).insert()
        await GroupMembership(user=u, group=group, site=site, roles=['member']).insert()
    users = {'sl_alice': alice, 'sl_bob': bob}

    if extra_sticky_user:
        carol = User(
            name='sl_carol', email='c@sl.test', uid=72003, gid=72003,
            fullname='Carol', home_directory='/home/c',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'slurm']),
        )
        await carol.insert()
        # USI at the site (so she's "present") but no GroupMembership edge.
        await UserSiteInfo(user=carol, site=site, status=await status_link('active')).insert()
        users['sl_carol'] = carol

    account = SlurmAccount(
        group=group, site=site,
        coordinators=[users[name] for name in coordinators],
    )
    await account.insert()
    partition = SlurmPartition(name=partition_name, site=site)
    await partition.insert()
    alloc = SlurmAllocation(tres=SlurmTRES(cpus=8, mem='16G'))
    await alloc.insert()
    qos = SlurmQOS(
        name='sllab-q', site=site, group_limits=[alloc],
        priority=10, flags=['DenyOnLimit'],
    )
    await qos.insert()
    await SlurmAssociation(
        site=site, account=account, partition=partition, qos=qos,
    ).insert()

    if with_default:
        site.slurm.sticky = [account]
        site.slurm.default_account = account
        await site.save()
        site = await Site.find_one(Site.name == 'slsite')
    return site


async def _seed_second_slurm_account(site, group_name='sllab2', gid=72010,
                                     members=('sl_alice',), partition_name='hi'):
    """Add a second group with its own Slurm account at `site`, reusing the
    site's partition and `sllab-q` QOS, and make `members` (seeded user
    names) members of it. Returns the Group."""
    group = Group(name=group_name, gid=gid)
    await group.insert()
    await GroupSiteInfo(group=group, site=site).insert()
    for name in members:
        user = await User.find_one(User.name == name)
        await GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        ).insert()
    account = SlurmAccount(group=group, site=site)
    await account.insert()
    partition = await SlurmPartition.find_one(
        SlurmPartition.name == partition_name,
        SlurmPartition.site.id == site.id,
    )
    qos = await SlurmQOS.find_one(
        SlurmQOS.name == 'sllab-q', SlurmQOS.site.id == site.id,
    )
    await SlurmAssociation(
        site=site, account=account, partition=partition, qos=qos,
    ).insert()
    return group


async def _leave_slurm_group(username, group_name):
    """Delete `username`'s GroupMembership edge for `group_name` at slsite."""
    site = await Site.find_one(Site.name == 'slsite')
    user = await User.find_one(User.name == username)
    group = await Group.find_one(Group.name == group_name)
    edge = await GroupMembership.find_one(
        GroupMembership.user.id == user.id,
        GroupMembership.group.id == group.id,
        GroupMembership.site.id == site.id,
    )
    assert edge is not None, (username, group_name)
    await edge.delete()


async def _set_slurm_site_status(username, status_name):
    """Set (or clear, with None) `username`'s per-site status override at
    slsite. `_seed_slurm_site` gives every seeded user an explicit `active`
    override, so the global status is shadowed until it is cleared."""
    site = await Site.find_one(Site.name == 'slsite')
    user = await User.find_one(User.name == username)
    usi = await UserSiteInfo.find_one(
        UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
    )
    usi.status = await status_link(status_name) if status_name else None
    await usi.save()


async def _set_slurm_global_status(username, status_name):
    user = await User.find_one(User.name == username)
    user.status = await status_link(status_name)
    await user.save()


class TestBuildDesiredSlurmState:

    async def test_desired_state_excludes_ineligible_users(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state
        from cheeto.slurm_sync import AccountState, TRESLimit

        site = await _seed_slurm_site()
        state = await build_desired_slurm_state(site)

        assert set(state.qos) == {'sllab-q'}
        q = state.qos['sllab-q']
        assert q.group == TRESLimit(cpus=8, mem_megs=16384)
        assert q.priority == 10
        assert q.flags == frozenset({'DenyOnLimit'})

        # only the group with an eligible member's association is kept
        assert state.accounts == {'sllab': AccountState()}
        # alice is slurm-eligible; bob is not
        assert state.associations == {('sl_alice', 'sllab', 'hi'): 'sllab-q'}
        # no site default configured → no default accounts
        assert state.default_accounts == {}

    async def test_default_accounts_for_at_site_users(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(with_default=True)
        state = await build_desired_slurm_state(site)
        # the default account resolves to its owning group name, set for
        # every at-site eligible user (alice; bob has no association)
        assert state.default_accounts == {'sl_alice': 'sllab'}

    async def test_sticky_slurm_account_associates_non_member(self, beanie_client):
        """A slurm-eligible at-site user gets a sticky account's associations
        even without a group membership (regression: build_desired_slurm_state
        ignored site.slurm.sticky and only saw group_members_at_site)."""
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(with_default=True, extra_sticky_user=True)
        state = await build_desired_slurm_state(site)
        # carol is not a member of sllab, but sllab is sticky → she gets it
        assert ('sl_carol', 'sllab', 'hi') in state.associations
        assert state.associations[('sl_carol', 'sllab', 'hi')] == 'sllab-q'
        # and the sticky default account
        assert state.default_accounts['sl_carol'] == 'sllab'

    async def test_non_sticky_account_excludes_non_member(self, beanie_client):
        """Without sticky, an at-site eligible non-member gets nothing — the
        sticky branch must not leak into the plain-membership path."""
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(with_default=False, extra_sticky_user=True)
        state = await build_desired_slurm_state(site)
        assert not any(user == 'sl_carol' for (user, _, _) in state.associations)
        assert 'sl_carol' not in state.default_accounts

    async def test_coordinators_follow_db(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(coordinators=('sl_alice',))
        state = await build_desired_slurm_state(site)
        assert state.coordinators == {('sllab', 'sl_alice')}
        assert state.root_coordinators == frozenset()

    async def test_coordinator_without_association_dropped_with_warning(
        self, beanie_client, caplog,
    ):
        """bob has no slurm access, so no association and no Slurm user
        record at the site: his seat is skipped and reported, alice's is
        kept."""
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(coordinators=('sl_alice', 'sl_bob'))
        with caplog.at_level('WARNING'):
            state = await build_desired_slurm_state(site)
        assert state.coordinators == {('sllab', 'sl_alice')}
        assert 'sl_bob' in caplog.text
        assert 'sllab' in caplog.text
        assert 'sl_alice' not in caplog.text

    # -- status gating ------------------------------------------------------

    async def test_inactive_user_excluded(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(with_default=True)
        await _set_slurm_site_status('sl_alice', 'inactive')
        state = await build_desired_slurm_state(site)
        # alice was the only slurm-eligible user: nothing is left, not even
        # the sticky default account.
        assert state.associations == {}
        assert state.association_max_jobs == {}
        assert state.accounts == {}
        assert state.default_accounts == {}

    async def test_disabled_user_kept_with_max_jobs_zero(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', 'disabled')
        state = await build_desired_slurm_state(site)
        assert state.associations == {('sl_alice', 'sllab', 'hi'): 'sllab-q'}
        assert state.association_max_jobs == {('sl_alice', 'sllab', 'hi'): 0}

    async def test_active_and_offboarding_unlimited(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site()
        state = await build_desired_slurm_state(site)   # seeded active
        assert state.association_max_jobs == {('sl_alice', 'sllab', 'hi'): -1}

        await _set_slurm_site_status('sl_alice', 'offboarding')
        state = await build_desired_slurm_state(site)
        assert state.associations == {('sl_alice', 'sllab', 'hi'): 'sllab-q'}
        assert state.association_max_jobs == {('sl_alice', 'sllab', 'hi'): -1}

    async def test_global_status_used_without_site_override(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', None)
        await _set_slurm_global_status('sl_alice', 'inactive')
        state = await build_desired_slurm_state(site)
        assert state.associations == {}

        await _set_slurm_global_status('sl_alice', 'disabled')
        state = await build_desired_slurm_state(site)
        assert state.association_max_jobs == {('sl_alice', 'sllab', 'hi'): 0}

    async def test_site_override_wins_over_global(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(with_default=True, extra_sticky_user=True)
        # alice: globally inactive but active at the site -> kept, unlimited.
        await _set_slurm_global_status('sl_alice', 'inactive')
        # carol: globally active but inactive at the site -> the sticky
        # roster must not pick her up either.
        await _set_slurm_site_status('sl_carol', 'inactive')
        state = await build_desired_slurm_state(site)
        assert state.association_max_jobs[('sl_alice', 'sllab', 'hi')] == -1
        assert not any(u == 'sl_carol' for (u, _, _) in state.associations)
        assert 'sl_carol' not in state.default_accounts

    async def test_coordinator_seats_follow_eligibility(self, beanie_client):
        from cheeto.queries import build_desired_slurm_state

        site = await _seed_slurm_site(coordinators=('sl_alice',))
        await _set_slurm_site_status('sl_alice', 'inactive')
        state = await build_desired_slurm_state(site)
        assert state.coordinators == set()

        await _set_slurm_site_status('sl_alice', 'disabled')
        state = await build_desired_slurm_state(site)
        assert state.coordinators == {('sllab', 'sl_alice')}


class _FakeSAcctMgr:
    """Stand-in for AsyncSAcctMgr: serves a fixed current state and records
    dispatched command strings (optionally failing chosen ones)."""

    def __init__(self, current, fail_on=()):
        self._current = current
        self.fail_on = set(fail_on)
        self.dispatched: list[str] = []

    async def read_current_state(self):
        return self._current

    async def dispatch(self, spec):
        import sh
        self.dispatched.append(str(spec))
        if str(spec) in self.fail_on:
            raise sh.ErrorReturnCode_1('sacctmgr', b'', b'boom')
        return None


class TestSyncSlurmOperation:

    async def test_dry_run_plans_without_dispatching(self, beanie_client):
        from cheeto.slurm_sync import SlurmSyncState
        site = await _seed_slurm_site()
        fake = _FakeSAcctMgr(SlurmSyncState())  # empty current → all adds

        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake, apply=False,
        )
        assert result['apply'] is False
        assert fake.dispatched == []  # dry-run never dispatches
        assert result['plan']['Add QOS']
        assert result['plan']['Add accounts']
        assert result['plan']['Add user associations']

    async def test_apply_dispatches_in_batch_order(self, beanie_client):
        from cheeto.slurm_sync import SlurmSyncState
        site = await _seed_slurm_site()
        fake = _FakeSAcctMgr(SlurmSyncState())

        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake, apply=True,
        )
        # QOS add dispatched before the user-association add (account before user).
        joined = '\n'.join(fake.dispatched)
        assert 'add qos sllab-q' in joined
        assert 'add account sllab' in joined
        assert 'add user user=sl_alice' in joined
        qos_idx = next(i for i, c in enumerate(fake.dispatched) if 'add qos' in c)
        user_idx = next(i for i, c in enumerate(fake.dispatched) if 'add user' in c)
        assert qos_idx < user_idx
        assert result['tally']['Add QOS']['ok'] == 1

    async def test_failed_command_tallied_without_aborting(self, beanie_client):
        from cheeto.slurm_sync import SlurmSyncState
        site = await _seed_slurm_site()
        # Fail the QOS add; the rest should still run.
        fake = _FakeSAcctMgr(
            SlurmSyncState(),
            fail_on={'sacctmgr -iQ add qos sllab-q '
                     'GrpTRES=cpu=8,mem=16384,gres/gpu=-1 '
                     'MaxTRESPerUser=cpu=-1,mem=-1,gres/gpu=-1 '
                     'MaxTRESPerJob=cpu=-1,mem=-1,gres/gpu=-1 '
                     'Flags=DenyOnLimit Priority=10'},
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake, apply=True,
        )
        assert result['tally']['Add QOS'] == {'ok': 0, 'failed': 1, 'total': 1}
        # the account add still happened despite the QOS failure
        assert result['tally']['Add accounts']['ok'] == 1

    async def test_max_deletions_cap_aborts(self, beanie_client):
        from cheeto.slurm_sync import AccountState, QOSState, SlurmSyncState, SlurmSyncAborted
        site = await _seed_slurm_site()
        # Current has extra entities absent from desired → deletions.
        current = SlurmSyncState(
            qos={'stale-q': QOSState()},
            accounts={'stalelab': AccountState()},
            associations={('ghost', 'stalelab', 'hi'): 'stale-q'},
        )
        fake = _FakeSAcctMgr(current)
        with pytest.raises(SlurmSyncAborted):
            await SyncSlurm.run(
                beanie_client, None, sitename=site.name, sacctmgr=fake,
                apply=True, max_deletions=1,
            )
        assert fake.dispatched == []  # aborted before any mutation

    async def test_negative_max_deletions_disables_cap(self, beanie_client):
        """A negative cap means no cap, the same as None. The daemon task
        passes the config value (-1) through as-is."""
        from cheeto.slurm_sync import AccountState, QOSState, SlurmSyncState
        site = await _seed_slurm_site()
        current = SlurmSyncState(
            qos={'stale-q': QOSState()},
            accounts={'stalelab': AccountState()},
            associations={('ghost', 'stalelab', 'hi'): 'stale-q'},
        )
        fake = _FakeSAcctMgr(current)
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake,
            apply=True, max_deletions=-1,
        )
        assert 'sacctmgr -iQ remove qos stale-q' in fake.dispatched
        assert result['tally']['Delete QOS']['ok'] == 1

    async def test_dry_run_over_cap_does_not_abort(self, beanie_client):
        """The cap only gates apply; a dry-run preview shows the full plan
        including deletions even when it exceeds the cap."""
        from cheeto.slurm_sync import AccountState, QOSState, SlurmSyncState
        site = await _seed_slurm_site()
        current = SlurmSyncState(
            qos={'stale-q': QOSState()},
            accounts={'stalelab': AccountState()},
            associations={('ghost', 'stalelab', 'hi'): 'stale-q'},
        )
        fake = _FakeSAcctMgr(current)
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake,
            apply=False, max_deletions=1,
        )
        assert fake.dispatched == []
        assert result['plan']['Delete QOS'] == ['sacctmgr -iQ remove qos stale-q']

    async def test_inactive_user_removed_entirely(self, beanie_client):
        """An inactive user holds no desired row, so the Slurm user is
        removed as a whole: sacctmgr refuses to delete rows on the user's
        default account one by one."""
        from cheeto.slurm_sync import AccountState, SlurmSyncState
        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', 'inactive')
        current = SlurmSyncState(
            accounts={'sllab': AccountState(), 'oldlab': AccountState()},
            associations={
                ('sl_alice', 'sllab', 'hi'): 'sllab-q',
                ('sl_alice', 'oldlab', 'hi'): 'sllab-q',
            },
            association_max_jobs={
                ('sl_alice', 'sllab', 'hi'): -1,
                ('sl_alice', 'oldlab', 'hi'): -1,
            },
            default_accounts={'sl_alice': 'sllab'},
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name,
            sacctmgr=_FakeSAcctMgr(current), apply=False,
        )
        assert result['plan']['Delete users'] == [
            'sacctmgr -iQ remove user user=sl_alice',
        ]
        assert 'Delete user associations' not in result['plan']
        assert 'Set user default accounts' not in result['plan']
        assert 'Add user associations' not in result['plan']
        assert 'Set user MaxJobs' not in result['plan']

    async def test_inactive_root_coordinator_falls_back_to_scoped_removal(
        self, beanie_client,
    ):
        from cheeto.slurm_sync import AccountState, SlurmSyncState
        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', 'inactive')
        current = SlurmSyncState(
            accounts={'sllab': AccountState()},
            associations={('sl_alice', 'sllab', 'hi'): 'sllab-q'},
            association_max_jobs={('sl_alice', 'sllab', 'hi'): -1},
            root_coordinators=frozenset({'sl_alice'}),
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name,
            sacctmgr=_FakeSAcctMgr(current), apply=False,
        )
        assert 'Delete users' not in result['plan']
        assert result['plan']['Delete user associations'] == [
            'sacctmgr -iQ remove user user=sl_alice account=sllab',
        ]

    async def test_whole_user_removal_counts_rows_toward_cap(self, beanie_client):
        from cheeto.slurm_sync import (
            AccountState, SlurmSyncAborted, SlurmSyncState,
        )
        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', 'inactive')
        current = SlurmSyncState(
            accounts={'sllab': AccountState()},
            associations={
                ('sl_alice', 'sllab', 'hi'): 'sllab-q',
                ('sl_alice', 'sllab', 'lo'): 'sllab-q',
            },
            association_max_jobs={
                ('sl_alice', 'sllab', 'hi'): -1,
                ('sl_alice', 'sllab', 'lo'): -1,
            },
        )
        fake = _FakeSAcctMgr(current)
        # Two rows for the user plus the emptied account: 3 > 2.
        with pytest.raises(SlurmSyncAborted) as excinfo:
            await SyncSlurm.run(
                beanie_client, None, sitename=site.name, sacctmgr=fake,
                apply=True, max_deletions=2,
            )
        assert fake.dispatched == []
        assert excinfo.value.would_delete.count(
            'sacctmgr -iQ remove user user=sl_alice',
        ) == 1
        assert 'delete 3 ' in str(excinfo.value)

    async def test_user_leaving_account_removed_at_account_level(
        self, beanie_client,
    ):
        from cheeto.slurm_sync import AccountState, SlurmSyncState
        site = await _seed_slurm_site()
        current = SlurmSyncState(
            accounts={'sllab': AccountState(), 'oldlab': AccountState()},
            associations={
                ('sl_alice', 'sllab', 'hi'): 'sllab-q',
                ('sl_alice', 'oldlab', 'hi'): 'sllab-q',
                ('sl_alice', 'oldlab', 'lo'): 'sllab-q',
            },
            association_max_jobs={
                ('sl_alice', 'sllab', 'hi'): -1,
                ('sl_alice', 'oldlab', 'hi'): -1,
                ('sl_alice', 'oldlab', 'lo'): -1,
            },
            default_accounts={'sl_alice': 'sllab'},
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name,
            sacctmgr=_FakeSAcctMgr(current), apply=False,
        )
        assert 'Delete users' not in result['plan']
        assert result['plan']['Delete user associations'] == [
            'sacctmgr -iQ remove user user=sl_alice account=oldlab',
        ]
        assert result['plan']['Delete accounts'] == [
            'sacctmgr -iQ remove account oldlab',
        ]
        assert 'Set user default accounts' not in result['plan']

    async def test_disabled_user_gets_max_jobs_zero(self, beanie_client):
        from cheeto.slurm_sync import SlurmSyncState
        site = await _seed_slurm_site()
        await _set_slurm_site_status('sl_alice', 'disabled')
        fake = _FakeSAcctMgr(SlurmSyncState())  # empty controller
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=fake, apply=True,
        )
        assert result['plan']['Set user MaxJobs'] == [
            'sacctmgr -iQ modify user set MaxJobs=0 where user=sl_alice',
        ]
        # The cap is dispatched after the association exists.
        add_idx = next(
            i for i, c in enumerate(fake.dispatched)
            if 'add user user=sl_alice' in c
        )
        cap_idx = next(
            i for i, c in enumerate(fake.dispatched) if 'set MaxJobs=0' in c
        )
        assert add_idx < cap_idx

    async def test_offline_dump_idempotent(self, beanie_client):
        """A DumpSAcctMgr whose captured state matches the site's desired
        state yields an empty plan — offline idempotency."""
        from cheeto.slurm_sync import DumpSAcctMgr
        site = await _seed_slurm_site()
        qos_dump = (
            'Name|Priority|GrpTRES|MaxTRES|MaxTRESPU|Flags\n'
            'sllab-q|10|cpu=8,mem=16384,gres/gpu=-1|||DenyOnLimit\n'
        )
        assoc_dump = (
            'Account|User|Partition|QOS|MaxJobs|GrpJobs|MaxSubmit|MaxWall\n'
            'sllab||||-1|-1|-1|-1\n'
            'sllab|sl_alice|hi|sllab-q||||\n'
        )
        mgr = DumpSAcctMgr(qos_text=qos_dump, associations_text=assoc_dump)
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert result['plan'] == {}  # already in sync

    async def test_default_account_set_for_new_user_offline(self, beanie_client):
        """With a site default configured and an empty controller, the plan
        re-points the at-site user's default account."""
        from cheeto.slurm_sync import DumpSAcctMgr
        site = await _seed_slurm_site(with_default=True)
        mgr = DumpSAcctMgr()  # empty controller
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert result['plan']['Set user default accounts'] == [
            'sacctmgr -iQ modify user set defaultaccount=sllab where user=sl_alice'
        ]

    async def test_default_account_idempotent_offline(self, beanie_client):
        """When the controller dump already has the user defaulting to the
        site default (and qos/assoc/accounts match), the plan is empty."""
        from cheeto.slurm_sync import DumpSAcctMgr
        site = await _seed_slurm_site(with_default=True)
        qos_dump = (
            'Name|Priority|GrpTRES|MaxTRES|MaxTRESPU|Flags\n'
            'sllab-q|10|cpu=8,mem=16384,gres/gpu=-1|||DenyOnLimit\n'
        )
        assoc_dump = (
            'Account|User|Partition|QOS|MaxJobs|GrpJobs|MaxSubmit|MaxWall\n'
            'sllab||||-1|-1|-1|-1\n'
            'sllab|sl_alice|hi|sllab-q||||\n'
        )
        user_dump = 'User|Def Acct\nsl_alice|sllab\n'
        mgr = DumpSAcctMgr(
            qos_text=qos_dump, associations_text=assoc_dump, user_text=user_dump,
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert result['plan'] == {}  # already in sync, defaults included

    async def test_coordinator_add_planned_offline(self, beanie_client):
        """A DB coordinator the controller doesn't know is planned as an
        add, after the user association that makes alice a Slurm user."""
        from cheeto.slurm_sync import DumpSAcctMgr
        site = await _seed_slurm_site(coordinators=('sl_alice',))
        mgr = DumpSAcctMgr()  # empty controller
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert result['plan']['Add coordinators'] == [
            'sacctmgr -iQ add coordinator account=sllab names=sl_alice'
        ]
        labels = list(result['plan'])
        assert labels.index('Add coordinators') > \
            labels.index('Add user associations')

    async def test_coordinator_idempotent_offline(self, beanie_client):
        """When the controller dump already lists alice as coordinator (and
        qos/assoc/accounts match), the plan is empty. The empty root row is
        what a real `withcoord` dump contains."""
        from cheeto.slurm_sync import DumpSAcctMgr
        site = await _seed_slurm_site(coordinators=('sl_alice',))
        qos_dump = (
            'Name|Priority|GrpTRES|MaxTRES|MaxTRESPU|Flags\n'
            'sllab-q|10|cpu=8,mem=16384,gres/gpu=-1|||DenyOnLimit\n'
        )
        assoc_dump = (
            'Account|User|Partition|QOS|MaxJobs|GrpJobs|MaxSubmit|MaxWall\n'
            'sllab||||-1|-1|-1|-1\n'
            'sllab|sl_alice|hi|sllab-q||||\n'
        )
        coord_dump = 'Account|Coordinators\nroot|\nsllab|sl_alice\n'
        mgr = DumpSAcctMgr(
            qos_text=qos_dump, associations_text=assoc_dump,
            coordinators_text=coord_dump,
        )
        result = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert result['plan'] == {}

    async def test_coordinator_removal_counts_toward_cap(self, beanie_client):
        """A seat in Slurm that the DB doesn't have is a removal, and
        removals are deletions for the blast-radius cap."""
        from cheeto.slurm_sync import AccountState, SlurmSyncState, SlurmSyncAborted
        site = await _seed_slurm_site()
        current = SlurmSyncState(
            accounts={'sllab': AccountState()},
            associations={('sl_alice', 'sllab', 'hi'): 'sllab-q'},
            coordinators={('sllab', 'ghost')},
        )
        fake = _FakeSAcctMgr(current)
        with pytest.raises(SlurmSyncAborted) as excinfo:
            await SyncSlurm.run(
                beanie_client, None, sitename=site.name, sacctmgr=fake,
                apply=True, max_deletions=0,
            )
        assert excinfo.value.would_delete == [
            'sacctmgr -iQ remove coordinator account=sllab names=ghost'
        ]
        assert fake.dispatched == []  # aborted before any mutation




class TestSiteDefaultSlurmAccountOps:

    async def test_set_default_adds_sticky_and_sets_default(self, beanie_client):
        from cheeto.models.base import link_target_id
        # seed creates the SlurmAccount for group 'sllab' but no default/sticky
        site = await _seed_slurm_site()
        assert site.slurm.default_account is None
        assert site.slurm.sticky == []

        await SetSiteDefaultSlurmAccount.run(
            beanie_client, None, sitename='slsite', groupname='sllab',
        )
        site = await Site.find_one(Site.name == 'slsite')
        # default set, and the account auto-added to sticky to satisfy the
        # @before_event validator
        assert link_target_id(site.slurm.default_account) is not None
        assert len(site.slurm.sticky) == 1
        assert link_target_id(site.slurm.default_account) == \
            link_target_id(site.slurm.sticky[0])
        # resolves to the owning group name
        from cheeto.queries import resolve_slurm_account_label
        assert await resolve_slurm_account_label(site.slurm.default_account) == 'sllab'

    async def test_clear_default_leaves_sticky(self, beanie_client):
        from cheeto.models.base import link_target_id
        site = await _seed_slurm_site()
        await SetSiteDefaultSlurmAccount.run(
            beanie_client, None, sitename='slsite', groupname='sllab',
        )
        await ClearSiteDefaultSlurmAccount.run(
            beanie_client, None, sitename='slsite',
        )
        site = await Site.find_one(Site.name == 'slsite')
        assert site.slurm.default_account is None
        assert len(site.slurm.sticky) == 1  # still sticky

    async def test_clear_default_idempotent(self, beanie_client):
        await _seed_slurm_site()
        # no default set → clear is a no-op, no error
        await ClearSiteDefaultSlurmAccount.run(
            beanie_client, None, sitename='slsite',
        )
        site = await Site.find_one(Site.name == 'slsite')
        assert site.slurm.default_account is None

    async def test_set_default_unknown_group_errors(self, beanie_client):
        await _seed_slurm_site()
        with pytest.raises(ValueError):
            await SetSiteDefaultSlurmAccount.run(
                beanie_client, None, sitename='slsite', groupname='nope',
            )


@pytest.mark.skipif(
    os.environ.get('CHEETO_SLURM_LIVE') != '1',
    reason='requires a live slurm-docker-cluster controller; '
           'set CHEETO_SLURM_LIVE=1 (CI slurm-integration job)',
)
class TestSlurmLive:
    """End-to-end against a real slurmctld (giovtorres/slurm-docker-cluster)
    reached via `docker exec slurmctld sacctmgr`. Gated on CHEETO_SLURM_LIVE
    so it only runs in the CI job that brings the cluster up.

    Validates what offline tests can't: that the hand-written parsers accept
    real `sacctmgr show -P` output and that rendered commands are accepted by
    a real controller, end to end through SyncSlurm."""

    async def test_apply_then_converge(self, beanie_client):
        from cheeto.slurm_sync import AsyncSAcctMgr
        # partition 'cpu' is the default partition in slurm-docker-cluster.
        site = await _seed_slurm_site(
            with_default=True, partition_name='cpu', coordinators=('sl_alice',),
        )
        mgr = AsyncSAcctMgr(exec_prefix=['docker', 'exec', 'slurmctld'])

        # A freshly-registered cluster has only root/normal (both protected),
        # so a full apply is adds-only. max_deletions=0 makes the op abort
        # rather than destructively delete an unexpected baseline entity.
        r1 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=0,
        )
        for label, tally in r1['tally'].items():
            assert tally['failed'] == 0, (label, tally, r1['plan'])
        assert r1['tally']['Add coordinators']['ok'] == 1

        # Re-running must converge: the controller now matches desired state.
        # This is the only check that real `withcoord` output parses.
        r2 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert r2['plan'] == {}, r2['plan']

        # Dropping the seat in the DB removes it from the controller, and the
        # controller accepts `remove coordinator`.
        await EditSlurmAccount.run(
            beanie_client, None, site_name=site.name, group_name='sllab',
            coordinators=[],
        )
        r3 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=1,
        )
        assert r3['tally']['Remove coordinators'] == {
            'ok': 1, 'failed': 0, 'total': 1,
        }, r3['plan']
        r4 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert r4['plan'] == {}, r4['plan']

        # An inactive user is removed as a whole Slurm user. Alice's default
        # account is sllab, so a row-by-row delete would be refused by the
        # controller; this is the production failure mode. The account she
        # empties goes in the same run.
        await _set_slurm_site_status('sl_alice', 'inactive')
        r5 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=None,
        )
        assert r5['tally']['Delete users'] == {
            'ok': 1, 'failed': 0, 'total': 1,
        }, r5['plan']
        assert 'Delete user associations' not in r5['plan'], r5['plan']
        current = await mgr.read_current_state()
        assert 'sl_alice' not in current.default_accounts
        assert not any(u == 'sl_alice' for (u, _a, _p) in current.associations)
        r6 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert r6['plan'] == {}, r6['plan']

    async def test_default_account_repointed_live(self, beanie_client):
        """A user who leaves one of two accounts loses every row there with
        one account-scoped remove, parent row included. When that account
        is the user's DefaultAccount, the sync first moves the default to
        the remaining account, which a real slurmdbd requires."""
        import csv
        import io
        from cheeto.slurm_sync import AsyncSAcctMgr
        site = await _seed_slurm_site(partition_name='cpu')
        await _seed_second_slurm_account(
            site, group_name='sllab2', members=('sl_alice',),
            partition_name='cpu',
        )
        mgr = AsyncSAcctMgr(exec_prefix=['docker', 'exec', 'slurmctld'])

        # The controller may hold leftovers from the other live test, so
        # the cap is off. Alice ends up on both accounts.
        r1 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=None,
        )
        for label, tally in r1['tally'].items():
            assert tally['failed'] == 0, (label, tally, r1['plan'])
        current = await mgr.read_current_state()
        assert {
            a for (u, a, _p) in current.associations if u == 'sl_alice'
        } == {'sllab', 'sllab2'}
        # The adds in one batch run concurrently, so whichever landed first
        # became the default. Leave that account to hit the refusal path.
        leaving = current.default_accounts['sl_alice']
        assert leaving in ('sllab', 'sllab2'), current.default_accounts
        staying = 'sllab2' if leaving == 'sllab' else 'sllab'
        await _leave_slurm_group('sl_alice', leaving)

        r2 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=None,
        )
        assert r2['plan']['Set user default accounts'] == [
            f'sacctmgr -iQ modify user set defaultaccount={staying} '
            f'where user=sl_alice',
        ], r2['plan']
        assert r2['plan']['Delete user associations'] == [
            f'sacctmgr -iQ remove user user=sl_alice account={leaving}',
        ], r2['plan']
        assert r2['tally']['Set user default accounts'] == {
            'ok': 1, 'failed': 0, 'total': 1,
        }, r2['plan']
        assert r2['tally']['Delete user associations'] == {
            'ok': 1, 'failed': 0, 'total': 1,
        }, r2['plan']
        r3 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr, apply=False,
        )
        assert r3['plan'] == {}, r3['plan']

        # The parser skips partition-less parent rows, so only the raw dump
        # proves that the account-scoped remove took the parent row too.
        rows = list(csv.DictReader(
            io.StringIO(await mgr.show_associations()), delimiter='|',
        ))
        assert not any(
            row.get('Account') == leaving and row.get('User') == 'sl_alice'
            for row in rows
        ), [r for r in rows if r.get('User') == 'sl_alice']
        current = await mgr.read_current_state()
        assert current.default_accounts['sl_alice'] == staying

        # Leave the controller as the other live test expects it: no alice,
        # no managed accounts.
        await _set_slurm_site_status('sl_alice', 'inactive')
        r4 = await SyncSlurm.run(
            beanie_client, None, sitename=site.name, sacctmgr=mgr,
            apply=True, max_deletions=None,
        )
        for label, tally in r4['tally'].items():
            assert tally['failed'] == 0, (label, tally, r4['plan'])


class TestExportRootSSHKeys:
    """`ExportRootSSHKeys` renders root authorized_keys for admins at a site
    with root-ssh access, one `# user <email>` comment per user and each key
    prefixed with environment="REMOTE_SSH_USER=<user>"."""

    async def _admin(self, name, uid, *, access, site, keys):
        user = User(
            name=name, email=f'{name}@x.test', uid=uid, gid=uid,
            fullname=name, home_directory=f'/home/{name}', type='admin',
            status=await status_link('active'),
            access=await access_links(access),
        )
        await user.insert()
        if site is not None:
            await UserSiteInfo(
                user=user, site=site, status=await status_link('active'),
            ).insert()
        for k in keys:
            await SshKey(key=k, user=user).insert()
        return user

    async def test_export_filters_and_format(self, beanie_client):
        site = Site(name='rksite', fqdn='rk.test')
        await site.insert()
        other = Site(name='rkother', fqdn='rko.test')
        await other.insert()

        # included: two admins with root-ssh + keys (bob has two keys)
        await self._admin(
            'rk_alice', 80001, access=['login-ssh', 'root-ssh'], site=site,
            keys=['ssh-ed25519 AAAAaaa alice@laptop'],
        )
        await self._admin(
            'rk_bob', 80002, access=['root-ssh'], site=site,
            keys=['ssh-ed25519 AAAAbbb bob@a', 'ssh-rsa AAAAbbb2 bob@b'],
        )
        # excluded: admin with root-ssh but no keys
        await self._admin(
            'rk_nokeys', 80003, access=['root-ssh'], site=site, keys=[],
        )
        # excluded: admin without root-ssh
        await self._admin(
            'rk_noroot', 80004, access=['login-ssh'], site=site,
            keys=['ssh-ed25519 AAAAnoroot noroot@h'],
        )
        # excluded: non-admin with root-ssh
        u = User(
            name='rk_user', email='u@x.test', uid=80005, gid=80005,
            fullname='U', home_directory='/home/u', type='user',
            status=await status_link('active'),
            access=await access_links(['root-ssh']),
        )
        await u.insert()
        await UserSiteInfo(user=u, site=site, status=await status_link('active')).insert()
        await SshKey(key='ssh-ed25519 AAAAuser user@h', user=u).insert()
        # excluded: admin with root-ssh + key but NOT on this site
        await self._admin(
            'rk_offsite', 80006, access=['root-ssh'], site=other,
            keys=['ssh-ed25519 AAAAoff off@h'],
        )

        blocks = await ExportRootSSHKeys.run(beanie_client, None, sitename='rksite')

        # The flat array (daemon API shape) is the per-admin entries in order.
        assert root_ssh_keys(blocks) == [
            'environment="REMOTE_SSH_USER=rk_alice" ssh-ed25519 AAAAaaa alice@laptop',
            'environment="REMOTE_SSH_USER=rk_bob" ssh-ed25519 AAAAbbb bob@a',
            'environment="REMOTE_SSH_USER=rk_bob" ssh-rsa AAAAbbb2 bob@b',
        ]
        # The authorized_keys file (CLI shape) adds a comment per admin.
        text = root_authorized_keys_text(blocks)
        assert text == (
            '# rk_alice <rk_alice@x.test>\n'
            'environment="REMOTE_SSH_USER=rk_alice" ssh-ed25519 AAAAaaa alice@laptop\n'
            '# rk_bob <rk_bob@x.test>\n'
            'environment="REMOTE_SSH_USER=rk_bob" ssh-ed25519 AAAAbbb bob@a\n'
            'environment="REMOTE_SSH_USER=rk_bob" ssh-rsa AAAAbbb2 bob@b\n'
        )
        # none of the excluded users leak in
        for name in ('rk_nokeys', 'rk_noroot', 'rk_user', 'rk_offsite'):
            assert name not in text

    async def test_export_empty_when_no_qualifying_admins(self, beanie_client):
        site = Site(name='rkempty', fqdn='rke.test')
        await site.insert()
        blocks = await ExportRootSSHKeys.run(beanie_client, None, sitename='rkempty')
        assert blocks == []
        assert root_ssh_keys(blocks) == []
        assert root_authorized_keys_text(blocks) == ''

    async def test_export_unknown_site_errors(self, beanie_client):
        with pytest.raises(ValueError):
            await ExportRootSSHKeys.run(beanie_client, None, sitename='nope')

    async def test_export_global_when_no_sitename(self, beanie_client):
        """With no sitename the search is not narrowed by site: every admin
        with global root-ssh is returned (even one with no UserSiteInfo)."""
        site1 = Site(name='g1', fqdn='g1.test')
        await site1.insert()
        site2 = Site(name='g2', fqdn='g2.test')
        await site2.insert()
        await self._admin(
            'g_a', 81001, access=['root-ssh'], site=site1,
            keys=['ssh-ed25519 AAAAa a@h'],
        )
        await self._admin(
            'g_b', 81002, access=['root-ssh'], site=site2,
            keys=['ssh-ed25519 AAAAb b@h'],
        )
        await self._admin(
            'g_c', 81003, access=['root-ssh'], site=None,
            keys=['ssh-ed25519 AAAAc c@h'],
        )
        # excluded: admin without root-ssh
        await self._admin(
            'g_noroot', 81004, access=['login-ssh'], site=site1,
            keys=['ssh-ed25519 AAAAn n@h'],
        )

        # No sitename -> all admins with global root-ssh, across/without sites.
        blocks = await ExportRootSSHKeys.run(beanie_client, None)
        assert [b.name for b in blocks] == ['g_a', 'g_b', 'g_c']

        # A sitename still narrows to that site's admins.
        scoped = await ExportRootSSHKeys.run(beanie_client, None, sitename='g1')
        assert [b.name for b in scoped] == ['g_a']

    async def test_skip_history_suppresses_insert(self, beanie_client):
        from cheeto.models.history import History

        site = Site(name='rkhist', fqdn='rkhist.test')
        await site.insert()
        await self._admin(
            'rk_h', 80010, access=['login-ssh', 'root-ssh'], site=site,
            keys=['ssh-ed25519 AAAAh h@host'],
        )

        # skip_history=True: still returns the blocks, writes no History row.
        blocks = await ExportRootSSHKeys.run(
            beanie_client, None, sitename='rkhist', skip_history=True,
        )
        assert blocks  # admin with a key -> non-empty
        assert await History.find_one(
            History.op == 'export_root_ssh_keys',
        ) is None

        # Default: the History row is written (the flag is opt-in).
        await ExportRootSSHKeys.run(beanie_client, None, sitename='rkhist')
        assert await History.find_one(
            History.op == 'export_root_ssh_keys',
        ) is not None


class TestLDAPUserRecordSshKeys:
    """The LDAP user projection prefixes every SSH key with the same
    environment="REMOTE_SSH_USER=<user>" option used for root keys, so an
    LDAP-authenticated session also resolves back to the owning account."""

    def test_authorized_keys_entry_format(self):
        # model_construct: exercise the pure render method without a user link.
        key = SshKey.model_construct(key='ssh-ed25519 AAAA u@host')
        assert key.authorized_keys_entry('alice') == (
            'environment="REMOTE_SSH_USER=alice" ssh-ed25519 AAAA u@host'
        )

    async def test_build_user_record_prefixes_keys(self, beanie_client):
        from cheeto.operations.ldap import _build_user_record

        u = User(
            name='lk_user', email='lk@x.test', uid=82001, gid=82001,
            fullname='LK User', home_directory='/home/lk_user',
            status=await status_link('active'),
        )
        await u.insert()
        await SshKey(key='ssh-ed25519 AAAA lk@host', user=u).insert()
        await SshKey(key='ssh-rsa BBBB lk@other', user=u).insert()

        record = await _build_user_record(u)
        assert sorted(record.ssh_keys) == [
            'environment="REMOTE_SSH_USER=lk_user" ssh-ed25519 AAAA lk@host',
            'environment="REMOTE_SSH_USER=lk_user" ssh-rsa BBBB lk@other',
        ]

    async def test_system_user_gets_admin_root_keys(self, beanie_client):
        """A type='system' user's LDAP entry carries its own key plus every
        site admin's root-ssh keys (so admins can ssh-as-root via the system
        account). Non-system users get only their own keys."""
        from cheeto.operations.ldap import _build_user_record

        site = Site(name='sysite', fqdn='sy.test')
        await site.insert()

        admin = User(
            name='sy_admin', email='sy_admin@x.test', uid=83001, gid=83001,
            fullname='Admin', home_directory='/home/sy_admin', type='admin',
            status=await status_link('active'),
            access=await access_links(['login-ssh', 'root-ssh']),
        )
        await admin.insert()
        await UserSiteInfo(
            user=admin, site=site, status=await status_link('active'),
        ).insert()
        await SshKey(key='ssh-ed25519 ADMINKEY admin@h', user=admin).insert()

        sysu = User(
            name='sy_svc', email='sy_svc@x.test', uid=83002, gid=83002,
            fullname='Service', home_directory='/home/sy_svc', type='system',
            status=await status_link('active'),
            access=await access_links(['login-ssh']),
        )
        await sysu.insert()
        await UserSiteInfo(
            user=sysu, site=site, status=await status_link('active'),
        ).insert()
        await SshKey(key='ssh-ed25519 SVCKEY svc@h', user=sysu).insert()

        record = await _build_user_record(sysu, 'sysite')
        assert sorted(record.ssh_keys) == [
            'environment="REMOTE_SSH_USER=sy_admin" ssh-ed25519 ADMINKEY admin@h',
            'environment="REMOTE_SSH_USER=sy_svc" ssh-ed25519 SVCKEY svc@h',
        ]

        # The admin (non-system) carries only its own key.
        admin_record = await _build_user_record(admin, 'sysite')
        assert admin_record.ssh_keys == [
            'environment="REMOTE_SSH_USER=sy_admin" ssh-ed25519 ADMINKEY admin@h',
        ]


class TestExportSympaEmails:
    """`ExportSympaEmails` lists user/admin emails at a site whose effective
    status is not inactive (disabled/offboarding included, per v1), minus an
    ignore set; sorted, one per line."""

    async def _u(self, name, uid, *, type, status, site, usi_status=None):
        user = User(
            name=name, email=f'{name}@x.test', uid=uid, gid=uid,
            fullname=name, home_directory=f'/home/{name}', type=type,
            status=await status_link(status),
            access=await access_links(['login-ssh']),
        )
        await user.insert()
        if site is not None:
            await UserSiteInfo(
                user=user, site=site,
                status=(await status_link(usi_status)) if usi_status else None,
            ).insert()
        return user

    async def test_filters_and_format(self, beanie_client):
        site = Site(name='sysite', fqdn='sy.test')
        await site.insert()
        other = Site(name='syother', fqdn='syo.test')
        await other.insert()

        await self._u('sy_user', 90001, type='user', status='active', site=site)
        await self._u('sy_admin', 90002, type='admin', status='active', site=site)
        # global inactive but per-site override active → included
        await self._u('sy_override', 90003, type='user', status='inactive',
                      site=site, usi_status='active')
        # disabled / offboarding → included (v1 policy)
        await self._u('sy_disabled', 90004, type='user', status='disabled', site=site)
        await self._u('sy_offb', 90005, type='user', status='offboarding', site=site)
        # excluded: inactive
        await self._u('sy_inactive', 90006, type='user', status='inactive', site=site)
        # excluded: non-user/admin types
        await self._u('sy_system', 90007, type='system', status='active', site=site)
        await self._u('sy_class', 90008, type='class', status='active', site=site)
        # excluded: active but not on this site
        await self._u('sy_offsite', 90009, type='user', status='active', site=other)
        # excluded: in the ignore set
        await self._u('hpc-help', 90010, type='admin', status='active', site=site)

        text = await ExportSympaEmails.run(
            beanie_client, None, sitename='sysite',
            ignore=['hpc-help@x.test'],
        )

        assert text == (
            'sy_admin@x.test\n'
            'sy_disabled@x.test\n'
            'sy_offb@x.test\n'
            'sy_override@x.test\n'
            'sy_user@x.test\n'
        )
        for excluded in ('sy_inactive', 'sy_system', 'sy_class',
                         'sy_offsite', 'hpc-help@x.test'):
            assert excluded not in text

    async def test_default_ignore_and_empty(self, beanie_client):
        # default ignore is hpc-help@ucdavis.edu
        site = Site(name='syempty', fqdn='sye.test')
        await site.insert()
        await self._u('sy_help', 90020, type='admin', status='active', site=site)
        # give them the default-ignored address
        u = await User.find_one(User.name == 'sy_help')
        u.email = 'hpc-help@ucdavis.edu'
        await u.save()

        text = await ExportSympaEmails.run(beanie_client, None, sitename='syempty')
        assert text == ''  # only user is the ignored help address

    async def test_unknown_site_errors(self, beanie_client):
        with pytest.raises(ValueError):
            await ExportSympaEmails.run(beanie_client, None, sitename='nope')


class TestExportPuppetStorage:
    """`ExportPuppetStorage` renders v1's `_storage_to_puppet` structure:
    zfs/nfs buckets, each user/group/share (category 'home' -> key 'user'),
    keyed by host. Whole managed datasets (subpath '', ZFSConfig present)
    are zfs entries with quota+permissions; subdirectory exports and
    unmanaged export roots (zfs=None) are options/ranges-only nfs entries;
    quobyte volumes are excluded entirely."""

    EXPORT = NFSExportConfig(
        export_options='rw,no_root_squash,sync',
        export_ranges=['10.19.0.0/16'],
    )

    async def _seed(self):
        user, group, site = await _seed_storage_actors('pups', 21000)
        grpvol = await _seed_volume(
            site, name='pupsgrp', host='nas-1', host_path='/nas-1/pupsgrp',
            allocations=[StorageAllocation(quota='70T')],
            nfs_export=self.EXPORT,
        )
        homevol = await _seed_volume(
            site, name='home/pups', host='nas-2', host_path='/home/pups',
            allocations=[StorageAllocation(quota='20G')],
            nfs_export=self.EXPORT,
        )
        # unmanaged export root (v1 plain-NFS bare volume): zfs=None
        barevol = StorageVolume(
            name='loose', site=site, backend='zfs', zfs=None,
            host='nas-1', host_path='/nas-1/loose',
            nfs_export=self.EXPORT,
        )
        await barevol.insert()
        qbvol = await _seed_volume(
            site, name='qb', host='qb01', host_path='/qb/pups',
            backend='quobyte',
        )

        def _storage(name, category, volume, subpath='', nfs_export=None):
            return Storage(
                name=name, site=site, category=category,
                owner=user, group=group, volume=volume,
                subpath=subpath, nfs_export=nfs_export,
            )

        # whole managed datasets → zfs bucket
        await _storage('pupsgrp', 'group', grpvol).insert()
        await _storage('pups', 'home', homevol).insert()
        # subdirectory export (Farm legacy home) → nfs bucket, own export
        await _storage(
            'pupssub', 'home', grpvol, subpath='pupssub',
            nfs_export=NFSExportConfig(
                export_options='rw,sync', export_ranges=['172.16.0.0/16'],
            ),
        ).insert()
        # whole-volume storage on an UNMANAGED root → nfs bucket
        await _storage('loose', 'share', barevol).insert()
        # quobyte-backed → excluded
        await _storage('qbstor', 'group', qbvol).insert()
        return site

    async def test_structure_and_classification(self, beanie_client):
        await self._seed()
        data = await ExportPuppetStorage.run(
            beanie_client, None, sitename='pupssite',
        )

        assert set(data) == {'zfs', 'nfs'}
        for bucket in ('zfs', 'nfs'):
            assert set(data[bucket]) == {'user', 'group', 'share'}

        assert data['zfs']['group'] == {'nas-1': [{
            'name': 'pupsgrp',
            'owner': 'pups',
            'group': 'pups',
            'path': '/nas-1/pupsgrp',
            'export_options': 'rw,no_root_squash,sync',
            'export_ranges': ['10.19.0.0/16'],
            'quota': '70T',
            'permissions': '2770',
        }]}
        assert data['zfs']['user'] == {'nas-2': [{
            'name': 'pups',
            'owner': 'pups',
            'group': 'pups',
            'path': '/home/pups',
            'export_options': 'rw,no_root_squash,sync',
            'export_ranges': ['10.19.0.0/16'],
            'quota': '20G',
            'permissions': '0770',
        }]}
        # subdir export: storage-level export config wins; no quota/perms
        assert data['nfs']['user'] == {'nas-1': [{
            'name': 'pupssub',
            'owner': 'pups',
            'group': 'pups',
            'path': '/nas-1/pupsgrp/pupssub',
            'export_options': 'rw,sync',
            'export_ranges': ['172.16.0.0/16'],
        }]}
        # unmanaged root: nfs bucket even with subpath ''
        assert data['nfs']['share'] == {'nas-1': [{
            'name': 'loose',
            'owner': 'pups',
            'group': 'pups',
            'path': '/nas-1/loose',
            'export_options': 'rw,no_root_squash,sync',
            'export_ranges': ['10.19.0.0/16'],
        }]}
        # quobyte storage appears nowhere
        assert data['zfs']['share'] == {}
        assert data['nfs']['group'] == {}

    async def test_empty_site(self, beanie_client):
        site = Site(name='pupempty', fqdn='pe.test')
        await site.insert()
        data = await ExportPuppetStorage.run(
            beanie_client, None, sitename='pupempty',
        )
        assert data == {
            'zfs': {'user': {}, 'group': {}, 'share': {}},
            'nfs': {'user': {}, 'group': {}, 'share': {}},
        }

    async def test_unknown_site_errors(self, beanie_client):
        with pytest.raises(ValueError):
            await ExportPuppetStorage.run(beanie_client, None, sitename='nope')


class TestDeleteSite:
    """`DeleteSite` cascade-deletes every per-site record (beanie has no
    reverse cascade) and the site, leaving other sites and global records
    untouched."""

    async def test_count_and_cascade(self, beanie_client):
        from cheeto.queries import count_site_dependents
        from cheeto.queries.site import SITE_LINKED_MODELS
        from cheeto.models.storage import AutomountMap

        # primary site with the full spread of per-site records
        site = await _seed_slurm_site()  # 'slsite': 2 USIs, 2 memberships,
        #   1 account/partition/qos(+1 alloc)/association
        alice = await User.find_one(User.name == 'sl_alice')
        group = await Group.find_one(Group.name == 'sllab')
        st_volume = await _seed_volume(site)
        await _seed_storage_host(site, 'nas01')
        await Storage(
            name='st1', site=site, category='home',
            owner=alice, group=group, volume=st_volume,
        ).insert()
        await StaticMount(
            name='stmnt', site=site, fstype='nfs4',
            volume=st_volume, mount_path='/stmnt',
        ).insert()
        await AutomountMap(name='home', site=site, prefix='/home').insert()
        await HippoEvent(
            hippo_id=1, hippo_endpoint='https://h.test',
            action='CreateAccount', site=site,
        ).insert()

        # an independent second site that must survive untouched
        other = Site(name='other_site', fqdn='o.test')
        await other.insert()
        ouser = User(
            name='o_user', email='o@x.test', uid=73001, gid=73001,
            fullname='O', home_directory='/home/o',
            status=await status_link('active'),
            access=await access_links(['slurm']),
        )
        await ouser.insert()
        await UserSiteInfo(
            user=ouser, site=other, status=await status_link('active'),
        ).insert()
        oalloc = SlurmAllocation(tres=SlurmTRES(cpus=4))
        await oalloc.insert()
        await SlurmQOS(name='o-qos', site=other, group_limits=[oalloc]).insert()

        # Task status rows hold the site name, not a link.
        from cheeto.models.task_status import TaskStatus
        await TaskStatus(task='ldap_sync', sitename='slsite').insert()
        await TaskStatus(task='slurm_sync', sitename='slsite').insert()
        await TaskStatus(task='ldap_sync', sitename='other_site').insert()
        await TaskStatus(task='reap').insert()

        counts = await count_site_dependents(site)
        assert counts == {
            'user_site_info': 2,
            'group_membership': 2,
            'group_site_info': 1,
            'slurm_associations': 1,
            'slurm_qos': 1,
            'slurm_partitions': 1,
            'slurm_accounts': 1,
            'storage': 1,
            'static_mounts': 1,
            'storage_volumes': 1,
            'hosts': 1,
            'automount_maps': 1,
            'hippo_events': 1,
            'slurm_allocations': 1,
        }

        result = await DeleteSite.run(
            beanie_client, None, sitename='slsite', reason='decommissioned',
        )
        hist = await History.find_one(History.op == 'delete_site')
        assert hist is not None
        assert hist.changes['reason'] == 'decommissioned'
        assert result['site'] == 1
        assert result['user_site_info'] == 2
        assert result['slurm_allocations'] == 1
        assert result['task_status'] == 2
        assert sorted(
            [(row.task, row.sitename)
             for row in await TaskStatus.find_all().to_list()]
        ) == [('ldap_sync', 'other_site'), ('reap', '')]

        # everything for slsite is gone
        assert await Site.find_one(Site.name == 'slsite') is None
        for _label, model in SITE_LINKED_MODELS:
            # with_children: `hosts` is polymorphic — without it the count
            # would exclude StorageHost rows and pass vacuously.
            assert await model.find(
                model.site.id == site.id, with_children=True,
            ).count() == 0
        assert await StorageHost.find_all().count() == 0
        # the site's allocation is gone; only the other site's remains
        assert await SlurmAllocation.find_all().count() == 1

        # global records untouched
        assert await User.find_one(User.name == 'sl_alice') is not None
        assert await Group.find_one(Group.name == 'sllab') is not None

        # the second site is fully intact (no over-deletion)
        assert await Site.find_one(Site.name == 'other_site') is not None
        assert await UserSiteInfo.find(
            UserSiteInfo.site.id == other.id,
        ).count() == 1
        assert await SlurmQOS.find(SlurmQOS.site.id == other.id).count() == 1

    async def test_count_bare_site_all_zero(self, beanie_client):
        from cheeto.queries import count_site_dependents
        site = Site(name='baresite', fqdn='bare.test')
        await site.insert()
        counts = await count_site_dependents(site)
        assert set(counts.values()) == {0}

    async def test_remove_unknown_site_errors(self, beanie_client):
        with pytest.raises(ValueError):
            await DeleteSite.run(
                beanie_client, None, sitename='nope', reason='r',
            )


class TestSiteStorageSettings:

    async def test_mount_mechanisms_mutually_exclusive(self, beanie_client):
        from cheeto.models.site import SiteStorageSettings
        site = Site(name='ssset', fqdn='ssset.test')
        await site.insert()
        volume = await _seed_volume(site)
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        smount = StaticMount(
            name='home', site=site, fstype='nfs4',
            volume=volume, mount_path='/home',
        )
        await smount.insert()

        with pytest.raises(ValueError, match='mutually exclusive'):
            SiteStorageSettings(
                home_automount_map=amap, home_static_mount=smount,
            )

        # mutate-then-save hole closed by Site's before_event
        site.storage.home_automount_map = amap
        await site.save()
        site.storage.home_static_mount = smount
        with pytest.raises(ValueError, match='mutually exclusive'):
            await site.save()

    async def test_quota_pattern_enforced(self, beanie_client):
        from cheeto.models.site import SiteStorageSettings
        with pytest.raises(ValueError):
            SiteStorageSettings(default_home_quota='not-a-quota')
        ok = SiteStorageSettings(default_home_quota='20G')
        assert ok.default_home_quota == '20G'

    async def test_resolve_settings_automount(self, beanie_client):
        # The labels `ng site show` renders for an automount-backed site.
        from cheeto.operations import SetSiteStorageDefaults
        from cheeto.queries import resolve_site_storage_settings
        site = Site(name='rss_auto', fqdn='rss-auto.test')
        await site.insert()
        await _seed_volume(site, name='home', host='flash01',
                           host_path='/flash/export/home')
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='rss_auto',
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        site = await Site.find_one(Site.name == 'rss_auto')
        assert await resolve_site_storage_settings(site.storage) == {
            'default_home_volume': 'home',
            'default_home_quota': '20G',
            'home_automount_map': 'home',
            'home_static_mount': None,
            'nfs_export': None,
            'zfs_path_templates': {},
            'mount_options': [],
        }

    async def test_resolve_settings_static_mount(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        from cheeto.queries import resolve_site_storage_settings
        site = Site(name='rss_static', fqdn='rss-static.test')
        await site.insert()
        volume = await _seed_volume(site, name='home', host='flash01',
                                    host_path='/flash/export/home')
        smount = StaticMount(name='home', site=site, fstype='nfs4',
                             volume=volume, mount_path='/home')
        await smount.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='rss_static',
            home_volume='home', home_quota='20G', home_static_mount='home',
        )
        site = await Site.find_one(Site.name == 'rss_static')
        resolved = await resolve_site_storage_settings(site.storage)
        assert resolved['default_home_volume'] == 'home'
        assert resolved['default_home_quota'] == '20G'
        assert resolved['home_automount_map'] is None
        assert resolved['home_static_mount'] == 'home'

    async def test_resolve_settings_empty(self, beanie_client):
        # A bare site (no storage defaults set) resolves to all-None.
        from cheeto.queries import resolve_site_storage_settings
        site = Site(name='rss_empty', fqdn='rss-empty.test')
        await site.insert()
        assert await resolve_site_storage_settings(site.storage) == {
            'default_home_volume': None,
            'default_home_quota': None,
            'home_automount_map': None,
            'home_static_mount': None,
            'nfs_export': None,
            'zfs_path_templates': {},
            'mount_options': [],
        }


class TestCreateHomeStorageOp:

    async def _seed_site_with_defaults(self, beanie_client, *, static=False):
        """Site with a central home volume + defaults + a home mount
        mechanism, plus a user 'hsuser' with personal group."""
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name='hs_site', fqdn='hs.test')
        await site.insert()
        central = await _seed_volume(
            site, name='home', host='flash01',
            host_path='/flash/export/home',
        )
        if static:
            mount = StaticMount(
                name='home', site=site, fstype='nfs4',
                volume=central, mount_path='/home',
                options=['defaults', 'vers=4.2'],
            )
            await mount.insert()
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename='hs_site',
                home_volume='home', home_quota='20G',
                home_static_mount='home',
            )
        else:
            amap = AutomountMap(
                name='home', site=site, prefix='/home',
                options=['fstype=nfs', 'vers=4.2'],
            )
            await amap.insert()
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename='hs_site',
                home_volume='home', home_quota='20G',
                home_automount_map='home',
            )

        user, _ = await CreateUser.run(
            beanie_client, None,
            name='hsuser', email='hs@test.com', uid=74001,
            fullname='HS User',
        )
        return await Site.find_one(Site.name == 'hs_site')

    async def test_site_defaults_path(self, beanie_client):
        await self._seed_site_with_defaults(beanie_client)
        storage = await CreateHomeStorage.run(
            beanie_client, None,
            user_name='hsuser', site_name='hs_site',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'home/hsuser', fetch_links=True,
            nesting_depth=1,
        )
        assert volume is not None
        assert volume.host == 'flash01'
        assert volume.host_path == '/flash/export/home/hsuser'
        assert volume.quota == '20G'
        assert volume.parent.name == 'home'

        fetched = await Storage.find_one(
            Storage.name == 'hsuser', fetch_links=True, nesting_depth=2,
        )
        assert fetched.category == 'home'
        assert fetched.subpath == ''
        assert fetched.quota == '20G'
        assert fetched.mount_path == '/home/hsuser'

    async def test_static_mount_site(self, beanie_client):
        await self._seed_site_with_defaults(beanie_client, static=True)
        await CreateHomeStorage.run(
            beanie_client, None,
            user_name='hsuser', site_name='hs_site',
        )
        fetched = await Storage.find_one(
            Storage.name == 'hsuser', fetch_links=True, nesting_depth=2,
        )
        assert fetched.automount_map is None
        assert fetched.static_mount is not None
        assert fetched.mount_path == '/home/hsuser'
        site = await Site.find_one(Site.name == 'hs_site')
        resolver = await MountOptionResolver.load(site, storages=[fetched])
        assert resolver.for_storage(fetched)[0] == ['defaults', 'vers=4.2']

    async def test_host_escape_hatch(self, beanie_client):
        site = Site(name='hs_site', fqdn='hs.test')
        await site.insert()
        await CreateUser.run(
            beanie_client, None,
            name='hsuser', email='hs@test.com', uid=74001,
            fullname='HS User',
        )
        await _seed_storage_host(site, 'nas99')
        await CreateHomeStorage.run(
            beanie_client, None,
            user_name='hsuser', site_name='hs_site',
            host='nas99', quota='50G',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'home/hsuser',
        )
        assert volume.host == 'nas99'
        assert volume.host_path == '/home/hsuser'
        assert volume.quota == '50G'
        assert volume.parent is None

    async def test_no_defaults_no_args_errors(self, beanie_client):
        site = Site(name='hs_site', fqdn='hs.test')
        await site.insert()
        await CreateUser.run(
            beanie_client, None,
            name='hsuser', email='hs@test.com', uid=74001,
            fullname='HS User',
        )
        with pytest.raises(ValueError, match='no default home volume'):
            await CreateHomeStorage.run(
                beanie_client, None,
                user_name='hsuser', site_name='hs_site',
            )

    async def test_duplicate_home_errors(self, beanie_client):
        await self._seed_site_with_defaults(beanie_client)
        await CreateHomeStorage.run(
            beanie_client, None,
            user_name='hsuser', site_name='hs_site',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateHomeStorage.run(
                beanie_client, None,
                user_name='hsuser', site_name='hs_site',
            )


class TestCreateGroupStorageOp:

    async def _seed_group_site(self, beanie_client, *, sponsors=('pi',)):
        """Site with a parent 'groups' volume + a 'group' automount map, a
        lab group 'glab', and the given sponsor users (added as group
        sponsors at the site)."""
        site = Site(name='gs_site', fqdn='gs.test')
        await site.insert()
        await _seed_volume(
            site, name='groups', host='nas5', host_path='/nas5/groups',
        )
        await AutomountMap(name='group', site=site, prefix='/group').insert()
        await CreateGroup.run(beanie_client, None, name='glab', gid=3900001)
        for i, s in enumerate(sponsors):
            await CreateUser.run(
                beanie_client, None,
                name=s, email=f'{s}@test.com', uid=75000 + i, fullname=s,
            )
            await AddGroupSponsor.run(
                beanie_client, None,
                group_name='glab', user_name=s, site_name='gs_site',
            )
        return await Site.find_one(Site.name == 'gs_site')

    async def test_sponsor_default_and_group_map(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='10T', parent_volume='groups',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'groups/glab',
            fetch_links=True, nesting_depth=1,
        )
        assert volume is not None
        assert volume.host == 'nas5'
        assert volume.host_path == '/nas5/groups/glab'
        assert volume.quota == '10T'
        assert volume.parent.name == 'groups'

        fetched = await Storage.find_one(
            Storage.name == 'glab', Storage.category == 'group',
            fetch_links=True, nesting_depth=2,
        )
        assert fetched.category == 'group'
        assert fetched.owner.name == 'pi'       # defaulted to the sponsor
        assert fetched.group.name == 'glab'
        assert fetched.subpath == ''
        assert fetched.quota == '10T'
        assert fetched.mount_path == '/group/glab'

        hist = await History.find_one(History.op == 'create_group_storage')
        assert hist is not None
        assert hist.changes['group'] == 'glab'
        assert hist.changes['owner'] == 'pi'

    async def test_explicit_owner_overrides_sponsor(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=())
        await CreateUser.run(
            beanie_client, None,
            name='ownr', email='o@test.com', uid=75500, fullname='Ownr',
        )
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='5T', parent_volume='groups', owner_name='ownr',
        )
        fetched = await Storage.find_one(
            Storage.name == 'glab', Storage.category == 'group',
            fetch_links=True, nesting_depth=1,
        )
        assert fetched.owner.name == 'ownr'

    async def test_no_sponsor_requires_owner(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=())
        with pytest.raises(ValueError, match='no sponsor'):
            await CreateGroupStorage.run(
                beanie_client, None,
                group_name='glab', site_name='gs_site',
                quota='5T', parent_volume='groups',
            )

    async def test_multiple_sponsors_requires_owner(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi1', 'pi2'))
        with pytest.raises(ValueError, match='multiple sponsors'):
            await CreateGroupStorage.run(
                beanie_client, None,
                group_name='glab', site_name='gs_site',
                quota='5T', parent_volume='groups',
            )

    async def test_requires_parent_or_host(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        with pytest.raises(ValueError, match='parent volume or host'):
            await CreateGroupStorage.run(
                beanie_client, None,
                group_name='glab', site_name='gs_site', quota='5T',
            )

    async def test_requires_quota(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        with pytest.raises(ValueError, match='requires a quota'):
            await CreateGroupStorage.run(
                beanie_client, None,
                group_name='glab', site_name='gs_site',
                parent_volume='groups',
            )

    async def test_duplicate_group_storage_errors(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='10T', parent_volume='groups',
        )
        with pytest.raises(ValueError, match='already exists'):
            await CreateGroupStorage.run(
                beanie_client, None,
                group_name='glab', site_name='gs_site',
                quota='10T', parent_volume='groups',
            )

    async def test_allocation_comment(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='10T', parent_volume='groups',
            comment='HPC-1234 purchase',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'groups/glab',
        )
        assert [(a.quota, a.comment) for a in volume.allocations] == [
            ('10T', 'HPC-1234 purchase'),
        ]
        hist = await History.find_one(History.op == 'create_group_storage')
        assert hist.changes['comment'] == 'HPC-1234 purchase'

    async def test_allocation_comment_default(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='10T', parent_volume='groups',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'groups/glab',
        )
        assert volume.allocations[0].comment == 'initial group allocation'

    async def test_host_escape_hatch(self, beanie_client):
        await self._seed_group_site(beanie_client, sponsors=('pi',))
        site = await Site.find_one(Site.name == 'gs_site')
        await _seed_storage_host(site, 'nas99')
        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='glab', site_name='gs_site',
            quota='20T', host='nas99',
        )
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'group/glab',
        )
        assert volume.host == 'nas99'
        assert volume.host_path == '/group/glab'
        assert volume.quota == '20T'
        assert volume.parent is None


class TestRehomeUser:
    """RehomeUser: remove a home on a non-default volume and recreate it from
    the site defaults; the old volume record is left in place."""

    async def _seed(self, beanie_client):
        """Site with a default home volume + automount + a second 'oldhome'
        parent, and user 'rhuser' whose home lives under 'oldhome' (NOT on
        the site default)."""
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name='rh_site', fqdn='rh.test')
        await site.insert()
        await _seed_volume(site, name='home', host='flash01',
                           host_path='/flash/export/home')
        await _seed_volume(site, name='oldhome', host='oldnas',
                           host_path='/old/home')
        amap = AutomountMap(name='home', site=site, prefix='/home',
                            options=['fstype=nfs'])
        await amap.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='rh_site',
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        await CreateUser.run(
            beanie_client, None, name='rhuser', email='rh@test.com',
            uid=74100, fullname='RH User',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='rhuser', site_name='rh_site',
            parent_volume='oldhome', quota='5G',
        )
        return await Site.find_one(Site.name == 'rh_site')

    async def test_rehomes_to_default(self, beanie_client):
        from cheeto.models.base import link_target_id
        site = await self._seed(beanie_client)
        default_id = link_target_id(site.storage.default_home_volume)

        new_storage = await RehomeUser.run(
            beanie_client, None, user_name='rhuser', site_name='rh_site',
        )
        assert new_storage.volume.name == 'home/rhuser'

        # the persisted home Storage now points at the default-parented volume
        fetched = await Storage.find_one(
            Storage.name == 'rhuser', Storage.category == 'home',
            fetch_links=True, nesting_depth=2,
        )
        assert fetched.volume.name == 'home/rhuser'
        assert link_target_id(fetched.volume.parent) == default_id
        assert fetched.quota == '20G'   # reset to the site default quota

        # exactly one home Storage remains for the user
        homes = await Storage.find(
            Storage.name == 'rhuser', Storage.category == 'home',
        ).to_list()
        assert len(homes) == 1

        # the old backing volume is left in place (not deleted)
        old = await StorageVolume.find_one(
            StorageVolume.name == 'oldhome/rhuser',
        )
        assert old is not None

    async def test_already_on_default_errors(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name='rh2', fqdn='rh2.test')
        await site.insert()
        await _seed_volume(site, name='home', host='flash01',
                           host_path='/flash/export/home')
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='rh2',
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        await CreateUser.run(beanie_client, None, name='rh2u',
                             email='r@t.com', uid=74110, fullname='x')
        await CreateHomeStorage.run(beanie_client, None,
                                    user_name='rh2u', site_name='rh2')
        with pytest.raises(ValueError, match='already on the site default'):
            await RehomeUser.run(beanie_client, None,
                                 user_name='rh2u', site_name='rh2')

    async def test_no_home_errors(self, beanie_client):
        site = Site(name='rh3', fqdn='rh3.test')
        await site.insert()
        await CreateUser.run(beanie_client, None, name='rh3u',
                             email='r@t.com', uid=74120, fullname='x')
        with pytest.raises(ValueError, match='No home storage'):
            await RehomeUser.run(beanie_client, None,
                                 user_name='rh3u', site_name='rh3')

    async def test_no_default_errors_and_keeps_home(self, beanie_client):
        site = Site(name='rh4', fqdn='rh4.test')
        await site.insert()
        await CreateUser.run(beanie_client, None, name='rh4u',
                             email='r@t.com', uid=74130, fullname='x')
        await _seed_storage_host(site, 'nas9')
        # standalone home via the escape hatch; site has no home defaults
        await CreateHomeStorage.run(beanie_client, None,
                                    user_name='rh4u', site_name='rh4',
                                    host='nas9', quota='5G')
        with pytest.raises(ValueError, match='no default home volume'):
            await RehomeUser.run(beanie_client, None,
                                 user_name='rh4u', site_name='rh4')
        # the existing home was not deleted (error raised before any delete)
        still = await Storage.find_one(
            Storage.name == 'rh4u', Storage.category == 'home',
        )
        assert still is not None


class TestVolumeAllocationOps:
    """add/remove/edit a volume's embedded quota allocations (by index)."""

    async def _seed_vol(self, allocations):
        site = Site(name='alloc_site', fqdn='a.test')
        await site.insert()
        await _seed_volume(site, name='vol1', host='nas01',
                           host_path='/nas01/vol1', allocations=allocations)

    async def test_add_appends_and_sums(self, beanie_client):
        await self._seed_vol([StorageAllocation(quota='1T', comment='base')])
        await AddVolumeAllocation.run(
            beanie_client, None, site_name='alloc_site', volume_name='vol1',
            quota='2T', comment='extra',
        )
        volume = await StorageVolume.find_one(StorageVolume.name == 'vol1')
        assert len(volume.allocations) == 2
        assert volume.allocations[1].quota == '2T'
        assert volume.allocations[1].comment == 'extra'
        assert volume.quota == '3T'

    async def test_edit_changes_quota_keeps_comment(self, beanie_client):
        await self._seed_vol([
            StorageAllocation(quota='1T', comment='base'),
            StorageAllocation(quota='2T', comment='extra'),
        ])
        await EditVolumeAllocation.run(
            beanie_client, None, site_name='alloc_site', volume_name='vol1',
            index=0, quota='5T',
        )
        volume = await StorageVolume.find_one(StorageVolume.name == 'vol1')
        assert volume.allocations[0].quota == '5T'
        assert volume.allocations[0].comment == 'base'   # preserved
        assert volume.quota == '7T'

    async def test_edit_relabels_with_comment(self, beanie_client):
        await self._seed_vol([StorageAllocation(quota='1T', comment='base')])
        await EditVolumeAllocation.run(
            beanie_client, None, site_name='alloc_site', volume_name='vol1',
            index=0, quota='2T', comment='relabeled',
        )
        volume = await StorageVolume.find_one(StorageVolume.name == 'vol1')
        assert volume.allocations[0].comment == 'relabeled'
        assert volume.allocations[0].quota == '2T'

    async def test_remove_drops_allocation(self, beanie_client):
        await self._seed_vol([
            StorageAllocation(quota='1T', comment='base'),
            StorageAllocation(quota='2T', comment='extra'),
        ])
        await RemoveVolumeAllocation.run(
            beanie_client, None, site_name='alloc_site', volume_name='vol1',
            index=0,
        )
        volume = await StorageVolume.find_one(StorageVolume.name == 'vol1')
        assert len(volume.allocations) == 1
        assert volume.allocations[0].comment == 'extra'
        assert volume.quota == '2T'

    async def test_remove_last_leaves_no_quota(self, beanie_client):
        await self._seed_vol([StorageAllocation(quota='1T', comment='base')])
        await RemoveVolumeAllocation.run(
            beanie_client, None, site_name='alloc_site', volume_name='vol1',
            index=0,
        )
        volume = await StorageVolume.find_one(StorageVolume.name == 'vol1')
        assert volume.allocations == []
        assert volume.quota is None

    async def test_index_out_of_range_errors(self, beanie_client):
        await self._seed_vol([StorageAllocation(quota='1T', comment='base')])
        with pytest.raises(ValueError, match='no index 5'):
            await RemoveVolumeAllocation.run(
                beanie_client, None, site_name='alloc_site',
                volume_name='vol1', index=5,
            )

    async def test_invalid_quota_errors(self, beanie_client):
        await self._seed_vol([StorageAllocation(quota='1T', comment='base')])
        with pytest.raises(ValueError, match='Invalid quota'):
            await AddVolumeAllocation.run(
                beanie_client, None, site_name='alloc_site',
                volume_name='vol1', quota='banana',
            )
        # regex-passing garbage is also rejected (fails the size parse)
        with pytest.raises(ValueError, match='Invalid quota'):
            await EditVolumeAllocation.run(
                beanie_client, None, site_name='alloc_site',
                volume_name='vol1', index=0, quota='10Tx',
            )

    async def test_missing_volume_errors(self, beanie_client):
        site = Site(name='alloc_site', fqdn='a.test')
        await site.insert()
        with pytest.raises(ValueError, match='does not exist'):
            await AddVolumeAllocation.run(
                beanie_client, None, site_name='alloc_site',
                volume_name='nope', quota='1T',
            )


class TestListSiteStorages:
    """list_site_storages filtering by owner / group / category / host (AND)."""

    async def _seed(self, beanie_client):
        from cheeto.queries import find_group_by_name
        site = Site(name='ls_site', fqdn='ls.test')
        await site.insert()
        alice, _ = await CreateUser.run(
            beanie_client, None, name='alice', email='a@t.com',
            uid=80001, fullname='Alice',
        )
        bob, _ = await CreateUser.run(
            beanie_client, None, name='bob', email='b@t.com',
            uid=80002, fullname='Bob',
        )
        carol, _ = await CreateUser.run(
            beanie_client, None, name='carol', email='c@t.com',
            uid=80003, fullname='Carol',
        )
        alice_grp = await find_group_by_name('alice')
        bob_grp = await find_group_by_name('bob')
        carol_grp = await find_group_by_name('carol')
        vol1 = await _seed_volume(site, name='vol1', host='nas01',
                                  host_path='/nas01/vol1')
        vol2 = await _seed_volume(site, name='vol2', host='nas02',
                                  host_path='/nas02/vol2')
        # alice owns a home (group alice) and a share whose group is bob's;
        # bob owns a home; carol owns a group volume on a different host.
        await Storage(name='alice', site=site, category='home',
                      owner=alice, group=alice_grp, volume=vol1).insert()
        await Storage(name='bob', site=site, category='home',
                      owner=bob, group=bob_grp, volume=vol1).insert()
        await Storage(name='shared1', site=site, category='share',
                      owner=alice, group=bob_grp, volume=vol1).insert()
        await Storage(name='proj', site=site, category='group',
                      owner=carol, group=carol_grp, volume=vol2).insert()
        return {'site': site, 'alice': alice, 'bob': bob, 'carol': carol,
                'alice_grp': alice_grp, 'bob_grp': bob_grp,
                'carol_grp': carol_grp}

    async def test_filters(self, beanie_client):
        from cheeto.queries.storage import list_site_storages
        s = await self._seed(beanie_client)
        site = s['site']

        async def names(**kw):
            return {st.name for st in await list_site_storages(site, **kw)}

        assert await names() == {'alice', 'bob', 'shared1', 'proj'}
        assert await names(owner_id=s['alice'].id) == {'alice', 'shared1'}
        assert await names(group_id=s['bob_grp'].id) == {'bob', 'shared1'}
        assert await names(category='home') == {'alice', 'bob'}
        assert await names(owner_id=s['alice'].id, category='home') == {'alice'}
        assert await names(owner_id=s['alice'].id,
                           group_id=s['bob_grp'].id) == {'shared1'}

    async def test_host_filter(self, beanie_client):
        from cheeto.queries.storage import list_site_storages
        s = await self._seed(beanie_client)
        site = s['site']

        async def names(**kw):
            return {st.name for st in await list_site_storages(site, **kw)}

        assert await names(host='nas01') == {'alice', 'bob', 'shared1'}
        assert await names(host='nas02') == {'proj'}
        assert await names(host='absent') == set()
        # host combines (AND) with the other filters
        assert await names(host='nas02', owner_id=s['carol'].id) == {'proj'}
        assert await names(host='nas01', owner_id=s['carol'].id) == set()


class TestStorageYamlDicts:
    """The --yaml serializer for storage volumes (the most complex one)."""

    async def test_volume_to_dict(self, beanie_client):
        from cheeto.cmds.ng.storage import _volume_to_dict
        site = Site(name='yd_site', fqdn='yd.test')
        await site.insert()
        parent = await _seed_volume(site, name='home', host='nas01',
                                    host_path='/nas01/home')
        await _seed_volume(
            site, name='home/u1', host='nas01', host_path='/nas01/home/u1',
            parent=parent,
            allocations=[StorageAllocation(quota='1T', comment='base')],
        )
        # fetched with links (like `volume list`) so parent resolves to a name
        child = await StorageVolume.find_one(
            StorageVolume.name == 'home/u1', fetch_links=True, nesting_depth=1,
        )
        d = _volume_to_dict(child, n_children=0)
        assert d['name'] == 'home/u1'
        assert d['backend'] == 'zfs'
        assert d['host'] == 'nas01'
        assert d['quota'] == '1T'
        assert d['parent'] == 'home'
        assert d['allocations'] == [{'quota': '1T', 'comment': 'base'}]
        assert d['children'] == 0
        assert d['zfs_dataset'] == ''
        assert d['quobyte'] is None


class TestListSiteStoragesHydration:
    """list_site_storages resolves links via batched queries: derived
    properties (incl. static-mount mount_path) work, and the query count is
    bounded and constant regardless of row count (no N+1 / deep fetch)."""

    async def test_static_and_automount_properties(self, beanie_client):
        from cheeto.queries import find_group_by_name
        from cheeto.queries.storage import (
            list_site_storages, mount_mechanism_label,
        )
        site = Site(name='hyd_site', fqdn='hyd.test')
        await site.insert()
        central = await _seed_volume(site, name='home', host='nas01',
                                     host_path='/nas01/home')
        uvol = await _seed_volume(
            site, name='home/su', host='nas01', host_path='/nas01/home/su',
            parent=central,
            allocations=[StorageAllocation(quota='1T', comment='base')],
        )
        smount = StaticMount(name='home', site=site, fstype='nfs4',
                             volume=central, mount_path='/home',
                             options=['defaults'])
        await smount.insert()
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        su, _ = await CreateUser.run(beanie_client, None, name='su',
                                     email='su@t.com', uid=90001, fullname='x')
        au, _ = await CreateUser.run(beanie_client, None, name='au',
                                     email='au@t.com', uid=90002, fullname='x')
        su_g = await find_group_by_name('su')
        au_g = await find_group_by_name('au')
        await Storage(name='su', site=site, category='home', owner=su,
                      group=su_g, volume=uvol, static_mount=smount).insert()
        await Storage(name='au', site=site, category='home', owner=au,
                      group=au_g, volume=central, automount_map=amap,
                      mount_name='au').insert()

        rows = {s.name: s for s in await list_site_storages(site)}
        su_s = rows['su']
        assert su_s.owner.name == 'su'
        assert su_s.group.name == 'su'
        assert su_s.volume.name == 'home/su'
        assert su_s.host == 'nas01'
        assert su_s.quota == '1T'
        assert su_s.mount_path == '/home/su'   # static: needs sm.volume hydrated
        assert mount_mechanism_label(su_s) == 'static:home'

        au_s = rows['au']
        assert au_s.mount_path == '/home/au'   # automount
        assert mount_mechanism_label(au_s) == 'automount:home'

    async def test_query_count_constant(self, beanie_client, cmd_counter):
        from cheeto.queries import find_group_by_name
        from cheeto.queries.storage import (
            list_site_storages, list_site_volumes,
        )
        site = Site(name='qc_site', fqdn='qc.test')
        await site.insert()
        vol = await _seed_volume(site, name='home', host='nas01',
                                 host_path='/nas01/home')
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()

        async def add(names, base_uid):
            for i, nm in enumerate(names):
                u, _ = await CreateUser.run(
                    beanie_client, None, name=nm, email=f'{nm}@t.com',
                    uid=base_uid + i, fullname='x')
                g = await find_group_by_name(nm)
                await Storage(name=nm, site=site, category='home', owner=u,
                              group=g, volume=vol, automount_map=amap,
                              mount_name=nm).insert()

        await add(['a', 'b'], 91000)
        cmd_counter.commands.clear()
        await list_site_storages(site)
        n2 = len(cmd_counter.commands)

        await add(['c', 'd', 'e'], 91100)
        cmd_counter.commands.clear()
        await list_site_storages(site)
        n5 = len(cmd_counter.commands)

        assert n2 == n5, (
            f'list_site_storages query count grew with row count '
            f'({n2} -> {n5}); N+1 / over-fetch regression'
        )
        assert n5 <= 8, f'expected a small fixed query count, got {n5}'

        cmd_counter.commands.clear()
        await list_site_volumes(site)
        assert len(cmd_counter.commands) <= 2


class TestNoLinksInEmbeddedModels:
    """Tripwire: `Link`/`BackLink` may only be declared on Document classes.
    Beanie discovers link fields by walking each Document's own top-level
    model_fields at init — a Link nested inside an embedded BaseModel is
    invisible to it and silently stores the linked document as an INLINE
    SNAPSHOT (rehydrating as a full document with no .ref). Embedded models
    must use `DocRef` (models/base.py) instead. This test makes the mine
    impossible to re-plant."""

    def test_no_links_in_embedded_models(self):
        import typing

        from beanie import Document, Link, BackLink
        from pydantic import BaseModel as PydanticBaseModel

        from cheeto.models import ALL_MODELS

        def _contains_link(annotation) -> bool:
            origin = typing.get_origin(annotation)
            if origin in (Link, BackLink):
                return True
            return any(
                _contains_link(arg) for arg in typing.get_args(annotation)
            )

        def _embedded_models(annotation, seen):
            """Non-Document pydantic models reachable from an annotation."""
            if (
                isinstance(annotation, type)
                and issubclass(annotation, PydanticBaseModel)
                and not issubclass(annotation, Document)
                and annotation not in seen
            ):
                seen.add(annotation)
                yield annotation
                for f in annotation.model_fields.values():
                    yield from _embedded_models(f.annotation, seen)
                return
            for arg in typing.get_args(annotation):
                yield from _embedded_models(arg, seen)

        offenders = []
        seen: set[type] = set()
        for doc_model in ALL_MODELS:
            for doc_field in doc_model.model_fields.values():
                for embedded in _embedded_models(doc_field.annotation, seen):
                    for name, f in embedded.model_fields.items():
                        if _contains_link(f.annotation):
                            offenders.append(
                                f'{embedded.__name__}.{name}: {f.annotation}'
                            )

        assert not offenders, (
            'Link/BackLink declared inside embedded (non-Document) models — '
            'beanie cannot track these and will silently store inline '
            'document snapshots. Use DocRef (cheeto/models/base.py) '
            f'instead: {offenders}'
        )

    def test_no_underscore_named_event_hooks(self):
        """Beanie's init_actions iterates dir(cls) and SILENTLY SKIPS any
        attribute starting with '_' — an underscore-named @before_event/
        @after_event hook is never registered and never fires. (Discovered
        the hard way: `_normalize_settings`/`_revalidate` were dead letters
        that only appeared to work because validate_self_before re-runs
        pydantic validation on save/replace.)"""
        from cheeto.models import ALL_MODELS

        offenders = []
        for doc_model in ALL_MODELS:
            for attr in dir(doc_model):
                f = getattr(doc_model, attr, None)
                if (
                    callable(f)
                    and hasattr(f, 'has_action')
                    and attr.startswith('_')
                ):
                    offenders.append(f'{doc_model.__name__}.{attr}')

        assert not offenders, (
            'Event hooks named with a leading underscore are silently '
            'skipped by beanie init_actions and never fire — rename them '
            f'to public names: {offenders}'
        )


class TestEmbeddedRefStorage:
    """The Site*Settings DocRef fields must store bare ObjectIds in mongo —
    never inline document snapshots — and must self-heal legacy snapshot
    rows on read."""

    async def _seed(self, sitename='refsite'):
        site = Site(name=sitename, fqdn=f'{sitename}.test')
        await site.insert()
        group = Group(name=f'{sitename}grp', gid=991001)
        await group.insert()
        account = SlurmAccount(group=group, site=site)
        await account.insert()
        return site, group, account

    @staticmethod
    async def _raw_site(name):
        return await Site.get_pymongo_collection().find_one({'name': name})

    async def test_sticky_ops_store_bare_object_ids(self, beanie_client):
        from bson import ObjectId
        from cheeto.operations import AddStickySlurmAccount, AddStickyGroup

        site, group, account = await self._seed('refops')
        await AddStickySlurmAccount.run(
            beanie_client, None, sitename='refops',
            groupname='refopsgrp', default=True,
        )
        await AddStickyGroup.run(
            beanie_client, None, sitename='refops', groupname='refopsgrp',
        )

        raw = await self._raw_site('refops')
        assert raw['slurm']['sticky'] == [account.id]
        assert type(raw['slurm']['sticky'][0]) is ObjectId
        assert raw['slurm']['default_account'] == account.id
        assert raw['group']['sticky'] == [group.id]

    async def test_legacy_snapshot_self_heals(self, beanie_client):
        """A stored inline snapshot (the damaged production shape) reads
        back as a bare id, and the next save persists pure ObjectIds."""
        from bson import ObjectId

        site, group, account = await self._seed('refheal')
        # Damage the row the way the old Link-in-embedded model did:
        # a full inline copy of the account document.
        snapshot = {
            '_id': account.id,
            'created_at': account.created_at,
            'group': {'_id': group.id},
            'site': {'_id': site.id},
        }
        await Site.get_pymongo_collection().update_one(
            {'name': 'refheal'},
            {'$set': {
                'slurm.sticky': [snapshot],
                'slurm.default_account': snapshot,
            }},
        )

        loaded = await Site.find_one(Site.name == 'refheal')
        assert loaded.slurm.sticky == [account.id]       # coerced on read
        assert loaded.slurm.default_account == account.id

        await loaded.save()
        raw = await self._raw_site('refheal')
        assert raw['slurm']['sticky'] == [account.id]
        assert type(raw['slurm']['sticky'][0]) is ObjectId
        assert type(raw['slurm']['default_account']) is ObjectId

    async def test_inplace_document_append_normalized_at_save(
        self, beanie_client,
    ):
        """Safety net: appending a full Document in place (bypassing
        validation) still serializes as a bare id — the before_event
        normalize-and-reassign coerces it."""
        from bson import ObjectId

        site, group, account = await self._seed('refappend')
        site.slurm.sticky.append(account)        # full document, not an id
        site.slurm.default_account = account     # ditto
        await site.save()

        raw = await self._raw_site('refappend')
        assert raw['slurm']['sticky'] == [account.id]
        assert type(raw['slurm']['sticky'][0]) is ObjectId
        assert raw['slurm']['default_account'] == account.id


# ---------------------------------------------------------------------------
# HiPPO event processor idempotency
# ---------------------------------------------------------------------------


class _RecordingHippoHandler:
    """Stands in for a registered handler: counts handle() calls (and the
    notify flag) instead of running operations or sending email."""

    action = 'CreateAccount'

    def __init__(self, fail_times: int = 0):
        self.calls: list[bool] = []
        self.fail_times = fail_times

    async def handle(self, event, context, notify=True):
        self.calls.append(notify)
        if len(self.calls) <= self.fail_times:
            raise RuntimeError('handler boom')


class _FakePostbackEndpoint:
    """Replaces hippoapi's event_queue_update_status module in the
    operations.hippo namespace."""

    def __init__(self, status_code: int = 200):
        self.status_code = status_code
        self.calls: list[tuple[int, str]] = []

    async def asyncio_detailed(self, *, client, body):
        from types import SimpleNamespace
        self.calls.append((body.id, body.status))
        return SimpleNamespace(status_code=self.status_code, content=b'')


class TestHippoEventProcessor:
    """The local HippoEvent record must gate processing: without postback,
    HiPPO keeps serving processed events as Pending, and re-handling them
    duplicates work and notification emails."""

    _EVENT_DATA = {
        'groups': [{'name': 'hippogrp'}],
        'accounts': [{'kerberos': 'hippouser',
                      'name': 'Hippo User',
                      'email': 'hippo@x.test',
                      'iam': '1000000001',
                      'mothra': '09999999',
                      'key': '',
                      'accessTypes': ['SshKey']}],
        'cluster': 'hipposite',
        'metadata': {},
    }

    def _upstream(self, event_id=1):
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        return QueuedEventModel.from_dict({
            'id': event_id,
            'action': 'CreateAccount',
            'status': 'Pending',
            'data': dict(self._EVENT_DATA),
        })

    def _processor(self, client, handler, max_tries=3):
        from ..config import HippoConfig
        from ..operations.hippo import (
            HippoEventProcessor,
            HippoHandlerRegistry,
        )
        registry = HippoHandlerRegistry()
        registry.register(handler)
        config = HippoConfig(
            api_key='test', base_url='http://hippo.test',
            site_aliases={}, max_tries=max_tries,
        )
        return HippoEventProcessor(client, config, registry=registry)

    def _patch_postback(self, monkeypatch, status_code=200):
        from ..operations import hippo as hippo_ops
        fake = _FakePostbackEndpoint(status_code)
        monkeypatch.setattr(hippo_ops, 'event_queue_update_status', fake)
        return fake

    async def _record(self):
        return await HippoEvent.find_one(HippoEvent.hippo_id == 1)

    async def test_no_postback_processes_once(self, beanie_client, monkeypatch):
        postback = self._patch_postback(monkeypatch)
        handler = _RecordingHippoHandler()
        processor = self._processor(beanie_client, handler)

        await processor._process_events([self._upstream()], object(), False)
        await processor._process_events([self._upstream()], object(), False)

        assert handler.calls == [True]
        record = await self._record()
        assert record.status == 'Complete'
        assert record.posted_back_at is None
        assert postback.calls == []

    async def test_later_postback_heals_without_rehandling(
        self, beanie_client, monkeypatch,
    ):
        postback = self._patch_postback(monkeypatch)
        handler = _RecordingHippoHandler()
        processor = self._processor(beanie_client, handler)

        await processor._process_events([self._upstream()], object(), False)
        await processor._process_events([self._upstream()], object(), True)

        assert handler.calls == [True]
        assert postback.calls == [(1, 'Complete')]
        record = await self._record()
        assert record.posted_back_at is not None

        # Once posted back, no further postbacks either.
        await processor._process_events([self._upstream()], object(), True)
        assert postback.calls == [(1, 'Complete')]

    async def test_postback_from_the_start(self, beanie_client, monkeypatch):
        postback = self._patch_postback(monkeypatch)
        handler = _RecordingHippoHandler()
        processor = self._processor(beanie_client, handler)

        await processor._process_events([self._upstream()], object(), True)

        assert handler.calls == [True]
        assert postback.calls == [(1, 'Complete')]
        assert (await self._record()).posted_back_at is not None

    async def test_failed_postback_retried_without_rehandling(
        self, beanie_client, monkeypatch,
    ):
        postback = self._patch_postback(monkeypatch, status_code=500)
        handler = _RecordingHippoHandler()
        processor = self._processor(beanie_client, handler)

        await processor._process_events([self._upstream()], object(), True)
        assert postback.calls == [(1, 'Complete')]
        assert (await self._record()).posted_back_at is None

        postback.status_code = 200
        await processor._process_events([self._upstream()], object(), True)
        assert handler.calls == [True]
        assert postback.calls == [(1, 'Complete'), (1, 'Complete')]
        assert (await self._record()).posted_back_at is not None

    async def test_failed_terminal_not_reprocessed(
        self, beanie_client, monkeypatch,
    ):
        postback = self._patch_postback(monkeypatch)
        handler = _RecordingHippoHandler(fail_times=10)
        processor = self._processor(beanie_client, handler, max_tries=1)

        await processor._process_events([self._upstream()], object(), False)
        record = await self._record()
        assert record.status == 'Failed'
        assert len(handler.calls) == 1

        await processor._process_events([self._upstream()], object(), True)
        assert len(handler.calls) == 1
        assert postback.calls == [(1, 'Failed')]

    async def test_retry_path_unblocked(self, beanie_client, monkeypatch):
        self._patch_postback(monkeypatch)
        handler = _RecordingHippoHandler(fail_times=1)
        processor = self._processor(beanie_client, handler, max_tries=3)

        await processor._process_events([self._upstream()], object(), False)
        record = await self._record()
        assert record.status == 'Pending'
        assert record.n_tries == 1

        await processor._process_events([self._upstream()], object(), False)
        assert len(handler.calls) == 2
        assert (await self._record()).status == 'Complete'

    async def test_every_failure_has_a_completion_time(
        self, beanie_client, monkeypatch,
    ):
        """`/status/hippo` counts the failed events of a time window by
        `completed_at`. Both ways to fail for good must set it: the tries
        that ran out, and the action that has no handler."""
        from ..config import HippoConfig
        from ..operations.hippo import (
            HippoEventProcessor,
            HippoHandlerRegistry,
        )
        self._patch_postback(monkeypatch)

        out_of_tries = self._processor(
            beanie_client, _RecordingHippoHandler(fail_times=10), max_tries=1,
        )
        await out_of_tries._process_events([self._upstream(1)], object(),
                                           False)

        no_handler = HippoEventProcessor(
            beanie_client,
            HippoConfig(api_key='test', base_url='http://hippo.test',
                        site_aliases={}, max_tries=3),
            registry=HippoHandlerRegistry(),
        )
        await no_handler._process_events([self._upstream(2)], object(), False)

        for hippo_id in (1, 2):
            record = await HippoEvent.find_one(HippoEvent.hippo_id == hippo_id)
            assert record.status == 'Failed', hippo_id
            assert record.completed_at is not None, hippo_id


class TestStorageMountManagement:
    """Create automount tables and change/clear a Storage's mount mechanism
    (single record + volume-subtree bulk) after migration/creation."""

    async def test_create_automount_map_and_dup(self, beanie_client):
        _, _, site = await _seed_storage_actors('mm0', 60000)
        amap = await CreateAutomountMap.run(
            beanie_client, None, site_name=site.name,
            name='home', prefix='/home', options=['vers=4.2'],
        )
        assert amap.name == 'home'
        fetched = await AutomountMap.find_one(
            AutomountMap.name == 'home', AutomountMap.site.id == site.id,
        )
        assert fetched is not None
        assert fetched.prefix == '/home'
        assert fetched.options == ['vers=4.2']
        with pytest.raises(ValueError, match='already exists'):
            await CreateAutomountMap.run(
                beanie_client, None, site_name=site.name,
                name='home', prefix='/home',
            )

    async def test_set_storage_mount_transitions(self, beanie_client):
        user, group, site = await _seed_storage_actors('mm1', 60001)
        volume = await _seed_volume(site, name='homevol', host='nas0',
                                    host_path='/nas0/home')
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()
        smount = StaticMount(name='homestatic', site=site, fstype='nfs4',
                             volume=volume, mount_path='/home')
        await smount.insert()
        storage = Storage(name='mm1', site=site, category='home',
                          owner=user, group=group, volume=volume,
                          automount_map=amap, mount_name='mm1')
        await storage.insert()

        # automount -> static
        await SetStorageMount.run(
            beanie_client, None, site_name=site.name, name='mm1',
            static_mount='homestatic',
        )
        fetched = await Storage.find_one(
            Storage.name == 'mm1', fetch_links=True, nesting_depth=2,
        )
        assert fetched.automount_map is None
        assert fetched.mount_name == ''
        assert fetched.static_mount is not None
        assert fetched.static_mount.name == 'homestatic'
        assert fetched.mount_path == '/home'

        # static -> none
        await SetStorageMount.run(
            beanie_client, None, site_name=site.name, name='mm1', no_mount=True,
        )
        fetched = await Storage.find_one(
            Storage.name == 'mm1', fetch_links=True, nesting_depth=2,
        )
        assert fetched.automount_map is None
        assert fetched.static_mount is None
        assert fetched.mount_path == ''

        # none -> automount
        await SetStorageMount.run(
            beanie_client, None, site_name=site.name, name='mm1',
            automount_map='home',
        )
        fetched = await Storage.find_one(
            Storage.name == 'mm1', fetch_links=True, nesting_depth=2,
        )
        assert fetched.static_mount is None
        assert fetched.automount_map is not None
        assert fetched.mount_path == '/home/mm1'

    def test_set_storage_mount_requires_exactly_one(self, beanie_client):
        with pytest.raises(ValueError, match='exactly one'):
            SetStorageMount(beanie_client, None, site_name='x', name='mm1')

    async def test_set_volume_storage_mounts_subtree(self, beanie_client):
        user, group, site = await _seed_storage_actors('mm2', 60002)
        parent = await _seed_volume(site, name='home', host='nas0',
                                    host_path='/nas0/home')
        child_a = await _seed_volume(site, name='home/a', host='nas0',
                                     host_path='/nas0/home/a', parent=parent)
        # grandchild — exercises full-depth descent
        child_b = await _seed_volume(site, name='home/a/b', host='nas0',
                                     host_path='/nas0/home/a/b', parent=child_a)
        other = await _seed_volume(site, name='scratch', host='nas0',
                                   host_path='/nas0/scratch')
        amap = AutomountMap(name='home', site=site, prefix='/home')
        await amap.insert()

        async def _mk(name, vol, cat='home'):
            await Storage(name=name, site=site, category=cat, owner=user,
                          group=group, volume=vol).insert()

        await _mk('sa', child_a)
        await _mk('sb', child_b)
        await _mk('sother', other, cat='group')

        result = await SetVolumeStorageMounts.run(
            beanie_client, None, site_name=site.name, volume_name='home',
            automount_map='home',
        )
        assert result['updated'] == 2          # sa + sb; sother excluded
        assert result['mechanism'] == 'automount:home'

        sa = await Storage.find_one(Storage.name == 'sa', fetch_links=True,
                                    nesting_depth=2)
        sb = await Storage.find_one(Storage.name == 'sb', fetch_links=True,
                                    nesting_depth=2)
        sother = await Storage.find_one(Storage.name == 'sother',
                                        fetch_links=True, nesting_depth=2)
        assert sa.automount_map is not None and sa.mount_path == '/home/sa'
        assert sb.automount_map is not None and sb.mount_path == '/home/sb'
        assert sother.automount_map is None    # outside the subtree, untouched

    async def test_storage_show_renders_full_detail(self, beanie_client):
        import io
        from rich.console import Console as RichConsole
        from ..cmds.ng.storage import _render_storage_panel
        from ..queries.storage import get_storage

        user, group, site = await _seed_storage_actors('mm3', 60003)
        parent = await _seed_volume(site, name='home', host='nas0',
                                    host_path='/nas0/home')
        child = await _seed_volume(
            site, name='home/mm3', host='nas0',
            host_path='/nas0/home/mm3', parent=parent,
            allocations=[StorageAllocation(quota='20G', comment='init')],
        )
        amap = AutomountMap(name='home', site=site, prefix='/home',
                            options=['vers=4.2'])
        await amap.insert()
        await Storage(name='mm3', site=site, category='home', owner=user,
                      group=group, volume=child, automount_map=amap,
                      mount_name='mm3').insert()

        storage = await get_storage(site, 'mm3')
        site.storage.mount_options = ['nconnect=4']
        resolver = await MountOptionResolver.load(site, storages=[storage])
        panel = _render_storage_panel(   # exercises every property
            storage, mount=resolver.for_storage(storage),
        )
        buf = io.StringIO()
        # force_terminal=False: CI sets FORCE_COLOR, and ANSI codes would
        # split the styled `site:` label from its value.
        RichConsole(file=buf, width=120, force_terminal=False).print(panel)
        out = buf.getvalue()
        assert 'nconnect=4,vers=4.2' in out   # effective mount options
        assert 'site: nconnect=4' in out      # ... and the tier of each
        assert 'map: vers=4.2' in out
        # storage + backing-volume + mount-mechanism detail all present
        assert 'mm3' in out
        assert 'home/mm3' in out          # backing volume name
        assert '/nas0/home/mm3' in out    # volume host_path
        assert 'automount:home' in out    # mount type label
        assert '/home/mm3' in out         # derived mount path
        assert '20G' in out               # volume quota


class TestCreateAccountHomeStorage:
    """The HiPPO CreateAccount handler provisions the new user's home storage
    from the site's storage defaults (previously a no-op stub)."""

    _EVENT = {
        'groups': [],
        'accounts': [{'kerberos': 'hippouser', 'name': 'Hippo User',
                      'email': 'hippo@x.test', 'iam': '1000000001',
                      'mothra': '09990001', 'key': '',
                      'accessTypes': ['SshKey']}],
        'cluster': 'hipposite',
        'metadata': {},
    }

    async def _seed_site(self, beanie_client, *, defaults=True):
        site = Site(name='hipposite', fqdn='hippo.test')
        await site.insert()
        if defaults:
            await _seed_volume(site, name='home', host='nas0',
                               host_path='/nas0/home')
            await AutomountMap(name='home', site=site, prefix='/home').insert()
            from cheeto.operations import SetSiteStorageDefaults
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename='hipposite',
                home_volume='home', home_quota='20G', home_automount_map='home',
            )

    def _event_with_key(self, key):
        """A copy of _EVENT whose sole account carries the given SSH key."""
        account = dict(self._EVENT['accounts'][0])
        account['key'] = key
        return {**self._EVENT, 'accounts': [account]}

    async def _run_handler(self, beanie_client, event=None):
        from ..config import HippoConfig
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        from ..operations.hippo import CreateAccountHandler, HippoContext
        upstream = QueuedEventModel.from_dict({
            'id': 1, 'action': 'CreateAccount', 'status': 'Pending',
            'data': dict(event if event is not None else self._EVENT),
        })
        # In-memory record (not inserted) — the handler only stashes attrs on
        # it; the processor owns persistence.
        record = HippoEvent(hippo_id=1, hippo_endpoint='http://hippo.test',
                            action='CreateAccount', status='Pending',
                            cluster='hipposite')
        config = HippoConfig(api_key='x', base_url='http://hippo.test',
                             site_aliases={}, max_tries=3)
        context = HippoContext(client=beanie_client, hippo_client=None,
                               config=config, event_record=record, author=None)
        await CreateAccountHandler().handle(upstream.data, context, notify=False)

    async def test_provisions_home_from_defaults(self, beanie_client):
        await self._seed_site(beanie_client)
        await self._run_handler(beanie_client)
        storage = await Storage.find_one(
            Storage.name == 'hippouser', Storage.category == 'home',
            fetch_links=True, nesting_depth=2,
        )
        assert storage is not None
        assert storage.mount_path == '/home/hippouser'

    async def test_idempotent_on_reprocess(self, beanie_client):
        await self._seed_site(beanie_client)
        await self._run_handler(beanie_client)
        await self._run_handler(beanie_client)   # must not raise
        homes = await Storage.find(
            Storage.name == 'hippouser', Storage.category == 'home',
        ).to_list()
        assert len(homes) == 1

    async def test_no_defaults_skips_without_failing(self, beanie_client):
        await self._seed_site(beanie_client, defaults=False)
        await self._run_handler(beanie_client)   # must not raise
        assert await User.find_one(User.name == 'hippouser') is not None
        assert await Storage.find_one(
            Storage.name == 'hippouser', Storage.category == 'home',
        ) is None

    async def test_new_user_gets_ssh_key(self, beanie_client):
        await self._seed_site(beanie_client)
        key = 'ssh-ed25519 AAAAnewuser hippo@x.test'
        await self._run_handler(beanie_client, event=self._event_with_key(key))
        user = await User.find_one(User.name == 'hippouser')
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert [k.key for k in keys] == [key]

    async def test_existing_user_key_replaced(self, beanie_client):
        await self._seed_site(beanie_client)
        user, _ = await CreateUser.run(
            beanie_client, None,
            name='hippouser', email='hippo@x.test', uid=9990001,
            fullname='Hippo User', ssh_key='ssh-ed25519 OLDKEY old@host',
        )
        new_key = 'ssh-ed25519 AAAAreplacement hippo@x.test'
        await self._run_handler(beanie_client,
                                event=self._event_with_key(new_key))
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert [k.key for k in keys] == [new_key]

    async def test_empty_key_not_persisted(self, beanie_client):
        await self._seed_site(beanie_client)
        await self._run_handler(beanie_client)   # default _EVENT has key=''
        user = await User.find_one(User.name == 'hippouser')
        keys = await SshKey.find(SshKey.user.id == user.id).to_list()
        assert keys == []


# ---------------------------------------------------------------------------
# HiPPO CreateAccount without a Mothra ID, and reprocessing Failed events
# ---------------------------------------------------------------------------


class _FakeIAM:
    """Duck-typed AsyncIAMAPI: the two lookups the CreateAccount handler
    makes, answered from dicts. Records every call."""

    def __init__(self, people=None, usernames=None):
        self.people = people or {}        # iam_id (int) -> person dict
        self.usernames = usernames or {}  # kerberos username -> iam_id
        self.calls: list[tuple] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return None

    async def get_person(self, iam_id):
        from ..iam_async import IAM_MISSING
        self.calls.append(('get_person', iam_id))
        return self.people.get(iam_id, IAM_MISSING)

    async def resolve_iam_id(self, key, value):
        from ..iam_async import IAM_MISSING
        self.calls.append(('resolve_iam_id', key, value))
        return self.usernames.get(value, IAM_MISSING)


# A CreateAccount payload as HiPPO sends it for an account whose IAM data did
# not propagate yet: `mothra` is null.
_NO_MOTHRA_EVENT = {
    'groups': [],
    'accounts': [{'kerberos': 'tafuser', 'name': 'Taf User',
                  'email': 'taf@x.test', 'iam': '1000000077',
                  'mothra': None, 'key': '',
                  'accessTypes': ['OpenOnDemand']}],
    'cluster': 'hipposite',
    'metadata': {},
}
_TAF_IAM_ID = 1000000077
_TAF_PERSON = {'iamId': '1000000077', 'mothraId': '09990077',
               'userId': 'tafuser'}
_TAF_UID = 9990077


def _taf_iam(**person_overrides) -> _FakeIAM:
    return _FakeIAM(people={_TAF_IAM_ID: {**_TAF_PERSON, **person_overrides}})


def _hippo_test_config(max_tries=3):
    from ..config import HippoConfig
    return HippoConfig(api_key='test', base_url='http://hippo.test',
                       site_aliases={}, max_tries=max_tries)


def _stub_hippo_email(monkeypatch) -> list:
    """Replace SendUserEmail in operations.hippo; returns the list that
    collects the mails the handlers would send."""
    from ..operations import hippo as hippo_ops
    sent: list = []

    class _StubSendUserEmail:
        @staticmethod
        async def run(client, author, *, mail, hippo_client):
            sent.append(mail)

    monkeypatch.setattr(hippo_ops, 'SendUserEmail', _StubSendUserEmail)
    return sent


class TestCreateAccountMothraFallback:
    """A CreateAccount event with no Mothra ID gets the uid/gid from the IAM
    person record, or fails with an error that says why."""

    def _event(self, **account_overrides):
        account = {**_NO_MOTHRA_EVENT['accounts'][0], **account_overrides}
        return {**_NO_MOTHRA_EVENT, 'accounts': [account]}

    async def _run_handler(self, beanie_client, iam_api, event=None):
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        from ..operations.hippo import CreateAccountHandler, HippoContext
        await Site(name='hipposite', fqdn='hippo.test').insert()
        upstream = QueuedEventModel.from_dict({
            'id': 1, 'action': 'CreateAccount', 'status': 'Pending',
            'data': event if event is not None else _NO_MOTHRA_EVENT,
        })
        record = HippoEvent(hippo_id=1, hippo_endpoint='http://hippo.test',
                            action='CreateAccount', status='Pending',
                            cluster='hipposite')
        context = HippoContext(client=beanie_client, hippo_client=None,
                               config=_hippo_test_config(),
                               event_record=record, author=None,
                               iam_api=iam_api)
        await CreateAccountHandler().handle(upstream.data, context,
                                            notify=False)

    async def test_mothra_id_from_iam(self, beanie_client):
        iam = _taf_iam()
        await self._run_handler(beanie_client, iam)
        user = await User.find_one(User.name == 'tafuser')
        assert (user.uid, user.gid) == (_TAF_UID, _TAF_UID)
        assert user.email == 'taf@x.test'
        group = await Group.find_one(Group.name == 'tafuser')
        assert group.gid == _TAF_UID
        # The event's IAM ID is used as is: no username search.
        assert iam.calls == [('get_person', _TAF_IAM_ID)]

    async def test_no_iam_id_looks_up_by_username(self, beanie_client):
        iam = _taf_iam()
        iam.usernames['tafuser'] = _TAF_IAM_ID
        await self._run_handler(beanie_client, iam,
                                event=self._event(iam=None))
        user = await User.find_one(User.name == 'tafuser')
        assert user.uid == _TAF_UID
        assert iam.calls == [('resolve_iam_id', 'username', 'tafuser'),
                             ('get_person', _TAF_IAM_ID)]

    async def test_event_mothra_id_needs_no_iam(self, beanie_client):
        iam = _taf_iam()
        await self._run_handler(beanie_client, iam,
                                event=self._event(mothra='09990055'))
        user = await User.find_one(User.name == 'tafuser')
        assert user.uid == 9990055
        assert iam.calls == []

    async def test_iam_has_no_mothra_id_yet(self, beanie_client):
        from ..operations.hippo import MissingMothraIDError
        with pytest.raises(MissingMothraIDError, match='IAM has none yet'):
            await self._run_handler(beanie_client, _taf_iam(mothraId=None))
        assert await User.find_one(User.name == 'tafuser') is None

    async def test_iam_has_no_person(self, beanie_client):
        from ..operations.hippo import MissingMothraIDError
        with pytest.raises(MissingMothraIDError, match='no person record'):
            await self._run_handler(beanie_client, _FakeIAM())
        assert await User.find_one(User.name == 'tafuser') is None

    async def test_username_not_in_iam(self, beanie_client):
        from ..operations.hippo import MissingMothraIDError
        with pytest.raises(MissingMothraIDError, match='no person record'):
            await self._run_handler(beanie_client, _FakeIAM(),
                                    event=self._event(iam=None))

    async def test_no_iam_client_is_a_clear_error(self, beanie_client):
        # Used to be `TypeError: int() argument must be ... not 'NoneType'`.
        from ..operations.hippo import MissingMothraIDError
        with pytest.raises(MissingMothraIDError, match='no IAM client'):
            await self._run_handler(beanie_client, None)
        assert await User.find_one(User.name == 'tafuser') is None

    async def test_iam_record_of_another_user_is_refused(self, beanie_client):
        from ..operations.hippo import MissingMothraIDError
        with pytest.raises(ValueError, match="belongs to 'someoneelse'") as e:
            await self._run_handler(beanie_client,
                                    _taf_iam(userId='someoneelse'))
        assert not isinstance(e.value, MissingMothraIDError)
        assert await User.find_one(User.name == 'tafuser') is None

    async def test_existing_user_needs_no_mothra_id(self, beanie_client):
        await CreateUser.run(
            beanie_client, None, name='tafuser', email='taf@x.test',
            uid=_TAF_UID, fullname='Taf User',
        )
        await self._run_handler(beanie_client, None)   # must not raise
        site = await Site.find_one(Site.name == 'hipposite')
        user = await User.find_one(User.name == 'tafuser')
        assert await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id, UserSiteInfo.site.id == site.id,
        ) is not None

    async def test_live_processor_completes_on_first_try(
        self, beanie_client, monkeypatch,
    ):
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        from ..operations.hippo import (
            CreateAccountHandler,
            HippoEventProcessor,
            HippoHandlerRegistry,
        )
        _stub_hippo_email(monkeypatch)
        await Site(name='hipposite', fqdn='hippo.test').insert()
        registry = HippoHandlerRegistry()
        registry.register(CreateAccountHandler())
        processor = HippoEventProcessor(
            beanie_client, _hippo_test_config(), registry=registry,
            iam_api=_taf_iam(),
        )
        upstream = QueuedEventModel.from_dict({
            'id': 1, 'action': 'CreateAccount', 'status': 'Pending',
            'data': _NO_MOTHRA_EVENT,
        })

        await processor._process_events([upstream], object(), False)

        record = await HippoEvent.find_one(HippoEvent.hippo_id == 1)
        assert (record.status, record.n_tries) == ('Complete', 1)
        assert (await User.find_one(User.name == 'tafuser')).uid == _TAF_UID

    async def test_live_processor_failure_names_the_cause(
        self, beanie_client, monkeypatch,
    ):
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        from ..operations.hippo import (
            CreateAccountHandler,
            HippoEventProcessor,
            HippoHandlerRegistry,
        )
        _stub_hippo_email(monkeypatch)
        await Site(name='hipposite', fqdn='hippo.test').insert()
        registry = HippoHandlerRegistry()
        registry.register(CreateAccountHandler())
        processor = HippoEventProcessor(
            beanie_client, _hippo_test_config(max_tries=1),
            registry=registry, iam_api=_taf_iam(mothraId=None),
        )
        upstream = QueuedEventModel.from_dict({
            'id': 1, 'action': 'CreateAccount', 'status': 'Pending',
            'data': _NO_MOTHRA_EVENT,
        })

        await processor._process_events([upstream], object(), False)

        record = await HippoEvent.find_one(HippoEvent.hippo_id == 1)
        assert record.status == 'Failed'
        assert 'MissingMothraIDError' in record.last_error
        assert 'cheeto ng hippo reprocess' in record.last_error


_OLD_ERROR = ("Traceback (most recent call last):\n  ...\n"
              "TypeError: int() argument must be a string, a bytes-like "
              "object or a real number, not 'NoneType'\n")
_OLD_POSTBACK_AT = datetime.datetime(2026, 10, 1, 20, 38, 25)


async def _insert_failed_event(hippo_id=3155, *, status='Failed',
                               endpoint='http://hippo.test',
                               action='CreateAccount',
                               first_seen_at=None, data=None):
    """A terminal HippoEvent as the processor leaves it after max_tries,
    with the upstream payload in `raw`."""
    data = data if data is not None else _NO_MOTHRA_EVENT
    kwargs = {}
    if first_seen_at is not None:
        kwargs['first_seen_at'] = first_seen_at
    record = HippoEvent(
        hippo_id=hippo_id, hippo_endpoint=endpoint, action=action,
        status=status, n_tries=3, last_error=_OLD_ERROR,
        cluster='hipposite',
        target_username=data['accounts'][0]['kerberos'],
        raw={'id': hippo_id, 'action': action, 'status': 'Pending',
             'data': data,
             'createdAt': '2026-10-01T20:35:44.009655',
             'updatedAt': '2026-10-01T20:35:44.009656'},
        completed_at=_OLD_POSTBACK_AT, posted_back_at=_OLD_POSTBACK_AT,
        **kwargs,
    )
    await record.insert()
    return record


class TestReprocessHippoEvent:
    """A Failed event runs again from the payload stored on its record."""

    async def _run(self, beanie_client, monkeypatch, iam, *,
                   hippo_id=3155, postback_status=200, **kwargs):
        from ..operations import ReprocessHippoEvent
        from ..operations import hippo as hippo_ops
        self.sent = _stub_hippo_email(monkeypatch)
        self.postback = _FakePostbackEndpoint(postback_status)
        monkeypatch.setattr(hippo_ops, 'event_queue_update_status',
                            self.postback)
        return await ReprocessHippoEvent.run(
            beanie_client, None,
            hippo_id=hippo_id, config=_hippo_test_config(),
            hippo_client=object(), iam_api=iam, **kwargs,
        )

    async def _seed(self, **kwargs):
        await Site(name='hipposite', fqdn='hippo.test').insert()
        return await _insert_failed_event(**kwargs)

    async def _record(self, hippo_id=3155):
        return await HippoEvent.find_one(HippoEvent.hippo_id == hippo_id)

    async def _history(self):
        return await History.find(
            History.op == 'reprocess_hippo_event',
        ).to_list()

    async def test_failed_event_completes(self, beanie_client, monkeypatch):
        await self._seed()
        result = await self._run(beanie_client, monkeypatch, _taf_iam())

        assert result.outcome == 'complete'
        assert result.error is None
        assert (result.hippo_id, result.action, result.target_username) == (
            3155, 'CreateAccount', 'tafuser',
        )
        user = await User.find_one(User.name == 'tafuser')
        assert user.uid == _TAF_UID

        record = await self._record()
        assert record.status == 'Complete'
        assert record.n_tries == 4
        assert record.last_error is None
        assert record.completed_at > _OLD_POSTBACK_AT
        assert record.target_user.ref.id == user.id
        # No --post: HiPPO was not told, and the record says so.
        assert self.postback.calls == []
        assert record.posted_back_at is None
        assert result.posted_back is False

        # The new-account email goes out by default.
        assert len(self.sent) == 1
        assert self.sent[0].emails == ['taf@x.test']

        (hist,) = await self._history()
        assert hist.changes['hippo_id'] == 3155
        assert hist.changes['hippo_endpoint'] == 'http://hippo.test'
        assert hist.changes['outcome'] == 'complete'
        assert hist.changes['n_tries'] == 4
        assert hist.changes['notify'] is True
        assert hist.changes['post_back'] is False

    async def test_notify_off_sends_no_email(self, beanie_client, monkeypatch):
        await self._seed()
        result = await self._run(beanie_client, monkeypatch, _taf_iam(),
                                 notify=False)
        assert result.outcome == 'complete'
        assert self.sent == []

    async def test_post_back(self, beanie_client, monkeypatch):
        await self._seed()
        result = await self._run(beanie_client, monkeypatch, _taf_iam(),
                                 post_back=True)
        assert result.posted_back is True
        assert self.postback.calls == [(3155, 'Complete')]
        record = await self._record()
        assert record.posted_back_at > _OLD_POSTBACK_AT
        assert (await self._history())[0].changes['posted_back'] is True

    async def test_post_back_rejected_by_hippo(
        self, beanie_client, monkeypatch,
    ):
        await self._seed()
        result = await self._run(beanie_client, monkeypatch, _taf_iam(),
                                 post_back=True, postback_status=400)
        # The account exists; only the postback is still owed.
        assert result.outcome == 'complete'
        assert result.posted_back is False
        assert self.postback.calls == [(3155, 'Complete')]
        record = await self._record()
        assert record.status == 'Complete'
        assert record.posted_back_at is None

    async def test_still_failing_stays_failed(
        self, beanie_client, monkeypatch,
    ):
        await self._seed()
        result = await self._run(beanie_client, monkeypatch,
                                 _taf_iam(mothraId=None), post_back=True)

        assert result.outcome == 'failed'
        assert result.error.startswith('MissingMothraIDError: ')
        assert await User.find_one(User.name == 'tafuser') is None
        record = await self._record()
        assert record.status == 'Failed'
        assert record.n_tries == 4
        assert 'MissingMothraIDError' in record.last_error
        assert 'TypeError' not in record.last_error
        # Nothing new to tell HiPPO or the user.
        assert self.postback.calls == []
        assert record.posted_back_at is not None
        assert self.sent == []
        # The attempt is still in History.
        (hist,) = await self._history()
        assert hist.changes['outcome'] == 'failed'
        assert hist.changes['error'] == result.error

    async def test_can_run_again_after_a_failed_attempt(
        self, beanie_client, monkeypatch,
    ):
        await self._seed()
        await self._run(beanie_client, monkeypatch, _taf_iam(mothraId=None))
        result = await self._run(beanie_client, monkeypatch, _taf_iam())
        assert result.outcome == 'complete'
        assert (await self._record()).n_tries == 5

    async def test_complete_event_is_refused(self, beanie_client, monkeypatch):
        await self._seed()
        await self._run(beanie_client, monkeypatch, _taf_iam())
        # A second run must not handle or notify again.
        with pytest.raises(ValueError, match='only a Failed event'):
            await self._run(beanie_client, monkeypatch, _taf_iam())
        assert self.sent == []
        assert (await self._record()).n_tries == 4
        assert len(await self._history()) == 1

    async def test_unknown_event_is_refused(self, beanie_client, monkeypatch):
        await self._seed()
        with pytest.raises(ValueError, match='No HippoEvent 9999'):
            await self._run(beanie_client, monkeypatch, _taf_iam(),
                            hippo_id=9999)
        assert await self._history() == []

    async def test_event_of_another_endpoint_is_refused(
        self, beanie_client, monkeypatch,
    ):
        await self._seed(endpoint='https://hippo.other.test')
        with pytest.raises(ValueError, match='No HippoEvent 3155'):
            await self._run(beanie_client, monkeypatch, _taf_iam())
        record = await self._record()
        assert (record.status, record.n_tries) == ('Failed', 3)
        assert await User.find_one(User.name == 'tafuser') is None

    async def test_action_without_handler_is_refused(
        self, beanie_client, monkeypatch,
    ):
        from ..operations.hippo import HippoHandlerRegistry
        await self._seed()
        with pytest.raises(ValueError, match='No handler for action'):
            await self._run(beanie_client, monkeypatch, _taf_iam(),
                            registry=HippoHandlerRegistry())
        assert (await self._record()).n_tries == 3


class TestFindHippoEvents:

    _DAY = datetime.datetime(2026, 10, 1, 12, 0, 0)

    async def _seed(self):
        day = datetime.timedelta(days=1)
        await _insert_failed_event(3, first_seen_at=self._DAY + 2 * day)
        await _insert_failed_event(1, first_seen_at=self._DAY)
        await _insert_failed_event(2, first_seen_at=self._DAY + day,
                                   action='CreateGroup')
        await _insert_failed_event(4, first_seen_at=self._DAY,
                                   status='Complete')
        await _insert_failed_event(1, first_seen_at=self._DAY,
                                   endpoint='https://hippo.other.test')

    async def _ids(self, **kwargs):
        from ..queries import find_hippo_events
        kwargs.setdefault('endpoint', 'http://hippo.test')
        return [ev.hippo_id for ev in await find_hippo_events(**kwargs)]

    async def test_endpoint_scoped_oldest_first(self, beanie_client):
        await self._seed()
        assert await self._ids() == [1, 4, 2, 3]
        assert await self._ids(endpoint='https://hippo.other.test') == [1]
        assert await self._ids(endpoint='https://nope.test') == []

    async def test_status_and_action(self, beanie_client):
        await self._seed()
        assert await self._ids(status='Failed') == [1, 2, 3]
        assert await self._ids(status='Failed', action='CreateGroup') == [2]

    async def test_hippo_ids(self, beanie_client):
        await self._seed()
        assert await self._ids(status='Failed', hippo_ids=[3, 4, 99]) == [3]

    async def test_since_until_inclusive(self, beanie_client):
        await self._seed()
        day = datetime.timedelta(days=1)
        utc = datetime.timezone.utc
        since = (self._DAY + day).replace(tzinfo=utc)
        assert await self._ids(status='Failed', since=since) == [2, 3]
        assert await self._ids(status='Failed', until=since) == [1, 2]
        assert await self._ids(status='Failed', since=since,
                               until=since) == [2]


class TestHippoReprocessCmd:
    """`ng hippo reprocess`, with the IAM and HiPPO clients faked."""

    def _args(self, db, **overrides):
        from types import SimpleNamespace
        args = dict(
            db=db, author=None, quiet=True,
            config=SimpleNamespace(hippo=_hippo_test_config(), ucdiam=None),
            id=None, all=False, since=None, until=None, action=None,
            post=False, notify=True, dry_run=False,
        )
        args.update(overrides)
        return SimpleNamespace(**args)

    async def _run(self, monkeypatch, args, iam=None):
        from contextlib import contextmanager
        from cheeto.cmds.ng import hippo as hippo_cmds
        from ..operations import hippo as hippo_ops

        @contextmanager
        def fake_hippo_client(config, quiet=False):
            yield object()

        self.iam = iam if iam is not None else _taf_iam()
        self.sent = _stub_hippo_email(monkeypatch)
        self.postback = _FakePostbackEndpoint()
        monkeypatch.setattr(hippo_ops, 'event_queue_update_status',
                            self.postback)
        monkeypatch.setattr(hippo_cmds, 'AsyncIAMAPI', lambda cfg: self.iam)
        monkeypatch.setattr(hippo_cmds, 'hippoapi_client', fake_hippo_client)
        use_plain_console(monkeypatch, hippo_cmds)
        # @commands.register wraps the coroutine in a ponderosa SubCmd.
        return await hippo_cmds.hippo_reprocess.func(args)

    async def _seed(self):
        await Site(name='hipposite', fqdn='hippo.test').insert()
        await _insert_failed_event(3155)

    async def _status(self, hippo_id=3155):
        record = await HippoEvent.find_one(HippoEvent.hippo_id == hippo_id)
        return record.status, record.n_tries

    async def test_dry_run_changes_nothing(
        self, beanie_client, monkeypatch, capsys,
    ):
        await self._seed()
        rc = await self._run(
            monkeypatch, self._args(beanie_client, all=True, dry_run=True),
        )
        assert rc == 0
        assert 'Would reprocess 1 event(s)' in capsys.readouterr().err
        assert await self._status() == ('Failed', 3)
        assert await User.find_one(User.name == 'tafuser') is None
        assert self.iam.calls == []
        assert await History.find_all().count() == 0

    async def test_by_id(self, beanie_client, monkeypatch, capsys):
        await self._seed()
        rc = await self._run(monkeypatch,
                             self._args(beanie_client, id=[3155]))
        assert rc == 0
        assert await self._status() == ('Complete', 4)
        assert (await User.find_one(User.name == 'tafuser')).uid == _TAF_UID
        assert len(self.sent) == 1
        assert self.postback.calls == []
        err = capsys.readouterr().err
        assert '1 complete' in err and '0 failed' in err

    async def test_all_with_post_and_no_notify(
        self, beanie_client, monkeypatch, capsys,
    ):
        await self._seed()
        rc = await self._run(
            monkeypatch,
            self._args(beanie_client, all=True, post=True, notify=False),
        )
        assert rc == 0
        assert await self._status() == ('Complete', 4)
        assert self.sent == []
        assert self.postback.calls == [(3155, 'Complete')]
        assert 'posted back' in capsys.readouterr().err

    async def test_all_time_frame_excludes_event(
        self, beanie_client, monkeypatch, capsys,
    ):
        await self._seed()
        future = datetime.datetime.now(datetime.timezone.utc) \
            + datetime.timedelta(days=1)
        rc = await self._run(
            monkeypatch, self._args(beanie_client, all=True, since=future),
        )
        assert rc == 0
        assert 'no Failed events match' in capsys.readouterr().err
        assert await self._status() == ('Failed', 3)

    async def test_handler_failure_returns_1(
        self, beanie_client, monkeypatch, capsys,
    ):
        await self._seed()
        rc = await self._run(monkeypatch, self._args(beanie_client, all=True),
                             iam=_taf_iam(mothraId=None))
        assert rc == 1
        assert await self._status() == ('Failed', 4)
        err = capsys.readouterr().err
        assert 'failed: MissingMothraIDError' in err
        assert '0 complete' in err and '1 failed' in err

    async def test_ids_that_cannot_be_reprocessed(
        self, beanie_client, monkeypatch, capsys,
    ):
        await self._seed()
        await _insert_failed_event(77, status='Complete')
        rc = await self._run(
            monkeypatch, self._args(beanie_client, id=[3155, 77, 9999]),
        )
        # The good one still runs; the command reports the other two.
        assert rc == 1
        assert await self._status() == ('Complete', 4)
        assert await self._status(77) == ('Complete', 3)
        err = capsys.readouterr().err
        assert '77: status is Complete, not Failed' in err
        assert '9999: no HippoEvent for endpoint http://hippo.test' in err

    async def test_filters_need_all(self, beanie_client, monkeypatch, capsys):
        await self._seed()
        rc = await self._run(
            monkeypatch,
            self._args(beanie_client, id=[3155], action='CreateAccount'),
        )
        assert rc == 1
        assert 'only apply with --all' in capsys.readouterr().err
        assert await self._status() == ('Failed', 3)


class TestCreateGroupHandler:
    """The HiPPO CreateGroup handler must attach an existing sponsor group
    (already created for another cluster) to the requested site instead of
    failing on the global Group name collision."""

    _EVENT = {
        'groups': [],
        'accounts': [{'kerberos': 'hippopi', 'name': 'Hippo PI',
                      'email': 'pi@x.test', 'iam': '1000000002',
                      'mothra': '09990002', 'key': '',
                      'accessTypes': ['SshKey']}],
        'cluster': 'hipposite',
        'metadata': {},
    }

    async def _seed(self, beanie_client, *site_names):
        sponsor, _ = await CreateUser.run(
            beanie_client, None,
            name='hippopi', email='pi@x.test', uid=9990002,
            fullname='Hippo PI',
        )
        for name in site_names:
            await Site(name=name, fqdn=f'{name}.test').insert()
        return sponsor

    def _upstream(self, cluster='hipposite', event_id=1):
        from ..hippoapi.models.queued_event_model import QueuedEventModel
        return QueuedEventModel.from_dict({
            'id': event_id, 'action': 'CreateGroup', 'status': 'Pending',
            'data': {**self._EVENT, 'cluster': cluster},
        })

    async def _run_handler(self, beanie_client, cluster='hipposite'):
        from ..config import HippoConfig
        from ..operations.hippo import CreateGroupHandler, HippoContext
        upstream = self._upstream(cluster)
        # In-memory record (not inserted) -- the handler only stashes attrs on
        # it; the processor owns persistence.
        record = HippoEvent(hippo_id=1, hippo_endpoint='http://hippo.test',
                            action='CreateGroup', status='Pending',
                            cluster=cluster)
        config = HippoConfig(api_key='x', base_url='http://hippo.test',
                             site_aliases={}, max_tries=3)
        context = HippoContext(client=beanie_client, hippo_client=None,
                               config=config, event_record=record, author=None)
        result = await CreateGroupHandler().handle(
            upstream.data, context, notify=False,
        )
        return result, record

    async def _presence(self, group, site_name) -> int:
        site = await Site.find_one(Site.name == site_name)
        return await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count()

    async def _roster(self, group, site_name):
        from cheeto.queries import group_members_at_site
        site = await Site.find_one(Site.name == site_name)
        return await group_members_at_site(group, site)

    async def test_creates_group_and_sets_record(self, beanie_client):
        sponsor = await self._seed(beanie_client, 'hipposite')
        (ret_sponsor, group), record = await self._run_handler(beanie_client)
        assert group.name == 'hippopigrp'
        assert ret_sponsor.id == sponsor.id
        assert await self._presence(group, 'hipposite') == 1
        roster = await self._roster(group, 'hipposite')
        assert roster['members'] == ['hippopi']
        assert roster['sponsors'] == ['hippopi']
        assert record.target_user.id == sponsor.id
        assert record.target_groups[0].id == group.id
        assert record.target_groupnames == ['hippopigrp']
        assert record.sponsor_username == 'hippopi'

    async def test_existing_group_on_other_site_attaches(self, beanie_client):
        await self._seed(beanie_client, 'othersite', 'hipposite')
        existing = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='hippopi', site_name='othersite',
        )
        (_, group), record = await self._run_handler(beanie_client)  # no raise
        assert group.id == existing.id
        assert await Group.find(Group.name == 'hippopigrp').count() == 1
        assert await self._presence(group, 'hipposite') == 1
        assert await self._presence(group, 'othersite') == 1
        roster = await self._roster(group, 'hipposite')
        assert roster['members'] == ['hippopi']
        assert roster['sponsors'] == ['hippopi']
        assert record.target_groups[0].id == existing.id
        assert record.target_groupnames == ['hippopigrp']
        assert record.sponsor_username == 'hippopi'

    async def test_reprocess_is_noop(self, beanie_client):
        await self._seed(beanie_client, 'hipposite')
        (_, group), _ = await self._run_handler(beanie_client)
        await self._run_handler(beanie_client)   # must not raise
        assert await self._presence(group, 'hipposite') == 1
        site = await Site.find_one(Site.name == 'hipposite')
        edges = await GroupMembership.find(
            GroupMembership.group.id == group.id,
            GroupMembership.site.id == site.id,
        ).to_list()
        assert len(edges) == 1
        assert edges[0].roles == ['member', 'sponsor']

    async def test_processor_completes_event_for_existing_group(
        self, beanie_client, monkeypatch,
    ):
        """End to end through the processor: the event that used to burn its
        retries and go Failed now completes (and posts back) on the first try."""
        from ..config import HippoConfig
        from ..operations import hippo as hippo_ops
        from ..operations.hippo import (
            CreateGroupHandler,
            HippoEventProcessor,
            HippoHandlerRegistry,
        )

        await self._seed(beanie_client, 'othersite', 'hipposite')
        existing = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='hippopi', site_name='othersite',
        )

        sent: list = []

        class _StubSendUserEmail:
            @staticmethod
            async def run(client, author, *, mail, hippo_client):
                sent.append(mail)

        monkeypatch.setattr(hippo_ops, 'SendUserEmail', _StubSendUserEmail)
        postback = _FakePostbackEndpoint()
        monkeypatch.setattr(hippo_ops, 'event_queue_update_status', postback)

        registry = HippoHandlerRegistry()
        registry.register(CreateGroupHandler())
        config = HippoConfig(api_key='test', base_url='http://hippo.test',
                             site_aliases={}, max_tries=3)
        processor = HippoEventProcessor(beanie_client, config, registry=registry)

        await processor._process_events([self._upstream()], object(), True)

        record = await HippoEvent.find_one(HippoEvent.hippo_id == 1)
        assert record.status == 'Complete'
        assert record.n_tries == 1
        assert record.last_error is None
        assert postback.calls == [(1, 'Complete')]
        assert len(sent) == 1
        assert sent[0].template_kwargs['group'] == 'hippopigrp'
        assert sent[0].template_kwargs['sitename'] == 'hipposite'
        assert await self._presence(existing, 'hipposite') == 1


class TestDeleteUserOp:

    async def _seed(self, beanie_client):
        """User + personal group + site presence + lab membership + ssh key
        + home storage/volume + coordinator seat + hippo event."""
        from cheeto.models.hippo import HippoEvent
        from cheeto.models.slurm import SlurmAccount

        site = Site(name='delsite', fqdn='del.test')
        await site.insert()
        user = User(
            name='deluser', email='del@test.com', uid=77001, gid=77001,
            fullname='Del User', home_directory='/home/deluser',
            status=await status_link('active'),
        )
        await user.insert()
        personal = Group(name='deluser', gid=77001, type='user')
        await personal.insert()
        lab = Group(name='dellab', gid=77100)
        await lab.insert()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()
        await GroupMembership(
            user=user, group=lab, site=site, roles=['member'],
        ).insert()
        await SshKey(key='ssh-ed25519 AAA del@x', user=user).insert()

        volume = await _seed_volume(site, name='home/deluser')
        storage = Storage(
            name='deluser', site=site, category='home',
            owner=user, group=personal, volume=volume, subpath='',
        )
        await storage.insert()

        acct = SlurmAccount(group=lab, site=site, coordinators=[user])
        await acct.insert()
        event = HippoEvent(
            hippo_id=99, hippo_endpoint='https://hippo.test',
            action='CreateAccount', site=site,
            target_username='deluser', target_user=user,
        )
        await event.insert()
        return user, lab, site

    async def test_refuses_with_storage_unless_cascade(self, beanie_client):
        await self._seed(beanie_client)
        with pytest.raises(ValueError, match='storage records'):
            await DeleteUser.run(
                beanie_client, None, name='deluser', reason='r',
            )
        # Nothing was deleted (transaction rolled back / pre-check fired).
        assert await User.find_one(User.name == 'deluser') is not None
        assert await SshKey.find_all().count() == 1

    async def test_full_cascade(self, beanie_client):
        from cheeto.models.base import link_target_id
        from cheeto.models.hippo import HippoEvent
        from cheeto.models.slurm import SlurmAccount

        user, lab, site = await self._seed(beanie_client)
        await DeleteUser.run(
            beanie_client, None,
            name='deluser', reason='left the university',
            cascade_storage=True,
        )
        assert await User.find_one(User.name == 'deluser') is None
        assert await Group.find_one(Group.name == 'deluser') is None
        assert await SshKey.find_all().count() == 0
        assert await UserSiteInfo.find_all().count() == 0
        assert await GroupMembership.find_all().count() == 0
        assert await Storage.find_all().count() == 0
        assert await StorageVolume.find_all().count() == 0
        # Lab group survives; coordinator seat pulled.
        assert await Group.find_one(Group.name == 'dellab') is not None
        acct = await SlurmAccount.find_one(SlurmAccount.group.id == lab.id)
        assert acct.coordinators == []
        # Hippo target nulled; string twin preserved.
        event = await HippoEvent.find_one(HippoEvent.hippo_id == 99)
        assert event.target_user is None
        assert event.target_username == 'deluser'

        hist = await History.find_one(History.op == 'delete_user')
        assert hist is not None
        assert hist.changes['reason'] == 'left the university'
        assert hist.changes['storages'] == 1
        assert hist.changes['personal_group'] == 1

    async def test_unknown_user_errors(self, beanie_client):
        with pytest.raises(ValueError, match='does not exist'):
            await DeleteUser.run(
                beanie_client, None, name='ghost', reason='r',
            )


class TestDeleteGroupOp:

    async def test_slurm_and_sticky_cascade(self, beanie_client):
        from cheeto.models.slurm import (
            SlurmAccount,
            SlurmAssociation,
            SlurmPartition,
            SlurmQOS,
        )

        site = await _seed_slurm_site(with_default=True)
        await DeleteGroup.run(
            beanie_client, None, name='sllab', reason='lab dissolved',
        )
        assert await Group.find_one(Group.name == 'sllab') is None
        assert await GroupMembership.find_all().count() == 0
        assert await SlurmAccount.find_all().count() == 0
        assert await SlurmAssociation.find_all().count() == 0
        # QOS and partition are site-owned — they survive.
        assert await SlurmQOS.find_all().count() == 1
        assert await SlurmPartition.find_all().count() == 1
        # Sticky/default refs cleared, validator satisfied.
        fetched = await Site.find_one(Site.name == 'slsite')
        assert fetched.slurm.sticky == []
        assert fetched.slurm.default_account is None
        # Member users survive.
        assert await User.find_one(User.name == 'sl_alice') is not None

        hist = await History.find_one(History.op == 'delete_group')
        assert hist.changes['reason'] == 'lab dissolved'
        assert hist.changes['slurm_accounts'] == 1

    async def test_storage_gate(self, beanie_client):
        site = Site(name='gdelsite', fqdn='gdel.test')
        await site.insert()
        owner = User(
            name='gdelowner', email='o@test.com', uid=77200, gid=77200,
            fullname='Owner', home_directory='/home/gdelowner',
        )
        await owner.insert()
        lab = Group(name='gdellab', gid=77201)
        await lab.insert()
        volume = await _seed_volume(site, name='group/gdellab')
        await Storage(
            name='gdellab', site=site, category='group',
            owner=owner, group=lab, volume=volume, subpath='',
        ).insert()

        with pytest.raises(ValueError, match='storage records'):
            await DeleteGroup.run(
                beanie_client, None, name='gdellab', reason='r',
            )
        await DeleteGroup.run(
            beanie_client, None, name='gdellab', reason='r',
            cascade_storage=True,
        )
        assert await Group.find_one(Group.name == 'gdellab') is None
        assert await Storage.find_all().count() == 0
        assert await StorageVolume.find_all().count() == 0
        # The owner user is untouched.
        assert await User.find_one(User.name == 'gdelowner') is not None

    async def test_refusals(self, beanie_client):
        await Group(name='persg', gid=77300, type='user').insert()
        with pytest.raises(ValueError, match='personal group'):
            await DeleteGroup.run(
                beanie_client, None, name='persg', reason='r',
            )
        # Seeded access/status groups are protected.
        with pytest.raises(ValueError, match='access/status'):
            await DeleteGroup.run(
                beanie_client, None, name='active-users', reason='r',
            )
        with pytest.raises(ValueError, match='access/status/type'):
            await DeleteGroup.run(
                beanie_client, None, name='normal-users', reason='r',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await DeleteGroup.run(
                beanie_client, None, name='nonesuch', reason='r',
            )


class TestClearUserExpiry:

    async def _seed(self, beanie_client):
        user = User(
            name='expuser', email='e@test.com', uid=77400, gid=77400,
            fullname='Exp User', home_directory='/home/expuser',
            expires_at=datetime.datetime(2020, 1, 1),
        )
        await user.insert()
        return user

    async def test_clears_global_expiry(self, beanie_client):
        await self._seed(beanie_client)
        await ClearUserExpiry.run(beanie_client, None, name='expuser')
        fetched = await User.find_one(User.name == 'expuser')
        assert fetched.expires_at is None

        hist = await History.find_one(History.op == 'clear_user_expiry')
        assert hist.changes['cleared_from'] == '2020-01-01T00:00:00'
        assert hist.changes['site'] is None

    async def test_clears_site_expiry_only(self, beanie_client):
        user = await self._seed(beanie_client)
        site = Site(name='expsite', fqdn='exp.test')
        await site.insert()
        await UserSiteInfo(
            user=user, site=site,
            expires_at=datetime.datetime(2021, 6, 1),
        ).insert()

        await ClearUserExpiry.run(
            beanie_client, None, name='expuser', site='expsite',
        )
        usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == user.id)
        assert usi.expires_at is None
        fetched = await User.find_one(User.name == 'expuser')
        assert fetched.expires_at == datetime.datetime(2020, 1, 1)

    async def test_noop_when_unset(self, beanie_client):
        user = await self._seed(beanie_client)
        user.expires_at = None
        await user.save()
        await ClearUserExpiry.run(beanie_client, None, name='expuser')
        hist = await History.find_one(History.op == 'clear_user_expiry')
        assert hist.changes['cleared_from'] is None

    async def test_errors(self, beanie_client):
        with pytest.raises(ValueError, match='does not exist'):
            await ClearUserExpiry.run(beanie_client, None, name='ghost')
        await self._seed(beanie_client)
        with pytest.raises(ValueError, match='does not exist'):
            await ClearUserExpiry.run(
                beanie_client, None, name='expuser', site='nope',
            )


class TestFindGroups:

    async def _seed(self, beanie_client):
        from cheeto.models.base import DocRef

        site_a = Site(name='fga', fqdn='fga.test')
        site_b = Site(name='fgb', fqdn='fgb.test')
        alice = User(
            name='fg_alice', email='fa@test.com', uid=78001, gid=78001,
            fullname='FG Alice', home_directory='/home/fg_alice',
        )
        await alice.insert()

        lab_a = Group(name='fg_lab_a', gid=78100)
        lab_b = Group(name='fg_lab_b', gid=78101)
        sticky = Group(name='fg_sticky', gid=78102)
        sysg = Group(name='fg_sys', gid=78103, type='system')
        personal = Group(name='fg_alice', gid=78001, type='user')
        for g in (lab_a, lab_b, sticky, sysg, personal):
            await g.insert()

        site_a.group.sticky.append(sticky.id)
        await site_a.insert()
        await site_b.insert()

        # Presence records (production attach paths ensure these).
        await GroupSiteInfo(group=lab_a, site=site_a).insert()
        await GroupSiteInfo(group=sticky, site=site_a).insert()
        await GroupSiteInfo(group=lab_b, site=site_b).insert()

        await GroupMembership(
            user=alice, group=lab_a, site=site_a, roles=['member'],
        ).insert()
        await GroupMembership(
            user=alice, group=lab_b, site=site_b, roles=['member'],
        ).insert()
        return alice

    async def test_default_hides_infra_and_personal(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        names = [g.name for g in await find_groups()]
        assert names == ['fg_lab_a', 'fg_lab_b', 'fg_sticky', 'fg_sys']

        all_names = {g.name for g in await find_groups(include_hidden=True)}
        assert 'fg_alice' in all_names            # personal group
        assert 'active-users' in all_names        # seeded status group
        assert 'normal-users' in all_names        # seeded type group

    async def test_type_filter_reveals_hidden_types(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        assert [g.name for g in await find_groups(type='user')] == ['fg_alice']
        access = await find_groups(type='access')
        assert {g.name for g in access} >= {'login-ssh-users'}
        assert [g.name for g in await find_groups(type='system')] == ['fg_sys']
        usertype = await find_groups(type='usertype')
        assert {g.name for g in usertype} == {
            'normal-users', 'admin-users', 'system-users', 'class-users',
            'shared-users',
        }

    async def test_site_filter_includes_sticky(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        names = [g.name for g in await find_groups(site='fga')]
        assert names == ['fg_lab_a', 'fg_sticky']

    async def test_site_filter_is_gsi_authoritative(self, beanie_client):
        # Presence = GroupSiteInfo, not membership edges: an edge to a
        # detached group doesn't list it, and a GSI with no edges does.
        from cheeto.queries import find_groups
        alice = await self._seed(beanie_client)
        site_a = await Site.find_one(Site.name == 'fga')

        detached = Group(name='fg_detached', gid=78104)
        await detached.insert()
        await GroupMembership(
            user=alice, group=detached, site=site_a, roles=['member'],
        ).insert()  # edge but no presence record

        empty = Group(name='fg_empty', gid=78105)
        await empty.insert()
        await GroupSiteInfo(group=empty, site=site_a).insert()

        names = [g.name for g in await find_groups(site='fga')]
        assert names == ['fg_empty', 'fg_lab_a', 'fg_sticky']

    async def test_user_filter_and_site_narrowing(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        names = [g.name for g in await find_groups(user='fg_alice')]
        assert names == ['fg_lab_a', 'fg_lab_b']
        narrowed = [
            g.name for g in await find_groups(user='fg_alice', site='fgb')
        ]
        assert narrowed == ['fg_lab_b']

    async def test_operator_or_unions(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        # system groups OR alice's groups — clean union, no site coupling.
        names = [
            g.name for g in await find_groups(
                type='system', user='fg_alice', operator='OR',
            )
        ]
        assert names == ['fg_lab_a', 'fg_lab_b', 'fg_sys']

    async def test_site_narrows_user_filter_even_under_or(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        # Mirrors find_users: a site filter also scopes the user filter's
        # membership edges, so alice's fgb-only group is excluded.
        names = [
            g.name for g in await find_groups(
                site='fga', user='fg_alice', operator='OR',
            )
        ]
        assert names == ['fg_lab_a', 'fg_sticky']

    async def test_no_match_and_bad_operator(self, beanie_client):
        from cheeto.queries import find_groups
        await self._seed(beanie_client)
        assert await find_groups(user='nonesuch') == []
        with pytest.raises(ValueError, match='AND or OR'):
            await find_groups(operator='XOR')


class TestGroupSiteInfoModel:

    async def _seed(self):
        site = Site(name='gsisite', fqdn='gsi.test')
        await site.insert()
        group = Group(name='gsigrp', gid=79000)
        await group.insert()
        return group, site

    async def test_unique_group_site(self, beanie_client):
        from pymongo.errors import DuplicateKeyError
        group, site = await self._seed()
        await GroupSiteInfo(group=group, site=site).insert()
        with pytest.raises(DuplicateKeyError):
            await GroupSiteInfo(group=group, site=site).insert()

    async def test_insert_and_delete_touch_group_only(self, beanie_client):
        group, site = await self._seed()
        user = User(
            name='gsiuser', email='gsi@x.test', uid=79001, gid=79001,
            fullname='GSI User', home_directory='/home/gsiuser',
        )
        await user.insert()
        g_before = (await Group.get(group.id)).ldap.modified_at
        u_before = (await User.get(user.id)).ldap.modified_at

        gsi = GroupSiteInfo(group=group, site=site)
        await gsi.insert()
        g_after = (await Group.get(group.id)).ldap.modified_at
        assert g_after > g_before
        assert (await User.get(user.id)).ldap.modified_at == u_before

        await gsi.delete()
        assert (await Group.get(group.id)).ldap.modified_at > g_after


class TestEnsureGroupSite:

    async def test_idempotent(self, beanie_client):
        from cheeto.operations import ensure_group_site
        site = Site(name='egs', fqdn='egs.test')
        await site.insert()
        group = Group(name='egsgrp', gid=79010)
        await group.insert()

        first = await ensure_group_site(group, site, None)
        second = await ensure_group_site(group, site, None)
        assert first.id == second.id
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
        ).count() == 1


class TestAddRemoveSiteGroupOps:

    async def _seed(self):
        site = Site(name='asg', fqdn='asg.test')
        await site.insert()
        group = Group(name='asggrp', gid=79020)
        await group.insert()
        return group, site

    async def test_add_creates_presence(self, beanie_client):
        from cheeto.operations import AddSiteGroup
        group, site = await self._seed()
        await AddSiteGroup.run(
            beanie_client, None, group_name='asggrp', site_name='asg',
        )
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count() == 1
        hist = await History.find_one(History.op == 'add_site_group')
        assert hist.changes == {'group': 'asggrp', 'site': 'asg'}

    async def test_add_refusals(self, beanie_client):
        from cheeto.operations import AddSiteGroup
        group, site = await self._seed()
        await Group(name='asg_personal', gid=79021, type='user').insert()

        with pytest.raises(ValueError, match='access/status/type group'):
            await AddSiteGroup.run(
                beanie_client, None,
                group_name='active-users', site_name='asg',
            )
        with pytest.raises(ValueError, match='personal group'):
            await AddSiteGroup.run(
                beanie_client, None,
                group_name='asg_personal', site_name='asg',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await AddSiteGroup.run(
                beanie_client, None, group_name='ghost', site_name='asg',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await AddSiteGroup.run(
                beanie_client, None, group_name='asggrp', site_name='ghost',
            )

        await AddSiteGroup.run(
            beanie_client, None, group_name='asggrp', site_name='asg',
        )
        with pytest.raises(ValueError, match='already on site'):
            await AddSiteGroup.run(
                beanie_client, None, group_name='asggrp', site_name='asg',
            )

    async def test_remove_clean_and_not_on_site(self, beanie_client):
        from cheeto.operations import AddSiteGroup, RemoveSiteGroup
        group, site = await self._seed()
        with pytest.raises(ValueError, match='not on site'):
            await RemoveSiteGroup.run(
                beanie_client, None, group_name='asggrp', site_name='asg',
            )
        await AddSiteGroup.run(
            beanie_client, None, group_name='asggrp', site_name='asg',
        )
        await RemoveSiteGroup.run(
            beanie_client, None, group_name='asggrp', site_name='asg',
        )
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
        ).count() == 0

    async def test_remove_edges_need_force(self, beanie_client):
        from cheeto.operations import RemoveSiteGroup
        group, site = await self._seed()
        user = User(
            name='asguser', email='asg@x.test', uid=79022, gid=79022,
            fullname='ASG User', home_directory='/home/asguser',
        )
        await user.insert()
        # AddGroupMember creates the edge AND the presence record.
        await AddGroupMember.run(
            beanie_client, None,
            group_name='asggrp', user_name='asguser', site_name='asg',
        )

        with pytest.raises(ValueError, match='membership edge'):
            await RemoveSiteGroup.run(
                beanie_client, None, group_name='asggrp', site_name='asg',
            )
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
        ).count() == 1

        result = await RemoveSiteGroup.run(
            beanie_client, None,
            group_name='asggrp', site_name='asg', force=True,
        )
        assert result == {'memberships_deleted': 1}
        assert await GroupMembership.find(
            GroupMembership.group.id == group.id,
        ).count() == 0
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
        ).count() == 0

    async def test_remove_blockers_beat_force(self, beanie_client):
        from cheeto.operations import AddSiteGroup, RemoveSiteGroup
        group, site = await self._seed()
        await AddSiteGroup.run(
            beanie_client, None, group_name='asggrp', site_name='asg',
        )

        # Slurm account blocks even with force.
        account = SlurmAccount(group=group, site=site)
        await account.insert()
        with pytest.raises(ValueError, match='Slurm account'):
            await RemoveSiteGroup.run(
                beanie_client, None,
                group_name='asggrp', site_name='asg', force=True,
            )
        await account.delete()

        # Storage blocks even with force.
        owner = User(
            name='asgowner', email='asgo@x.test', uid=79023, gid=79023,
            fullname='ASG Owner', home_directory='/home/asgowner',
        )
        await owner.insert()
        volume = await _seed_volume(site, name='asgvol')
        storage = Storage(
            name='asgstor', site=site, category='group',
            owner=owner, group=group, volume=volume,
        )
        await storage.insert()
        with pytest.raises(ValueError, match='storage records'):
            await RemoveSiteGroup.run(
                beanie_client, None,
                group_name='asggrp', site_name='asg', force=True,
            )
        await storage.delete()

        # Sticky reference blocks even with force.
        site = await Site.find_one(Site.name == 'asg')
        site.group.sticky = [group.id]
        await site.save()
        with pytest.raises(ValueError, match='sticky-group'):
            await RemoveSiteGroup.run(
                beanie_client, None,
                group_name='asggrp', site_name='asg', force=True,
            )

        # Blocked removals never dropped the presence record.
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
        ).count() == 1


class TestGroupSiteEnsureOnAttach:
    """Every attach path materializes a GroupSiteInfo via ensure_group_site."""

    async def _presence_count(self, group, site) -> int:
        return await GroupSiteInfo.find(
            GroupSiteInfo.group.id == group.id,
            GroupSiteInfo.site.id == site.id,
        ).count()

    @pytest.mark.parametrize('opcls', [
        AddGroupMember, AddGroupSponsor, AddGroupSudoer, AddGroupSlurmer,
    ])
    async def test_role_add_ensures_presence(self, beanie_client, opcls):
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        group = Group(name='gsatgrp', gid=79100)
        await group.insert()
        user = User(
            name='gsatu', email='gsat@x.test', uid=79101, gid=79101,
            fullname='GSAT User', home_directory='/home/gsatu',
        )
        await user.insert()

        await opcls.run(
            beanie_client, None,
            group_name='gsatgrp', user_name='gsatu', site_name='gsat',
        )
        assert await self._presence_count(group, site) == 1

    async def test_create_group_from_sponsor(self, beanie_client):
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        sponsor = User(
            name='gsatpi', email='pi@x.test', uid=79102, gid=79102,
            fullname='GSAT PI', home_directory='/home/gsatpi',
        )
        await sponsor.insert()

        group = await CreateGroupFromSponsor.run(
            beanie_client, None, sponsor_name='gsatpi', site_name='gsat',
        )
        assert await self._presence_count(group, site) == 1

    async def test_add_sticky_group_heals(self, beanie_client):
        from cheeto.operations import AddStickyGroup
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        group = Group(name='gsatgrp', gid=79100)
        await group.insert()

        await AddStickyGroup.run(
            beanie_client, None, sitename='gsat', groupname='gsatgrp',
        )
        assert await self._presence_count(group, site) == 1

        # Re-running the (idempotent) sticky add heals a lost record.
        gsi = await GroupSiteInfo.find_one(GroupSiteInfo.group.id == group.id)
        await gsi.delete()
        await AddStickyGroup.run(
            beanie_client, None, sitename='gsat', groupname='gsatgrp',
        )
        assert await self._presence_count(group, site) == 1

    async def test_create_slurm_account(self, beanie_client):
        from cheeto.operations import CreateSlurmAccount
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        group = Group(name='gsatgrp', gid=79100)
        await group.insert()

        await CreateSlurmAccount.run(
            beanie_client, None, site_name='gsat', group_name='gsatgrp',
        )
        assert await self._presence_count(group, site) == 1

    async def test_provision_allocation_autocreates(self, beanie_client):
        site = await _seed_slurm_site()
        group = Group(name='provgrp', gid=72100)
        await group.insert()

        await ProvisionSlurmAllocation.run(
            beanie_client, None,
            site_name='slsite', account_group_name='provgrp',
            partition_name='hi',
        )
        assert await self._presence_count(group, site) == 1

    async def test_group_storage(self, beanie_client):
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        await _seed_volume(site, name='groups', host_path='/nas/groups')
        await AutomountMap(name='group', site=site, prefix='/group').insert()
        group = Group(name='gsatgrp', gid=79100)
        await group.insert()
        owner = User(
            name='gsatown', email='own@x.test', uid=79103, gid=79103,
            fullname='GSAT Owner', home_directory='/home/gsatown',
        )
        await owner.insert()

        await CreateGroupStorage.run(
            beanie_client, None,
            group_name='gsatgrp', site_name='gsat',
            quota='1T', parent_volume='groups', owner_name='gsatown',
        )
        assert await self._presence_count(group, site) == 1

    async def test_home_storage_personal_group(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name='gsat', fqdn='gsat.test')
        await site.insert()
        await _seed_volume(site, name='home', host_path='/nas/home')
        await AutomountMap(name='home', site=site, prefix='/home').insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='gsat',
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        await CreateUser.run(
            beanie_client, None,
            name='gsathome', email='home@x.test', uid=79104,
            fullname='GSAT Home',
        )

        await CreateHomeStorage.run(
            beanie_client, None, user_name='gsathome', site_name='gsat',
        )
        personal = await Group.find_one(
            Group.name == 'gsathome', Group.type == 'user',
        )
        assert await self._presence_count(personal, site) == 1


class TestRemoveSiteUserGSI:

    async def test_kept_while_home_storage_remains(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        site = Site(name='rsg', fqdn='rsg.test')
        await site.insert()
        await _seed_volume(site, name='home', host_path='/nas/home')
        await AutomountMap(name='home', site=site, prefix='/home').insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='rsg',
            home_volume='home', home_quota='20G', home_automount_map='home',
        )
        await CreateUser.run(
            beanie_client, None,
            name='rsguser', email='rsg@x.test', uid=79110,
            fullname='RSG User',
        )
        await AddSiteUser.run(
            beanie_client, None, user_name='rsguser', site_name='rsg',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='rsguser', site_name='rsg',
        )
        personal = await Group.find_one(
            Group.name == 'rsguser', Group.type == 'user',
        )

        await RemoveSiteUser.run(
            beanie_client, None, user_name='rsguser', site_name='rsg',
        )
        # USI gone, but presence kept: the home storage still references
        # the personal group at the site.
        assert await UserSiteInfo.find_all().count() == 0
        assert await GroupSiteInfo.find(
            GroupSiteInfo.group.id == personal.id,
        ).count() == 1
        hist = await History.find_one(History.op == 'remove_site_user')
        assert hist.changes['kept_group_site'] is True


class TestBackfillGroupSiteInfo:

    async def _seed(self, beanie_client):
        site_a = Site(name='bf_a', fqdn='bfa.test')
        site_b = Site(name='bf_b', fqdn='bfb.test')
        await site_a.insert()
        await site_b.insert()

        member = User(
            name='bf_member', email='bfm@x.test', uid=79200, gid=79200,
            fullname='BF Member', home_directory='/home/bf_member',
        )
        await member.insert()
        await UserSiteInfo(user=member, site=site_a).insert()
        # ...and their personal group (imputed via USI presence).
        await Group(name='bf_member', gid=79200, type='user').insert()

        lab = Group(name='bf_lab', gid=79201)
        await lab.insert()
        await GroupMembership(
            user=member, group=lab, site=site_a, roles=['member'],
        ).insert()

        sticky = Group(name='bf_sticky', gid=79202)
        await sticky.insert()
        site_a.group.sticky = [sticky.id]
        await site_a.save()

        slurm_grp = Group(name='bf_slurm', gid=79203)
        await slurm_grp.insert()
        await SlurmAccount(group=slurm_grp, site=site_a).insert()

        stor_grp = Group(name='bf_storgrp', gid=79204)
        await stor_grp.insert()
        volume = await _seed_volume(site_a, name='bfvol')
        await Storage(
            name='bf_stor', site=site_a, category='group',
            owner=member, group=stor_grp, volume=volume,
        ).insert()

        # Explicit-only presence: no imputed source.
        extra = Group(name='bf_extra', gid=79205)
        await extra.insert()
        await GroupSiteInfo(group=extra, site=site_a).insert()

    async def test_dry_run_reports_without_writing(self, beanie_client):
        from cheeto.operations import BackfillGroupSiteInfo
        await self._seed(beanie_client)

        report = await BackfillGroupSiteInfo.run(
            beanie_client, None, dry_run=True,
        )
        assert report['bf_a']['created'] == [
            'bf_lab', 'bf_member', 'bf_slurm', 'bf_sticky', 'bf_storgrp',
        ]
        assert report['bf_a']['existing'] == 1
        assert report['bf_a']['extras'] == ['bf_extra']
        assert report['bf_b']['created'] == []
        # Nothing written: only the pre-existing explicit record remains.
        assert await GroupSiteInfo.find_all().count() == 1

    async def test_apply_then_idempotent_rerun(self, beanie_client):
        from cheeto.operations import BackfillGroupSiteInfo
        await self._seed(beanie_client)

        report = await BackfillGroupSiteInfo.run(beanie_client, None)
        assert len(report['bf_a']['created']) == 5
        assert await GroupSiteInfo.find_all().count() == 6

        hist = await History.find_one(
            History.op == 'backfill_group_site_info',
        )
        assert hist.changes['sites']['bf_a'] == {
            'created': 5, 'existing': 1, 'extras': 1,
        }

        rerun = await BackfillGroupSiteInfo.run(beanie_client, None)
        assert rerun['bf_a']['created'] == []
        assert rerun['bf_a']['existing'] == 6
        assert rerun['bf_a']['extras'] == ['bf_extra']
        assert await GroupSiteInfo.find_all().count() == 6

    async def test_site_scoping(self, beanie_client):
        from cheeto.operations import BackfillGroupSiteInfo
        await self._seed(beanie_client)

        report = await BackfillGroupSiteInfo.run(
            beanie_client, None, site_name='bf_b',
        )
        assert set(report) == {'bf_b'}
        # bf_a untouched (still just the explicit record).
        assert await GroupSiteInfo.find_all().count() == 1

        with pytest.raises(ValueError, match='does not exist'):
            await BackfillGroupSiteInfo.run(
                beanie_client, None, site_name='ghost',
            )


class _FakePruneLDAP:
    """Just enough surface for PruneSiteLDAP's groups phase."""

    def __init__(self, groupnames):
        self._groups = list(groupnames)
        self.deleted_groups: list[str] = []

    async def list_groups(self):
        from types import SimpleNamespace
        return [SimpleNamespace(groupname=g) for g in self._groups]

    async def delete_group(self, groupname: str) -> None:
        self.deleted_groups.append(groupname)


class TestPruneSiteLDAPGroups:

    async def test_detached_pruned_present_and_special_kept(
        self, beanie_client,
    ):
        from cheeto.operations import PruneSiteLDAP
        site = Site(name='prsite', fqdn='pr.test')
        await site.insert()
        keep = Group(name='pr_keep', gid=79300)
        await keep.insert()
        await GroupSiteInfo(group=keep, site=site).insert()

        ldap = _FakePruneLDAP(
            ['pr_keep', 'pr_goner', 'active-users', 'normal-users'],
        )
        plan = await PruneSiteLDAP.run(
            beanie_client, None,
            sitename='prsite', ldap=ldap, scope=['groups'], dry_run=True,
        )
        assert plan['groups'] == ['pr_goner']

    async def test_negative_max_deletions_disables_cap(self, beanie_client):
        """-1 (what the daemon config passes through) means no cap. The cap
        is checked before the dry-run return, so a bare `1 > -1` would
        abort here."""
        from cheeto.operations import PruneSiteLDAP
        site = Site(name='prsite', fqdn='pr.test')
        await site.insert()
        keep = Group(name='pr_keep', gid=79300)
        await keep.insert()
        await GroupSiteInfo(group=keep, site=site).insert()

        ldap = _FakePruneLDAP(['pr_keep', 'pr_goner'])
        plan = await PruneSiteLDAP.run(
            beanie_client, None,
            sitename='prsite', ldap=ldap, scope=['groups'],
            max_deletions=-1, dry_run=True,
        )
        assert plan['groups'] == ['pr_goner']

    async def test_ignored_group_kept(self, beanie_client):
        from cheeto.operations import PruneSiteLDAP
        site = Site(name='prsite', fqdn='pr.test')
        await site.insert()
        keep = Group(name='pr_keep', gid=79300)
        await keep.insert()
        await GroupSiteInfo(group=keep, site=site).insert()
        ignored = Group(name='pr_ignored', gid=79301)
        ignored.ldap.ignore = True
        await ignored.insert()

        ldap = _FakePruneLDAP(['pr_keep', 'pr_ignored'])
        plan = await PruneSiteLDAP.run(
            beanie_client, None,
            sitename='prsite', ldap=ldap, scope=['groups'], dry_run=True,
        )
        assert plan['groups'] == []

    async def test_aborts_when_backfill_missing(self, beanie_client):
        from cheeto.ldap_async import LDAPPruneAborted
        from cheeto.operations import PruneSiteLDAP
        site = Site(name='prsite', fqdn='pr.test')
        await site.insert()
        user = User(
            name='pruser', email='pr@x.test', uid=79302, gid=79302,
            fullname='PR User', home_directory='/home/pruser',
        )
        await user.insert()
        group = Group(name='pr_lab', gid=79303)
        await group.insert()
        # Membership edges but zero presence records: the backfill hasn't
        # run — pruning would plan a site-wide wipe.
        await GroupMembership(
            user=user, group=group, site=site, roles=['member'],
        ).insert()

        ldap = _FakePruneLDAP(['pr_lab'])
        with pytest.raises(LDAPPruneAborted, match='backfill-sites'):
            await PruneSiteLDAP.run(
                beanie_client, None,
                sitename='prsite', ldap=ldap, scope=['groups'],
                dry_run=True,
            )


class TestSeedTypeGroups:
    """SeedTypeGroups seeds one TypeGroup per user type. The fixtures already
    seed them, so each test starts by removing the seeded TypeGroups."""

    async def test_seeds_after_access_status_without_gid_collision(
        self, beanie_client,
    ):
        from cheeto.models.group import TypeGroup
        from cheeto.operations import SeedTypeGroups
        await TypeGroup.find_all().delete()

        # Access/status groups hold 6000-6009; the seed must skip them
        # (regression: a non-polymorphic gid scan missed subclass gids).
        result = await SeedTypeGroups.run(beanie_client, None, gid_start=6000)

        assert result == {
            'normal-users': 'created',
            'admin-users': 'created',
            'system-users': 'created',
            'class-users': 'created',
            'shared-users': 'created',
        }
        records = await TypeGroup.find_all().sort('+gid').to_list()
        assert [(g.user_type, g.name, g.gid, g.type) for g in records] == [
            ('user', 'normal-users', 6010, 'usertype'),
            ('admin', 'admin-users', 6011, 'usertype'),
            ('system', 'system-users', 6012, 'usertype'),
            ('class', 'class-users', 6013, 'usertype'),
            ('shared', 'shared-users', 6014, 'usertype'),
        ]

    async def test_idempotent(self, beanie_client):
        from cheeto.models.group import TypeGroup
        from cheeto.operations import SeedTypeGroups
        result = await SeedTypeGroups.run(beanie_client, None, gid_start=6000)
        assert set(result.values()) == {'already_exists'}
        assert await TypeGroup.find_all().count() == 5

    async def test_type_is_enforced_and_user_type_validated(
        self, beanie_client,
    ):
        from pydantic import ValidationError
        from cheeto.models.group import TypeGroup
        g = TypeGroup(name='x-users', gid=1, user_type='user')
        assert g.type == 'usertype'
        with pytest.raises(ValidationError, match='Invalid user type'):
            TypeGroup(name='y-users', gid=2, user_type='nonesuch')


class _FakeBootstrapLDAP:

    def __init__(self):
        self.special: list[tuple[str, int]] = []

    async def ensure_site_tree(self) -> dict[str, str]:
        return {'site_ou': 'created'}

    async def ensure_special_groups(self, records) -> dict[str, str]:
        self.special = [(r.groupname, r.gid) for r in records]
        return {r.groupname: 'created' for r in records}


class TestBootstrapLDAPSite:

    async def test_creates_access_status_and_type_groups(
        self, beanie_client,
    ):
        from cheeto.operations import BootstrapLDAPSite
        ldap = _FakeBootstrapLDAP()
        await BootstrapLDAPSite.run(
            beanie_client, None, sitename='bsite', ldap=ldap,
        )
        names = {name for name, _ in ldap.special}
        assert names == await _special_group_names()
        assert {'normal-users', 'class-users', 'active-users',
                'sudo-users'} <= names


class TestGroupSiteCascades:

    async def test_delete_group_removes_presence(self, beanie_client):
        from cheeto.operations import AddSiteGroup, DeleteGroup
        await CreateSite.run(beanie_client, None, name='cs_a', fqdn='a.test')
        await CreateSite.run(beanie_client, None, name='cs_b', fqdn='b.test')
        group = await CreateGroup.run(
            beanie_client, None, name='cs_grp', gid=79400,
        )
        for sitename in ('cs_a', 'cs_b'):
            await AddSiteGroup.run(
                beanie_client, None, group_name='cs_grp', site_name=sitename,
            )
        assert await GroupSiteInfo.find_all().count() == 2

        result = await DeleteGroup.run(
            beanie_client, None, name='cs_grp', reason='testing',
        )
        assert result['group_site_infos'] == 2
        assert await GroupSiteInfo.find_all().count() == 0

    async def test_delete_user_removes_personal_presence(self, beanie_client):
        from cheeto.operations import DeleteUser
        await CreateUser.run(
            beanie_client, None,
            name='cs_user', email='cs@x.test', uid=79401,
            fullname='CS User',
        )
        await CreateSite.run(beanie_client, None, name='cs_a', fqdn='a.test')
        await CreateSite.run(beanie_client, None, name='cs_b', fqdn='b.test')
        for sitename in ('cs_a', 'cs_b'):
            await AddSiteUser.run(
                beanie_client, None, user_name='cs_user', site_name=sitename,
            )
        assert await GroupSiteInfo.find_all().count() == 2

        result = await DeleteUser.run(
            beanie_client, None, name='cs_user', reason='testing',
        )
        assert result['group_site_infos'] == 2
        assert await GroupSiteInfo.find_all().count() == 0


# ---------------------------------------------------------------------------
# Storage hosts, storage defaults, and export precedence
# ---------------------------------------------------------------------------


def _bare_volume(site, name='v', host='h', host_path='/h/v', **kwargs):
    """Unsaved StorageVolume for pure-function tests."""
    return StorageVolume(
        name=name, site=site, backend='zfs', zfs=ZFSConfig(),
        host=host, host_path=host_path, **kwargs,
    )


class TestStorageDefaultsModel:
    """`StorageDefaults` (shared by SiteStorageSettings and StorageHost):
    template validation/rendering, hostname rules, StorageHost identity and
    the beanie polymorphism traps."""

    def test_template_validation(self):
        from cheeto.models.storage_defaults import validate_zfs_path_template
        assert validate_zfs_path_template('/{host}/home/{name}') == '/{host}/home/{name}'
        assert validate_zfs_path_template('/export/{site}/{name}')
        for bad, match in (
            ('relative/{name}', 'absolute'),
            ('/{host}/{}', 'positional'),
            ('/{host}/{0}', 'positional'),
            ('/{host}/{name:>10}', 'format spec'),
            ('/{host}/{name!r}', 'format spec'),
            ('/{host}/{category}/{name}', 'unknown field'),
            ('/{host.fqdn}/{name}', 'unknown field'),
            ('/{host', 'ZFS path template'),
        ):
            with pytest.raises(ValueError, match=match):
                validate_zfs_path_template(bad)

    def test_render_host_path(self):
        from cheeto.models.storage_defaults import render_host_path
        assert render_host_path(
            '/{host}/share/{name}/', host='nas-4-1', name='lab', site='farm',
        ) == '/nas-4-1/share/lab'
        assert render_host_path(
            '/export/{site}/{name}', host='x', name='u', site='farm',
        ) == '/export/farm/u'

    def test_storage_defaults_category_keys(self):
        from cheeto.models.storage_defaults import StorageDefaults
        ok = StorageDefaults(zfs_path_templates={'home': '/{host}/home/{name}'})
        assert ok.zfs_path_templates == {'home': '/{host}/home/{name}'}
        with pytest.raises(ValueError, match='category'):
            StorageDefaults(zfs_path_templates={'scratch': '/x/{name}'})
        with pytest.raises(ValueError, match='unknown field'):
            StorageDefaults(zfs_path_templates={'home': '/x/{user}'})

    async def test_site_storage_settings_round_trip_and_hook(self, beanie_client):
        site = Site(name='sd_site', fqdn='sd.test')
        await site.insert()
        site.storage.nfs_export = NFSExportConfig(
            export_options='rw', export_ranges=['10.0.0.0/8'],
        )
        site.storage.zfs_path_templates = {'group': '/{host}/{name}'}
        await site.save()
        fetched = await Site.find_one(Site.name == 'sd_site')
        assert fetched.storage.nfs_export.export_ranges == ['10.0.0.0/8']
        assert fetched.storage.zfs_path_templates == {'group': '/{host}/{name}'}
        # in-place mutation hole is closed by Site.normalize_settings
        fetched.storage.zfs_path_templates['home'] = 'relative/{name}'
        with pytest.raises(ValueError, match='absolute'):
            await fetched.save()

    def test_hostname_validation(self):
        from cheeto.models.host import validate_hostname
        assert validate_hostname(' nas-4-1 ') == 'nas-4-1'
        assert validate_hostname('192.168.1.10') == '192.168.1.10'
        for bad in ('', '  ', 'nas 1', 'nas/1', 'nas:1'):
            with pytest.raises(ValueError):
                validate_hostname(bad)
        with pytest.raises(ValueError):
            StorageHost(hostname='nas:1', site=Site(name='x', fqdn='x'))

    async def test_storage_host_identity_per_site(self, beanie_client):
        from pymongo.errors import DuplicateKeyError
        a = Site(name='sh_a', fqdn='a.test')
        b = Site(name='sh_b', fqdn='b.test')
        await a.insert()
        await b.insert()
        # the same NAS serves two sites (live: nas-8-0 on farm + franklin)
        await _seed_storage_host(a, 'nas-8-0')
        await _seed_storage_host(b, 'nas-8-0')
        with pytest.raises(DuplicateKeyError):
            await StorageHost(hostname='nas-8-0', site=a).insert()

    async def test_host_root_hides_children_without_with_children(self, beanie_client):
        site = Site(name='sh_root', fqdn='r.test')
        await site.insert()
        await _seed_storage_host(site, 'flash')
        assert await Host.find(Host.site.id == site.id).count() == 0
        rows = await Host.find(Host.site.id == site.id, with_children=True).to_list()
        assert len(rows) == 1 and isinstance(rows[0], StorageHost)
        assert await StorageHost.find(StorageHost.site.id == site.id).count() == 1

    async def test_storage_host_template_hook(self, beanie_client):
        site = Site(name='sh_hook', fqdn='h.test')
        await site.insert()
        host = await _seed_storage_host(site, 'flash')
        host.zfs_path_templates['home'] = '/{bogus}/{name}'
        with pytest.raises(ValueError, match='unknown field'):
            await host.save()

    async def test_volume_host_link_checked_on_save_not_parse(self, beanie_client):
        from beanie.operators import Set
        site = Site(name='sh_link', fqdn='l.test')
        await site.insert()
        host = await _seed_storage_host(site, 'nas01')
        volume = await _seed_volume(site, host='nas01', storage_host=host)
        raw = await StorageVolume.get_pymongo_collection().find_one(
            {'_id': volume.id},
        )
        assert raw['storage_host'].collection == 'hosts'
        assert raw['storage_host'].id == host.id

        volume.host = 'nas02'
        with pytest.raises(ValueError, match='does not match'):
            await volume.save()

        # A drifted row (written around the hooks) must still parse, so the
        # drift can be seen and fixed.
        await StorageVolume.find(StorageVolume.id == volume.id).update_many(
            Set({StorageVolume.host: 'nas02'}),
        )
        fetched = await StorageVolume.find_one(
            StorageVolume.id == volume.id, fetch_links=True, nesting_depth=1,
        )
        assert fetched.host == 'nas02'
        assert fetched.storage_host.hostname == 'nas01'


class TestEffectiveNFSExport:
    """Per-field, most-specific-wins resolution with no range union."""

    def _tiers(self):
        site = Site(name='eff', fqdn='e.test')
        site.storage.nfs_export = NFSExportConfig(
            export_options='rw,sync', export_ranges=['10.0.0.0/8'],
        )
        host = StorageHost(
            hostname='h', site=site,
            nfs_export=NFSExportConfig(
                export_options='', export_ranges=['10.1.0.0/16'],
            ),
        )
        return site, host

    def test_per_field_precedence(self):
        from cheeto.queries import effective_nfs_export
        site, host = self._tiers()

        # host sets only ranges -> options fall through to the site
        cfg, levels = effective_nfs_export(
            volume=_bare_volume(site), host=host, site=site,
        )
        assert cfg.export_options == 'rw,sync'
        assert cfg.export_ranges == ['10.1.0.0/16']
        assert levels == {'export_options': 'site', 'export_ranges': 'host'}

        # a volume created with only --export-ranges keeps site options
        vol = _bare_volume(
            site, nfs_export=NFSExportConfig(export_ranges=['172.16.0.0/12']),
        )
        cfg, levels = effective_nfs_export(volume=vol, host=host, site=site)
        assert cfg.export_options == 'rw,sync'
        assert cfg.export_ranges == ['172.16.0.0/12']
        assert levels == {'export_options': 'site', 'export_ranges': 'volume'}

        # the storage tier (subdirectory export) wins over everything
        storage = Storage.model_construct(
            nfs_export=NFSExportConfig(export_options='ro', export_ranges=['1.1.1.1']),
        )
        cfg, levels = effective_nfs_export(
            volume=vol, host=host, site=site, storage=storage,
        )
        assert (cfg.export_options, cfg.export_ranges) == ('ro', ['1.1.1.1'])
        assert set(levels.values()) == {'storage'}

        # host/site default alone (what an unconfigured volume inherits)
        cfg, levels = effective_nfs_export(volume=None, host=host, site=site)
        assert levels == {'export_options': 'site', 'export_ranges': 'host'}

        # nothing anywhere
        bare = Site(name='bare', fqdn='b.test')
        cfg, levels = effective_nfs_export(
            volume=_bare_volume(bare), host=None, site=bare,
        )
        assert cfg is None
        assert levels == {'export_options': 'none', 'export_ranges': 'none'}

    def test_template_precedence(self):
        from cheeto.queries import effective_zfs_path_template
        site = Site(name='tp', fqdn='t.test')
        site.storage.zfs_path_templates = {
            'home': '/{host}/home/{name}', 'group': '/{host}/{name}',
        }
        host = StorageHost(
            hostname='h', site=site,
            zfs_path_templates={'home': '/flash/export/home/{name}'},
        )
        assert effective_zfs_path_template('home', host=host, site=site) == (
            '/flash/export/home/{name}', 'host',
        )
        assert effective_zfs_path_template('group', host=host, site=site) == (
            '/{host}/{name}', 'site',
        )
        assert effective_zfs_path_template('share', host=host, site=site) == (
            None, 'none',
        )
        assert effective_zfs_path_template('home', host=None, site=None) == (
            None, 'none',
        )


class TestStorageHostOps:

    async def _site(self, name):
        site = Site(name=name, fqdn=f'{name}.test')
        await site.insert()
        return site

    async def test_create_and_duplicate(self, beanie_client):
        from cheeto.operations import CreateStorageHost
        from cheeto.queries import find_storage_host
        site = await self._site('sho1')
        host = await CreateStorageHost.run(
            beanie_client, None, site_name='sho1', hostname='nas-1',
            export_options='rw,sync',
            export_ranges=['10.2.0.0/16', '10.1.0.0/16', '10.1.0.0/16'],
            zfs_path_templates={'home': '/{host}/home/{name}'},
        )
        assert host.nfs_export.export_options == 'rw,sync'
        # sorted + de-duplicated
        assert host.nfs_export.export_ranges == ['10.1.0.0/16', '10.2.0.0/16']
        assert host.zfs_path_templates == {'home': '/{host}/home/{name}'}
        assert (await find_storage_host(site, 'nas-1')).id == host.id

        with pytest.raises(ValueError, match='already exists'):
            await CreateStorageHost.run(
                beanie_client, None, site_name='sho1', hostname='nas-1',
            )
        with pytest.raises(ValueError, match='hostname'):
            await CreateStorageHost.run(
                beanie_client, None, site_name='sho1', hostname='bad host',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await CreateStorageHost.run(
                beanie_client, None, site_name='nope', hostname='x',
            )
        with pytest.raises(ValueError, match='unknown field'):
            await CreateStorageHost.run(
                beanie_client, None, site_name='sho1', hostname='nas-2',
                zfs_path_templates={'home': '/{user}'},
            )
        hist = await History.find_one(History.op == 'create_storage_host')
        assert hist.changes['hostname'] == 'nas-1'
        assert hist.changes['export_ranges'] == ['10.1.0.0/16', '10.2.0.0/16']

    async def test_edit_unset_semantics(self, beanie_client):
        from cheeto.operations import CreateStorageHost, EditStorageHost
        from cheeto.queries import find_storage_host
        site = await self._site('sho2')
        await CreateStorageHost.run(
            beanie_client, None, site_name='sho2', hostname='nas-1',
            export_options='rw,sync', export_ranges=['10.0.0.0/8'],
            zfs_path_templates={'home': '/{host}/home/{name}'},
        )

        # only ranges passed: options + templates untouched
        await EditStorageHost.run(
            beanie_client, None, site_name='sho2', hostname='nas-1',
            export_ranges=['192.168.0.0/16'],
        )
        h = await find_storage_host(site, 'nas-1')
        assert h.nfs_export.export_options == 'rw,sync'
        assert h.nfs_export.export_ranges == ['192.168.0.0/16']
        assert h.zfs_path_templates == {'home': '/{host}/home/{name}'}

        await EditStorageHost.run(
            beanie_client, None, site_name='sho2', hostname='nas-1',
            zfs_path_templates={'group': '/{host}/{name}'},
            clear_zfs_path_templates=['home'],
        )
        h = await find_storage_host(site, 'nas-1')
        assert h.zfs_path_templates == {'group': '/{host}/{name}'}
        assert h.nfs_export.export_ranges == ['192.168.0.0/16']

        await EditStorageHost.run(
            beanie_client, None, site_name='sho2', hostname='nas-1',
            clear_nfs_export=True,
        )
        h = await find_storage_host(site, 'nas-1')
        assert h.nfs_export is None

        # options alone re-creates the config with empty ranges
        await EditStorageHost.run(
            beanie_client, None, site_name='sho2', hostname='nas-1',
            export_options='ro',
        )
        h = await find_storage_host(site, 'nas-1')
        assert (h.nfs_export.export_options, h.nfs_export.export_ranges) == ('ro', [])

        with pytest.raises(ValueError, match='exclusive'):
            await EditStorageHost.run(
                beanie_client, None, site_name='sho2', hostname='nas-1',
                clear_nfs_export=True, export_options='rw',
            )
        with pytest.raises(ValueError, match='Nothing to edit'):
            await EditStorageHost.run(
                beanie_client, None, site_name='sho2', hostname='nas-1',
            )
        with pytest.raises(ValueError, match='unknown field'):
            await EditStorageHost.run(
                beanie_client, None, site_name='sho2', hostname='nas-1',
                zfs_path_templates={'home': '/{x}'},
            )
        with pytest.raises(ValueError, match='category'):
            await EditStorageHost.run(
                beanie_client, None, site_name='sho2', hostname='nas-1',
                clear_zfs_path_templates=['scratch'],
            )
        with pytest.raises(ValueError, match='does not exist'):
            await EditStorageHost.run(
                beanie_client, None, site_name='sho2', hostname='nas-9',
                export_options='rw',
            )

        # describe() lists only what was passed
        first = await History.find(
            History.op == 'edit_storage_host',
        ).sort('+timestamp').first_or_none()
        assert set(first.changes) == {'site', 'hostname', 'export_ranges'}

    async def test_delete_refused_while_referenced(self, beanie_client):
        from cheeto.operations import DeleteStorageHost
        from cheeto.queries import find_storage_host
        site = await self._site('sho3')
        await _seed_storage_host(site, 'nas-1')
        # an UNLINKED volume still counts: the refusal keys on the host string
        await _seed_volume(site, host='nas-1', host_path='/nas-1/v')
        with pytest.raises(ValueError, match='referenced by 1 volume'):
            await DeleteStorageHost.run(
                beanie_client, None, site_name='sho3', hostname='nas-1',
            )
        await StorageVolume.find_all().delete()
        await DeleteStorageHost.run(
            beanie_client, None, site_name='sho3', hostname='nas-1',
        )
        assert await find_storage_host(site, 'nas-1') is None
        with pytest.raises(ValueError, match='does not exist'):
            await DeleteStorageHost.run(
                beanie_client, None, site_name='sho3', hostname='nas-1',
            )


class TestSiteStorageDefaultsOp:
    """`SetSiteStorageDefaults` gained the site-tier export config and ZFS
    path templates, with UNSET semantics."""

    async def test_set_clear_and_resolve(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        from cheeto.queries import resolve_site_storage_settings
        site = Site(name='ssd', fqdn='ssd.test')
        await site.insert()
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='ssd',
            export_options='rw,sync', export_ranges=['127.0.1.1', '10.0.0.0/8'],
            zfs_path_templates={'home': '/{host}/home/{name}'},
        )
        site = await Site.find_one(Site.name == 'ssd')
        resolved = await resolve_site_storage_settings(site.storage)
        assert resolved['nfs_export'] == {
            'export_options': 'rw,sync',
            'export_ranges': ['10.0.0.0/8', '127.0.1.1'],
        }
        assert resolved['zfs_path_templates'] == {'home': '/{host}/home/{name}'}

        # UNSET: options + home template survive
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='ssd',
            export_ranges=['192.168.0.0/16'],
            zfs_path_templates={'group': '/{host}/{name}'},
        )
        site = await Site.find_one(Site.name == 'ssd')
        assert site.storage.nfs_export.export_options == 'rw,sync'
        assert site.storage.nfs_export.export_ranges == ['192.168.0.0/16']
        assert set(site.storage.zfs_path_templates) == {'home', 'group'}

        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='ssd',
            clear_nfs_export=True, clear_zfs_path_templates=['home'],
        )
        site = await Site.find_one(Site.name == 'ssd')
        assert site.storage.nfs_export is None
        assert site.storage.zfs_path_templates == {'group': '/{host}/{name}'}

        with pytest.raises(ValueError, match='exclusive'):
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename='ssd',
                clear_nfs_export=True, export_ranges=['1.1.1.1'],
            )
        with pytest.raises(ValueError, match='absolute'):
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename='ssd',
                zfs_path_templates={'share': 'share/{name}'},
            )
        hist = await History.find(
            History.op == 'set_site_storage_defaults',
        ).sort('+timestamp').to_list()
        assert hist[0].changes['export_ranges'] == ['10.0.0.0/8', '127.0.1.1']
        assert hist[2].changes['nfs_export'] is None
        assert hist[2].changes['unset_zfs_path_templates'] == ['home']


class TestCreateOpsHostResolution:
    """The Create* storage ops resolve `host=` strictly to a StorageHost,
    link it, and derive standalone paths from templates; children keep the
    parent-derived path and inherit the parent's link leniently."""

    async def test_new_volume_requires_host_record(self, beanie_client):
        from cheeto.models.base import link_target_id
        from cheeto.operations import CreateStorageVolume
        site = Site(name='cr1', fqdn='cr1.test')
        await site.insert()
        with pytest.raises(ValueError, match='ng storage new host'):
            await CreateStorageVolume.run(
                beanie_client, None, site_name='cr1', name='v',
                backend='zfs', host='nas-1', host_path='/nas-1/v',
            )
        host = await _seed_storage_host(site, 'nas-1')
        vol = await CreateStorageVolume.run(
            beanie_client, None, site_name='cr1', name='v',
            backend='zfs', host='nas-1', host_path='/nas-1/v',
            export_ranges=['10.9.0.0/16', '10.8.0.0/16'],
        )
        assert link_target_id(vol.storage_host) == host.id
        assert vol.host == 'nas-1'
        # only ranges given: options stay empty and fall through at read time
        assert vol.nfs_export.export_options == ''
        assert vol.nfs_export.export_ranges == ['10.8.0.0/16', '10.9.0.0/16']
        plain = await CreateStorageVolume.run(
            beanie_client, None, site_name='cr1', name='plain',
            backend='zfs', host='nas-1', host_path='/nas-1/plain',
        )
        assert plain.nfs_export is None

    async def test_new_volume_template_resolution(self, beanie_client):
        from cheeto.operations import CreateStorageVolume
        site = Site(name='cr2', fqdn='cr2.test')
        site.storage.zfs_path_templates = {
            'group': '/{host}/{name}', 'share': '/{host}/share/{name}',
        }
        await site.insert()
        await _seed_storage_host(
            site, 'nas-2', zfs_path_templates={'group': '/export/{site}/{name}'},
        )
        # host template beats site template; {name} is the leaf component
        vol = await CreateStorageVolume.run(
            beanie_client, None, site_name='cr2', name='group/lab',
            backend='zfs', host='nas-2', template='group',
        )
        assert vol.host_path == '/export/cr2/lab'
        vol2 = await CreateStorageVolume.run(
            beanie_client, None, site_name='cr2', name='pub',
            backend='zfs', host='nas-2', template='share',
        )
        assert vol2.host_path == '/nas-2/share/pub'
        # explicit path wins over a template
        vol3 = await CreateStorageVolume.run(
            beanie_client, None, site_name='cr2', name='y',
            backend='zfs', host='nas-2', host_path='/explicit/y',
            template='group',
        )
        assert vol3.host_path == '/explicit/y'
        with pytest.raises(ValueError, match='No ZFS path template'):
            await CreateStorageVolume.run(
                beanie_client, None, site_name='cr2', name='h',
                backend='zfs', host='nas-2', template='home',
            )
        with pytest.raises(ValueError, match='host_path or a template'):
            await CreateStorageVolume.run(
                beanie_client, None, site_name='cr2', name='x',
                backend='zfs', host='nas-2',
            )
        with pytest.raises(ValueError, match='Invalid template category'):
            await CreateStorageVolume.run(
                beanie_client, None, site_name='cr2', name='x',
                backend='zfs', host='nas-2', template='scratch',
            )
        hist = await History.find(
            History.op == 'create_storage_volume',
        ).sort('+timestamp').first_or_none()
        assert hist.changes['host_path'] == '/export/cr2/lab'
        assert hist.changes['template'] == 'group'

    async def test_home_and_group_escape_hatches_use_templates(self, beanie_client):
        from cheeto.models.base import link_target_id
        site = Site(name='cr3', fqdn='cr3.test')
        site.storage.zfs_path_templates = {
            'home': '/{host}/home/{name}', 'group': '/{host}/grp/{name}',
        }
        await site.insert()
        host = await _seed_storage_host(site, 'nas-3')
        await CreateUser.run(
            beanie_client, None, name='cru', email='cru@t.com', uid=78001,
            fullname='C',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='cru', site_name='cr3',
            host='nas-3', quota='5G',
        )
        home = await StorageVolume.find_one(StorageVolume.name == 'home/cru')
        assert home.host_path == '/nas-3/home/cru'
        assert link_target_id(home.storage_host) == host.id

        await Group(name='crlab', gid=78050).insert()
        await CreateGroupStorage.run(
            beanie_client, None, group_name='crlab', site_name='cr3',
            owner_name='cru', quota='1T', host='nas-3',
        )
        grp = await StorageVolume.find_one(StorageVolume.name == 'group/crlab')
        assert grp.host_path == '/nas-3/grp/crlab'
        assert link_target_id(grp.storage_host) == host.id

        await CreateUser.run(
            beanie_client, None, name='cru_b', email='crb@t.com', uid=78005,
            fullname='C',
        )
        with pytest.raises(ValueError, match='ng storage new host'):
            await CreateHomeStorage.run(
                beanie_client, None, user_name='cru_b', site_name='cr3',
                host='nas-typo', quota='5G',
            )
        assert await StorageVolume.find_one(
            StorageVolume.name == 'home/cru_b',
        ) is None

    async def test_children_ignore_templates_and_inherit_link(self, beanie_client):
        from cheeto.models.base import link_target_id
        from cheeto.operations import CreateStorageVolume, SetSiteStorageDefaults
        site = Site(name='cr4', fqdn='cr4.test')
        site.storage.zfs_path_templates = {'home': '/{host}/home/{name}'}
        await site.insert()
        host = await _seed_storage_host(site, 'nas-4')
        await CreateStorageVolume.run(
            beanie_client, None, site_name='cr4', name='home',
            backend='zfs', host='nas-4', host_path='/nas-4/export/home',
        )
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='cr4', home_volume='home',
            home_quota='1G',
        )
        await CreateUser.run(
            beanie_client, None, name='cru2', email='c2@t.com', uid=78002,
            fullname='C',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='cru2', site_name='cr4',
        )
        child = await StorageVolume.find_one(StorageVolume.name == 'home/cru2')
        # parent-derived path, NOT the template
        assert child.host_path == '/nas-4/export/home/cru2'
        assert link_target_id(child.storage_host) == host.id

        # an UNLINKED parent (pre-backfill) still provisions; the link is
        # resolved by name when the host record exists, else left None
        unlinked = await _seed_volume(
            site, name='home2', host='nas-5', host_path='/nas-5/home',
        )
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename='cr4', home_volume='home2',
        )
        await CreateUser.run(
            beanie_client, None, name='cru3', email='c3@t.com', uid=78003,
            fullname='C',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='cru3', site_name='cr4',
        )
        c3 = await StorageVolume.find_one(StorageVolume.name == 'home2/cru3')
        assert c3.storage_host is None
        assert link_target_id(c3.parent) == unlinked.id

        host5 = await _seed_storage_host(site, 'nas-5')
        await CreateUser.run(
            beanie_client, None, name='cru4', email='c4@t.com', uid=78004,
            fullname='C',
        )
        await CreateHomeStorage.run(
            beanie_client, None, user_name='cru4', site_name='cr4',
        )
        c4 = await StorageVolume.find_one(StorageVolume.name == 'home2/cru4')
        assert link_target_id(c4.storage_host) == host5.id


class TestEditStorageVolume:

    async def _seed(self):
        user, group, site = await _seed_storage_actors('ev', 75000)
        host_a = await _seed_storage_host(site, 'nas-a')
        host_b = await _seed_storage_host(site, 'nas-b')
        volume = await _seed_volume(
            site, name='vol', host='nas-a', host_path='/nas-a/vol',
            storage_host=host_a,
            nfs_export=NFSExportConfig(
                export_options='rw', export_ranges=['10.0.0.0/8'],
            ),
        )
        storage = Storage(
            name='ev', site=site, category='group',
            owner=user, group=group, volume=volume,
        )
        await storage.insert()
        return site, host_a, host_b, volume, storage

    async def test_edit_export_and_clear(self, beanie_client):
        from cheeto.operations import EditStorageVolume
        site, *_ = await self._seed()
        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            export_ranges=['192.168.0.0/16'],
        )
        v = await StorageVolume.find_one(StorageVolume.name == 'vol')
        assert v.nfs_export.export_options == 'rw'
        assert v.nfs_export.export_ranges == ['192.168.0.0/16']

        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            clear_nfs_export=True,
        )
        v = await StorageVolume.find_one(StorageVolume.name == 'vol')
        assert v.nfs_export is None

        with pytest.raises(ValueError, match='exclusive'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='vol',
                clear_nfs_export=True, export_options='rw',
            )
        with pytest.raises(ValueError, match='Nothing to edit'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='vol',
            )
        with pytest.raises(ValueError, match='does not exist'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='nope',
                export_options='rw',
            )

    async def test_move_host_relinks_and_dirties_storages(self, beanie_client):
        from cheeto.operations import EditStorageVolume
        site, host_a, host_b, volume, storage = await self._seed()
        before = (await Storage.find_one(Storage.name == 'ev')).ldap.modified_at
        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            host='nas-b', host_path='/nas-b/vol/',
        )
        v = await StorageVolume.find_one(
            StorageVolume.name == 'vol', fetch_links=True, nesting_depth=1,
        )
        assert v.host == 'nas-b'
        assert v.storage_host.hostname == 'nas-b'
        assert v.host_path == '/nas-b/vol'
        after = (await Storage.find_one(Storage.name == 'ev')).ldap.modified_at
        assert after is not None and (before is None or after > before)

        with pytest.raises(ValueError, match='ng storage new host'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='vol',
                host='nas-typo',
            )
        hist = await History.find(
            History.op == 'edit_storage_volume',
        ).sort('+timestamp').first_or_none()
        assert hist.changes['old_host'] == 'nas-a'
        assert hist.changes['host'] == 'nas-b'
        assert hist.changes['old_host_path'] == '/nas-a/vol'

    async def test_structural_edits_refused_with_children(self, beanie_client):
        from cheeto.operations import EditStorageVolume
        site, host_a, *_ , volume, _storage = await self._seed()
        await _seed_volume(
            site, name='vol/child', host='nas-a', host_path='/nas-a/vol/child',
            parent=volume, storage_host=host_a,
        )
        for kwargs in ({'host': 'nas-b'}, {'host_path': '/x'}, {'new_name': 'renamed'}):
            with pytest.raises(ValueError, match='1 child volume'):
                await EditStorageVolume.run(
                    beanie_client, None, site_name='evsite', volume_name='vol',
                    **kwargs,
                )
        # non-structural edits still work on a parent
        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            export_options='ro',
        )
        v = await StorageVolume.find_one(StorageVolume.name == 'vol')
        assert v.nfs_export.export_options == 'ro'

    async def test_rename_and_collisions(self, beanie_client):
        from cheeto.operations import EditStorageVolume
        site, host_a, *_ = await self._seed()
        await _seed_volume(
            site, name='other', host='nas-a', host_path='/nas-a/other',
            storage_host=host_a,
        )
        with pytest.raises(ValueError, match='already exists'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='vol',
                new_name='other',
            )
        with pytest.raises(ValueError, match='already occupies'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='vol',
                host_path='/nas-a/other',
            )
        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            new_name='renamed',
        )
        assert await StorageVolume.find_one(StorageVolume.name == 'vol') is None
        assert await StorageVolume.find_one(StorageVolume.name == 'renamed') is not None
        hist = await History.find_one(History.op == 'edit_storage_volume')
        assert set(hist.changes) == {'site', 'volume', 'old_name', 'name'}

    async def test_zfs_dataset_requires_managed_zfs(self, beanie_client):
        from cheeto.operations import EditStorageVolume
        site, *_ = await self._seed()
        await _seed_volume(
            site, name='qb', host='nas-a', host_path='/qb/x', backend='quobyte',
        )
        with pytest.raises(ValueError, match='not a managed ZFS'):
            await EditStorageVolume.run(
                beanie_client, None, site_name='evsite', volume_name='qb',
                zfs_dataset_name='tank/x',
            )
        await EditStorageVolume.run(
            beanie_client, None, site_name='evsite', volume_name='vol',
            zfs_dataset_name='tank/vol',
        )
        v = await StorageVolume.find_one(StorageVolume.name == 'vol')
        assert v.zfs.dataset_name == 'tank/vol'


class TestBackfillStorageHosts:

    EXPORT = NFSExportConfig(
        export_options='rw,sync', export_ranges=['10.0.0.0/8', '127.0.1.1'],
    )

    async def _seed(self):
        user, group, site = await _seed_storage_actors('bf', 76000)
        root = await _seed_volume(
            site, name='home', host='nas-1', host_path='/nas-1/home',
            nfs_export=self.EXPORT,
            allocations=[StorageAllocation(quota='20T')],
        )
        # same config, different range order (v1 union artefact)
        await _seed_volume(
            site, name='home/u', host='nas-1', host_path='/nas-1/home/u',
            parent=root,
            nfs_export=NFSExportConfig(
                export_options='rw,sync',
                export_ranges=['127.0.1.1', '10.0.0.0/8'],
            ),
            allocations=[StorageAllocation(quota='20G')],
        )
        # v2-created style: no export config at all
        await _seed_volume(
            site, name='grp', host='nas-2', host_path='/nas-2/grp',
            allocations=[StorageAllocation(quota='1T')],
        )
        storage = Storage(
            name='bf', site=site, category='group',
            owner=user, group=group, volume=root,
        )
        await storage.insert()
        return site

    async def test_creates_links_idempotent_and_ldap_clean(self, beanie_client):
        from cheeto.models.base import link_target_id
        from cheeto.operations import BackfillStorageHosts
        from cheeto.queries import list_site_storage_hosts
        site = await self._seed()
        ldap_before = (await Storage.find_one(Storage.name == 'bf')).ldap.modified_at

        result = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite',
        )
        assert result['hosts_created'] == 2
        assert result['volumes_linked'] == 3
        assert result['sites_seeded'] == 0
        assert result['exports_deduped'] == 0

        hosts = {h.hostname: h for h in await list_site_storage_hosts(site)}
        assert set(hosts) == {'nas-1', 'nas-2'}
        for v in await StorageVolume.find(StorageVolume.site.id == site.id).to_list():
            assert link_target_id(v.storage_host) == hosts[v.host].id
        raw = await StorageVolume.get_pymongo_collection().find_one({'name': 'grp'})
        assert raw['storage_host'].collection == 'hosts'
        assert raw['storage_host'].id == hosts['nas-2'].id
        # exports untouched without --dedupe-exports
        home = await StorageVolume.find_one(StorageVolume.name == 'home')
        assert home.nfs_export is not None

        # query-level linking must not mark the backed Storage LDAP-dirty
        ldap_after = (await Storage.find_one(Storage.name == 'bf')).ldap.modified_at
        assert ldap_after == ldap_before

        again = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite',
        )
        assert again['hosts_created'] == 0
        assert again['volumes_linked'] == 0
        assert await History.find(
            History.op == 'backfill_storage_hosts',
        ).count() == 2

    async def test_dry_run_writes_nothing(self, beanie_client):
        from cheeto.operations import BackfillStorageHosts
        site = await self._seed()
        result = await BackfillStorageHosts.run(
            beanie_client, None, skip_history=True,
            seed_site_defaults=True, dedupe_exports=True, dry_run=True,
        )
        assert result['dry_run'] is True
        assert result['hosts_created'] == 2
        assert result['volumes_linked'] == 3
        assert result['sites_seeded'] == 1
        assert result['exports_deduped'] == 2
        assert await StorageHost.find_all().count() == 0
        assert await StorageVolume.find(
            StorageVolume.storage_host != None,  # noqa: E711
        ).count() == 0
        site = await Site.find_one(Site.name == 'bfsite')
        assert site.storage.nfs_export is None
        assert await History.find(
            History.op == 'backfill_storage_hosts',
        ).count() == 0

    async def test_seed_and_dedupe_keep_puppet_output(self, beanie_client):
        from cheeto.operations import BackfillStorageHosts, ExportPuppetStorage
        await self._seed()
        before = await ExportPuppetStorage.run(
            beanie_client, None, sitename='bfsite',
        )
        result = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite',
            seed_site_defaults=True, dedupe_exports=True,
        )
        assert result['sites_seeded'] == 1
        assert result['exports_deduped'] == 2
        site = await Site.find_one(Site.name == 'bfsite')
        assert site.storage.nfs_export.export_options == 'rw,sync'
        assert site.storage.nfs_export.export_ranges == ['10.0.0.0/8', '127.0.1.1']
        for name in ('home', 'home/u', 'grp'):
            v = await StorageVolume.find_one(StorageVolume.name == name)
            assert v.nfs_export is None, name
        after = await ExportPuppetStorage.run(
            beanie_client, None, sitename='bfsite',
        )
        assert after == before

        # a second pass has nothing left to seed or dedupe
        again = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite',
            seed_site_defaults=True, dedupe_exports=True,
        )
        assert again['sites_seeded'] == 0
        assert again['exports_deduped'] == 0

    async def test_dedupe_respects_host_tier_and_differences(self, beanie_client):
        from cheeto.operations import BackfillStorageHosts
        site = await self._seed()
        # nas-2 gets a host-tier default that differs from the site default
        await _seed_storage_host(
            site, 'nas-2',
            nfs_export=NFSExportConfig(export_options='ro', export_ranges=['1.1.1.1']),
        )
        await _seed_volume(
            site, name='grp2', host='nas-2', host_path='/nas-2/grp2',
            nfs_export=NFSExportConfig(export_options='ro', export_ranges=['1.1.1.1']),
        )
        # a volume whose config differs from every tier keeps it
        await _seed_volume(
            site, name='odd', host='nas-1', host_path='/nas-1/odd',
            nfs_export=NFSExportConfig(export_options='rw,sync', export_ranges=['9.9.9.9']),
        )
        # site defaults set by hand (the seed would refuse: mixed configs)
        site.storage.nfs_export = self.EXPORT
        await site.save()
        result = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite',
            seed_site_defaults=True, dedupe_exports=True,
        )
        assert result['hosts_created'] == 1          # nas-1 only
        assert result['sites_seeded'] == 0           # already set
        assert result['exports_deduped'] == 3        # home, home/u, grp2
        for name, expect_none in (
            ('home', True), ('home/u', True), ('grp2', True), ('odd', False),
        ):
            v = await StorageVolume.find_one(StorageVolume.name == name)
            assert (v.nfs_export is None) is expect_none, name

    async def test_seed_skips_mixed_and_dedupe_needs_default(self, beanie_client):
        from cheeto.operations import BackfillStorageHosts
        site = await self._seed()
        with pytest.raises(ValueError, match='no site- or host-level export default'):
            await BackfillStorageHosts.run(
                beanie_client, None, site_name='bfsite', dedupe_exports=True,
            )
        await _seed_volume(
            site, name='odd', host='nas-1', host_path='/nas-1/odd',
            nfs_export=NFSExportConfig(export_options='ro', export_ranges=[]),
        )
        result = await BackfillStorageHosts.run(
            beanie_client, None, site_name='bfsite', seed_site_defaults=True,
        )
        assert result['sites_seeded'] == 0
        assert result['sites_skipped_mixed'] == 1
        site = await Site.find_one(Site.name == 'bfsite')
        assert site.storage.nfs_export is None
        with pytest.raises(ValueError, match='does not exist'):
            await BackfillStorageHosts.run(
                beanie_client, None, site_name='nope',
            )


class TestExportPuppetStorageDefaults:
    """`ExportPuppetStorage` resolves export config through the host and site
    tiers, keyed by the VOLUME's site."""

    async def test_inherits_host_then_site(self, beanie_client):
        from cheeto.operations import ExportPuppetStorage
        user, group, site = await _seed_storage_actors('pd', 77000)
        site.storage.nfs_export = NFSExportConfig(
            export_options='rw,site', export_ranges=['10.0.0.0/8'],
        )
        await site.save()
        await _seed_storage_host(
            site, 'nas-h',
            nfs_export=NFSExportConfig(export_options='rw,host', export_ranges=[]),
        )
        quota = [StorageAllocation(quota='1T')]
        onhost = await _seed_volume(
            site, name='onhost', host='nas-h', host_path='/nas-h/onhost',
            allocations=quota,
        )
        onsite = await _seed_volume(
            site, name='onsite', host='nas-s', host_path='/nas-s/onsite',
            allocations=quota,
        )
        own = await _seed_volume(
            site, name='own', host='nas-s', host_path='/nas-s/own',
            allocations=quota,
            nfs_export=NFSExportConfig(export_options='ro', export_ranges=['1.1.1.1']),
        )

        def _storage(name, volume, **kw):
            return Storage(
                name=name, site=site, category='group',
                owner=user, group=group, volume=volume, **kw,
            )

        await _storage('onhost', onhost).insert()
        await _storage('onsite', onsite).insert()
        await _storage('own', own).insert()
        await _storage(
            'sub', onsite, subpath='sub',
            nfs_export=NFSExportConfig(export_options='rw,sub', export_ranges=[]),
        ).insert()

        data = await ExportPuppetStorage.run(
            beanie_client, None, sitename='pdsite',
        )
        zfs = {
            e['name']: e for entries in data['zfs']['group'].values()
            for e in entries
        }
        assert (zfs['onhost']['export_options'], zfs['onhost']['export_ranges']) == (
            'rw,host', ['10.0.0.0/8'],
        )
        assert (zfs['onsite']['export_options'], zfs['onsite']['export_ranges']) == (
            'rw,site', ['10.0.0.0/8'],
        )
        assert (zfs['own']['export_options'], zfs['own']['export_ranges']) == (
            'ro', ['1.1.1.1'],
        )
        sub, = data['nfs']['group']['nas-s']
        assert (sub['name'], sub['export_options'], sub['export_ranges']) == (
            'sub', 'rw,sub', ['10.0.0.0/8'],
        )

    async def test_cross_site_volume_uses_volume_site(self, beanie_client):
        from cheeto.operations import ExportPuppetStorage
        user, group, site_a = await _seed_storage_actors('xa', 77100)
        site_a.storage.nfs_export = NFSExportConfig(
            export_options='rw,a', export_ranges=['10.1.0.0/16'],
        )
        await site_a.save()
        site_b = Site(name='xb', fqdn='xb.test')
        site_b.storage.nfs_export = NFSExportConfig(
            export_options='rw,b', export_ranges=['10.2.0.0/16'],
        )
        await site_b.insert()
        await _seed_storage_host(
            site_b, 'nas-b',
            nfs_export=NFSExportConfig(export_options='', export_ranges=['10.3.0.0/16']),
        )
        remote = await _seed_volume(
            site_b, name='remote', host='nas-b', host_path='/nas-b/remote',
            allocations=[StorageAllocation(quota='1T')],
        )
        await Storage(
            name='remote', site=site_a, category='group',
            owner=user, group=group, volume=remote,
        ).insert()
        data = await ExportPuppetStorage.run(
            beanie_client, None, sitename='xasite',
        )
        entry, = data['zfs']['group']['nas-b']
        assert entry['export_options'] == 'rw,b'          # volume's site
        assert entry['export_ranges'] == ['10.3.0.0/16']   # volume's host


# ---------------------------------------------------------------------------
# NFS mount option tiers (site -> map -> host -> storage)
# ---------------------------------------------------------------------------


class TestMountOptionTiers:
    """The site and host tiers of the mount options: the operations that
    edit them, which storages they mark LDAP-dirty, and what the automount
    sync then writes. The pure merge rules are in test_mount_options.py."""

    async def _seed(self, prefix, uid):
        """One site with two storage hosts. `<prefix>a` and `<prefix>b` are
        automount group storages on nas01 / nas02; `<prefix>n` has no mount
        mechanism."""
        user, group, site = await _seed_storage_actors(prefix, uid)
        await _seed_storage_host(site, 'nas01')
        await _seed_storage_host(site, 'nas02')
        vol1 = await _seed_volume(site, name='v1', host='nas01',
                                  host_path='/nas01/v1')
        vol2 = await _seed_volume(site, name='v2', host='nas02',
                                  host_path='/nas02/v2')
        amap = AutomountMap(
            name='group', site=site, prefix='/group',
            options=['fstype=nfs', 'vers=4.2'],
        )
        await amap.insert()
        for name, volume, mapped in (
            (f'{prefix}a', vol1, True),
            (f'{prefix}b', vol2, True),
            (f'{prefix}n', vol1, False),
        ):
            await Storage(
                name=name, site=site, category='group', owner=user,
                group=group, volume=volume,
                automount_map=amap if mapped else None,
            ).insert()
        return site

    async def _sync(self, client, site, ldap):
        """Run the automount sync; return the entries it wrote this run."""
        before = len(ldap.automount_writes)
        await SyncSiteAutomounts.run(
            client, None, sitename=site.name, ldap=ldap,
        )
        return sorted(ldap.automount_writes[before:])

    async def test_site_tier(self, beanie_client):
        from cheeto.operations import SetSiteStorageDefaults
        from cheeto.queries import resolve_site_storage_settings
        site = await self._seed('mts', 78100)
        other = await self._seed('mto', 78110)
        ldap = _FakeLDAPManager()
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtsa', 'auto.group:mtsb',
        ]
        await self._sync(beanie_client, other, ldap)
        assert ldap.automount_options['auto.group:mtsa'] == '-fstype=nfs,vers=4.2'

        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=site.name,
            add_mount_options=['nconnect=4'],
        )
        site = await Site.get(site.id)
        assert site.storage.mount_options == ['nconnect=4']
        resolved = await resolve_site_storage_settings(site.storage)
        assert resolved['mount_options'] == ['nconnect=4']

        # Every automount storage at the site is dirty; the other site and
        # the unmounted storage are not.
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtsa', 'auto.group:mtsb',
        ]
        assert await self._sync(beanie_client, other, ldap) == []
        assert (
            ldap.automount_options['auto.group:mtsa']
            == '-fstype=nfs,nconnect=4,vers=4.2'
        )

        # The same edit again changes nothing and marks nothing.
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=site.name,
            add_mount_options=['nconnect=4'],
        )
        assert await self._sync(beanie_client, site, ldap) == []
        # An edit of another storage default marks nothing.
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=site.name, export_options='rw',
        )
        assert await self._sync(beanie_client, site, ldap) == []

        # Key-aware replace, then remove by bare key.
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=site.name,
            mount_options=['nconnect=8', 'noatime'],
            remove_mount_options=['noatime'],
        )
        site = await Site.get(site.id)
        assert site.storage.mount_options == ['nconnect=8']
        with pytest.raises(ValueError, match="'nconect' is not set"):
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename=site.name,
                remove_mount_options=['nconect'],
            )
        with pytest.raises(ValueError, match='Invalid mount option'):
            await SetSiteStorageDefaults.run(
                beanie_client, None, sitename=site.name,
                add_mount_options=['bad option'],
            )
        await SetSiteStorageDefaults.run(
            beanie_client, None, sitename=site.name, clear_mount_options=True,
        )
        site = await Site.get(site.id)
        assert site.storage.mount_options == []
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtsa', 'auto.group:mtsb',
        ]
        assert ldap.automount_options['auto.group:mtsa'] == '-fstype=nfs,vers=4.2'

        hist = await History.find(
            History.op == 'set_site_storage_defaults',
        ).sort('+timestamp').to_list()
        assert hist[0].changes['mount_options'] == ['nconnect=4']
        assert hist[0].changes['storages_marked'] == 2
        assert hist[1].changes['storages_marked'] == 0      # no change
        assert 'mount_options' not in hist[2].changes       # export-only

    async def test_host_tier(self, beanie_client):
        from cheeto.operations import EditStorageHost
        from cheeto.queries import find_storage_host
        site = await self._seed('mth', 78200)
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, site, ldap)
        site.storage.mount_options = ['nconnect=4']
        await site.save()

        host = await EditStorageHost.run(
            beanie_client, None, site_name=site.name, hostname='nas01',
            add_mount_options=['nconnect=8'], remove_mount_options=['vers'],
        )
        assert host.mount_overrides.add_options == ['nconnect=8']
        assert host.mount_overrides.remove_options == ['vers']
        # Only the storage on nas01 is dirty (the direct site save above
        # marks nothing: the site tier is marked by its operation).
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtha',
        ]
        assert ldap.automount_options['auto.group:mtha'] == '-fstype=nfs,nconnect=8'

        # --unset returns the key to the lower tiers.
        await EditStorageHost.run(
            beanie_client, None, site_name=site.name, hostname='nas01',
            unset_mount_options=['nconnect'],
        )
        host = await find_storage_host(site, 'nas01')
        assert host.mount_overrides.add_options == []
        assert host.mount_overrides.remove_options == ['vers']
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtha',
        ]
        assert ldap.automount_options['auto.group:mtha'] == '-fstype=nfs,nconnect=4'

        # An export-only edit marks nothing.
        await EditStorageHost.run(
            beanie_client, None, site_name=site.name, hostname='nas01',
            export_options='rw',
        )
        assert await self._sync(beanie_client, site, ldap) == []

        await EditStorageHost.run(
            beanie_client, None, site_name=site.name, hostname='nas01',
            clear_mount_options=True,
        )
        host = await find_storage_host(site, 'nas01')
        assert host.mount_overrides.is_empty()
        with pytest.raises(ValueError, match='Nothing to edit'):
            await EditStorageHost.run(
                beanie_client, None, site_name=site.name, hostname='nas01',
            )
        hist = await History.find(
            History.op == 'edit_storage_host',
        ).sort('+timestamp').to_list()
        assert hist[0].changes['mount_overrides']['add_options'] == ['nconnect=8']
        assert hist[0].changes['storages_marked'] == 1
        assert 'mount_overrides' not in hist[2].changes     # export-only

    async def test_edit_automount_map(self, beanie_client):
        from cheeto.operations import EditAutomountMap
        site = await self._seed('mtm', 78300)
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, site, ldap)

        amap = await EditAutomountMap.run(
            beanie_client, None, site_name=site.name, name='group',
            add_options=['acl', 'vers=3'],
        )
        assert amap.options == ['fstype=nfs', 'vers=3', 'acl']
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtma', 'auto.group:mtmb',
        ]
        assert ldap.automount_options['auto.group:mtma'] == '-acl,fstype=nfs,vers=3'

        # A no-op edit is not saved, so the map hook marks nothing.
        await EditAutomountMap.run(
            beanie_client, None, site_name=site.name, name='group',
            add_options=['acl'],
        )
        assert await self._sync(beanie_client, site, ldap) == []

        amap = await EditAutomountMap.run(
            beanie_client, None, site_name=site.name, name='group',
            options=['fstype=nfs', 'vers=4.2', 'actimeo=60'],
            remove_options=['actimeo'],
        )
        assert amap.options == ['fstype=nfs', 'vers=4.2']

        with pytest.raises(ValueError, match='is not set'):
            await EditAutomountMap.run(
                beanie_client, None, site_name=site.name, name='group',
                remove_options=['acl'],
            )
        with pytest.raises(ValueError, match='does not exist'):
            await EditAutomountMap.run(
                beanie_client, None, site_name=site.name, name='nope',
                add_options=['acl'],
            )
        with pytest.raises(ValueError, match='Nothing to edit'):
            await EditAutomountMap.run(
                beanie_client, None, site_name=site.name, name='group',
            )
        hist = await History.find(
            History.op == 'edit_automount_map',
        ).sort('+timestamp').to_list()
        assert hist[0].changes['options'] == ['fstype=nfs', 'vers=3', 'acl']
        assert hist[0].changes['storages_marked'] == 2
        assert hist[1].changes['changed'] is False

    async def test_edit_static_mount(self, beanie_client):
        from cheeto.operations import EditStaticMount
        from cheeto.queries.storage import list_site_static_mounts
        site = await self._seed('mtx', 78400)
        volume = await StorageVolume.find_one(
            StorageVolume.name == 'v1', StorageVolume.site.id == site.id,
        )
        await StaticMount(
            name='v1static', site=site, fstype='nfs4', volume=volume,
            mount_path='/mnt/v1', options=['defaults', 'vers=4.2'],
        ).insert()
        await StaticMount(
            name='cvmfs', site=site, fstype='cvmfs', spec='cvmfs2#x',
            mount_path='/cvmfs/x', options=['ro'],
        ).insert()

        smount = await EditStaticMount.run(
            beanie_client, None, site_name=site.name, name='v1static',
            add_options=['_netdev'], remove_options=['defaults'],
        )
        assert smount.options == ['vers=4.2', '_netdev']
        with pytest.raises(ValueError, match='does not exist'):
            await EditStaticMount.run(
                beanie_client, None, site_name=site.name, name='nope',
                add_options=['a'],
            )

        # The site and host tiers reach an NFS static mount, not cvmfs.
        site.storage.mount_options = ['nconnect=4']
        await site.save()
        host = await StorageHost.find_one(
            StorageHost.hostname == 'nas01', StorageHost.site.id == site.id,
        )
        host.mount_overrides = MountOverrides(add_options=['noatime'])
        await host.save()
        mounts = await list_site_static_mounts(site)
        resolver = await MountOptionResolver.load(site, static_mounts=mounts)
        effective = {
            m.name: resolver.for_static_mount(m)[0] for m in mounts
        }
        assert effective == {
            'cvmfs': ['ro'],
            'v1static': ['nconnect=4', 'vers=4.2', '_netdev', 'noatime'],
        }

    async def test_set_storage_mount_options(self, beanie_client):
        from cheeto.operations import SetStorageMountOptions
        site = await self._seed('mtg', 78500)
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, site, ldap)

        storage = await SetStorageMountOptions.run(
            beanie_client, None, site_name=site.name, name='mtga',
            add_options=['nconnect=16'], remove_options=['vers'],
        )
        assert storage.mount_overrides.add_options == ['nconnect=16']
        assert storage.mount_overrides.remove_options == ['vers']
        # Its own fingerprint dirties it; the sibling is untouched.
        assert await self._sync(beanie_client, site, ldap) == [
            'auto.group:mtga',
        ]
        assert ldap.automount_options['auto.group:mtga'] == '-fstype=nfs,nconnect=16'

        storage = await SetStorageMountOptions.run(
            beanie_client, None, site_name=site.name, name='mtga',
            options=['ro', 'vers=3'],
        )
        assert storage.mount_overrides == MountOverrides(options=['ro', 'vers=3'])
        with pytest.raises(ValueError, match='full mount option'):
            await SetStorageMountOptions.run(
                beanie_client, None, site_name=site.name, name='mtga',
                add_options=['noatime'],
            )
        storage = await SetStorageMountOptions.run(
            beanie_client, None, site_name=site.name, name='mtga', clear=True,
        )
        assert storage.mount_overrides.is_empty()

        with pytest.raises(ValueError, match='no automount map'):
            await SetStorageMountOptions.run(
                beanie_client, None, site_name=site.name, name='mtgn',
                add_options=['noatime'],
            )
        with pytest.raises(ValueError, match='does not exist'):
            await SetStorageMountOptions.run(
                beanie_client, None, site_name=site.name, name='nope',
                add_options=['noatime'],
            )
        with pytest.raises(ValueError, match='Nothing to edit'):
            await SetStorageMountOptions.run(
                beanie_client, None, site_name=site.name, name='mtga',
            )

    async def test_cross_site_volume_uses_volume_host(self, beanie_client):
        """Site tier = the storage's site; host tier = the volume's host
        record, at the volume's site."""
        from cheeto.operations import EditStorageHost
        site_a = await self._seed('mta', 78600)
        site_b = await self._seed('mtb', 78610)
        user = await User.find_one(User.name == 'mta')
        group = await Group.find_one(Group.name == 'mta')
        amap = await AutomountMap.find_one(AutomountMap.site.id == site_a.id)
        remote = await StorageVolume.find_one(
            StorageVolume.name == 'v1', StorageVolume.site.id == site_b.id,
        )
        await Storage(
            name='mtaremote', site=site_a, category='group', owner=user,
            group=group, volume=remote, automount_map=amap,
        ).insert()
        ldap = _FakeLDAPManager()
        await self._sync(beanie_client, site_a, ldap)
        site_a.storage.mount_options = ['nconnect=4']
        await site_a.save()

        await EditStorageHost.run(
            beanie_client, None, site_name=site_b.name, hostname='nas01',
            add_mount_options=['noatime'],
        )
        # nas01 at site B backs the remote storage, not site A's own nas01.
        assert await self._sync(beanie_client, site_a, ldap) == [
            'auto.group:mtaremote',
        ]
        assert (
            ldap.automount_options['auto.group:mtaremote']
            == '-fstype=nfs,nconnect=4,noatime,vers=4.2'
        )
