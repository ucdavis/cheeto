"""Tests for the async IAM sync stack.

Covers:
  - `cheeto.iam_async`: response classification, build_ucdiam_info purity.
  - `cheeto.operations.iam`: SyncUserIAM full state machine, SyncAllUsersIAM
    driver tally, ReapOffboardedUsers flip.
  - `ng iam query`: the identifier lookup and the command itself.

Network is mocked via httpx.MockTransport injected through AsyncIAMAPI's
`httpx_client` constructor knob — no real HTTP, no respx dependency.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Callable

import httpx
import pytest
import pytest_asyncio
from beanie import init_beanie
from pymongo import AsyncMongoClient

from ..config import IAMConfig
from ..iam_async import (
    IAM_MISSING,
    AsyncIAMAPI,
    IAMTransientError,
    IAMUserPayload,
    build_ucdiam_info,
)
from ..mail import (
    AccountDeactivatedEmail,
    AccountOffboardingEmail,
    AccountRestoredEmail,
)
from ..models import ALL_MODELS
from ..models.group import Group
from ..models.history import History
from ..models.user import UCDIAMInfo, UCDIAMPerson, User
from ..operations import (
    ReapOffboardedUsers,
    SyncAllUsersIAM,
    SyncUserIAM,
    create_user_from_iam,
)
from ..operations.iam import _iam_user_fields
from ..queries import resolve_access_names

from .conftest import (
    MONGODB_PORT,
    seed_access_status_groups,
    status_link,
    use_plain_console,
)


BEANIE_TEST_DB = 'cheeto_iam_test'


@pytest_asyncio.fixture(scope='session', loop_scope='session')
async def beanie_client(start_mongodb):
    client = AsyncMongoClient(f'127.0.0.1:{MONGODB_PORT}')
    await init_beanie(
        database=client[BEANIE_TEST_DB],
        document_models=ALL_MODELS,
    )
    yield client
    await client.close()


@pytest_asyncio.fixture(autouse=True, loop_scope='session')
async def clean_db(beanie_client):
    for model in ALL_MODELS:
        await model.find_all().delete()
    await History.find_all().delete()
    await seed_access_status_groups()


# ---------------------------------------------------------------------------
# Mock IAM transport helpers
# ---------------------------------------------------------------------------


def _iam_response(results: list[dict]) -> httpx.Response:
    return httpx.Response(200, json={'responseData': {'results': results}})


# Sample payloads modeled after .claude/rules/iam.md (anonymized fields).
PERSON_JANE = {
    'iamId': '1000000001',
    'mothraId': '01000001',
    'userId': 'jdoe',
    'isEmployee': True,
    'isHSEmployee': False,
    'isFaculty': False,
    'isStaff': True,
    'isStudent': False,
    'isExternal': False,
}

ASSOC_JANE_DEPT_A = {
    'iamId': '1000000001',
    'bouOrgOId': 'ORG-A',
    'apptDeptCode': '999001',
    'apptDeptOfficialName': 'EXAMPLE DEPARTMENT A',
    'titleOfficialName': 'STAFF-TITLE',
    'emplClassDesc': 'Staff',
}

ASSOC_JANE_DEPT_B = {
    'iamId': '1000000001',
    'bouOrgOId': 'ORG-B',
    'apptDeptCode': '999002',
    'apptDeptOfficialName': 'EXAMPLE DEPARTMENT B',
    'titleOfficialName': 'STAFF-TITLE-2',
    'emplClassDesc': 'Staff',
}

DIVISION_A = {
    'orgOId': 'ORG-A',
    'deptCode': '99',
    'deptOfficialName': 'EXAMPLE COLLEGE A',
}

DIVISION_B = {
    'orgOId': 'ORG-B',
    'deptCode': '88',
    'deptOfficialName': 'EXAMPLE COLLEGE B',
}


def make_iam_handler(
    *,
    person: list[dict] | None = None,
    associations: list[dict] | None = None,
    division: dict[str, list[dict]] | None = None,
    prikerb: list[dict] | None = None,
    contact: list[dict] | None = None,
    person_status: int = 200,
    raise_transport: bool = False,
    on_request: Callable[[httpx.Request], None] | None = None,
) -> Callable[[httpx.Request], httpx.Response]:
    """Build a `httpx.MockTransport` handler with per-endpoint stubs.

    `person` / `associations` are lists of result dicts to return (or None to
    return an empty results list, which IAM uses for 'definitively missing').
    `division` maps orgOId -> result list.
    `prikerb` overrides the username (prikerbacct) search results; defaults to
    `person` for backward compatibility. `contact` is the contact-info (email)
    search results; defaults to empty so the username path is exercised unless
    a test opts into the email fallback.
    `person_status` lets a test exercise a non-200 response on get_person.
    """
    division = division or {}

    def handler(request: httpx.Request) -> httpx.Response:
        if on_request is not None:
            on_request(request)
        if raise_transport:
            raise httpx.ConnectError('mock transport error')
        path = request.url.path
        if '/iam/people/prikerbacct/search' in path:
            results = prikerb if prikerb is not None else (person or [])
            return _iam_response(results)
        # Must precede the generic /iam/people/ (get_person) branch below.
        if '/iam/people/contactinfo/search' in path:
            return _iam_response(contact or [])
        if path.startswith('/iam/people/'):
            # /iam/people/{iam_id}
            if person_status != 200:
                return httpx.Response(person_status, content=b'')
            return _iam_response(person or [])
        if path.startswith('/iam/associations/pps/'):
            return _iam_response(associations or [])
        if path == '/iam/orginfo/pps/divisions/search':
            org = request.url.params.get('orgOId')
            return _iam_response(division.get(org, []))
        return httpx.Response(404, content=b'')
    return handler


def make_iam_api(handler) -> AsyncIAMAPI:
    cfg = IAMConfig(
        api_key='test-key',
        base_url='https://iam.example.test',
    )
    httpx_client = httpx.AsyncClient(
        base_url=cfg.base_url,
        transport=httpx.MockTransport(handler),
    )
    return AsyncIAMAPI(cfg, httpx_client=httpx_client)


# ---------------------------------------------------------------------------
# build_ucdiam_info — pure helper
# ---------------------------------------------------------------------------


class TestBuildUCDIAMInfo:

    def test_minimal_no_associations(self):
        now = datetime(2026, 1, 1)
        payload = IAMUserPayload(
            person={'iamId': '1', 'mothraId': '2', 'isStudent': True},
            associations=[],
            divisions={},
        )
        info = build_ucdiam_info(payload, now=now)
        assert info.iam_status == 'present'
        assert info.person is not None
        assert info.person.iam_id == 1
        assert info.person.mothra_id == 2
        assert info.person.user_types == ['student']
        assert info.person.associations == []
        assert info.iam_synced_at == now
        assert info.last_seen_at == now
        assert info.first_missing_at is None

    def test_employee_or_hs_employee_maps_to_employee(self):
        now = datetime(2026, 1, 1)
        for booleans in ({'isEmployee': True}, {'isHSEmployee': True}):
            person = {'iamId': '1', 'mothraId': '2', **booleans}
            info = build_ucdiam_info(
                IAMUserPayload(person=person, associations=[], divisions={}),
                now=now,
            )
            assert 'employee' in info.person.user_types

    def test_multi_association_mapping(self):
        now = datetime(2026, 1, 1)
        payload = IAMUserPayload(
            person=PERSON_JANE,
            associations=[ASSOC_JANE_DEPT_A, ASSOC_JANE_DEPT_B],
            divisions={'ORG-A': DIVISION_A, 'ORG-B': DIVISION_B},
        )
        info = build_ucdiam_info(payload, now=now)
        assert len(info.person.associations) == 2
        a, b = info.person.associations
        assert a.org_id == 'ORG-A'
        assert a.org_name == 'EXAMPLE COLLEGE A'
        assert a.org_code == '99'
        assert a.dept_name == 'EXAMPLE DEPARTMENT A'
        assert a.dept_code == '999001'
        assert a.title == 'STAFF-TITLE'
        assert a.title_type == 'Staff'
        assert b.org_id == 'ORG-B'
        assert b.dept_code == '999002'


# ---------------------------------------------------------------------------
# AsyncIAMAPI — direct integration via MockTransport
# ---------------------------------------------------------------------------


class TestAsyncIAMAPI:

    async def test_fetch_user_bundle_dedups_division_calls(self):
        # 2 associations sharing ORG-A + 1 with ORG-B = 3 association rows but
        # only 2 unique division lookups expected.
        seen = []
        handler = make_iam_handler(
            person=[PERSON_JANE],
            associations=[
                ASSOC_JANE_DEPT_A,
                {**ASSOC_JANE_DEPT_A, 'apptDeptCode': '999111'},
                ASSOC_JANE_DEPT_B,
            ],
            division={'ORG-A': [DIVISION_A], 'ORG-B': [DIVISION_B]},
            on_request=lambda req: seen.append(req.url.path),
        )
        async with make_iam_api(handler) as api:
            bundle = await api.fetch_user_bundle(1000000001)
        assert isinstance(bundle, IAMUserPayload)
        assert len(bundle.associations) == 3
        # 1 person + 1 assocs + 2 divisions = 4 calls, 2 to /divisions/search
        division_calls = [p for p in seen if p == '/iam/orginfo/pps/divisions/search']
        assert len(division_calls) == 2

    async def test_fetch_user_bundle_404_returns_missing(self):
        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            assert await api.fetch_user_bundle(123) is IAM_MISSING

    async def test_fetch_user_bundle_empty_results_returns_missing(self):
        handler = make_iam_handler(person=[])
        async with make_iam_api(handler) as api:
            assert await api.fetch_user_bundle(123) is IAM_MISSING

    async def test_5xx_raises_transient(self):
        handler = make_iam_handler(person_status=503)
        async with make_iam_api(handler) as api:
            with pytest.raises(IAMTransientError):
                await api.fetch_user_bundle(123)

    async def test_transport_error_raises_transient(self):
        handler = make_iam_handler(raise_transport=True)
        async with make_iam_api(handler) as api:
            with pytest.raises(IAMTransientError):
                await api.fetch_user_bundle(123)


# ---------------------------------------------------------------------------
# SyncUserIAM state machine
# ---------------------------------------------------------------------------


class TestSyncUserIAM:

    @pytest_asyncio.fixture(loop_scope='session')
    async def make_user(self, beanie_client):
        async def _make(name='jdoe', user_type='user', uid=10000, **extra):
            # Resolve string status to a StatusGroup link for ergonomic test
            # input — callers can write `status='offboarding'` and have the
            # link looked up automatically.
            if isinstance(extra.get('status'), str):
                extra['status'] = await status_link(extra['status'])
            u = User(
                name=name, email=f'{name}@example.edu',
                uid=uid, gid=uid, fullname=name.capitalize(),
                home_directory=f'/home/{name}', type=user_type,
                **extra,
            )
            await u.insert()
            return u
        return _make

    async def test_hit_no_prior_iam(self, beanie_client, make_user):
        user = await make_user()
        handler = make_iam_handler(
            person=[PERSON_JANE],
            associations=[ASSOC_JANE_DEPT_A],
            division={'ORG-A': [DIVISION_A]},
        )
        # User has no iam yet; resolver hits search_pri_kerb_acct first.
        resolver_handler = make_iam_handler(person=[PERSON_JANE])
        # We need a single handler that handles both resolve + person/assocs.
        def combined(req):
            if '/iam/people/prikerbacct/search' in req.url.path:
                return _iam_response([PERSON_JANE])
            return handler(req)

        now = datetime(2026, 5, 1)
        async with make_iam_api(combined) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'hit'

        fetched = await User.find_one(User.name == 'jdoe')
        assert fetched.iam is not None
        assert fetched.iam.iam_status == 'present'
        assert fetched.iam.person is not None
        assert fetched.iam.person.iam_id == 1000000001
        assert fetched.iam.last_seen_at == now
        assert fetched.iam.first_missing_at is None
        assert fetched.expires_at is None

    async def test_resolve_falls_back_to_email(self, beanie_client, make_user):
        # Legacy user whose system username does not match their IAM userId:
        # the username search misses but the email (contact-info) search hits.
        await make_user(name='legacy', uid=10010)
        handler = make_iam_handler(
            prikerb=[],                          # username search misses
            contact=[{'iamId': '1000000001'}],   # email search hits
            person=[PERSON_JANE],
            associations=[],
            division={},
        )
        now = datetime(2026, 5, 1)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='legacy', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'hit'

        fetched = await User.find_one(User.name == 'legacy')
        assert fetched.iam is not None
        assert fetched.iam.iam_status == 'present'
        assert fetched.iam.person.iam_id == 1000000001

        # The History entry records that the email fallback was used.
        hist = await History.find_one(History.op == 'sync_user_iam')
        assert hist is not None
        assert hist.changes['resolved_by'] == 'email'

    async def test_resolve_both_miss_starts_streak(self, beanie_client, make_user):
        # Neither username nor email resolves -> IAM_MISSING -> miss_first.
        await make_user(name='ghost', uid=10011)
        handler = make_iam_handler(prikerb=[], contact=[])
        now = datetime(2026, 5, 1)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='ghost', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_first'

    async def test_resolve_by_username_records_resolved_by(
        self, beanie_client, make_user,
    ):
        # Username hit (no email fallback needed) -> resolved_by == 'username'.
        await make_user(name='jdoe', uid=10012)
        handler = make_iam_handler(
            person=[PERSON_JANE], associations=[], division={},
        )
        now = datetime(2026, 5, 1)
        async with make_iam_api(handler) as api:
            await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        hist = await History.find_one(History.op == 'sync_user_iam')
        assert hist.changes['resolved_by'] == 'username'

    async def test_hit_restored_from_offboarding(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        future_expiry = now + timedelta(days=15)
        user = await make_user(
            status='offboarding',
            expires_at=future_expiry,
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=now - timedelta(days=20),
            ),
        )
        handler = make_iam_handler(
            person=[PERSON_JANE],
            associations=[],
            division={},
        )
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username=user.name, iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'hit_restored'

        fetched = await User.find_one(
            User.name == user.name, fetch_links=True, nesting_depth=1,
        )
        assert fetched.status is not None
        assert fetched.status.status_name == 'active'
        assert fetched.expires_at is None
        assert fetched.iam.first_missing_at is None
        assert fetched.iam.last_seen_at == now

    async def test_hit_restored_from_offboarding_lapsed_expiry(
        self, beanie_client, make_user,
    ):
        # The reaper may not have swept yet when a returning user's hit
        # arrives: expires_at already lapsed but status still 'offboarding'.
        # The hit must still restore — otherwise the next reap deactivates
        # an IAM-present person (iam_sync/reap scheduling race).
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        lapsed_expiry = now - timedelta(days=2)
        user = await make_user(
            status='offboarding',
            expires_at=lapsed_expiry,
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=now - timedelta(days=40),
            ),
        )
        handler = make_iam_handler(
            person=[PERSON_JANE], associations=[], division={},
        )
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username=user.name, iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'hit_restored'

        fetched = await User.find_one(
            User.name == user.name, fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == 'active'
        assert fetched.expires_at is None

    async def test_hit_does_not_resurrect_inactive_user(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        future_expiry = now + timedelta(days=15)
        user = await make_user(
            status='inactive',
            expires_at=future_expiry,
            iam=UCDIAMInfo(person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001)),
        )
        handler = make_iam_handler(
            person=[PERSON_JANE], associations=[], division={},
        )
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username=user.name, iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'hit'  # not 'hit_restored'

        fetched = await User.find_one(
            User.name == user.name, fetch_links=True, nesting_depth=1,
        )
        assert fetched.status is not None
        assert fetched.status.status_name == 'inactive'
        assert fetched.expires_at == future_expiry  # unchanged

    async def test_miss_first(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        await make_user(iam=UCDIAMInfo(person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001)))

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_first'

        fetched = await User.find_one(User.name == 'jdoe')
        assert fetched.iam.first_missing_at == now
        assert fetched.iam.iam_synced_at == now
        assert fetched.expires_at is None
        # Status untouched on a first miss — fixture didn't set one
        assert fetched.status is None

    async def test_miss_within_grace(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        first_missed = now - timedelta(days=5)
        await make_user(iam=UCDIAMInfo(
            iam_status='missing',
            person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
            first_missing_at=first_missed,
        ))

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_within_grace'

        fetched = await User.find_one(User.name == 'jdoe')
        # first_missing_at preserved; iam_synced_at advanced.
        assert fetched.iam.first_missing_at == first_missed
        assert fetched.iam.iam_synced_at == now
        assert fetched.expires_at is None
        # Status untouched while still within grace.
        assert fetched.status is None

    async def test_miss_offboarding(self, beanie_client, make_user):
        from ..models.site import Site
        from ..models.user import UCDIAMInfo
        from ..models.user_site_info import UserSiteInfo
        now = datetime(2026, 5, 1)
        first_missed = now - timedelta(days=20)
        user = await make_user(
            status='active',
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=first_missed,
            ),
        )
        # A stale per-site 'active' override that must be cleared on offboard.
        site = Site(name='offb_site', fqdn='offb.test')
        await site.insert()
        await UserSiteInfo(
            user=user, site=site, status=await status_link('active'),
        ).insert()

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_offboarding'

        fetched = await User.find_one(
            User.name == 'jdoe', fetch_links=True, nesting_depth=1,
        )
        assert fetched.expires_at == now + timedelta(days=30)
        assert fetched.status is not None
        assert fetched.status.status_name == 'offboarding'
        assert fetched.iam.first_missing_at == first_missed
        # Per-site override cleared → effective status falls back to global.
        usi = await UserSiteInfo.find_one(UserSiteInfo.user.id == user.id)
        assert usi.status is None

    @pytest.mark.parametrize('status_name', ['inactive', 'disabled'])
    async def test_miss_non_active_not_offboarded(
        self, beanie_client, make_user, status_name,
    ):
        # A non-active account that goes missing past grace must NOT be
        # offboarded or notified: outcome is miss_not_active, and neither the
        # status nor expires_at changes (only the missing bookkeeping advances).
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        first_missed = now - timedelta(days=20)
        user = await make_user(
            name=f'{status_name}user', uid=10100,
            status=status_name,
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=first_missed,
            ),
        )
        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username=user.name, iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_not_active'

        fetched = await User.find_one(
            User.name == user.name, fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == status_name   # unchanged
        assert fetched.expires_at is None                  # not armed
        assert fetched.iam.iam_status == 'missing'         # bookkeeping advanced
        assert fetched.iam.first_missing_at == first_missed

    async def test_miss_already_expiring(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        existing_expiry = now + timedelta(days=10)
        await make_user(
            status='offboarding',
            expires_at=existing_expiry,
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=now - timedelta(days=20),
            ),
        )

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_already_expiring'

        fetched = await User.find_one(User.name == 'jdoe')
        assert fetched.expires_at == existing_expiry  # NOT overwritten

    async def test_no_prior_iam_resolver_misses_starts_streak(
        self, beanie_client, make_user,
    ):
        # User has no iam AND resolver returns missing. We do NOT distinguish
        # this from a real miss — legacy users without prior IAM data must
        # still enter the missing -> offboarding pipeline.
        now = datetime(2026, 5, 1)
        await make_user()  # no iam
        handler = make_iam_handler(person=[])  # search returns empty
        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_first'

        fetched = await User.find_one(User.name == 'jdoe')
        assert fetched.iam is not None
        assert fetched.iam.iam_status == 'missing'
        assert fetched.iam.first_missing_at == now
        assert fetched.iam.iam_synced_at == now
        # No person snapshot — we never had one to capture.
        assert fetched.iam.person is None

    async def test_followup_miss_with_tz_aware_default_now(
        self, beanie_client, make_user,
    ):
        """Regression: a follow-up sync against a user with a stored
        first_missing_at must work when self.now is the default
        (production path: tz-aware UTC). Previously this raised
        TypeError: can't subtract offset-naive and offset-aware datetimes
        because mongo round-trips datetimes as naive.
        """
        first_missed = datetime(2026, 4, 20)
        await make_user(status='active', iam=UCDIAMInfo(
            iam_status='missing',
            person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
            first_missing_at=first_missed,
        ))
        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            # Note: no `now=` kwarg — exercises the production default.
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30,
            )
        # 'now' will be roughly today; the streak we preloaded is older
        # than 14 days, so the active user should have flipped to offboarding.
        assert result.outcome in {'miss_within_grace', 'miss_offboarding'}

    async def test_resolver_hits_but_get_person_misses_records_streak(
        self, beanie_client, make_user,
    ):
        """Regression: when resolver finds an iam_id but get_person 404s,
        we must still record the missing streak. Previously this case
        silently dropped the bookkeeping ('miss_never_seen' dead path)."""
        now = datetime(2026, 5, 1)
        await make_user()  # no prior iam

        def handler(req):
            if '/iam/people/prikerbacct/search' in req.url.path:
                return _iam_response([PERSON_JANE])  # resolver hit
            if req.url.path.startswith('/iam/people/'):
                return httpx.Response(404, content=b'')  # get_person miss
            return _iam_response([])

        async with make_iam_api(handler) as api:
            result = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=now,
            )
        assert result.outcome == 'miss_first'

        fetched = await User.find_one(User.name == 'jdoe')
        assert fetched.iam is not None
        assert fetched.iam.iam_status == 'missing'
        assert fetched.iam.first_missing_at == now
        assert fetched.iam.iam_synced_at == now
        # No person snapshot was captured (we never got a successful payload).
        assert fetched.iam.person is None

    async def test_transport_error_no_writes(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        prior = UCDIAMInfo(person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001))
        await make_user(iam=prior)

        handler = make_iam_handler(raise_transport=True)
        async with make_iam_api(handler) as api:
            with pytest.raises(IAMTransientError):
                await SyncUserIAM.run(
                    beanie_client, None,
                    username='jdoe', iam_api=api,
                    grace_days=14, expiry_offset_days=30, now=now,
                )

        fetched = await User.find_one(User.name == 'jdoe')
        # iam unchanged
        assert fetched.iam.first_missing_at is None
        assert fetched.iam.iam_synced_at is None
        # No History entry was written
        assert await History.find(History.op == 'sync_user_iam').count() == 0

    async def test_5xx_no_writes(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        now = datetime(2026, 5, 1)
        await make_user(iam=UCDIAMInfo(person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001)))
        handler = make_iam_handler(person_status=503)
        async with make_iam_api(handler) as api:
            with pytest.raises(IAMTransientError):
                await SyncUserIAM.run(
                    beanie_client, None,
                    username='jdoe', iam_api=api,
                    grace_days=14, expiry_offset_days=30, now=now,
                )

    async def test_type_guard_rejects_system_user(self, beanie_client, make_user):
        await make_user(name='daemon', user_type='system', uid=900)
        now = datetime(2026, 5, 1)
        handler = make_iam_handler(person=[PERSON_JANE])
        async with make_iam_api(handler) as api:
            with pytest.raises(ValueError, match='not applicable'):
                await SyncUserIAM.run(
                    beanie_client, None,
                    username='daemon', iam_api=api,
                    grace_days=14, expiry_offset_days=30, now=now,
                )
        # No History entry written for the rejected sync.
        assert await History.find(History.op == 'sync_user_iam').count() == 0

    async def test_lifecycle_hit_miss_offboard_restore(self, beanie_client, make_user):
        from ..models.user import UCDIAMInfo
        await make_user(status='active')
        # Phase 1: hit. Resolver finds them, get_person returns data.
        def hit(req):
            if '/iam/people/prikerbacct/search' in req.url.path:
                return _iam_response([PERSON_JANE])
            if req.url.path.startswith('/iam/people/'):
                return _iam_response([PERSON_JANE])
            if req.url.path.startswith('/iam/associations/'):
                return _iam_response([])
            return _iam_response([])
        miss_handler = make_iam_handler(person_status=404)

        t0 = datetime(2026, 5, 1)
        async with make_iam_api(hit) as api:
            r1 = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=t0,
            )
        assert r1.outcome == 'hit'

        # Phase 2: miss-first
        t1 = t0 + timedelta(days=1)
        async with make_iam_api(miss_handler) as api:
            r2 = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=t1,
            )
        assert r2.outcome == 'miss_first'

        # Phase 3: still missing, past grace
        t2 = t1 + timedelta(days=20)
        async with make_iam_api(miss_handler) as api:
            r3 = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=t2,
            )
        assert r3.outcome == 'miss_offboarding'
        fetched = await User.find_one(
            User.name == 'jdoe', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status is not None
        assert fetched.status.status_name == 'offboarding'
        assert fetched.expires_at == t2 + timedelta(days=30)

        # Phase 4: reappears, restored
        t3 = t2 + timedelta(days=5)
        async with make_iam_api(hit) as api:
            r4 = await SyncUserIAM.run(
                beanie_client, None,
                username='jdoe', iam_api=api,
                grace_days=14, expiry_offset_days=30, now=t3,
            )
        assert r4.outcome == 'hit_restored'
        fetched = await User.find_one(
            User.name == 'jdoe', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status is not None
        assert fetched.status.status_name == 'active'
        assert fetched.expires_at is None


# ---------------------------------------------------------------------------
# SyncAllUsersIAM driver
# ---------------------------------------------------------------------------


class TestSyncAllUsersIAM:

    @pytest_asyncio.fixture(loop_scope='session')
    async def populated_users(self, beanie_client):
        from ..models.user import UCDIAMInfo
        users = [
            User(name='hit_user', email='h@x.test', uid=20001, gid=20001,
                 fullname='Hit User', home_directory='/home/hit_user', type='user',
                 iam=UCDIAMInfo(person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001))),
            User(name='miss_user', email='m@x.test', uid=20002, gid=20002,
                 fullname='Miss User', home_directory='/home/miss_user', type='user',
                 iam=UCDIAMInfo(person=UCDIAMPerson(iam_id=2000000002, mothra_id=2000002))),
            User(name='daemon', email='d@x.test', uid=20003, gid=20003,
                 fullname='Daemon', home_directory='/home/daemon', type='system'),
        ]
        for u in users:
            await u.insert()
        return users

    async def test_default_skips_non_syncable_types(self, beanie_client, populated_users):
        # Hit for both user-typed users; system user MUST be skipped.
        now = datetime(2026, 5, 1)
        def handler(req):
            if '/iam/people/prikerbacct/search' in req.url.path:
                return _iam_response([PERSON_JANE])
            if req.url.path.startswith('/iam/people/'):
                # iam_id 1 hits, iam_id 2 misses
                if '/1000000001' in req.url.path:
                    return _iam_response([PERSON_JANE])
                return httpx.Response(404, content=b'')
            if req.url.path.startswith('/iam/associations/'):
                return _iam_response([])
            return _iam_response([])

        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api,
                grace_days=14, expiry_offset_days=30,
                now=now,
            )
        assert tally['hit'] == 1
        assert tally['miss_first'] == 1
        # Daemon system user was filtered out, so total != 3
        # transient_error should be 0
        assert tally['transient_error'] == 0
        assert tally['error'] == 0

        # Verify daemon was untouched
        daemon = await User.find_one(User.name == 'daemon')
        assert daemon.iam is None

    async def test_caller_filter_intersected_with_syncable(
        self, beanie_client, populated_users,
    ):
        # Even if caller passes ['user', 'system'], system is dropped.
        now = datetime(2026, 5, 1)
        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api,
                grace_days=14, expiry_offset_days=30,
                types=['user', 'system'],   # 'system' must be dropped
                now=now,
            )
        # Only the 2 user-typed users were processed.
        assert tally['miss_first'] == 2
        assert tally['hit'] == 0


# ---------------------------------------------------------------------------
# ReapOffboardedUsers
# ---------------------------------------------------------------------------


class TestReapOffboardedUsers:

    async def test_reaps_only_past_expiry(self, beanie_client):
        now = datetime(2026, 5, 1)
        offboarding = await status_link('offboarding')
        inactive = await status_link('inactive')
        users = [
            # Past expiry — should be reaped
            User(name='past', email='p@x.test', uid=30001, gid=30001,
                 fullname='Past', home_directory='/home/past', type='user',
                 status=offboarding,
                 expires_at=now - timedelta(days=1)),
            # Future expiry — should NOT be reaped
            User(name='future', email='f@x.test', uid=30002, gid=30002,
                 fullname='Future', home_directory='/home/future', type='user',
                 status=offboarding,
                 expires_at=now + timedelta(days=10)),
            # Offboarding but no expiry set — should NOT be reaped
            User(name='no_expiry', email='n@x.test', uid=30003, gid=30003,
                 fullname='No Expiry', home_directory='/home/no_expiry', type='user',
                 status=offboarding),
            # Past expiry but already inactive — should NOT be reaped
            User(name='already_inactive', email='i@x.test', uid=30004, gid=30004,
                 fullname='Already Inactive', home_directory='/home/already_inactive',
                 type='user', status=inactive,
                 expires_at=now - timedelta(days=5)),
        ]
        for u in users:
            await u.insert()

        reaped = await ReapOffboardedUsers.run(beanie_client, None, now=now)
        assert reaped == ['past']

        past = await User.find_one(User.name == 'past',
                                   fetch_links=True, nesting_depth=1)
        future = await User.find_one(User.name == 'future',
                                     fetch_links=True, nesting_depth=1)
        no_expiry = await User.find_one(User.name == 'no_expiry',
                                        fetch_links=True, nesting_depth=1)
        already = await User.find_one(User.name == 'already_inactive',
                                      fetch_links=True, nesting_depth=1)
        assert past.status.status_name == 'inactive'
        assert future.status.status_name == 'offboarding'
        assert no_expiry.status.status_name == 'offboarding'
        assert already.status.status_name == 'inactive'
        # The past expiry is intentionally KEPT on the reaped user: it
        # records the deactivation date and keeps shadowExpire blocking the
        # inactive account. Reactivation paths clear it.
        assert past.expires_at == now - timedelta(days=1)

    async def test_empty_when_nothing_due(self, beanie_client):
        now = datetime(2026, 5, 1)
        # No offboarding users at all.
        reaped = await ReapOffboardedUsers.run(beanie_client, None, now=now)
        assert reaped == []


# ---------------------------------------------------------------------------
# Offboarding lifecycle notifications
# ---------------------------------------------------------------------------


def _collector():
    """A notifier that records the Email objects it is handed."""
    sent: list = []

    async def notify(mail) -> None:
        sent.append(mail)

    return sent, notify


class TestSyncAllUsersIAMNotify:

    async def _seed_leaver(self, name, uid, now, *, days_missing):
        await User(
            name=name, email=f'{name}@example.edu', uid=uid, gid=uid,
            fullname=name.capitalize(), home_directory=f'/home/{name}',
            type='user', status=await status_link('active'),
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=uid, mothra_id=uid),
                first_missing_at=now - timedelta(days=days_missing),
            ),
        ).insert()

    async def test_offboarding_sends_warning(self, beanie_client):
        now = datetime(2026, 5, 1)
        await self._seed_leaver('leaver', 40001, now, days_missing=20)
        sent, notify = _collector()

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api, grace_days=14, expiry_offset_days=30,
                now=now, notifier=notify,
            )
        assert tally['miss_offboarding'] == 1
        assert tally['notified_offboarding'] == 1
        assert tally['notify_error'] == 0

        assert len(sent) == 1
        mail = sent[0]
        assert isinstance(mail, AccountOffboardingEmail)
        assert mail.emails == ['leaver@example.edu']
        body = '\n\n'.join(mail.paragraphs())
        assert (now + timedelta(days=30)).strftime('%B %d, %Y') in body

    async def test_no_mail_within_grace(self, beanie_client):
        now = datetime(2026, 5, 1)
        await self._seed_leaver('recent', 40002, now, days_missing=2)
        sent, notify = _collector()

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api, grace_days=14, expiry_offset_days=30,
                now=now, notifier=notify,
            )
        assert tally['miss_within_grace'] == 1
        assert tally['notified_offboarding'] == 0
        assert sent == []

    async def test_notify_failure_does_not_block_transition(self, beanie_client):
        now = datetime(2026, 5, 1)
        await self._seed_leaver('leaver2', 40003, now, days_missing=20)

        async def boom(mail):
            raise RuntimeError('notify endpoint down')

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api, grace_days=14, expiry_offset_days=30,
                now=now, notifier=boom,
            )
        # The state change is committed and tallied; only the send failed.
        assert tally['miss_offboarding'] == 1
        assert tally['notified_offboarding'] == 0
        assert tally['notify_error'] == 1

        fetched = await User.find_one(
            User.name == 'leaver2', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == 'offboarding'
        assert fetched.expires_at == now + timedelta(days=30)

    async def test_restored_sends_email(self, beanie_client):
        now = datetime(2026, 5, 1)
        # Offboarding user with a future expiry and a cached IAM person who now
        # reappears in IAM -> restored, and a restoration email is sent.
        await User(
            name='returner', email='returner@example.edu', uid=40010, gid=40010,
            fullname='Returner', home_directory='/home/returner', type='user',
            status=await status_link('offboarding'),
            expires_at=now + timedelta(days=15),
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=now - timedelta(days=20),
            ),
        ).insert()
        sent, notify = _collector()

        handler = make_iam_handler(
            person=[PERSON_JANE], associations=[], division={},
        )
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api, grace_days=14, expiry_offset_days=30,
                now=now, notifier=notify,
            )
        assert tally['hit_restored'] == 1
        assert tally['notified_restored'] == 1
        assert tally['notify_error'] == 0

        assert len(sent) == 1
        mail = sent[0]
        assert isinstance(mail, AccountRestoredEmail)
        assert mail.emails == ['returner@example.edu']
        assert 'returner' in '\n\n'.join(mail.paragraphs())

    async def test_inactive_missing_sends_no_email(self, beanie_client):
        now = datetime(2026, 5, 1)
        # Already-inactive user, missing from IAM past grace: must not be
        # offboarded or emailed.
        await User(
            name='inactiveleaver', email='inactiveleaver@example.edu',
            uid=40020, gid=40020, fullname='Inactive Leaver',
            home_directory='/home/inactiveleaver', type='user',
            status=await status_link('inactive'),
            iam=UCDIAMInfo(
                iam_status='missing',
                person=UCDIAMPerson(iam_id=1000000001, mothra_id=1000001),
                first_missing_at=now - timedelta(days=20),
            ),
        ).insert()
        sent, notify = _collector()

        handler = make_iam_handler(person_status=404)
        async with make_iam_api(handler) as api:
            tally = await SyncAllUsersIAM.run(
                beanie_client, None,
                iam_api=api, grace_days=14, expiry_offset_days=30,
                now=now, notifier=notify,
            )
        assert tally['miss_not_active'] == 1
        assert tally['miss_offboarding'] == 0
        assert tally['notified_offboarding'] == 0
        assert sent == []

        fetched = await User.find_one(
            User.name == 'inactiveleaver', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == 'inactive'
        assert fetched.expires_at is None


class TestReapOffboardedUsersNotify:

    async def _seed(self, name, uid, status_link_obj, expires_at):
        await User(
            name=name, email=f'{name}@example.edu', uid=uid, gid=uid,
            fullname=name.capitalize(), home_directory=f'/home/{name}',
            type='user', status=status_link_obj, expires_at=expires_at,
        ).insert()

    async def test_deactivation_sends_email_only_to_reaped(self, beanie_client):
        now = datetime(2026, 5, 1)
        offboarding = await status_link('offboarding')
        await self._seed('past', 41001, offboarding, now - timedelta(days=1))
        await self._seed('future', 41002, offboarding, now + timedelta(days=5))
        sent, notify = _collector()

        reaped = await ReapOffboardedUsers.run(
            beanie_client, None, now=now, notifier=notify,
        )
        assert reaped == ['past']
        assert len(sent) == 1
        assert isinstance(sent[0], AccountDeactivatedEmail)
        assert sent[0].emails == ['past@example.edu']

    async def test_notify_failure_does_not_block_reap(self, beanie_client):
        now = datetime(2026, 5, 1)
        offboarding = await status_link('offboarding')
        await self._seed('past2', 41003, offboarding, now - timedelta(days=1))

        async def boom(mail):
            raise RuntimeError('notify endpoint down')

        reaped = await ReapOffboardedUsers.run(
            beanie_client, None, now=now, notifier=boom,
        )
        assert reaped == ['past2']
        fetched = await User.find_one(
            User.name == 'past2', fetch_links=True, nesting_depth=1,
        )
        assert fetched.status.status_name == 'inactive'


# ---------------------------------------------------------------------------
# create_user_from_iam — build a User entirely from queried IAM data
# ---------------------------------------------------------------------------


# Richer than PERSON_JANE: carries the campusEmail / dFullName that
# _iam_user_fields requires.
PERSON_RICH = {
    'iamId': '1000000001',
    'mothraId': '01000001',
    'userId': 'jdoe',
    'campusEmail': 'jdoe@ucdavis.edu',
    'dFullName': 'Jane Doe',
    'oFullName': 'Jane O Doe',
    'isEmployee': True,
    'isStaff': True,
    'isHSEmployee': False,
    'isFaculty': False,
    'isStudent': False,
    'isExternal': False,
}


class TestIamUserFields:
    """_iam_user_fields: map an IAM person to CreateUser kwargs (uid==gid==mothra)."""

    def test_valid(self):
        fields = _iam_user_fields(PERSON_RICH, fallback_email=None)
        assert fields == {
            'name': 'jdoe', 'email': 'jdoe@ucdavis.edu',
            'uid': 1000001, 'gid': 1000001, 'fullname': 'Jane Doe',
        }

    def test_email_fallback(self):
        person = {k: v for k, v in PERSON_RICH.items() if k != 'campusEmail'}
        fields = _iam_user_fields(person, fallback_email='fallback@ucdavis.edu')
        assert fields['email'] == 'fallback@ucdavis.edu'

    def test_missing_userid(self):
        person = {k: v for k, v in PERSON_RICH.items() if k != 'userId'}
        with pytest.raises(ValueError, match='kerberos username'):
            _iam_user_fields(person, fallback_email=None)

    def test_missing_mothra(self):
        person = {k: v for k, v in PERSON_RICH.items() if k != 'mothraId'}
        with pytest.raises(ValueError, match='mothraId'):
            _iam_user_fields(person, fallback_email=None)

    def test_missing_email(self):
        person = {k: v for k, v in PERSON_RICH.items() if k != 'campusEmail'}
        with pytest.raises(ValueError, match='no email'):
            _iam_user_fields(person, fallback_email=None)

    def test_missing_fullname(self):
        person = {k: v for k, v in PERSON_RICH.items()
                  if k not in ('dFullName', 'oFullName')}
        with pytest.raises(ValueError, match='full name'):
            _iam_user_fields(person, fallback_email=None)


class TestResolveIamIdByEmail:

    async def test_hit(self):
        def handler(request):
            if '/iam/people/contactinfo/search' in request.url.path:
                return _iam_response([{'iamId': '1000000001',
                                       'email': 'jdoe@ucdavis.edu'}])
            return httpx.Response(404, content=b'')
        async with make_iam_api(handler) as api:
            rec = await api.resolve_iam_id_by_email('jdoe@ucdavis.edu')
        assert rec['iamId'] == '1000000001'

    async def test_empty_returns_missing(self):
        def handler(request):
            return _iam_response([])
        async with make_iam_api(handler) as api:
            assert await api.resolve_iam_id_by_email('nope@x.test') is IAM_MISSING


# ---------------------------------------------------------------------------
# find_user_bundle / `ng iam query` — lookup without a cheeto User
# ---------------------------------------------------------------------------


class TestFindUserBundle:
    """Each identifier kind resolves through its own search endpoint, then
    the same person fetch."""

    def _api(self, seen, **kwargs):
        kwargs.setdefault('person', [PERSON_RICH])
        return make_iam_api(make_iam_handler(
            on_request=lambda req: seen.append(req), **kwargs,
        ))

    @staticmethod
    def _paths(seen):
        return [req.url.path for req in seen]

    async def test_by_username(self):
        seen = []
        async with self._api(seen) as api:
            bundle = await api.find_user_bundle('username', 'jdoe')
        assert bundle.person == PERSON_RICH
        assert self._paths(seen)[:2] == [
            '/iam/people/prikerbacct/search', '/iam/people/1000000001',
        ]
        assert seen[0].url.params['userId'] == 'jdoe'

    async def test_by_email(self):
        seen = []
        async with self._api(seen, contact=[{'iamId': '1000000001'}]) as api:
            bundle = await api.find_user_bundle('email', 'jdoe@ucdavis.edu')
        assert bundle.person == PERSON_RICH
        assert self._paths(seen)[:2] == [
            '/iam/people/contactinfo/search', '/iam/people/1000000001',
        ]
        assert seen[0].url.params['email'] == 'jdoe@ucdavis.edu'

    async def test_by_iam_id_skips_the_search(self):
        seen = []
        async with self._api(seen) as api:
            bundle = await api.find_user_bundle('iam_id', 1000000001)
        assert bundle.person == PERSON_RICH
        assert self._paths(seen)[0] == '/iam/people/1000000001'

    @pytest.mark.parametrize('mothra_id', [1000001, '1000001', '01000001'])
    async def test_by_mothra_id_sends_padded_form(self, mothra_id):
        # IAM only matches the zero-padded 8-digit string.
        seen = []
        async with self._api(seen) as api:
            bundle = await api.find_user_bundle('mothra_id', mothra_id)
        assert bundle.person == PERSON_RICH
        assert self._paths(seen)[:2] == [
            '/iam/people/search', '/iam/people/1000000001',
        ]
        assert seen[0].url.params['mothraId'] == '01000001'

    @pytest.mark.parametrize('key, value', [
        ('username', 'ghost'),
        ('email', 'ghost@x.test'),
        ('iam_id', 1),
        ('mothra_id', 1),
    ])
    async def test_unresolved_returns_missing(self, key, value):
        seen = []
        async with self._api(seen, person=[]) as api:
            assert await api.find_user_bundle(key, value) is IAM_MISSING
        # One search (or one direct person fetch), nothing after the miss.
        assert len(seen) == 1

    async def test_resolved_but_no_person_returns_missing(self):
        seen = []
        async with self._api(seen, person=[],
                             prikerb=[{'iamId': '1000000001'}]) as api:
            assert await api.find_user_bundle('username', 'jdoe') is IAM_MISSING

    async def test_unknown_key_raises(self):
        async with self._api([]) as api:
            with pytest.raises(ValueError, match='Unknown IAM lookup key'):
                await api.find_user_bundle('uid', 1000001)

    async def test_resolve_iam_id_stops_before_the_person_fetch(self):
        seen = []
        async with self._api(seen) as api:
            assert await api.resolve_iam_id('username', 'jdoe') == 1000000001
            assert await api.resolve_iam_id('mothra_id', 1000001) == 1000000001
        assert self._paths(seen) == [
            '/iam/people/prikerbacct/search', '/iam/people/search',
        ]

    async def test_resolve_iam_id_passes_an_iam_id_through(self):
        # No request: only get_person decides if the person exists.
        seen = []
        async with self._api(seen, person=[]) as api:
            assert await api.resolve_iam_id('iam_id', '1000000001') == 1000000001
        assert seen == []

    async def test_resolve_iam_id_missing(self):
        async with self._api([], person=[]) as api:
            assert await api.resolve_iam_id('email', 'ghost@x.test') is IAM_MISSING

    async def test_transient_error_propagates(self):
        async with make_iam_api(make_iam_handler(raise_transport=True)) as api:
            with pytest.raises(IAMTransientError):
                await api.find_user_bundle('mothra_id', 1000001)


class TestIamQueryCmd:
    """`ng iam query`: no User document exists in any of these tests."""

    @staticmethod
    def _args(**ident):
        from types import SimpleNamespace
        args = dict(user=None, email=None, iam_id=None, mothra_id=None,
                    yaml=True, config=SimpleNamespace(ucdiam=None))
        args.update(ident)
        return SimpleNamespace(**args)

    @staticmethod
    async def _run(monkeypatch, args, handler):
        # @commands.register wraps the coroutine in a ponderosa SubCmd.
        from cheeto.cmds.ng import iam as iam_cmds
        monkeypatch.setattr(iam_cmds, 'AsyncIAMAPI',
                            lambda cfg: make_iam_api(handler))
        use_plain_console(monkeypatch, iam_cmds)
        return await iam_cmds.iam_query_cmd.func(args)

    @pytest.mark.parametrize('ident', [
        {'user': 'jdoe'},
        {'iam_id': 1000000001},
        {'mothra_id': '01000001'},
    ])
    async def test_yaml_output(self, monkeypatch, capsys, ident):
        from ruamel.yaml import YAML
        handler = make_iam_handler(
            person=[PERSON_RICH], associations=[ASSOC_JANE_DEPT_A],
            division={'ORG-A': [DIVISION_A]},
        )
        rc = await self._run(monkeypatch, self._args(**ident), handler)
        assert rc == 0
        assert await User.find_all().count() == 0
        data = YAML(typ='safe').load(capsys.readouterr().out)
        assert data['username'] == 'jdoe'
        assert data['fullname'] == 'Jane Doe'
        assert data['email'] == 'jdoe@ucdavis.edu'
        assert data['iam_id'] == 1000000001
        assert data['mothra_id'] == 1000001
        assert data['user_types'] == ['employee', 'staff']
        assert data['associations'] == [{
            'org_name': 'EXAMPLE COLLEGE A',
            'dept_name': 'EXAMPLE DEPARTMENT A',
            'title': 'STAFF-TITLE',
            'title_type': 'Staff',
        }]

    async def test_panel_output(self, monkeypatch, capsys):
        handler = make_iam_handler(person=[PERSON_RICH])
        rc = await self._run(
            monkeypatch, self._args(user='jdoe', yaml=False), handler,
        )
        assert rc == 0
        captured = capsys.readouterr()
        assert captured.out == ''
        assert 'IAM query: jdoe' in captured.err
        assert 'jdoe@ucdavis.edu' in captured.err

    async def test_miss_returns_1(self, monkeypatch, capsys):
        rc = await self._run(monkeypatch, self._args(email='ghost@x.test'),
                             make_iam_handler(person=[]))
        assert rc == 1
        captured = capsys.readouterr()
        assert captured.out == ''
        assert 'No IAM record for email ghost@x.test' in captured.err

    async def test_transient_error_returns_1(self, monkeypatch, capsys):
        rc = await self._run(monkeypatch, self._args(iam_id=1000000001),
                             make_iam_handler(person_status=503))
        assert rc == 1
        captured = capsys.readouterr()
        assert captured.out == ''
        assert 'IAM query failed' in captured.err

    def test_mothra_id_argtype(self):
        from argparse import ArgumentTypeError
        from cheeto.cmds.ng.iam import _mothra_id_arg
        assert _mothra_id_arg('1000001') == '01000001'
        with pytest.raises(ArgumentTypeError, match='Invalid Mothra ID'):
            _mothra_id_arg('jdoe')


class TestCreateUserFromIAM:

    def _handler(self, *, with_email=False):
        base = make_iam_handler(person=[PERSON_RICH])

        def handler(request):
            if with_email and '/iam/people/contactinfo/search' in request.url.path:
                return _iam_response([{'iamId': '1000000001'}])
            return base(request)
        return handler

    async def _assert_jdoe(self):
        user = await User.find_one(User.name == 'jdoe', fetch_links=True,
                                   nesting_depth=1)
        assert user is not None
        assert user.uid == 1000001
        assert user.gid == 1000001
        assert user.email == 'jdoe@ucdavis.edu'
        assert user.fullname == 'Jane Doe'
        assert user.type == 'user'
        assert set(await resolve_access_names(user.access)) == {
            'slurm', 'login-ssh',
        }
        # snapshot populated by the chained SyncUserIAM
        assert user.iam is not None
        assert user.iam.iam_status == 'present'
        assert user.iam.person.mothra_id == 1000001
        # personal group carries the same gid
        group = await Group.find_one(Group.name == 'jdoe')
        assert group is not None and group.gid == 1000001

    async def test_by_username(self, beanie_client):
        async with make_iam_api(self._handler()) as api:
            user = await create_user_from_iam(
                beanie_client, None, iam_api=api, identifier='jdoe',
                access=['slurm', 'login-ssh'],
            )
        assert user.name == 'jdoe'
        await self._assert_jdoe()

    async def test_by_email(self, beanie_client):
        async with make_iam_api(self._handler(with_email=True)) as api:
            user = await create_user_from_iam(
                beanie_client, None, iam_api=api,
                identifier='jdoe@ucdavis.edu', access=['slurm', 'login-ssh'],
            )
        assert user.name == 'jdoe'
        await self._assert_jdoe()

    async def test_no_iam_record_raises(self, beanie_client):
        def handler(request):
            return _iam_response([])
        async with make_iam_api(handler) as api:
            with pytest.raises(ValueError, match='No IAM record'):
                await create_user_from_iam(
                    beanie_client, None, iam_api=api, identifier='ghost',
                )

    async def test_duplicate_user_raises(self, beanie_client):
        async with make_iam_api(self._handler()) as api:
            await create_user_from_iam(
                beanie_client, None, iam_api=api, identifier='jdoe',
                access=['slurm', 'login-ssh'],
            )
            with pytest.raises(ValueError, match='already exists'):
                await create_user_from_iam(
                    beanie_client, None, iam_api=api, identifier='jdoe',
                )


# ---------------------------------------------------------------------------
# SendUserEmail — audit-logged sending
# ---------------------------------------------------------------------------


class TestSendUserEmail:

    async def test_logs_rendered_email_to_history(self, beanie_client, monkeypatch):
        from ..operations import SendUserEmail

        captured: list = []

        async def fake_send(mail, client):
            captured.append(mail)
            return True

        monkeypatch.setattr('cheeto.operations.email.send_email', fake_send)

        mail = AccountDeactivatedEmail(to=['x@y.test'], username='jdoe')
        sent = await SendUserEmail.run(
            beanie_client, None, mail=mail, hippo_client=None,
        )
        assert sent is True
        assert captured == [mail]

        hist = await History.find_one(History.op == 'send_user_email')
        assert hist is not None
        assert hist.changes['email_type'] == 'AccountDeactivatedEmail'
        assert hist.changes['subject'] == 'UCD HPC: Account Deactivated'
        assert hist.changes['to'] == ['x@y.test']
        assert hist.changes['cc'] == []
        assert hist.changes['sent'] is True
        assert 'jdoe' in hist.changes['body']

    async def test_failed_send_still_logged(self, beanie_client, monkeypatch):
        from ..operations import SendUserEmail

        async def fake_send(mail, client):
            return False

        monkeypatch.setattr('cheeto.operations.email.send_email', fake_send)

        mail = AccountDeactivatedEmail(to=['x@y.test'], username='jdoe')
        sent = await SendUserEmail.run(
            beanie_client, None, mail=mail, hippo_client=None,
        )
        assert sent is False

        hist = await History.find_one(History.op == 'send_user_email')
        assert hist is not None
        assert hist.changes['sent'] is False
        assert 'jdoe' in hist.changes['body']


class TestFindRestorableUsers:

    async def _seed(self, name, uid, *, status, iam):
        u = User(
            name=name, email=f'{name}@example.edu',
            uid=uid, gid=uid, fullname=name.capitalize(),
            home_directory=f'/home/{name}', type='user',
            status=await status_link(status), iam=iam,
        )
        await u.insert()
        return u

    async def test_lists_inactive_with_present_iam(self, beanie_client):
        from ..queries import find_restorable_users
        now = datetime(2026, 5, 1)
        # UCDIAMInfo defaults iam_status='present'.
        await self._seed('returned', 40001, status='inactive',
                         iam=UCDIAMInfo(
                             person=UCDIAMPerson(iam_id=1, mothra_id=1),
                             last_seen_at=now,
                         ))
        await self._seed('stillgone', 40002, status='inactive',
                         iam=UCDIAMInfo(iam_status='missing'))
        await self._seed('activeuser', 40003, status='active',
                         iam=UCDIAMInfo(
                             person=UCDIAMPerson(iam_id=2, mothra_id=2),
                         ))
        await self._seed('noiam', 40004, status='inactive', iam=None)

        users = await find_restorable_users()
        assert [u.name for u in users] == ['returned']

    async def test_status_names_widen_scope(self, beanie_client):
        from ..queries import find_restorable_users
        await self._seed('inact', 40011, status='inactive',
                         iam=UCDIAMInfo(
                             person=UCDIAMPerson(iam_id=3, mothra_id=3),
                         ))
        await self._seed('disab', 40012, status='disabled',
                         iam=UCDIAMInfo(
                             person=UCDIAMPerson(iam_id=4, mothra_id=4),
                         ))
        await self._seed('offb', 40013, status='offboarding',
                         iam=UCDIAMInfo(
                             person=UCDIAMPerson(iam_id=5, mothra_id=5),
                         ))

        assert [u.name for u in await find_restorable_users()] == ['inact']
        wide = await find_restorable_users(
            status_names=('inactive', 'disabled', 'offboarding'),
        )
        assert [u.name for u in wide] == ['disab', 'inact', 'offb']

    async def test_unknown_status_names_empty(self, beanie_client):
        from ..queries import find_restorable_users
        assert await find_restorable_users(status_names=('nonesuch',)) == []
