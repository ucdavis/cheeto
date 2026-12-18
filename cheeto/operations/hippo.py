"""Async port of the HiPPO event processor.

Mirrors the handler-dispatch design in cheeto/hippo.py but targets the
beanie stack. Each handler orchestrates existing ng Operations so every
hippo-driven DB mutation shows up in the History audit log.

`HippoEventProcessor` handles the pending events HiPPO serves and never
touches an event again once it is terminal. `ReprocessHippoEvent` is the way
back for a `Failed` event: it runs the handler again from the payload stored
on the `HippoEvent` record.
"""

from __future__ import annotations

import logging
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, ClassVar

from beanie.operators import In
from pymongo import AsyncMongoClient

from ..config import HippoConfig
from ..constants import HIPPO_EVENT_ACTIONS
from ..hippo import filter_events, hippoapi_client
from ..hippoapi import AuthenticatedClient
from ..hippoapi.api.event_queue import (
    event_queue_pending_events,
    event_queue_update_status,
)
from ..hippoapi.models.queued_event_account_model import QueuedEventAccountModel
from ..hippoapi.models.queued_event_data_model import QueuedEventDataModel
from ..hippoapi.models.queued_event_model import QueuedEventModel
from ..hippoapi.models.queued_event_update_model import QueuedEventUpdateModel
from ..iam_async import IAM_MISSING, AsyncIAMAPI, IAMMissing
from ..mail import (
    Email,
    NewAccountEmail,
    NewMembershipEmail,
    NewSponsorEmail,
    RemovedFromGroupEmail,
    UpdateSSHKeyEmail,
)
from ..models.group import Group
from ..models.group_membership import GroupMembership
from ..models.hippo import HippoEvent
from ..models.site import Site
from ..models.user import User
from .base import Operation
from .email import SendUserEmail
from .group_membership import AddGroupMember, RemoveGroupMember
from .group import CreateGroupFromSponsor
from .storage import CreateHomeStorage
from .user import AddUserAccess, AddUserSshKey, CreateUser
from .user_site import AddSiteUser


logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


_HIPPO_ACCESS_MAP = {
    'OpenOnDemand': 'ondemand',
    'SshKey': 'login-ssh',
}


def _hippo_to_cheeto_access(access_types: list[str] | None) -> set[str]:
    if not access_types:
        return set()
    return {
        _HIPPO_ACCESS_MAP[t] for t in access_types if t in _HIPPO_ACCESS_MAP
    }


# ---------------------------------------------------------------------------
# Handler context + base classes
# ---------------------------------------------------------------------------


# ParsedEventContext and HippoContext are plain classes, not dataclasses.
# `@dataclass` looks up each string annotation's name on the module to find
# ClassVar/InitVar fields, and under PEP 810 lazy imports that lookup reifies
# the import: defining HippoContext would load pymongo and beanie. This module
# is loaded whenever the op registry is built (it holds ReprocessHippoEvent),
# so its import must stay light. See cheeto/__init__.py.


class ParsedEventContext:

    def __init__(self, *, sitename: str, username: str,
                 hippo_account: QueuedEventAccountModel) -> None:
        self.sitename = sitename
        self.username = username
        self.hippo_account = hippo_account


def _parse_event(event: QueuedEventDataModel,
                 config: HippoConfig) -> ParsedEventContext:
    account = event.accounts[0]
    raw_cluster = event.cluster or ''
    sitename = config.site_aliases.get(raw_cluster, raw_cluster).lower()
    return ParsedEventContext(
        sitename=sitename,
        username=account.kerberos,
        hippo_account=account,
    )


class HippoContext:

    def __init__(self, *,
                 client: AsyncMongoClient,
                 hippo_client: AuthenticatedClient,
                 config: HippoConfig,
                 event_record: HippoEvent,
                 author: User | None = None,
                 iam_api: AsyncIAMAPI | None = None) -> None:
        self.client = client
        self.hippo_client = hippo_client
        self.config = config
        self.event_record = event_record
        self.author = author
        # Only CreateAccount uses it, and only for an event with no Mothra ID.
        self.iam_api = iam_api


class MissingMothraIDError(ValueError):
    """A CreateAccount event carries no Mothra ID and IAM cannot supply one.

    Usually temporary: a TAF or external account can reach HiPPO before its
    data propagates in IAM, which is where HiPPO reads the Mothra ID from.
    Distinct from other handler failures so a caller can tell 'retry later'
    (`ReprocessHippoEvent`) from a real fault."""


class BaseHippoHandler(ABC):
    """Abstract base for async hippo event handlers."""

    action: ClassVar[str]

    @abstractmethod
    async def handle(self,
                     event: QueuedEventDataModel,
                     context: HippoContext,
                     notify: bool = True) -> Any:
        ...


class AccountHippoHandler(BaseHippoHandler):
    """Template for handlers that operate on `event.accounts[0]`."""

    async def handle(self,
                     event: QueuedEventDataModel,
                     context: HippoContext,
                     notify: bool = True) -> Any:
        parsed = _parse_event(event, context.config)
        logger.info(
            '[%s] handling for user=%s site=%s',
            self.action, parsed.username, parsed.sitename,
        )
        result = await self._execute(event, parsed, context)
        await self._maybe_notify(event, parsed, context, notify, result)
        return result

    @abstractmethod
    async def _execute(self,
                       event: QueuedEventDataModel,
                       parsed: ParsedEventContext,
                       context: HippoContext) -> Any:
        ...

    async def _maybe_notify(self,
                            event: QueuedEventDataModel,
                            parsed: ParsedEventContext,
                            context: HippoContext,
                            notify: bool,
                            result: Any) -> None:
        # Default: no-op. Override to send an email.
        return None


# ---------------------------------------------------------------------------
# Concrete handlers
# ---------------------------------------------------------------------------


class UpdateSshKeyHandler(AccountHippoHandler):
    action = 'UpdateSshKey'

    async def _execute(self, event, parsed, context):
        from ..models.user import SshKey as SshKeyModel
        user = await User.find_one(User.name == parsed.username)
        if user is None:
            raise ValueError(f'User {parsed.username} does not exist')
        key = parsed.hippo_account.key
        if key:
            # The bulk delete bypasses SshKey's LDAP-dirty propagation hook,
            # but the paired insert below fires it — the user is re-dirtied.
            await SshKeyModel.find(SshKeyModel.user.id == user.id).delete()
            await SshKeyModel(key=key, user=user).insert()
        await AddUserAccess.run(
            context.client, context.author,
            name=parsed.username, access='login-ssh',
        )
        context.event_record.target_user = user
        return user

    async def _maybe_notify(self, event, parsed, context, notify, result):
        if not notify:
            return
        site = await Site.find_one(Site.name == parsed.sitename)
        sitefqdn = site.fqdn if site else parsed.sitename
        mail = UpdateSSHKeyEmail(
            to=[parsed.hippo_account.email],
            username=parsed.username,
            sitename=parsed.sitename,
            sitefqdn=sitefqdn,
        )
        await SendUserEmail.run(
            context.client, context.author,
            mail=mail, hippo_client=context.hippo_client,
        )


class CreateAccountHandler(BaseHippoHandler):
    """Create user (if new), add to site, apply access, create home storage, add to groups."""

    action = 'CreateAccount'

    async def handle(self, event, context, notify=True):
        parsed = _parse_event(event, context.config)
        logger.info(
            '[CreateAccount] user=%s site=%s', parsed.username, parsed.sitename,
        )

        site = await Site.find_one(Site.name == parsed.sitename)
        if site is None:
            raise ValueError(f'Site {parsed.sitename} does not exist')

        user = await self._ensure_user(parsed, context)

        existing_on_site = await self._on_site(user.id, site.id)
        if not existing_on_site:
            await AddSiteUser.run(
                context.client, context.author,
                user_name=parsed.username, site_name=parsed.sitename,
            )

        access = _hippo_to_cheeto_access(parsed.hippo_account.access_types or [])
        access.add('slurm')
        if access:
            await AddUserAccess.run(
                context.client, context.author,
                name=parsed.username, access=sorted(access),
            )

        await self._ensure_home_storage(parsed, user, site, context)

        added_groups: list[Group] = []
        for group_ref in (event.groups or []):
            grp = await self._add_to_group(
                parsed.username, group_ref.name, parsed.sitename, context,
            )
            if grp is not None:
                added_groups.append(grp)

        context.event_record.target_user = user
        context.event_record.target_groups = added_groups
        context.event_record.target_groupnames = [g.name for g in (event.groups or [])]

        if notify:
            mail = await self._build_email(parsed, user, site)
            await SendUserEmail.run(
                context.client, context.author,
                mail=mail, hippo_client=context.hippo_client,
            )
        return user

    async def _ensure_user(self, parsed: ParsedEventContext,
                           context: HippoContext) -> User:
        # Also applies the SSH key carried on the event: for an existing user we
        # run an update (replace) op; for a new user CreateUser sets it inline.
        acct = parsed.hippo_account
        key = acct.key or None  # Unset / None / '' -> None
        existing = await User.find_one(User.name == parsed.username)
        if existing is not None:
            if key:
                await AddUserSshKey.run(
                    context.client, context.author,
                    name=parsed.username, key=key, replace=True,
                )
            return existing
        # HiPPO identities carry mothra/iam ids we could fold into User.iam, but
        # UCDIAMInfo requires both — skip until we cross-walk properly.
        mothra_id = await self._resolve_mothra_id(parsed, context)
        user, _ = await CreateUser.run(
            context.client, context.author,
            name=parsed.username,
            email=acct.email,
            uid=mothra_id,
            fullname=acct.name,
            gid=mothra_id,
            home_directory=f'/home/{parsed.username}',
            ssh_key=key,
        )
        return user

    async def _resolve_mothra_id(self, parsed: ParsedEventContext,
                                 context: HippoContext) -> int:
        """The Mothra ID a new user's uid and gid come from: the event's own
        value, else the IAM person record for the event's IAM ID (or, when
        the event has none, for the kerberos username).

        Raises MissingMothraIDError when neither source has one, and
        ValueError when the IAM record is for a different username: a uid
        must never come from another person's record."""
        acct = parsed.hippo_account
        if acct.mothra:
            return int(acct.mothra)

        who = f'{parsed.username} (IAM ID {acct.iam or "unknown"})'
        hint = 'retry later with `cheeto ng hippo reprocess`'
        iam_api = context.iam_api
        if iam_api is None:
            raise MissingMothraIDError(
                f'HiPPO sent no Mothra ID for {who} and no IAM client is '
                f'available to look it up; {hint}'
            )

        if acct.iam:
            iam_id = int(acct.iam)
        else:
            iam_id = await iam_api.resolve_iam_id('username', parsed.username)
        person = IAM_MISSING
        if not isinstance(iam_id, IAMMissing):
            person = await iam_api.get_person(iam_id)
        if isinstance(person, IAMMissing):
            raise MissingMothraIDError(
                f'HiPPO sent no Mothra ID for {who} and IAM has no person '
                f'record; {hint}'
            )

        iam_username = person.get('userId')
        if iam_username and iam_username != parsed.username:
            raise ValueError(
                f'IAM ID {iam_id} belongs to {iam_username!r}, not '
                f'{parsed.username!r}; will not take a uid from it'
            )
        mothra = person.get('mothraId')
        if not mothra:
            raise MissingMothraIDError(
                f'HiPPO sent no Mothra ID for {who} and IAM has none yet; '
                f'{hint}'
            )
        logger.info(
            '[CreateAccount] Mothra ID for %s resolved from IAM ID %s',
            parsed.username, iam_id,
        )
        return int(mothra)

    async def _on_site(self, user_id, site_id) -> bool:
        from ..models.user_site_info import UserSiteInfo
        found = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user_id,
            UserSiteInfo.site.id == site_id,
        )
        return found is not None

    async def _ensure_home_storage(self, parsed, user, site, context):
        # Provision the user's home from the site's storage defaults — parent
        # volume, quota, and mount mechanism all come from `site.storage`
        # (CreateHomeStorage resolves them), so no host info from the event
        # payload is needed.
        try:
            await CreateHomeStorage.run(
                context.client, context.author,
                user_name=parsed.username, site_name=parsed.sitename,
            )
        except ValueError as e:
            # No site storage defaults configured yet, or the home already
            # exists (re-processed event). Either way, don't fail account
            # creation over storage — log and move on.
            logger.warning(
                'home storage not created for %s on %s: %s',
                parsed.username, parsed.sitename, e,
            )

    async def _add_to_group(self, username: str, groupname: str,
                            sitename: str,
                            context: HippoContext) -> Group | None:
        grp = await Group.find_one(Group.name == groupname)
        if grp is None:
            logger.warning('group %s does not exist, skipping', groupname)
            return None
        try:
            await AddGroupMember.run(
                context.client, context.author,
                group_name=groupname, user_name=username,
                site_name=sitename,
            )
        except Exception as e:
            logger.warning('could not add %s to %s: %s', username, groupname, e)
            return None
        return grp

    async def _build_email(self, parsed, user, site) -> Email:
        # Gather the user's groups + slurm associations at this site for the
        # email body — reuse the existing queries package.
        from ..queries.slurm import user_slurm_at_site
        slurm = await user_slurm_at_site(user, site)
        slurm_accounts = {
            entry['group'].name: {
                'partitions': sorted({a.partition.name for a in entry['slurm'].associations}),
                'qoses': sorted({a.qos.name for a in entry['slurm'].associations}),
            }
            for entry in [
                {'group': e.group, 'slurm': e.slurm} for e in slurm
            ]
        }
        group_storages: list = []  # no storage query ported yet
        return NewAccountEmail(
            to=[parsed.hippo_account.email],
            username=parsed.username,
            groups=sorted({e.group.name for e in slurm}),
            sitename=parsed.sitename,
            sitefqdn=site.fqdn,
            slurm_accounts=slurm_accounts,
            group_storages=group_storages,
        )


class AddAccountToGroupHandler(AccountHippoHandler):
    action = 'AddAccountToGroup'

    async def _execute(self, event, parsed, context):
        user = await User.find_one(User.name == parsed.username)
        if user is None:
            raise ValueError(f'User {parsed.username} does not exist')
        added: list[Group] = []
        for group_ref in (event.groups or []):
            grp = await Group.find_one(Group.name == group_ref.name)
            if grp is None:
                logger.warning('group %s not in new db, skipping', group_ref.name)
                continue
            await AddGroupMember.run(
                context.client, context.author,
                group_name=group_ref.name, user_name=parsed.username,
                site_name=parsed.sitename,
            )
            added.append(grp)
        context.event_record.target_user = user
        context.event_record.target_groups = added
        context.event_record.target_groupnames = [g.name for g in (event.groups or [])]
        return user, added

    async def _maybe_notify(self, event, parsed, context, notify, result):
        if not notify:
            return
        user, _added = result
        site = await Site.find_one(Site.name == parsed.sitename)
        if site is None:
            return
        from ..queries.slurm import user_slurm_at_site
        slurm_entries = await user_slurm_at_site(user, site)
        slurm_accounts = {
            e.group.name: {
                'partitions': sorted({a.partition.name for a in e.slurm.associations}),
                'qoses': sorted({a.qos.name for a in e.slurm.associations}),
            }
            for e in slurm_entries
        }
        mail = NewMembershipEmail(
            to=[parsed.hippo_account.email],
            username=parsed.username,
            groups=sorted({e.group.name for e in slurm_entries}),
            sitename=parsed.sitename,
            sitefqdn=site.fqdn,
            slurm_accounts=slurm_accounts,
            group_storages=[],
        )
        await SendUserEmail.run(
            context.client, context.author,
            mail=mail, hippo_client=context.hippo_client,
        )


class RemoveAccountFromGroupHandler(AccountHippoHandler):
    action = 'RemoveAccountFromGroup'

    async def _execute(self, event, parsed, context):
        user = await User.find_one(User.name == parsed.username)
        if user is None:
            raise ValueError(f'User {parsed.username} does not exist')
        group_ref = event.groups[0]
        grp = await Group.find_one(Group.name == group_ref.name, fetch_links=True)
        if grp is None:
            raise ValueError(f'Group {group_ref.name} does not exist')
        await RemoveGroupMember.run(
            context.client, context.author,
            group_name=group_ref.name, user_name=parsed.username,
            site_name=parsed.sitename,
        )
        logger.info('Removed %s from %s', parsed.username, group_ref.name)
        context.event_record.target_user = user
        context.event_record.target_groups = [grp]
        context.event_record.target_groupnames = [group_ref.name]
        return user, grp

    async def _maybe_notify(self, event, parsed, context, notify, result):
        if not notify:
            return
        _user, grp = result
        # Sponsors are per-site now: pull the sponsor-role membership edges
        # for this group at this site and resolve the sponsor users.
        sponsors: list[tuple[str, str]] = []
        site = await Site.find_one(Site.name == parsed.sitename)
        if site is not None:
            edges = await GroupMembership.find(
                GroupMembership.group.id == grp.id,
                GroupMembership.site.id == site.id,
                fetch_links=True,
            ).to_list()
            sponsors = [
                (s.user.fullname or s.user.name, s.user.email)
                for s in edges if 'sponsor' in s.roles
            ]
        mail = RemovedFromGroupEmail(
            to=[parsed.hippo_account.email],
            group=grp.name,
            sitename=parsed.sitename,
            sponsors=sponsors,
        )
        await SendUserEmail.run(
            context.client, context.author,
            mail=mail, hippo_client=context.hippo_client,
        )


class CreateGroupHandler(BaseHippoHandler):
    action = 'CreateGroup'

    async def handle(self, event, context, notify=True):
        parsed = _parse_event(event, context.config)
        logger.info(
            '[CreateGroup] ensuring sponsor group for sponsor=%s site=%s',
            parsed.username, parsed.sitename,
        )
        sponsor = await User.find_one(User.name == parsed.username)
        if sponsor is None:
            raise ValueError(f'Sponsor {parsed.username} does not exist')
        # exist_ok: a PI already sponsoring on another cluster has the global
        # Group already; attach it to this site instead of failing the event.
        group = await CreateGroupFromSponsor.run(
            context.client, context.author,
            sponsor_name=parsed.username,
            site_name=parsed.sitename,
            exist_ok=True,
        )
        context.event_record.target_user = sponsor
        context.event_record.target_groups = [group]
        context.event_record.target_groupnames = [group.name]
        context.event_record.sponsor_username = parsed.username

        if notify:
            site = await Site.find_one(Site.name == parsed.sitename)
            sitefqdn = site.fqdn if site else parsed.sitename
            mail = NewSponsorEmail(
                to=[parsed.hippo_account.email],
                username=parsed.username,
                group=group.name,
                sitename=parsed.sitename,
                sitefqdn=sitefqdn,
            )
            await SendUserEmail.run(
                context.client, context.author,
                mail=mail, hippo_client=context.hippo_client,
            )
        return sponsor, group


# ---------------------------------------------------------------------------
# Handler registry
# ---------------------------------------------------------------------------


class HippoHandlerRegistry:
    def __init__(self) -> None:
        self._handlers: dict[str, BaseHippoHandler] = {}

    def register(self, handler: BaseHippoHandler) -> None:
        self._handlers[handler.action] = handler

    def get(self, action: str) -> BaseHippoHandler | None:
        return self._handlers.get(action)

    @classmethod
    def default(cls) -> HippoHandlerRegistry:
        reg = cls()
        reg.register(UpdateSshKeyHandler())
        reg.register(CreateAccountHandler())
        reg.register(AddAccountToGroupHandler())
        reg.register(RemoveAccountFromGroupHandler())
        reg.register(CreateGroupHandler())
        return reg


# ---------------------------------------------------------------------------
# Processor
# ---------------------------------------------------------------------------


async def _upsert_hippo_event(
    upstream: QueuedEventModel,
    config: HippoConfig,
) -> HippoEvent:
    """Find or create the HippoEvent record for an upstream queued event."""
    existing = await HippoEvent.find_one(
        HippoEvent.hippo_id == upstream.id,
        HippoEvent.hippo_endpoint == config.base_url,
    )
    if existing is not None:
        return existing

    data: QueuedEventDataModel = upstream.data
    raw_cluster = data.cluster or ''
    sitename = config.site_aliases.get(raw_cluster, raw_cluster).lower()
    site = await Site.find_one(Site.name == sitename) if sitename else None

    # Pull the primary account (if any) for easy querying
    target_username = None
    if data.accounts:
        target_username = data.accounts[0].kerberos
    target_user = None
    if target_username:
        target_user = await User.find_one(User.name == target_username)

    group_names = [g.name for g in (data.groups or [])]
    target_groups = []
    if group_names:
        target_groups = await Group.find(In(Group.name, group_names)).to_list()

    event = HippoEvent(
        hippo_id=upstream.id,
        hippo_endpoint=config.base_url,
        action=upstream.action,
        status=upstream.status,
        cluster=raw_cluster,
        site=site,
        target_username=target_username,
        target_user=target_user,
        target_groupnames=group_names,
        target_groups=target_groups,
        raw=upstream.to_dict(),
    )
    await event.insert()
    return event


class HippoEventProcessor:

    def __init__(self,
                 client: AsyncMongoClient,
                 config: HippoConfig,
                 registry: HippoHandlerRegistry | None = None,
                 author: User | None = None,
                 iam_api: AsyncIAMAPI | None = None) -> None:
        self.client = client
        self.config = config
        self.registry = registry or HippoHandlerRegistry.default()
        self.author = author
        self.iam_api = iam_api

    async def process(self,
                      post_back: bool = False,
                      event_type: str | None = None,
                      event_id: int | None = None) -> None:
        with hippoapi_client(self.config) as hippo_client:
            events = await event_queue_pending_events.asyncio(client=hippo_client) or []
            await self._process_events(
                list(filter_events(events, event_type, event_id)),
                hippo_client, post_back,
            )

    async def _process_events(self, events, hippo_client, post_back):
        for upstream in events:
            if upstream.status != 'Pending':
                continue
            record = await _upsert_hippo_event(upstream, self.config)

            if record.status in ('Complete', 'Failed', 'Canceled'):
                # Already processed locally (e.g. a previous run without
                # post_back); never re-handle or re-notify. If HiPPO still
                # serves the event as Pending we owe it a postback so it
                # stops.
                if post_back and record.posted_back_at is None:
                    if await _postback(hippo_client, upstream.id,
                                       record.status):
                        record.posted_back_at = datetime.now(timezone.utc)
                        await record.save()
                continue

            handler = self.registry.get(upstream.action)
            if handler is None:
                msg = f'no handler for action {upstream.action}'
                logger.error(msg)
                record.status = 'Failed'
                record.last_error = msg
                # Terminal, like the failure after max_tries below:
                # `/status/hippo` counts the failures by this time.
                record.completed_at = datetime.now(timezone.utc)
                if post_back and await _postback(hippo_client, upstream.id,
                                                 'Failed'):
                    record.posted_back_at = datetime.now(timezone.utc)
                await record.save()
                continue

            context = HippoContext(
                client=self.client,
                hippo_client=hippo_client,
                config=self.config,
                event_record=record,
                author=self.author,
                iam_api=self.iam_api,
            )

            record.n_tries = (record.n_tries or 0) + 1
            try:
                await handler.handle(upstream.data, context, notify=True)
            except Exception as exc:
                tb = traceback.format_exc()
                logger.critical(
                    'handler for %s failed (try %d/%d): %s',
                    upstream.action, record.n_tries, self.config.max_tries, exc,
                )
                record.last_error = tb
                if record.n_tries >= self.config.max_tries:
                    record.status = 'Failed'
                    record.completed_at = datetime.now(timezone.utc)
                    if post_back and await _postback(hippo_client,
                                                     upstream.id, 'Failed'):
                        record.posted_back_at = datetime.now(timezone.utc)
                await record.save()
                continue

            record.status = 'Complete'
            record.completed_at = datetime.now(timezone.utc)
            record.last_error = None
            if post_back and await _postback(hippo_client, upstream.id,
                                             'Complete'):
                record.posted_back_at = datetime.now(timezone.utc)
            await record.save()


async def _postback(client: AuthenticatedClient,
                    event_id: int,
                    status: str) -> bool:
    """Report a terminal status to the HiPPO API. Returns success: callers
    record `posted_back_at` only on a 200 so a failed postback is retried
    on a later run (without re-processing the event)."""
    body = QueuedEventUpdateModel(status=status, id=event_id)
    resp = await event_queue_update_status.asyncio_detailed(
        client=client, body=body,
    )
    if resp.status_code != 200:
        logger.error(
            'postback %s -> %s failed: status=%d',
            event_id, status, resp.status_code,
        )
        return False
    return True


# ---------------------------------------------------------------------------
# Reprocess a Failed event from its stored payload
# ---------------------------------------------------------------------------


@dataclass
class ReprocessHippoEventResult:
    """Compact result returned from ReprocessHippoEvent. `outcome` is
    'complete' or 'failed'; `error` is the one-line cause of a failure."""

    hippo_id: int
    action: str
    target_username: str | None
    outcome: str
    error: str | None = None
    posted_back: bool = False


class ReprocessHippoEvent(Operation):
    """Run the handler again for one `Failed` HippoEvent.

    The processor never re-handles a terminal event, and HiPPO stops serving
    an event once it got a `Failed` postback, so the event comes from the
    payload stored on the record (`HippoEvent.raw`), not from the HiPPO queue.
    Only an event of the configured endpoint (`config.base_url`) is eligible:
    the email and the postback go through that endpoint's client.

    A handler failure does not raise. The record stays `Failed` with the new
    traceback and the result says 'failed', so History records every attempt.
    On success the record becomes `Complete`; `Complete` is posted back to
    HiPPO only with `post_back`.

    ValueError (and no History entry) when the event cannot be reprocessed
    at all: no such record for this endpoint, not `Failed`, or no handler.
    """

    op_name = 'reprocess_hippo_event'

    # The handler runs its own Operations (each in its own transaction) and
    # does external I/O (IAM lookup, email, postback), so this op runs in a
    # bare session.
    transactional = False

    def __init__(
        self,
        client: AsyncMongoClient,
        author: User | None,
        *,
        hippo_id: int,
        config: HippoConfig,
        hippo_client: AuthenticatedClient,
        iam_api: AsyncIAMAPI | None = None,
        registry: HippoHandlerRegistry | None = None,
        notify: bool = True,
        post_back: bool = False,
    ) -> None:
        super().__init__(client, author)
        self.hippo_id = hippo_id
        self.config = config
        self.hippo_client = hippo_client
        self.iam_api = iam_api
        self.registry = registry or HippoHandlerRegistry.default()
        self.notify = notify
        self.post_back = post_back
        # Filled in by execute() so describe() can report on what happened.
        self._action: str = ''
        self._target_username: str | None = None
        self._outcome: str = ''
        self._error: str | None = None
        self._n_tries: int = 0
        self._posted_back = False

    async def execute(self, session) -> ReprocessHippoEventResult:
        record = await HippoEvent.find_one(
            HippoEvent.hippo_id == self.hippo_id,
            HippoEvent.hippo_endpoint == self.config.base_url,
        )
        if record is None:
            raise ValueError(
                f'No HippoEvent {self.hippo_id} for endpoint '
                f'{self.config.base_url}'
            )
        if record.status != 'Failed':
            raise ValueError(
                f'HippoEvent {self.hippo_id} is {record.status}; only a '
                f'Failed event can be reprocessed'
            )
        handler = self.registry.get(record.action)
        if handler is None:
            raise ValueError(
                f'No handler for action {record.action} '
                f'(HippoEvent {self.hippo_id})'
            )
        self._action = record.action
        self._target_username = record.target_username

        upstream = QueuedEventModel.from_dict(record.raw)
        context = HippoContext(
            client=self.client,
            hippo_client=self.hippo_client,
            config=self.config,
            event_record=record,
            author=self.author,
            iam_api=self.iam_api,
        )

        record.n_tries = (record.n_tries or 0) + 1
        self._n_tries = record.n_tries
        try:
            await handler.handle(upstream.data, context, notify=self.notify)
        except Exception as exc:
            logger.error(
                'reprocess of %s event %d failed: %s',
                record.action, self.hippo_id, exc,
            )
            record.last_error = traceback.format_exc()
            await record.save()
            self._outcome = 'failed'
            self._error = f'{type(exc).__name__}: {exc}'
            return self._build_result()

        record.status = 'Complete'
        record.completed_at = datetime.now(timezone.utc)
        record.last_error = None
        # The stored postback was for `Failed`. HiPPO does not know about
        # `Complete` until a postback for it succeeds.
        record.posted_back_at = None
        if self.post_back and await _postback(self.hippo_client,
                                              self.hippo_id, 'Complete'):
            record.posted_back_at = datetime.now(timezone.utc)
            self._posted_back = True
        await record.save()
        self._outcome = 'complete'
        return self._build_result()

    def _build_result(self) -> ReprocessHippoEventResult:
        return ReprocessHippoEventResult(
            hippo_id=self.hippo_id,
            action=self._action,
            target_username=self._target_username,
            outcome=self._outcome,
            error=self._error,
            posted_back=self._posted_back,
        )

    def describe(self) -> dict[str, Any]:
        return {
            'hippo_id': self.hippo_id,
            'hippo_endpoint': self.config.base_url,
            'action': self._action,
            'target_username': self._target_username,
            'outcome': self._outcome,
            'error': self._error,
            'n_tries': self._n_tries,
            'notify': self.notify,
            'post_back': self.post_back,
            'posted_back': self._posted_back,
        }
