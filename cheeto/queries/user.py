"""User lookup helpers — single-user finders and multi-filter listing.

`find_users` walks each filter into a set of user IDs and combines them
with AND/OR. Cross-collection filters (site, group) join through
UserSiteInfo / Group rather than via a single aggregation pipeline.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from beanie import PydanticObjectId
from beanie.operators import In

from ..models.base import link_target_id
from ..models.group import AccessGroup, Group, StatusGroup
from ..models.group_membership import GroupMembership
from ..models.group_site_info import GroupSiteInfo
from ..models.hippo import HippoEvent
from ..models.site import Site
from ..models.slurm import SlurmAccount
from ..models.storage import Storage, StorageVolume
from ..models.user import SshKey, User
from ..models.user_site_info import UserSiteInfo
from .access_status import resolve_access_names, resolve_status_name


Operator = Literal['AND', 'OR']


def effective_access_links(
    user: User, usi: UserSiteInfo | None,
) -> list:
    """Pick the access list that applies for `user` at the site of `usi`.
    Non-empty `usi.access` overrides; empty falls back to `user.access`."""
    if usi is not None and usi.access:
        return list(usi.access)
    return list(user.access)


def effective_status_link(user: User, usi: UserSiteInfo | None):
    """The status that applies for `user` at the site of `usi`: the per-site
    override (`usi.status`) if set, else the global `user.status`. Mirrors
    `effective_access_links`."""
    if usi is not None and usi.status is not None:
        return usi.status
    return user.status


async def effective_status_names_at_site(
    site: Site,
) -> dict[PydanticObjectId, str | None]:
    """User id -> effective status name at `site` for every user with a
    UserSiteInfo there: the per-site override (`usi.status`) if set, else the
    global `user.status`; None when neither resolves. Three queries regardless
    of population size — the site-wide form of `effective_status_link`."""
    usis = await UserSiteInfo.find(UserSiteInfo.site.id == site.id).to_list()
    if not usis:
        return {}
    user_ids = [link_target_id(usi.user) for usi in usis]
    users = await User.find(In(User.id, user_ids)).to_list()
    global_status = {u.id: link_target_id(u.status) for u in users}
    status_name = {
        sg.id: sg.status_name
        for sg in await StatusGroup.find_all().to_list()
    }
    out: dict[PydanticObjectId, str | None] = {}
    for usi in usis:
        user_id = link_target_id(usi.user)
        if usi.status is not None:
            sg_id = link_target_id(usi.status)
        else:
            sg_id = global_status.get(user_id)
        out[user_id] = status_name.get(sg_id)
    return out


async def find_user_site_info(user: User, site: Site) -> UserSiteInfo | None:
    """The `UserSiteInfo` for `(user, site)`; None when the user is not
    present at the site."""
    return await UserSiteInfo.find_one(
        UserSiteInfo.user.id == user.id,
        UserSiteInfo.site.id == site.id,
    )


async def list_user_site_infos(user: User) -> list[tuple[UserSiteInfo, Site]]:
    """Every `(UserSiteInfo, Site)` of `user`, sorted by site name. Two
    queries, no link fetch."""
    usis = await UserSiteInfo.find(UserSiteInfo.user.id == user.id).to_list()
    if not usis:
        return []
    sites = await Site.find(
        In(Site.id, [link_target_id(usi.site) for usi in usis]),
    ).to_list()
    site_by_id = {s.id: s for s in sites}
    rows = [
        (usi, site) for usi in usis
        if (site := site_by_id.get(link_target_id(usi.site))) is not None
    ]
    return sorted(rows, key=lambda row: row[1].name)


async def list_user_ssh_keys(user: User) -> list[SshKey]:
    """Every SshKey belonging to `user`."""
    return await SshKey.find(SshKey.user.id == user.id).to_list()


async def user_active_sites(user: User) -> list[str]:
    """Names of the sites where `user` is effectively active — the per-site
    status override (`UserSiteInfo.status`) if set, else the user's global
    `User.status`. Sorted."""
    usis = await UserSiteInfo.find(
        UserSiteInfo.user.id == user.id,
        fetch_links=True, nesting_depth=1,
    ).to_list()
    active: list[str] = []
    for usi in usis:
        status = effective_status_link(user, usi)
        if await resolve_status_name(status) == 'active':
            active.append(usi.site.name)
    return sorted(active)


async def user_site_overrides(user: User) -> list[dict]:
    """Per-site status/access overrides for every site the user has a
    UserSiteInfo on. `status` is the per-site StatusGroup name, or None when
    there's no override (inherit from `User.status`); `access` is the per-site
    access names, or `[]` (inherit from `User.access`). Sorted by site name."""
    usis = await UserSiteInfo.find(
        UserSiteInfo.user.id == user.id, fetch_links=True, nesting_depth=1,
    ).to_list()
    rows = [
        {
            'site': usi.site.name,
            'status': await resolve_status_name(usi.status),
            'access': await resolve_access_names(usi.access),
        }
        for usi in usis
    ]
    return sorted(rows, key=lambda r: r['site'])


# ---------------------------------------------------------------------------
# Single-user finders
# ---------------------------------------------------------------------------


async def find_user_by_name(name: str) -> User | None:
    return await User.find_one(User.name == name)


async def find_user_by_uid(uid: int) -> User | None:
    return await User.find_one(User.uid == uid)


async def find_user_by_email(email: str) -> User | None:
    return await User.find_one(User.email == email)


async def find_user(
    *,
    name: str | None = None,
    uid: int | None = None,
    email: str | None = None,
) -> User | None:
    """Look up a user by name, uid, or email. Exactly one identifier
    must be non-None; otherwise raises `ValueError`."""
    provided = [
        k for k, v in (('name', name), ('uid', uid), ('email', email))
        if v is not None
    ]
    if len(provided) != 1:
        raise ValueError(
            f'find_user requires exactly one of name/uid/email; got '
            f'{provided!r}'
        )
    if name is not None:
        return await find_user_by_name(name)
    if uid is not None:
        return await find_user_by_uid(uid)
    return await find_user_by_email(email)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Multi-filter listing
# ---------------------------------------------------------------------------


async def _ids_with_status(
    status_name: str, sitename: str | None = None,
) -> set[PydanticObjectId]:
    """Users whose effective status at the scope is `status_name`.

    Without `sitename`: matches users whose global `User.status` is the
    status.

    With `sitename`: applies override semantics. A user matches if either
      (a) they have a `UserSiteInfo` at the site whose `status` is set
          and is the status, OR
      (b) they have a `UserSiteInfo` at the site with no `status`
          AND their global `User.status` is the status.
    Users without a `UserSiteInfo` at the site never match (they have
    no presence there). So a user is in the result for at most one status
    name per site, the one `effective_status_link` picks.

    An unknown status name or site gives the empty set.
    """
    if sitename is None:
        sg = await StatusGroup.find_one(
            StatusGroup.status_name == status_name,
        )
        if sg is None:
            return set()
        users = await User.find(User.status.id == sg.id).to_list()
        return {u.id for u in users}

    site = await Site.find_one(Site.name == sitename)
    if site is None:
        return set()
    # Three queries for the whole site, and the same map that the Slurm
    # sync reads (`build_desired_slurm_state`).
    effective = await effective_status_names_at_site(site)
    return {
        user_id for user_id, name in effective.items() if name == status_name
    }


async def _ids_with_access(
    access_name: str, sitename: str | None = None,
) -> set[PydanticObjectId]:
    """Users whose effective access at the scope includes `access_name`.

    Without `sitename`: matches users whose global `User.access` contains
    the access link.

    With `sitename`: applies override semantics. A user matches if either
      (a) they have a `UserSiteInfo` at the site with non-empty
          `access` that contains the access link, OR
      (b) they have a `UserSiteInfo` at the site with empty `access`
          AND their global `User.access` contains the access link.
    Users without a `UserSiteInfo` at the site never match (they have
    no presence there).
    """
    ag = await AccessGroup.find_one(AccessGroup.access_name == access_name)
    if ag is None:
        return set()
    if sitename is None:
        users = await User.find(User.access.id == ag.id).to_list()
        return {u.id for u in users}

    site = await Site.find_one(Site.name == sitename)
    if site is None:
        return set()

    # Phase 1: usi.access overrides and contains the target.
    overriding = await UserSiteInfo.find(
        UserSiteInfo.site.id == site.id,
        UserSiteInfo.access.id == ag.id,
    ).to_list()
    ids = {usi.user.ref.id for usi in overriding}

    # Phase 2: usi.access is empty → fall through to user.access.
    fallback = await UserSiteInfo.find(
        UserSiteInfo.site.id == site.id,
        {'access': {'$size': 0}},
    ).to_list()
    fallback_user_ids = [usi.user.ref.id for usi in fallback]
    if fallback_user_ids:
        users = await User.find(
            In(User.id, fallback_user_ids),
            User.access.id == ag.id,
        ).to_list()
        ids |= {u.id for u in users}

    return ids


async def _ids_with_type(type_str: str) -> set[PydanticObjectId]:
    users = await User.find(User.type == type_str).to_list()
    return {u.id for u in users}


async def _ids_at_site(site_name: str) -> set[PydanticObjectId]:
    site = await Site.find_one(Site.name == site_name)
    if site is None:
        return set()
    usis = await UserSiteInfo.find(UserSiteInfo.site.id == site.id).to_list()
    return {usi.user.ref.id for usi in usis}


async def _ids_in_group(
    group_name: str, sitename: str | None = None,
) -> set[PydanticObjectId]:
    """Users who are `member`s of the named group. Without `sitename`,
    unions `member`-role edges across every site. With `sitename`, scopes
    to that site and unions in the whole-site population if the group is in
    `site.group.sticky` (via `effective_group_members`)."""
    group = await Group.find_one(
        Group.name == group_name, with_children=True,
    )
    if group is None:
        return set()
    if sitename is None:
        edges = await GroupMembership.find(
            GroupMembership.group.id == group.id,
        ).to_list()
        return {
            link_target_id(e.user) for e in edges if 'member' in e.roles
        }
    site = await Site.find_one(Site.name == sitename)
    if site is None:
        return set()
    from .group import effective_group_members
    return await effective_group_members(group, site)


async def find_users(
    *,
    status: str | None = None,
    access: str | None = None,
    type: str | None = None,
    site: str | None = None,
    group: str | None = None,
    operator: Operator = 'AND',
) -> list[User]:
    """Return users matching the given filters combined by `operator`.

    Each filter is optional; when none are given, returns every user
    sorted by name. Filters that resolve to no records produce empty
    ID sets, which under AND wipes the result and under OR leaves the
    remaining filters unaffected.

    When `site` is also supplied, the status and access filters use the
    effective values at that site: the per-site `UserSiteInfo` override
    if set, else the global `User.status` / `User.access`. They then match
    only users who have a `UserSiteInfo` at the site, also under OR. A
    user whose override differs from the global value matches on the
    override and not on the global value. Without `site`, only the global
    values count.
    """
    if operator not in ('AND', 'OR'):
        raise ValueError(f'operator must be AND or OR; got {operator!r}')

    id_sets: list[set[PydanticObjectId]] = []
    if status is not None:
        id_sets.append(await _ids_with_status(status, sitename=site))
    if access is not None:
        id_sets.append(await _ids_with_access(access, sitename=site))
    if type is not None:
        id_sets.append(await _ids_with_type(type))
    if site is not None:
        id_sets.append(await _ids_at_site(site))
    if group is not None:
        id_sets.append(await _ids_in_group(group, sitename=site))

    if not id_sets:
        return await User.find_all().sort('+name').to_list()

    if operator == 'AND':
        ids = set.intersection(*id_sets)
    else:
        ids = set.union(*id_sets)

    if not ids:
        return []
    return await User.find(
        In(User.id, list(ids)),
    ).sort('+name').to_list()


async def find_restorable_users(
    status_names: tuple[str, ...] = ('inactive',),
) -> list[User]:
    """Users whose cheeto status says they are gone but whose latest IAM
    snapshot is 'present' — people who regained UC Davis affiliation after
    the offboarding window closed, so the IAM sync's auto-restore (which
    only fires for 'offboarding') never reactivated them. Candidates for a
    manual `user status --status active`.

    Relies on the snapshot staying fresh: `SyncAllUsersIAM` re-syncs users
    of syncable type regardless of status, flipping `iam.iam_status` back
    to 'present' on a hit while leaving the status untouched.
    """
    sg_ids = []
    for name in status_names:
        sg = await StatusGroup.find_one(StatusGroup.status_name == name)
        if sg is not None:
            sg_ids.append(sg.id)
    if not sg_ids:
        return []
    return await User.find(
        In(User.status.id, sg_ids),
        User.iam.iam_status == 'present',
    ).sort('+name').to_list()


async def find_redundant_site_statuses() -> list[tuple[str, str, str]]:
    """Per-site status overrides that merely duplicate the user's global
    status (`usi.status` and `user.status` point at the same StatusGroup).
    Returns `(username, sitename, status_name)` rows, sorted. Batched: four
    queries regardless of population size."""
    users = await User.find_all().to_list()
    global_status = {u.id: link_target_id(u.status) for u in users}
    user_name = {u.id: u.name for u in users}

    usis = await UserSiteInfo.find_all().to_list()
    matched = [
        usi for usi in usis
        if usi.status is not None
        and global_status.get(link_target_id(usi.user))
        == link_target_id(usi.status)
    ]
    if not matched:
        return []

    site_ids = {link_target_id(usi.site) for usi in matched}
    site_name = {
        s.id: s.name
        for s in await Site.find(In(Site.id, list(site_ids))).to_list()
    }
    sg_ids = {link_target_id(usi.status) for usi in matched}
    sg_name = {
        sg.id: sg.status_name
        for sg in await StatusGroup.find(
            In(StatusGroup.id, list(sg_ids)),
        ).to_list()
    }
    return sorted(
        (
            user_name.get(link_target_id(usi.user), '?'),
            site_name.get(link_target_id(usi.site), '?'),
            sg_name.get(link_target_id(usi.status), '?'),
        )
        for usi in matched
    )


# ---------------------------------------------------------------------------
# Root SSH keys (admins with root-ssh)
# ---------------------------------------------------------------------------


@dataclass
class RootKeyBlock:
    """One admin's root authorized_keys block: their identity plus the
    `environment="REMOTE_SSH_USER=<name>" <key>` entries (one per SSH key)."""
    name: str
    email: str
    entries: list[str]


async def root_key_blocks(site: str | None = None) -> list[RootKeyBlock]:
    """Per-admin root authorized_keys blocks: every `admin` user with
    effective `root-ssh` access that has at least one SSH key, each key
    rendered with its REMOTE_SSH_USER prefix. Narrowed to `site` when given;
    global (not narrowed by site) when None.

    Shared by the `ExportRootSSHKeys` operation and the LDAP projection for
    `type='system'` users (so admins can ssh-as-root via a system account)."""
    blocks: list[RootKeyBlock] = []
    for user in await find_users(type='admin', access='root-ssh', site=site):
        keys = await list_user_ssh_keys(user)
        if not keys:
            continue
        blocks.append(RootKeyBlock(
            name=user.name,
            email=user.email,
            entries=[k.authorized_keys_entry(user.name) for k in keys],
        ))
    return blocks


def root_ssh_keys(blocks: list[RootKeyBlock]) -> list[str]:
    """Flat list of authorized_keys entries across all admins (the array the
    daemon API serves, and the keys appended to system users in LDAP)."""
    return [entry for block in blocks for entry in block.entries]


def root_authorized_keys_text(blocks: list[RootKeyBlock]) -> str:
    """Render `blocks` as authorized_keys file content: a `# name <email>`
    comment per admin followed by their entries (the CLI/file shape, matching
    v1's `db site root-key`)."""
    lines: list[str] = []
    for block in blocks:
        lines.append(f'# {block.name} <{block.email}>')
        lines.extend(block.entries)
    return '\n'.join(lines) + '\n' if lines else ''


@dataclass
class UserRefs:
    """Every document that references a User — the single source of truth
    shared by `DeleteUser`'s cascade and the CLI's deletion preview, so the
    two can never drift."""

    usis: list
    memberships: list
    ssh_keys: list
    storages: list
    storage_volumes: list
    coordinator_accounts: list
    hippo_events: list
    personal_group: Group | None
    personal_group_site_infos: list

    def counts(self) -> dict[str, int]:
        return {
            'site_memberships': len(self.usis),
            'group_memberships': len(self.memberships),
            'ssh_keys': len(self.ssh_keys),
            'storages': len(self.storages),
            'storage_volumes': len(self.storage_volumes),
            'slurm_coordinator_seats': len(self.coordinator_accounts),
            'hippo_events': len(self.hippo_events),
            'personal_group': 1 if self.personal_group is not None else 0,
            'group_site_infos': len(self.personal_group_site_infos),
        }


async def gather_user_references(user: User) -> UserRefs:
    """Collect every document referencing `user`, including storages owned
    by the user or belonging to their personal group, those storages'
    volumes, and SlurmAccounts where the user holds a coordinator seat
    (no index on coordinators — filtered in Python via link_target_id)."""
    usis = await UserSiteInfo.find(UserSiteInfo.user.id == user.id).to_list()
    memberships = await GroupMembership.find(
        GroupMembership.user.id == user.id,
    ).to_list()
    ssh_keys = await SshKey.find(SshKey.user.id == user.id).to_list()

    personal_group = await Group.find_one(
        Group.name == user.name, Group.type == 'user',
    )
    personal_group_site_infos = (
        await GroupSiteInfo.find(
            GroupSiteInfo.group.id == personal_group.id,
        ).to_list()
        if personal_group is not None else []
    )

    storages = await Storage.find(Storage.owner.id == user.id).to_list()
    if personal_group is not None:
        seen = {s.id for s in storages}
        group_storages = await Storage.find(
            Storage.group.id == personal_group.id,
        ).to_list()
        storages.extend(s for s in group_storages if s.id not in seen)
    volume_ids = {
        vid for s in storages
        if (vid := link_target_id(s.volume)) is not None
    }
    storage_volumes = (
        await StorageVolume.find(In(StorageVolume.id, list(volume_ids)))
        .to_list()
        if volume_ids else []
    )

    coordinator_accounts = [
        acct for acct in await SlurmAccount.find_all().to_list()
        if any(link_target_id(c) == user.id for c in acct.coordinators)
    ]

    hippo_events = await HippoEvent.find(
        HippoEvent.target_user.id == user.id,
    ).to_list()

    return UserRefs(
        usis=usis, memberships=memberships, ssh_keys=ssh_keys,
        storages=storages, storage_volumes=storage_volumes,
        coordinator_accounts=coordinator_accounts,
        hippo_events=hippo_events, personal_group=personal_group,
        personal_group_site_infos=personal_group_site_infos,
    )
