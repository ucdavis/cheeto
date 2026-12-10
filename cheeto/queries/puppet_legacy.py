"""Export a site's users + groups as a v1-compatible PuppetAccountMap.

This is the v2 equivalent of `cheeto.database.crud.site_to_puppet`. It
reads from the beanie collections and produces a
`cheeto.puppet.PuppetAccountMap` that can be serialized via the existing
marshmallow schema (`PuppetAccountMap.Schema().dumps(...)`).

Storage follows v1's automount-table projection (`crud.py`
user_to_puppet/group_to_puppet/share_to_puppet): the user record carries
its home storage (`autofs` nas + parent path, `zfs` quota or false),
group records carry a `storage:` list of their group-category automount
rows, and share-category rows become the `share:` map. Storages without
an automount map (static-mount sites) are not projected, matching v1.

Shell handling matches v1 verbatim: the raw `User.shell` is emitted,
even when the user is inactive/disabled. v1's `user_to_puppet` computes
a translated shell into a local variable that's never read
(`crud.py:1042-1046`); we don't port that translation.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import PurePosixPath

from beanie.operators import In

from ..models.base import link_target_id
from ..models.group import (
    SPECIAL_GROUP_CLASSES,
    AccessGroup,
    Group,
    StatusGroup,
    TypeGroup,
)
from ..models.group_membership import GroupMembership
from ..models.site import Site
from ..models.slurm import SlurmAccount
from ..models.storage import Storage
from ..models.user import User
from ..models.user_site_info import UserSiteInfo
from ..puppet import (
    PuppetAccountMap,
    PuppetGroupRecord,
    PuppetShareRecord,
    PuppetUserRecord,
)
from ..utils import removed_nones
from .group import site_present_group_ids
from .storage import MountOptionResolver, list_automap_storages_grouped
from .user import effective_access_links

logger = logging.getLogger(__name__)


_ACCESS_TO_TAG = {
    'compute-ssh': 'ssh-tag',
    'root-ssh': 'root-ssh-tag',
    'sudo': 'sudo-tag',
}


def _tags_for(user: User, access_names: list[str]) -> list[str] | None:
    tags = {_ACCESS_TO_TAG[name] for name in access_names if name in _ACCESS_TO_TAG}
    if user.type == 'system':
        tags.add('system-tag')
    return sorted(tags) if tags else None


def _expiry_for(user: User, usi: UserSiteInfo) -> str | None:
    when = usi.expires_at or user.expires_at
    if when is None:
        return None
    return when.date().isoformat()


def _puppet_zfs(storage: Storage) -> dict | bool:
    """v1 `get_puppet_zfs` parity: a quota'd managed dataset renders as
    `{quota: ...}`, anything else (quobyte, bare/unmanaged volume, subpath
    export — whose `quota` property is already None) as `false`."""
    if storage.volume.zfs is not None and storage.quota:
        return {'quota': storage.quota}
    return False


def _autofs_options(options: list[str]) -> str:
    # v1 strips the fstype token and joins reverse-sorted (crud.py
    # group_to_puppet). `options` are the storage's effective mount options.
    return ','.join(sorted(set(options) - {'fstype=nfs'}, reverse=True))


def _access_names(links, name_by_id: dict) -> list[str]:
    """Resolve access-group shorthands from a prebuilt id->access_name map
    (batched equivalent of `resolve_access_names`, no per-link query). Links
    already fetched as AccessGroups are read directly; misses are skipped."""
    names: list[str] = []
    for link in links:
        if isinstance(link, AccessGroup):
            names.append(link.access_name)
            continue
        name = name_by_id.get(link_target_id(link))
        if name is not None:
            names.append(name)
    return names


@dataclass(frozen=True)
class LegacyExportData:
    """Every document `build_puppet_legacy` reads, for one site.

    The export has two phases. `load_legacy_export_data` does all the
    database reads, on the event loop. `build_puppet_legacy` is the rest:
    synchronous CPU work with no I/O, so a caller that must keep its event
    loop free (the REST API) can run it in a thread.
    """

    site: Site
    usis: list[UserSiteInfo]
    users: list[User]
    # Every membership edge at the site.
    edges: list[GroupMembership]
    # The groups with a GroupSiteInfo at the site, special classes included.
    groups: list[Group]
    # Automount-backed storages by category, with their links resolved.
    automap_storages: dict[str, list[Storage]]
    # The site and host tiers of the mount options, loaded for the group
    # storages (only the group blocks carry autofs options). `for_storage`
    # does no I/O.
    mount_options: MountOptionResolver
    # With `group` fetched.
    slurm_accounts: list[SlurmAccount]
    # id -> name for the sponsors that have no UserSiteInfo at the site.
    offsite_sponsor_names: dict
    access_groups: list[AccessGroup]
    status_groups: list[StatusGroup]
    type_groups: list[TypeGroup]


async def load_legacy_export_data(site: Site) -> LegacyExportData:
    """Read everything the legacy export of `site` needs. The number of
    queries is fixed; it does not grow with the site."""
    usis = await UserSiteInfo.find(UserSiteInfo.site.id == site.id).to_list()
    user_ids = [usi.user.ref.id for usi in usis]
    users = await User.find(In(User.id, user_ids)).to_list()

    # Every membership edge at this site, in one query. Roles drive the
    # member/sudoer/sponsor maps of the build.
    edges = await GroupMembership.find(
        GroupMembership.site.id == site.id,
    ).to_list()

    # Which groups exist at this site is authoritative: exactly the
    # GroupSiteInfo records. Edges only drive the member/sudoer/sponsor
    # attribution — an edge to a detached group no longer renders.
    referenced_group_ids = await site_present_group_ids(site)
    groups = (
        await Group.find(
            In(Group.id, list(referenced_group_ids)), with_children=True,
        ).to_list()
        if referenced_group_ids else []
    )

    # Automount-table storage projections (v1 user_to_puppet /
    # group_to_puppet / share_to_puppet). One query for every category at
    # the site, with volume/automount_map/owner/group resolved, which is
    # all the blocks need.
    automap_storages = await list_automap_storages_grouped(site)
    # Only the group blocks carry autofs options. One StorageHost query.
    mount_options = await MountOptionResolver.load(
        site, storages=automap_storages.get('group', []),
    )

    slurm_accounts = await SlurmAccount.find(
        SlurmAccount.site.id == site.id,
        fetch_links=True,
        nesting_depth=1,
    ).to_list()
    # `fetch_links` leaves the link to a deleted group unfetched. The build
    # names an account by its group, so such an account cannot be exported.
    dangling = [a for a in slurm_accounts if not isinstance(a.group, Group)]
    if dangling:
        logger.warning(
            '%d SlurmAccount(s) at %s have a deleted group; leaving them '
            'out of the export: %s',
            len(dangling), site.name, ', '.join(str(a.id) for a in dangling),
        )
        slurm_accounts = [
            a for a in slurm_accounts if isinstance(a.group, Group)
        ]

    # A sponsor need not be at the site. This is every sponsor edge, so it
    # can name more users than the build reads (the sponsor of a special
    # group, for example); the map is only a name lookup.
    user_id_set = set(user_ids)
    offsite_sponsor_ids = {
        uid for e in edges
        if 'sponsor' in e.roles
        and (uid := link_target_id(e.user)) is not None
        and uid not in user_id_set
    }
    offsite_sponsors = (
        await User.find(In(User.id, list(offsite_sponsor_ids))).to_list()
        if offsite_sponsor_ids else []
    )

    # The special access/status/type groups: the access shorthands resolve
    # every user's access tags (an id->name map replaces a per-user
    # `resolve_access_names`), and the records themselves go into the group
    # map.
    return LegacyExportData(
        site=site,
        usis=usis,
        users=users,
        edges=edges,
        groups=groups,
        automap_storages=automap_storages,
        mount_options=mount_options,
        slurm_accounts=slurm_accounts,
        offsite_sponsor_names={u.id: u.name for u in offsite_sponsors},
        access_groups=await AccessGroup.find_all().to_list(),
        status_groups=await StatusGroup.find_all().to_list(),
        type_groups=await TypeGroup.find_all().to_list(),
    )


async def site_to_puppet_legacy(site: Site) -> PuppetAccountMap:
    """Build a v1-compatible PuppetAccountMap from v2 data at `site`."""
    return build_puppet_legacy(await load_legacy_export_data(site))


def build_puppet_legacy(data: LegacyExportData, *,
                        passwords: bool = True) -> PuppetAccountMap:
    """The PuppetAccountMap for the loaded `data`. No I/O: this is safe to
    run in a thread, and it reads `data` without changing it.

    `passwords=False` leaves the `password` key (the hash) out of every
    user record. The REST API uses it: no route returns a password hash."""
    site = data.site
    usis = data.usis
    users = data.users
    edges = data.edges
    raw_groups = data.groups

    user_ids = [usi.user.ref.id for usi in usis]
    usi_by_user_id = {usi.user.ref.id: usi for usi in usis}
    user_id_set = set(user_ids)

    sticky_group_ids = {
        link_target_id(link) for link in site.group.sticky
    }
    sticky_group_ids.discard(None)

    # Access/Status/TypeGroups are v2 metadata, not exportable POSIX groups.
    candidate_groups = [
        g for g in raw_groups
        if not isinstance(g, SPECIAL_GROUP_CLASSES)
    ]
    group_by_id = {g.id: g for g in candidate_groups}

    automap_storages = data.automap_storages
    mount_options = data.mount_options

    home_by_owner: dict = {}
    for s in automap_storages.get('home', []):
        home_by_owner.setdefault(link_target_id(s.owner), s)

    storages_by_group_id: dict = {}
    for s in automap_storages.get('group', []):
        gid = link_target_id(s.group)
        storages_by_group_id.setdefault(gid, []).append(s)
        # A storage-owning group should always carry a GroupSiteInfo (the
        # provisioning ops ensure one); include strays so the export stays
        # v1-correct, but surface the drift.
        if gid not in group_by_id and not isinstance(
            s.group, SPECIAL_GROUP_CLASSES,
        ):
            logger.warning(
                'Group %s owns storage %s at %s but has no GroupSiteInfo; '
                'including in export — run `ng group backfill-sites` or '
                '`ng group add site`',
                s.group.name, s.name, site.name,
            )
            group_by_id[gid] = s.group
            candidate_groups.append(s.group)

    share_storages = sorted(
        automap_storages.get('share', []), key=lambda s: s.name,
    )

    # An account-owning group should always carry a GroupSiteInfo (the
    # slurm ops ensure one); include strays so the export stays v1-correct,
    # but surface the drift.
    slurm_accounts = data.slurm_accounts
    for account in slurm_accounts:
        g = account.group
        if g.id not in group_by_id and not isinstance(
            g, SPECIAL_GROUP_CLASSES,
        ):
            logger.warning(
                'Group %s owns a SlurmAccount at %s but has no '
                'GroupSiteInfo; including in export — run `ng group '
                'backfill-sites` or `ng group add site`',
                g.name, site.name,
            )
            group_by_id[g.id] = g
            candidate_groups.append(g)

    # Batched slurm-account-name resolution. v1's user_to_puppet emitted
    # `slurmerships` (the user's `_slurmers` groups, now `slurmer`-role edges),
    # and v1 implemented sticky/global groups via a trigger that added every
    # site user to those groups as both member AND slurmer — so a sticky group
    # grants its SlurmAccount too. A user's account list is therefore: the
    # slurmer-role groups UNION the sticky groups that own a SlurmAccount, PLUS
    # the site's sticky accounts (`site.slurm.sticky`, migrated from v1
    # Site.global_slurmers). Plain `member` edges do NOT contribute accounts.
    account_name_by_group_id = {
        account.group.id: account.group.name for account in slurm_accounts
    }
    sticky_account_ids = {
        link_target_id(link) for link in site.slurm.sticky
    }
    sticky_account_ids.discard(None)
    sticky_account_names = {
        account.group.name
        for account in slurm_accounts
        if account.id in sticky_account_ids
    }

    member_groups_by_user: dict = {uid: set() for uid in user_ids}
    sudoer_groups_by_user: dict = {uid: set() for uid in user_ids}
    slurm_groups_by_user: dict = {uid: set() for uid in user_ids}
    sponsor_ids_by_group: dict = {}
    for e in edges:
        gid = link_target_id(e.group)
        if gid not in group_by_id:
            continue  # special group or otherwise not exportable
        uid = link_target_id(e.user)
        if 'sponsor' in e.roles:
            sponsor_ids_by_group.setdefault(gid, set()).add(uid)
        if uid not in user_id_set:
            continue  # member/sudoer rows only matter for at-site users
        if 'member' in e.roles:
            member_groups_by_user[uid].add(gid)
        if 'slurmer' in e.roles:
            slurm_groups_by_user[uid].add(gid)
        if 'sudoer' in e.roles:
            sudoer_groups_by_user[uid].add(gid)
    # Sticky groups: every at-site user is implicitly both a member (posix
    # groups) and a slurmer (their SlurmAccount), matching v1's sticky trigger.
    for gid in sticky_group_ids:
        if gid in group_by_id:
            for uid in user_ids:
                member_groups_by_user[uid].add(gid)
                slurm_groups_by_user[uid].add(gid)

    # Identify primary groups for at-site users — excluded from both
    # the user record's `groups` and the top-level `group:` map (matches
    # v1's skip at crud.py:1140-1144). Checked over every candidate group
    # (not just member edges) so a storage-owning primary group is still
    # excluded.
    user_name_uid = {(u.name, u.uid) for u in users}
    primary_group_ids: set = {
        g.id for g in candidate_groups
        if (g.name, g.gid) in user_name_uid
    }

    # Sponsor names: the users at the site, plus the sponsors that are not.
    sponsor_name_by_id = {u.id: u.name for u in users}
    sponsor_name_by_id.update(data.offsite_sponsor_names)

    # The access shorthands resolve every user's access tags below. The
    # special group records themselves are folded into the group map after
    # the edge-attribution maps (so they never count toward posix
    # memberships).
    access_groups = data.access_groups
    status_groups = data.status_groups
    type_groups = data.type_groups
    access_name_by_id = {ag.id: ag.access_name for ag in access_groups}

    # One schema instance per record class. `PuppetUserRecord.load` makes a
    # new schema for each call, and that was a third of the export time.
    user_schema = PuppetUserRecord.Schema()
    group_schema = PuppetGroupRecord.Schema()
    share_schema = PuppetShareRecord.Schema()

    user_records: dict[str, PuppetUserRecord] = {}
    for u in users:
        usi = usi_by_user_id[u.id]

        eff_access_links = effective_access_links(u, usi)
        access_names = _access_names(eff_access_links, access_name_by_id)

        member_names = sorted({
            group_by_id[gid].name
            for gid in member_groups_by_user[u.id]
            if group_by_id[gid].name != u.name
        })
        sudoer_names = sorted({
            group_by_id[gid].name
            for gid in sudoer_groups_by_user[u.id]
        })

        account_names = sorted(
            {
                account_name_by_group_id[gid]
                for gid in slurm_groups_by_user[u.id]
                if gid in account_name_by_group_id
            }
            | sticky_account_names
        )

        home = home_by_owner.get(u.id)
        if home is not None:
            storage_data = {
                'autofs': {
                    'nas': home.host,
                    'path': str(PurePosixPath(home.host_path).parent),
                },
                'zfs': _puppet_zfs(home),
            }
        else:
            storage_data = None
            logger.warning(
                'No home storage found for %s at %s', u.name, site.name,
            )

        record_data = removed_nones({
            'fullname': u.fullname,
            'email': u.email,
            'uid': u.uid,
            'gid': u.gid,
            'groups': member_names or None,
            'group_sudo': sudoer_names or None,
            'password': u.password if passwords else None,
            'shell': u.shell,
            'tag': _tags_for(u, access_names),
            'home': u.home_directory,
            'expiry': _expiry_for(u, usi),
            'slurm': {'account': account_names} if account_names else None,
            'storage': storage_data,
        })
        user_records[u.name] = user_schema.load(record_data)

    # v1 exported the special access/status groups (every site carried
    # their SiteGroups); v2 keeps them, plus the user-type groups, as global
    # Access/Status/TypeGroup records. Folded in here (after the
    # edge-attribution maps) so they never count toward user posix
    # memberships — they render as plain gid records. Reuses the lists
    # fetched above for access-tag resolution.
    for g in access_groups + status_groups + type_groups:
        if g.id not in group_by_id:
            group_by_id[g.id] = g
            candidate_groups.append(g)

    group_records: dict[str, PuppetGroupRecord] = {}
    for g in candidate_groups:
        if g.id in primary_group_ids:
            continue
        sponsor_names = sorted({
            n for sid in sponsor_ids_by_group.get(g.id, set())
            if (n := sponsor_name_by_id.get(sid)) is not None
        })
        # v1 emits the storage list unconditionally (empty when the group
        # owns no automounted storage at the site).
        storage_rows = [
            {
                'name': s.name,
                'owner': s.owner.name,
                'group': s.group.name,
                'autofs': {
                    'nas': s.host,
                    'path': s.host_path,
                    'options': _autofs_options(
                        mount_options.for_storage(s)[0],
                    ),
                },
                'zfs': _puppet_zfs(s),
                'globus': s.globus,
            }
            for s in sorted(
                storages_by_group_id.get(g.id, []), key=lambda s: s.name,
            )
        ]
        record_data = removed_nones({
            'gid': g.gid,
            'sponsors': sponsor_names or None,
            'storage': storage_rows,
        })
        group_records[g.name] = group_schema.load(record_data)

    share_records = {
        s.name: share_schema.load({'storage': {
            'owner': s.owner.name,
            'group': s.group.name,
            'autofs': {'nas': s.host, 'path': s.host_path},
            'zfs': _puppet_zfs(s),
        }})
        for s in share_storages
    }

    return PuppetAccountMap(
        user=user_records,
        group=group_records,
        share=share_records,
    )
