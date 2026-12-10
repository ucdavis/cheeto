"""Storage-related read-only query helpers.

Pure read functions used by the LDAP sync operations and the storage CLI.

Depth guide: `nesting_depth=1` resolves `Storage.volume` and
`Storage.automount_map` — enough for host/host_path/quota, the effective
mount options of an automount storage (`effective_mount_options`) and
automount mount_path (volume host/host_path are concrete, never resolved
through `parent`). Static-mount `mount_path` additionally needs
`static_mount.volume` fetched, i.e. `nesting_depth=2` — only `get_storage`
uses that. The bulk listings (`list_site_storages`,
`list_automap_storages_grouped`) instead resolve links with one batched
query per field (`_hydrate_storage_links`): a blanket
`nesting_depth=2` find fans every owner out into its status/access/back-links
and is pathologically slow on a busy site.
"""

from __future__ import annotations

import asyncio

from beanie import PydanticObjectId
from beanie.operators import In

from ..constants import NFS_MOUNT_FSTYPES
from ..models.base import link_target_id
from ..models.group import Group
from ..models.host import StorageHost
from ..models.site import Site, SiteStorageSettings
from ..models.storage import (
    AutomountMap,
    MountOverrides,
    NFSExportConfig,
    StaticMount,
    Storage,
    StorageVolume,
    _require_fetched,
)
from ..models.storage_defaults import mount_option_key, remove_mount_options
from ..models.user import User


async def list_automap_storages(site: Site, category: str) -> list[Storage]:
    """List Storage rows at `site` whose category matches and that have an
    automount_map (i.e. are intended to be projected into LDAP autofs).

    `category` is one of 'home' / 'group' (matching v1's
    `query_automap_storages` semantics). Depth 1 resolves `volume` and
    `automount_map`, which is all the LDAP projection needs."""
    return await Storage.find(
        Storage.site.id == site.id,
        Storage.category == category,
        Storage.automount_map != None,  # noqa: E711 — beanie operator quirk
        fetch_links=True,
        nesting_depth=1,
    ).to_list()


async def list_automap_storages_grouped(site: Site) -> dict[str, list[Storage]]:
    """All automount-backed Storage at `site`, bucketed by category, in one
    find (vs. one `list_automap_storages` call per category), with
    volume/owner/group/automount_map resolved by `_hydrate_storage_links` —
    everything the puppet projection reads. `site` stays a Link.

    Not `fetch_links=True`: that joins every link of every row before the
    filter, and at a site with 2000 homes it was 40% of the legacy export."""
    out: dict[str, list[Storage]] = {}
    storages = await Storage.find(
        Storage.site.id == site.id,
        Storage.automount_map != None,  # noqa: E711 — beanie operator quirk
    ).to_list()
    await _hydrate_storage_links(storages)
    for s in storages:
        out.setdefault(s.category, []).append(s)
    return out


async def find_volume(site: Site, name: str) -> StorageVolume | None:
    """One volume with its direct links (`site`, `parent`, `storage_host`)
    fetched — the `show volume` read."""
    return await StorageVolume.find_one(
        StorageVolume.name == name,
        StorageVolume.site.id == site.id,
        fetch_links=True,
        nesting_depth=1,
    )


# ---------------------------------------------------------------------------
# Storage hosts + default resolution
# ---------------------------------------------------------------------------
#
# Reads resolve a volume's StorageHost BY NAME through the unique
# `(site, hostname)` key rather than by fetching `StorageVolume.storage_host`:
# `host` is denormalized on every volume, so no extra link depth is needed
# and rows the backfill has not linked yet resolve the same way.


async def find_storage_host(site: Site, hostname: str) -> StorageHost | None:
    # StorageHost.find_one auto-filters `_class_id`; never resolve through
    # the `Host` root (see models/host.py).
    return await StorageHost.find_one(
        StorageHost.hostname == hostname,
        StorageHost.site.id == site.id,
    )


async def list_site_storage_hosts(site: Site) -> list[StorageHost]:
    return await StorageHost.find(
        StorageHost.site.id == site.id,
    ).sort('+hostname').to_list()


async def storage_hosts_by_site(
    site_ids,
) -> dict[tuple[PydanticObjectId, str], StorageHost]:
    """Every StorageHost at the given sites keyed `(site_id, hostname)`, in
    one query — the lookup table bulk readers (puppet export) resolve a
    volume's host through."""
    ids = list(site_ids)
    if not ids:
        return {}
    hosts = await StorageHost.find(In(StorageHost.site.id, ids)).to_list()
    return {(link_target_id(h.site), h.hostname): h for h in hosts}


async def volume_counts_by_host(site: Site) -> dict[str, int]:
    """`{hostname: volume count}` for a site in one `$group` aggregation."""
    rows = await StorageVolume.find(
        StorageVolume.site.id == site.id,
    ).aggregate([
        {'$group': {'_id': '$host', 'n': {'$sum': 1}}},
    ]).to_list()
    return {row['_id']: row['n'] for row in rows}


NFS_EXPORT_LEVELS = ('storage', 'volume', 'host', 'site')


def effective_nfs_export(
    *,
    volume: StorageVolume | None,
    host: StorageHost | None,
    site: Site | None,
    storage: Storage | None = None,
) -> tuple[NFSExportConfig | None, dict[str, str]]:
    """Resolve the export config a puppet `/etc/exports` line should carry.

    Per field, first non-empty value wins along
    `storage` -> `volume` -> `host` -> `site`. Per-field (not whole-config)
    because a volume created with only `--export-ranges` stores
    `export_options=''` and must still take options from the site. No range
    union: a more specific tier can restrict ranges. `host` and `site` are
    the VOLUME's (a Storage may sit on another site than its volume).

    Returns `(config, levels)` where `levels` maps each field to the tier
    it came from (`'none'` when nothing set it); `config` is None only when
    both fields are unset everywhere. `volume=None` resolves the host/site
    default alone (what a volume with no config of its own would inherit).
    """
    tiers = (
        ('storage', storage.nfs_export if storage is not None else None),
        ('volume', volume.nfs_export if volume is not None else None),
        ('host', host.nfs_export if host is not None else None),
        ('site', site.storage.nfs_export if site is not None else None),
    )
    options, options_level = '', 'none'
    ranges: list[str] = []
    ranges_level = 'none'
    for level, cfg in tiers:
        if cfg is None:
            continue
        if options_level == 'none' and cfg.export_options:
            options, options_level = cfg.export_options, level
        if ranges_level == 'none' and cfg.export_ranges:
            ranges, ranges_level = list(cfg.export_ranges), level
    levels = {'export_options': options_level, 'export_ranges': ranges_level}
    if options_level == 'none' and ranges_level == 'none':
        return None, levels
    return NFSExportConfig(export_options=options, export_ranges=ranges), levels


# ---------------------------------------------------------------------------
# NFS mount options
# ---------------------------------------------------------------------------

MOUNT_OPTION_LEVELS = ('site', 'map', 'static', 'host', 'storage')

# (token, level) pairs: the working form of an option list while the tiers
# are merged, so each surviving token keeps the tier that set it.
_Pairs = list[tuple[str, str]]


def _overlay(pairs: _Pairs, tokens: list[str], level: str) -> _Pairs:
    keys = {mount_option_key(t) for t in tokens}
    return (
        [p for p in pairs if mount_option_key(p[0]) not in keys]
        + [(t, level) for t in tokens]
    )


def _apply_overrides(
    pairs: _Pairs, overrides: MountOverrides, level: str,
) -> _Pairs:
    if overrides.options:
        return [(t, level) for t in overrides.options]
    kept = set(remove_mount_options(
        [t for t, _ in pairs], overrides.remove_options,
    ))
    return _overlay(
        [p for p in pairs if p[0] in kept], overrides.add_options, level,
    )


def _finish(pairs: _Pairs, *, sort: bool) -> tuple[list[str], dict[str, str]]:
    sources = dict(pairs)           # also drops exact duplicate tokens
    options = sorted(sources) if sort else list(sources)
    return options, sources


def effective_static_mount_options(
    smount: StaticMount,
    *,
    host: StorageHost | None,
    site: Site | None,
) -> tuple[list[str], dict[str, str]]:
    """The options an fstab line for `smount` should carry, and the tier
    each one came from.

    NFS fstypes (`NFS_MOUNT_FSTYPES`) take the tiers, per option key:
    `site.storage.mount_options` -> `smount.options` ->
    `host.mount_overrides`. Any other fstype (cvmfs) carries its own
    `options` only. `host` is the StorageHost of the mount's volume (None
    for a raw-spec mount); `site` is the site the mount is on. The order is
    the layer order, not sorted: fstab lines keep the order they were given.
    """
    if smount.fstype not in NFS_MOUNT_FSTYPES:
        return _finish([(t, 'static') for t in smount.options], sort=False)
    pairs: _Pairs = []
    if site is not None:
        pairs = _overlay(pairs, site.storage.mount_options, 'site')
    pairs = _overlay(pairs, smount.options, 'static')
    if host is not None:
        pairs = _apply_overrides(pairs, host.mount_overrides, 'host')
    return _finish(pairs, sort=False)


def effective_mount_options(
    storage: Storage,
    *,
    host: StorageHost | None,
    site: Site | None,
) -> tuple[list[str], dict[str, str]]:
    """Resolve the mount options a client mounts `storage` with.

    Per option KEY, most specific tier wins (`nconnect=8` on the host
    replaces `nconnect=4` from the site), along
    `site.storage.mount_options` -> `automount_map.options` ->
    `host.mount_overrides` -> `storage.mount_overrides`. A tier's
    non-empty `MountOverrides.options` replaces everything below it.

    `site` is the STORAGE's site (the client side, where the map lives).
    `host` is the StorageHost of the volume that serves the mount, keyed
    `(volume.site, volume.host)` as in the export path; use
    `MountOptionResolver` to look it up.

    A static-mount storage carries its static mount's options
    (`effective_static_mount_options`); storage overrides do not apply
    there, because one fstab line covers many storages. No mount mechanism
    resolves to `[]`.

    Returns `(options, sources)`; `sources` maps each option to the tier it
    came from (`MOUNT_OPTION_LEVELS`). Automount options are sorted, except
    when the storage's own `options` replace the list (kept as written).
    """
    if storage.static_mount is not None:
        smount = _require_fetched(storage.static_mount, 'Storage.static_mount')
        return effective_static_mount_options(smount, host=host, site=site)
    if storage.automount_map is None:
        return [], {}
    overrides = storage.mount_overrides
    if overrides.options:
        return _finish([(t, 'storage') for t in overrides.options], sort=False)
    amap = _require_fetched(storage.automount_map, 'Storage.automount_map')
    pairs: _Pairs = []
    if site is not None:
        pairs = _overlay(pairs, site.storage.mount_options, 'site')
    pairs = _overlay(pairs, amap.options, 'map')
    if host is not None:
        pairs = _apply_overrides(pairs, host.mount_overrides, 'host')
    pairs = _apply_overrides(pairs, overrides, 'storage')
    return _finish(pairs, sort=True)


def _mount_volume(storage: Storage) -> StorageVolume | None:
    """The volume whose host serves the storage's mount: the static mount's
    own volume (None for a raw-spec mount), else the storage's volume."""
    if storage.static_mount is not None:
        smount = _require_fetched(storage.static_mount, 'Storage.static_mount')
        if smount.volume is None:
            return None
        return _require_fetched(smount.volume, 'StaticMount.volume')
    return _require_fetched(storage.volume, 'Storage.volume')


class MountOptionResolver:
    """Resolve effective mount options for many rows at one site with one
    StorageHost query. Build it with `load()`, passing every storage and
    static mount it will be asked about, so the host table covers each
    volume's site (a Storage may sit on another site than its volume)."""

    def __init__(
        self,
        site: Site,
        hosts: dict[tuple[PydanticObjectId, str], StorageHost],
        site_ids: set,
    ) -> None:
        self.site = site
        self._hosts = hosts
        self._site_ids = site_ids

    @classmethod
    async def load(
        cls, site: Site, *, storages=(), static_mounts=(),
    ) -> 'MountOptionResolver':
        volumes = [_mount_volume(s) for s in storages]
        volumes += [
            _require_fetched(sm.volume, 'StaticMount.volume')
            for sm in static_mounts if sm.volume is not None
        ]
        site_ids = {site.id} | {
            sid for v in volumes
            if v is not None and (sid := link_target_id(v.site)) is not None
        }
        return cls(site, await storage_hosts_by_site(site_ids), site_ids)

    def _host(self, volume: StorageVolume | None) -> StorageHost | None:
        if volume is None:
            return None
        site_id = link_target_id(volume.site)
        if site_id not in self._site_ids:
            raise RuntimeError(
                f'MountOptionResolver was not loaded with volume '
                f'{volume.name!r}; pass its storage or static mount to load()'
            )
        return self._hosts.get((site_id, volume.host))

    def for_storage(self, storage: Storage) -> tuple[list[str], dict[str, str]]:
        return effective_mount_options(
            storage, host=self._host(_mount_volume(storage)), site=self.site,
        )

    def for_static_mount(
        self, smount: StaticMount,
    ) -> tuple[list[str], dict[str, str]]:
        volume = (
            _require_fetched(smount.volume, 'StaticMount.volume')
            if smount.volume is not None else None
        )
        return effective_static_mount_options(
            smount, host=self._host(volume), site=self.site,
        )


# The storages a mount-option tier reaches in LDAP. Each call builds a fresh
# find, so one can be counted and another updated (the LDAP dirty touches in
# operations/storage.py).


def site_automount_storages(site: Site):
    """Find-builder: every automount storage at `site` (the reach of
    `Site.storage.mount_options` in LDAP)."""
    return Storage.find(
        Storage.site.id == site.id,
        Storage.automount_map != None,  # noqa: E711 — beanie operator quirk
    )


async def host_volume_ids(site: Site, hostname: str) -> list[PydanticObjectId]:
    """Ids of the volumes on `hostname` at `site`."""
    volumes = await StorageVolume.find(
        StorageVolume.site.id == site.id,
        StorageVolume.host == hostname,
    ).to_list()
    return [v.id for v in volumes]


def volume_automount_storages(volume_ids: list[PydanticObjectId]):
    """Find-builder: every automount storage backed by one of the volumes
    (with `host_volume_ids`, the reach of `StorageHost.mount_overrides` in
    LDAP). Keyed by volume, not by the storage's site: a Storage may sit on
    another site than its volume."""
    return Storage.find(
        In(Storage.volume.id, volume_ids),
        Storage.automount_map != None,  # noqa: E711 — beanie operator quirk
    )


def effective_zfs_path_template(
    category: str, *, host: StorageHost | None, site: Site | None,
) -> tuple[str | None, str]:
    """The ZFS path template for `category`: host tier first, then site.
    Returns `(template, level)` with level `host` / `site` / `none`."""
    if host is not None:
        template = host.zfs_path_templates.get(category)
        if template:
            return template, 'host'
    if site is not None:
        template = site.storage.zfs_path_templates.get(category)
        if template:
            return template, 'site'
    return None, 'none'


async def list_site_volumes(site: Site) -> list[StorageVolume]:
    """All volumes at a site (sorted by name), each `parent` resolved from the
    in-result set rather than via a link fetch — volumes nest within a site,
    so the parent is always present in the same result. Callers that only need
    the parent id (e.g. `link_target_id(v.parent)`) work either way."""
    volumes = await StorageVolume.find(
        StorageVolume.site.id == site.id,
    ).sort('+name').to_list()
    by_id = {v.id: v for v in volumes}
    for v in volumes:
        pid = link_target_id(v.parent)
        if pid is not None and pid in by_id:
            v.parent = by_id[pid]
    return volumes


async def find_static_mount(site: Site, name: str) -> StaticMount | None:
    return await StaticMount.find_one(
        StaticMount.name == name,
        StaticMount.site.id == site.id,
    )


async def list_site_static_mounts(site: Site) -> list[StaticMount]:
    """Depth 1 resolves `.volume`, enabling `device_spec`/`host_path`."""
    return await StaticMount.find(
        StaticMount.site.id == site.id,
        fetch_links=True,
        nesting_depth=1,
    ).sort('+mount_path').to_list()


async def find_automount_map(site: Site, name: str) -> AutomountMap | None:
    return await AutomountMap.find_one(
        AutomountMap.name == name,
        AutomountMap.site.id == site.id,
    )


async def list_site_automount_maps(site: Site) -> list[AutomountMap]:
    return await AutomountMap.find(
        AutomountMap.site.id == site.id,
    ).sort('+name').to_list()


async def list_map_storages(amap: AutomountMap) -> list[Storage]:
    """Storages (automount entries) attached to `amap`. Depth 2 resolves
    `volume` so each entry's host/host_path derive."""
    return await Storage.find(
        Storage.automount_map.id == amap.id,
        fetch_links=True,
        nesting_depth=2,
    ).sort('+name').to_list()


def mount_mechanism_label(storage: Storage) -> str:
    """Short label of a Storage's mount mechanism for display:
    `automount:<map>` / `static:<mount>` / `—`. Tolerates unfetched links
    (falls back to the bare mechanism word)."""
    if storage.automount_map is not None:
        name = getattr(storage.automount_map, 'name', None)
        return f'automount:{name}' if name else 'automount'
    if storage.static_mount is not None:
        name = getattr(storage.static_mount, 'name', None)
        return f'static:{name}' if name else 'static'
    return '—'


async def _resolve_storage_name(ref, model) -> str | None:
    """Resolve a SiteStorageSettings DocRef (bare ObjectId or None) to the
    referenced document's `name`, or None if unset/missing."""
    target_id = link_target_id(ref)
    if target_id is None:
        return None
    doc = await model.get(target_id)
    return doc.name if doc is not None else None


async def resolve_site_storage_settings(settings: SiteStorageSettings) -> dict:
    """Resolve a site's storage defaults to display values: the default home
    volume / automount map / static mount names, the plain default home
    quota string, and the site-tier export config and ZFS path templates.
    One lightweight fetch per set ref."""
    volume, automount, static = await asyncio.gather(
        _resolve_storage_name(settings.default_home_volume, StorageVolume),
        _resolve_storage_name(settings.home_automount_map, AutomountMap),
        _resolve_storage_name(settings.home_static_mount, StaticMount),
    )
    return {
        'default_home_volume': volume,
        'default_home_quota': settings.default_home_quota,
        'home_automount_map': automount,
        'home_static_mount': static,
        'nfs_export': (
            settings.nfs_export.model_dump()
            if settings.nfs_export is not None else None
        ),
        'zfs_path_templates': dict(settings.zfs_path_templates),
        'mount_options': list(settings.mount_options),
    }


async def get_storage(
    site: Site, name: str, category: str | None = None,
) -> Storage | None:
    """Fetch one Storage with everything its derived properties need —
    including static-mount `mount_path` (depth 2 resolves
    `static_mount.volume`)."""
    filters = [
        Storage.name == name,
        Storage.site.id == site.id,
    ]
    if category is not None:
        filters.append(Storage.category == category)
    return await Storage.find_one(
        *filters,
        fetch_links=True,
        nesting_depth=2,
    )


async def _hydrate_storage_links(storages: list[Storage]) -> None:
    """Resolve every storage's Link fields with one batched query per field
    and assign the fetched docs back in place, so the derived properties
    (host/host_path/quota/mount_path) and the mount option resolver work
    without a deep per-row fetch. `static_mount` is fetched with its own volume so static
    `mount_path` resolves. Fixed query count, independent of len(storages)."""
    if not storages:
        return

    def _ids(attr: str) -> list:
        return list({
            tid for s in storages
            if (tid := link_target_id(getattr(s, attr))) is not None
        })

    async def _by_id(model, ids, **find_kwargs) -> dict:
        if not ids:
            return {}
        docs = await model.find(In(model.id, ids), **find_kwargs).to_list()
        return {d.id: d for d in docs}

    volumes, owners, groups, maps, smounts = await asyncio.gather(
        _by_id(StorageVolume, _ids('volume')),
        _by_id(User, _ids('owner')),
        _by_id(Group, _ids('group'), with_children=True),
        _by_id(AutomountMap, _ids('automount_map')),
        _by_id(StaticMount, _ids('static_mount'),
               fetch_links=True, nesting_depth=1),
    )
    for s in storages:
        s.volume = volumes.get(link_target_id(s.volume))
        s.owner = owners.get(link_target_id(s.owner))
        s.group = groups.get(link_target_id(s.group))
        mid = link_target_id(s.automount_map)
        s.automount_map = maps.get(mid) if mid is not None else None
        sid = link_target_id(s.static_mount)
        s.static_mount = smounts.get(sid) if sid is not None else None


async def list_site_storages(
    site: Site, category: str | None = None, *,
    owner_id=None, group_id=None, group_ids=None, host=None,
) -> list[Storage]:
    """All Storage records at a site, with volume/owner/group/mount links
    resolved via batched per-field queries (`_hydrate_storage_links`) so the
    derived properties work. Optionally filtered (AND) by category and/or
    owner/group document id (indexed Storage fields), and/or backing-volume
    host (a derived property, filtered on the hydrated rows). `group_ids`
    matches any of several groups (the storages of a user's groups); an
    empty collection matches nothing."""
    filters = [Storage.site.id == site.id]
    if category is not None:
        filters.append(Storage.category == category)
    if owner_id is not None:
        filters.append(Storage.owner.id == owner_id)
    if group_id is not None:
        filters.append(Storage.group.id == group_id)
    if group_ids is not None:
        group_ids = list(group_ids)
        if not group_ids:
            return []
        filters.append(In(Storage.group.id, group_ids))
    storages = await Storage.find(*filters).sort('+name').to_list()
    await _hydrate_storage_links(storages)
    if host is not None:
        storages = [s for s in storages if s.host == host]
    return storages
