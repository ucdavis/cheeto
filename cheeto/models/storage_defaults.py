"""Shared storage-default building blocks.

Leaf module: it imports only `constants`, so `site.py`, `host.py`, and
`storage.py` can all import it without a cycle (`storage.py` imports `Site`,
so `site.py` must never import `storage.py`).

Three kinds of default live here:

- **NFS export config** (`NFSExportConfig`): the `/etc/exports` options and
  client ranges. Resolved per field, most specific wins, along
  `Storage` -> `StorageVolume` -> `StorageHost` -> `Site.storage`
  (see `queries/storage.py::effective_nfs_export`).
- **NFS mount options**: the client-side options of a mount. Resolved per
  option key, most specific wins, along `Site.storage.mount_options` ->
  `AutomountMap.options` / `StaticMount.options` ->
  `StorageHost.mount_overrides` -> `Storage.mount_overrides`
  (see `queries/storage.py::effective_mount_options`). The pure merge
  helpers and `MountOverrides` live here.
- **ZFS path templates**: per-category (`home`/`group`/`share`) `str.format`
  templates that derive a standalone volume's `host_path`, e.g.
  `/{host}/share/{name}`. Allowed fields are `ZFS_TEMPLATE_FIELDS`. Templates
  apply only to standalone volumes; children under a parent volume always
  take `parent.host_path/<name>`.

`StorageDefaults` is the embedded/mixin model both `SiteStorageSettings` and
`StorageHost` inherit, so the two tiers share one field shape and validator.
"""

from __future__ import annotations

import string
from pathlib import PurePosixPath

from pydantic import BaseModel, Field, field_validator

from ..constants import STORAGE_CATEGORIES


class NFSExportConfig(BaseModel):
    export_options: str = ''
    export_ranges: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# NFS mount options
# ---------------------------------------------------------------------------
#
# A mount option is one token: a bare flag (`acl`) or `key=value`
# (`nconnect=4`). Tiers merge by KEY, so a more specific `nconnect=8`
# replaces `nconnect=4` instead of joining it. Negation pairs (`ac` / `noac`)
# are different keys; the merge does not link them.


def mount_option_key(token: str) -> str:
    """The key of an option token: the text before the first `=`."""
    return token.split('=', 1)[0]


def validate_mount_option(token: str) -> str:
    """Shape check for one stored token. Raises ValueError."""
    if not token or token != token.strip():
        raise ValueError(f'Invalid mount option {token!r}: empty or padded')
    if any(c.isspace() for c in token) or ',' in token:
        raise ValueError(
            f'Invalid mount option {token!r}: whitespace and "," are not '
            f'allowed'
        )
    if not mount_option_key(token):
        raise ValueError(f'Invalid mount option {token!r}: empty key')
    return token


def validate_mount_option_list(tokens: list[str]) -> list[str]:
    """Shape-only validator for stored lists: no dedupe and no reorder, so
    rows written before the key-aware merge read back unchanged."""
    for token in tokens:
        validate_mount_option(token)
    return tokens


def normalize_mount_options(tokens) -> list[str]:
    """Normalize operator input: split comma-joined values, strip, validate,
    and keep one token per key (the last one wins, at its first position)."""
    out: dict[str, str] = {}
    for raw in tokens or []:
        for token in str(raw).split(','):
            token = token.strip()
            if not token:
                continue
            validate_mount_option(token)
            out[mount_option_key(token)] = token
    return list(out.values())


def normalize_mount_option_patterns(patterns) -> list[str]:
    """Normalize operator input for REMOVE patterns: split comma-joined
    values, strip, validate, drop exact duplicates. Unlike
    `normalize_mount_options` two patterns may share a key (`vers=3` and
    `vers=4.2` are different patterns)."""
    out: dict[str, None] = {}
    for raw in patterns or []:
        for pattern in str(raw).split(','):
            pattern = pattern.strip()
            if not pattern:
                continue
            validate_mount_option(pattern)
            out[pattern] = None
    return list(out)


def mount_option_matches(pattern: str, token: str) -> bool:
    """A bare pattern matches by key; a `key=value` pattern matches the
    exact token."""
    if '=' in pattern:
        return token == pattern
    return mount_option_key(token) == pattern


def overlay_mount_options(base: list[str], layer: list[str]) -> list[str]:
    """`layer` over `base`: a layer token replaces the base tokens that have
    the same key, at the position of the first one; new keys go at the end.
    In-place, so adding an option that is already set changes nothing."""
    by_key = {mount_option_key(t): t for t in layer}
    out: list[str] = []
    placed: set[str] = set()
    for token in base:
        key = mount_option_key(token)
        if key not in by_key:
            out.append(token)
        elif key not in placed:
            out.append(by_key[key])
            placed.add(key)
    return out + [t for k, t in by_key.items() if k not in placed]


def remove_mount_options(base: list[str], patterns: list[str]) -> list[str]:
    """Drop the base tokens that any pattern matches (see
    `mount_option_matches`)."""
    return [
        t for t in base
        if not any(mount_option_matches(p, t) for p in patterns)
    ]


class MountOverrides(BaseModel):
    """Mount-option overrides of a tier above the mount mechanism
    (`StorageHost.mount_overrides`, `Storage.mount_overrides`). A non-empty
    `options` replaces everything below it; otherwise `remove_options` are
    dropped from the inherited list and `add_options` are laid over it."""

    options: list[str] = Field(default_factory=list)
    add_options: list[str] = Field(default_factory=list)
    remove_options: list[str] = Field(default_factory=list)

    @field_validator('options', 'add_options', 'remove_options')
    @classmethod
    def _validate_tokens(cls, v: list[str]) -> list[str]:
        return validate_mount_option_list(v)

    def is_empty(self) -> bool:
        return not (self.options or self.add_options or self.remove_options)


ZFS_TEMPLATE_FIELDS = frozenset({'host', 'name', 'site'})

_FORMATTER = string.Formatter()


def validate_zfs_path_template(template: str) -> str:
    """Validate one ZFS path template. Absolute path; named fields only, from
    `ZFS_TEMPLATE_FIELDS`; no positional fields, format specs, conversions,
    or attribute/index access. Raises ValueError naming the template."""
    if not template.startswith('/'):
        raise ValueError(
            f'ZFS path template {template!r} must be an absolute path'
        )
    try:
        parsed = list(_FORMATTER.parse(template))
    except ValueError as e:
        raise ValueError(f'ZFS path template {template!r}: {e}') from e
    for _literal, field, spec, conversion in parsed:
        if field is None:
            continue
        if field == '' or field.isdigit():
            raise ValueError(
                f'ZFS path template {template!r}: positional fields are not '
                f'allowed; use {{host}}, {{name}}, or {{site}}'
            )
        if spec or conversion is not None:
            raise ValueError(
                f'ZFS path template {template!r}: format specs and '
                f'conversions are not allowed'
            )
        if field not in ZFS_TEMPLATE_FIELDS:
            allowed = ', '.join(f'{{{f}}}' for f in sorted(ZFS_TEMPLATE_FIELDS))
            raise ValueError(
                f'ZFS path template {template!r}: unknown field {{{field}}}; '
                f'allowed fields are {allowed}'
            )
    return template


def render_host_path(template: str, *, host: str, name: str, site: str) -> str:
    """Render a validated template into a canonical absolute host path."""
    validate_zfs_path_template(template)
    rendered = template.format_map({'host': host, 'name': name, 'site': site})
    return str(PurePosixPath(rendered))


def validate_zfs_path_templates(templates: dict[str, str]) -> dict[str, str]:
    """Validate a category -> template map: keys must be storage categories,
    values valid templates."""
    for category, template in templates.items():
        if category not in STORAGE_CATEGORIES:
            raise ValueError(
                f'Invalid ZFS path template category {category!r}; '
                f'expected one of {", ".join(STORAGE_CATEGORIES)}'
            )
        validate_zfs_path_template(template)
    return templates


class StorageDefaults(BaseModel):
    """Storage defaults shared by the site tier (`SiteStorageSettings`) and
    the host tier (`StorageHost`). Both fields are optional: `None` / `{}`
    means "defer to the next tier"."""

    nfs_export: NFSExportConfig | None = None
    zfs_path_templates: dict[str, str] = Field(default_factory=dict)

    @field_validator('zfs_path_templates')
    @classmethod
    def _validate_zfs_path_templates(cls, v: dict[str, str]) -> dict[str, str]:
        return validate_zfs_path_templates(v)
