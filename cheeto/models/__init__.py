# PEP 810 (Python 3.15+): keep this package's imports eager. The
# model_rebuild() calls below resolve string forward refs (Link['StatusGroup']
# ...) against a *copy* of this namespace, and a dict copy carries unresolved
# lazy proxies through untouched. Honored by the filter in cheeto/__init__.py.
# This package only runs when a model is needed, and then every model is
# needed (init_beanie(ALL_MODELS)), so nothing is lost.
__eager_imports__ = True

from .base import BaseDocument, Expirable  # noqa: E402
from .ldap_sync import LDAPInfo, LDAPSyncable  # noqa: E402
from .storage_defaults import (
    NFSExportConfig,
    StorageDefaults,
    render_host_path,
    validate_zfs_path_template,
)
from .site import (
    Site,
    SiteGroupSettings,
    SiteSlurmSettings,
    SiteStorageSettings,
)
from .host import Host, StorageHost
from .user import SshKey, UCDIAMInfo, User
from .group import AccessGroup, Group, StatusGroup, TypeGroup
from .slurm import (
    SlurmAccount,
    SlurmAccountLimits,
    SlurmAllocation,
    SlurmAssociation,
    SlurmPartition,
    SlurmQOS,
    SlurmTRES,
)
from .storage import (
    AutomountMap,
    MountOverrides,
    QuobyteConfig,
    StaticMount,
    Storage,
    StorageAllocation,
    StorageVolume,
    ZFSConfig,
)
from .user_site_info import UserSiteInfo
from .site_association import SiteAssociation
from .group_membership import GroupMembership
from .group_site_info import GroupSiteInfo
from .history import History
from .hippo import HippoEvent
from .apikey import ApiKey
from .task_status import TaskStatus

# Rebuild models to resolve forward references (BackLink/Link with string
# refs). Order matters: the storage classes must be rebuilt (and present in
# this frame's globals) before the Site-side rebuilds resolve their string
# refs to them.
User.model_rebuild()
SshKey.model_rebuild()
Group.model_rebuild()
AccessGroup.model_rebuild()
StatusGroup.model_rebuild()
TypeGroup.model_rebuild()
UserSiteInfo.model_rebuild()
GroupMembership.model_rebuild()
GroupSiteInfo.model_rebuild()
SlurmAccount.model_rebuild()
Host.model_rebuild()
StorageHost.model_rebuild()
StorageVolume.model_rebuild()   # self-ref Link['StorageVolume']
Storage.model_rebuild()
# NOTE: the Site*Settings embedded models hold DocRef (bare ObjectId)
# references, not Links — links in embedded models silently degrade to
# inline snapshots (see models/base.py::DocRef) — so they need no rebuild.

# NOTE: SiteAssociation is the abstract base for GroupMembership and
# GroupSiteInfo; it has no collection of its own and is intentionally NOT in
# ALL_MODELS.
ALL_MODELS = [
    Site,
    Host,
    StorageHost,
    User,
    SshKey,
    Group,
    AccessGroup,
    StatusGroup,
    TypeGroup,
    UserSiteInfo,
    GroupMembership,
    GroupSiteInfo,
    SlurmAccount,
    SlurmAllocation,
    SlurmPartition,
    SlurmQOS,
    SlurmAssociation,
    AutomountMap,
    StorageVolume,
    StaticMount,
    Storage,
    History,
    HippoEvent,
    ApiKey,
    TaskStatus,
]
