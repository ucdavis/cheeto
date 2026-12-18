import os
from argparse import Namespace
from pathlib import Path

from ponderosa import ArgParser
from rich.panel import Panel
from rich.table import Table

from .. import commands
from ...constants import ACCESS_TYPES, USER_STATUSES, USER_TYPES
from ...encrypt import generate_password
from ...iam_async import AsyncIAMAPI
from ...log import Console
from ...models.group import AccessGroup, StatusGroup
from ...models.site import Site
from ...models.user import SshKey, User
from ...models.user_site_info import UserSiteInfo
from ...operations import (
    AddUserAccess,
    AddUserComment,
    AddUserSshKey,
    ClearOffboardingSiteStatuses,
    ClearRedundantSiteStatuses,
    ClearUserExpiry,
    CreateClassUsers,
    CreateSharedUser,
    CreateSystemUser,
    CreateUser,
    DeleteUser,
    RemoveUserAccess,
    RemoveUserSshKey,
    SetUserPassword,
    SetUserShell,
    SetUserStatus,
    SetUserType,
    create_user_from_iam,
)
from ...queries import (
    effective_access_links,
    gather_user_references,
    find_redundant_site_statuses,
    find_site_by_name,
    find_user,
    find_users,
    list_user_ssh_keys,
    resolve_access_names,
    resolve_status_name,
    user_groups_at_site,
    user_site_overrides,
)
from ...yaml import print_yaml
from . import parent
from ._args import (
    EXPIRABLE_CLEAR,
    confirm_typed,
    email_args,
    expirable_value,
    fullname_args,
    group_args,
    password_args,
    run_per_target,
    site_args,
    user_args,
    yaml_args,
)
from ._iam_show import add_offboarding_rows, iam_offboarding
from ._slurm_show import user_slurm_at_site


def _announce_password(console: Console, password: str) -> None:
    console.print(f'Password: [yellow]{password}[/]')
    console.print('[red]Save this password now \u2014 it will not be displayed again.[/]')


def _open_password_file(console: Console, path: Path):
    """Create `path` with mode 0600 for plaintext passwords. Prints the
    error and returns None if the path cannot be opened."""
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        return os.fdopen(fd, 'w')
    except OSError as e:
        console.print(f'[red]Cannot open {path}: {e}[/]')
        return None


def _write_password_file(fp, credentials: list[tuple[str, str]]) -> None:
    # v1 format: one 'username password' line per user.
    for name, password in credentials:
        fp.write(f'{name} {password}\n')


def _report_passwords(console: Console, credentials: list[tuple[str, str]],
                      fp, path: Path | None) -> None:
    """Write the credentials to the open password file, or print them as
    a table when no file was requested."""
    if fp is not None:
        with fp:
            _write_password_file(fp, credentials)
        console.print(f'Passwords written to [bold]{path}[/] (mode 0600)')
    else:
        table = Table('user', 'password')
        for name, password in credentials:
            table.add_row(name, f'[yellow]{password}[/]')
        console.print(table)
        console.print(
            '[red]Save these passwords now — '
            'they will not be displayed again.[/]'
        )


async def _user_to_dict(user: User,
                        ssh_keys: list[SshKey] | None = None,
                        site_info: dict | None = None,
                        group_memberships: list[dict] | None = None,
                        slurm_info: list[dict] | None = None,
                        sites: list[dict] | None = None,
                        iam_config=None) -> dict:
    data = {
        'name': user.name,
        'email': user.email,
        'uid': user.uid,
        'gid': user.gid,
        'fullname': user.fullname,
        'shell': user.shell,
        'type': user.type,
        'status': await resolve_status_name(user.status),
        'has_password': user.password is not None,
        'home_directory': user.home_directory,
        'access': await resolve_access_names(user.access),
        'created_at': user.created_at,
        'updated_at': user.updated_at,
    }
    if user.expires_at is not None:
        data['expires_at'] = user.expires_at
    if user.provisioned_at is not None:
        data['provisioned_at'] = user.provisioned_at
    if ssh_keys:
        data['ssh_keys'] = [k.key for k in ssh_keys]
    if user.comments:
        data['comments'] = list(user.comments)
    if user.iam is not None:
        iam = user.iam
        iam_data: dict = {
            'iam_status': iam.iam_status,
            'iam_synced_at': iam.iam_synced_at,
            'last_seen_at': iam.last_seen_at,
            'first_missing_at': iam.first_missing_at,
        }
        if iam.person is not None:
            iam_data['iam_id'] = iam.person.iam_id
            iam_data['mothra_id'] = iam.person.mothra_id
            iam_data['user_types'] = list(iam.person.user_types)
            iam_data['associations'] = [
                {
                    'org_name': a.org_name,
                    'dept_name': a.dept_name,
                    'title': a.title,
                    'title_type': a.title_type,
                }
                for a in iam.person.associations
            ]
        if iam_config is not None:
            offboarding = iam_offboarding(
                iam,
                status=data['status'],
                expires_at=user.expires_at,
                grace_days=iam_config.grace_days,
                expiry_offset_days=iam_config.expiry_offset_days,
            )
            if offboarding is not None:
                iam_data['offboarding'] = offboarding
        data['iam'] = iam_data
    if site_info is not None:
        data['site_info'] = site_info
    if group_memberships is not None:
        data['group_memberships'] = group_memberships
    if slurm_info is not None:
        data['slurm_info'] = slurm_info
    if sites is not None:
        data['sites'] = sites
    return data


def _render_user_slurm(slurm_info: list[dict]) -> Table:
    table = Table(show_header=True, box=None, pad_edge=False, padding=(0, 1))
    table.add_column('group', style='green')
    table.add_column('role', style='yellow')
    table.add_column('partition', style='cyan')
    table.add_column('qos', style='magenta')
    table.add_column('priority', style='dim')
    table.add_column('flags', style='dim')
    table.add_column('total tres', style='bold')
    for entry in slurm_info:
        assocs = entry['slurm'].get('associations') or []
        if not assocs:
            table.add_row(entry['group'], entry['role'],
                          '[dim](none)[/]', '', '', '', '')
            continue
        for a in assocs:
            table.add_row(
                entry['group'], entry['role'],
                a['partition'], a['qos'],
                str(a['qos_priority']),
                ', '.join(a['qos_flags']),
                a['qos_total_tres'],
            )
    return table


def _render_user_groups(memberships: list[dict]) -> Table:
    table = Table(show_header=True, box=None, pad_edge=False, padding=(0, 1))
    table.add_column('group', style='green')
    table.add_column('roles', style='yellow')
    for entry in memberships:
        table.add_row(entry['group'], ', '.join(entry['roles']))
    return table


def _render_user_sites(sites: list[dict]) -> Table:
    table = Table(show_header=True, box=None, pad_edge=False, padding=(0, 1))
    table.add_column('site', style='green')
    table.add_column('status', style='yellow')
    table.add_column('access', style='cyan')
    inherit = '[dim](inherit)[/]'
    for s in sites:
        status = s['status'] if s['status'] is not None else inherit
        access = ', '.join(s['access']) if s['access'] else inherit
        table.add_row(s['site'], status, access)
    return table


def _render_user_iam(iam: dict) -> Table:
    """Render the iam sub-block: status + sync state + person snapshot."""
    table = Table(show_header=False, box=None, pad_edge=False, padding=(0, 1))
    table.add_column(style='dim', no_wrap=True)
    table.add_column()

    status = iam.get('iam_status', 'present')
    status_style = 'red' if status == 'missing' else 'green'
    table.add_row('iam_status', f'[{status_style}]{status}[/]')

    if 'iam_id' in iam:
        table.add_row('iam_id', str(iam['iam_id']))
    if 'mothra_id' in iam:
        table.add_row('mothra_id', str(iam['mothra_id']))
    if iam.get('user_types'):
        table.add_row('user_types', ', '.join(iam['user_types']))

    for key in ('iam_synced_at', 'last_seen_at'):
        if iam.get(key):
            table.add_row(key, str(iam[key]))
    # first_missing_at is the actionable signal; surface it in red.
    if iam.get('first_missing_at'):
        table.add_row(
            'first_missing_at',
            f'[red]{iam["first_missing_at"]}[/]',
        )

    # Offboarding phase rows: only set when iam_config was passed and the
    # user is somewhere in the missing -> offboarding -> inactive pipeline.
    add_offboarding_rows(table, iam.get('offboarding'))

    associations = iam.get('associations') or []
    if associations:
        sub = Table(show_header=True, box=None, pad_edge=False, padding=(0, 1))
        sub.add_column('org', style='green')
        sub.add_column('dept', style='cyan')
        sub.add_column('title', style='magenta')
        sub.add_column('class', style='dim')
        for a in associations:
            sub.add_row(
                a.get('org_name', ''), a.get('dept_name', ''),
                a.get('title', ''), a.get('title_type', ''),
            )
        table.add_row('associations', sub)

    return table


def _render_user_panel(data: dict) -> Panel:
    table = Table(show_header=False, box=None, pad_edge=False, padding=(0, 1))
    table.add_column(style='bold cyan', no_wrap=True)
    table.add_column()

    scalar_keys = ('name', 'email', 'uid', 'gid', 'fullname', 'shell',
                   'type', 'status', 'home_directory',
                   'created_at', 'updated_at',
                   'provisioned_at', 'expires_at')
    for key in scalar_keys:
        if key in data and data[key] is not None:
            table.add_row(key, str(data[key]))

    if 'has_password' in data:
        table.add_row(
            'password',
            'set' if data['has_password'] else '[dim]not set[/]',
        )

    if data.get('access'):
        table.add_row('access', ', '.join(data['access']))

    if data.get('ssh_keys'):
        table.add_row('ssh_keys', '\n'.join(data['ssh_keys']))

    if data.get('comments'):
        table.add_row('comments', '\n'.join(data['comments']))

    if data.get('iam'):
        table.add_row('iam', _render_user_iam(data['iam']))

    if 'sites' in data:
        sites = data['sites']
        if not sites:
            table.add_row('sites', '[dim](not on any site)[/]')
        else:
            table.add_row('sites', _render_user_sites(sites))

    if 'site_info' in data:
        si = data['site_info']
        override = si['access']
        effective = si.get('effective_access', override)
        if override:
            access_str = (
                f'access={", ".join(override)} '
                f'(override; effective={", ".join(effective) or "—"})'
            )
        else:
            access_str = (
                f'access=[] (no override; effective from global: '
                f'{", ".join(effective) or "—"})'
            )
        si_str = (
            f'site={si["site"]}, status={si["status"]}, {access_str}'
            + (f', expires_at={si["expires_at"]}' if si.get('expires_at') else '')
            + (f', provisioned_at={si["provisioned_at"]}' if si.get('provisioned_at') else '')
        )
        table.add_row('at site', si_str)

    if 'group_memberships' in data:
        memberships = data['group_memberships']
        if not memberships:
            table.add_row('groups', '[dim](no group memberships at site)[/]')
        else:
            table.add_row('groups', _render_user_groups(memberships))

    if 'slurm_info' in data:
        slurm = data['slurm_info']
        if not slurm:
            table.add_row('slurm', '[dim](no slurm access via any group)[/]')
        else:
            table.add_row('slurm', _render_user_slurm(slurm))

    return Panel(table, title=f'[bold]User:[/] [green]{data["name"]}[/]',
                 border_style='green', expand=False)


parent('ng', 'user', help='User operations')
parent('ng', 'user', 'new', help='Create new users')
parent('ng', 'user', 'set', help='Set user properties')
parent('ng', 'user', 'add', help='Attach access, keys, sites, comments')
parent('ng', 'user', 'remove', help='Detach access, keys, sites')


@user_args.apply(required=True)
@commands.register('ng', 'user', 'delete',
                   help='Delete a user and all of their references (cascade)')
async def user_delete(args: Namespace):
    console = Console()
    user = await find_user(name=args.user)
    if user is None:
        console.print(f'[red]User {args.user} not found[/]')
        return 1

    refs = await gather_user_references(user)
    table = Table(
        title=f'Records linked to [bold]{args.user}[/] (will be deleted)',
        show_header=False, box=None, pad_edge=False, padding=(0, 1),
    )
    table.add_column(style='cyan', no_wrap=True)
    table.add_column(justify='right')
    for label, n in refs.counts().items():
        table.add_row(label, str(n))
    console.print(table)

    if refs.storages and not args.force:
        names = ', '.join(sorted(st.name for st in refs.storages))
        console.print(
            f'[yellow]This user owns {len(refs.storages)} storage '
            f'record(s) ({names}) — deleting them removes the exported '
            f'mount/quota configuration.[/]'
        )
        try:
            answer = input(
                'Also delete these storage records? [y/N]: '
            ).strip().lower()
        except (EOFError, KeyboardInterrupt):
            console.print('\n[yellow]Aborted[/]')
            return 1
        if answer != 'y':
            console.print(
                '[yellow]Aborted — storage records cannot be left behind '
                '(their owner link would dangle)[/]'
            )
            return 1

    if not confirm_typed(console, 'user', args.user, force=args.force):
        return 1

    try:
        await DeleteUser.run(
            args.db, args.author,
            name=args.user, reason=args.reason, cascade_storage=True,
        )
    except ValueError as e:
        console.print(f'[red]{e}[/]')
        return 1
    console.print(f'Deleted user [green]{args.user}[/]')
    console.print(
        '[dim]LDAP entries persist until the next '
        '`ng ldap prune`/site sync.[/]'
    )


@user_delete.args()
def _(parser: ArgParser):
    parser.add_argument('--reason', required=True,
                        help='Why the user is being deleted (recorded in '
                             'History)')
    parser.add_argument('--force', '-f', action='store_true', default=False,
                        help='Skip all confirmation prompts (cascades '
                             'storage records)')


@site_args.apply()
@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'remove', 'expiry',
                   help='Clear expires_at for one or more users '
                        '(global, or per-site with --site)')
async def user_remove_expiry(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await ClearUserExpiry.run(
            args.db, args.author, name=name, site=args.site,
        )

    scope = f'({args.site})' if args.site else '(global)'
    return await run_per_target(
        console, args.user, _one, ok=f'expiry cleared {scope}',
    )


@user_args.apply(required=True)
@email_args.apply(required=True)
@fullname_args.apply(required=True)
@password_args.apply()
@commands.register('ng', 'user', 'new', 'generic',
                   help='Create a new user with an explicit UID and type')
async def user_new_generic(args: Namespace):
    console = Console()
    password = generate_password() if args.password else None
    user, group = await CreateUser.run(
        args.db, args.author,
        name=args.user, email=args.email, uid=args.uid,
        fullname=args.fullname, type=args.type,
        gid=args.gid, access=args.access,
        password=password,
    )
    console.print(f'Created user [green]{user.name}[/] (uid={user.uid})')
    if password is not None:
        _announce_password(console, password)


@user_new_generic.args()
def _(parser: ArgParser):
    parser.add_argument('--uid', type=int, required=True)
    parser.add_argument('--gid', type=int, default=None)
    parser.add_argument('--type', default='user', choices=list(USER_TYPES))
    parser.add_argument('--access', nargs='+', default=None,
                        choices=list(ACCESS_TYPES))


@user_args.apply(required=True)
@email_args.apply(default='hpc-help@ucdavis.edu')
@fullname_args.apply(required=False)
@password_args.apply()
@commands.register('ng', 'user', 'new', 'system',
                   help='Create a new system user')
async def user_new_system(args: Namespace):
    console = Console()
    fullname = args.fullname or f'HPCCF {args.user}'
    password = generate_password() if args.password else None
    user, group = await CreateSystemUser.run(
        args.db, args.author,
        name=args.user, email=args.email, fullname=fullname,
        password=password,
    )
    console.print(f'Created system user [green]{user.name}[/] (uid={user.uid})')
    if password is not None:
        _announce_password(console, password)


@email_args.apply(default='hpc-help@ucdavis.edu')
@site_args.apply(required=True)
@group_args.apply()
@commands.register('ng', 'user', 'new', 'class',
                   help='Create a batch of class users with generated passwords')
async def user_new_class(args: Namespace):
    console = Console()
    if args.expires_at is EXPIRABLE_CLEAR:
        console.print(
            '[red]--expires-at is mandatory for class accounts '
            'and cannot be cleared[/]'
        )
        return 1

    # Open the password file before creating any users: an unwritable path
    # must fail while failing is still free (created users with lost
    # passwords is the worst outcome).
    fp = None
    if args.file is not None:
        fp = _open_password_file(console, args.file)
        if fp is None:
            return 1

    try:
        results = await CreateClassUsers.run(
            args.db, args.author,
            prefix=args.prefix, count=args.count, start_at=args.start_at,
            email=args.email, expires_at=args.expires_at,
            access=args.access,
            site_name=args.site, group_name=args.group,
        )
    except ValueError as e:
        if fp is not None:
            fp.close()
            os.unlink(args.file)
        console.print(f'[red]{e}[/]')
        return 1

    first, _ = results[0]
    last, _ = results[-1]
    console.print(
        f'Created {len(results)} class users [green]{first.name}[/]..'
        f'[green]{last.name}[/] (uids {first.uid}..{last.uid})'
    )
    console.print(
        f'Added to site [bold]{args.site}[/] with home storage '
        'from the site defaults'
    )
    if args.group:
        console.print(
            f'Added as members of [green]{args.group}[/] '
            f'at [bold]{args.site}[/]'
        )

    credentials = [(user.name, password) for user, password in results]
    _report_passwords(console, credentials, fp, args.file)


@user_new_class.args()
def _(parser: ArgParser):
    parser.add_argument('--prefix', required=True,
                        help='Username prefix: accounts are named '
                             'PREFIX-1..PREFIX-N, zero-padded to the '
                             'width of N')
    parser.add_argument('--count', '-n', type=int, required=True,
                        help='Number of class accounts to create')
    parser.add_argument('--start-at', type=int, default=1,
                        help='Number the first account PREFIX-<START-AT> '
                             'instead of PREFIX-1 (for adding users to an '
                             'existing class)')
    parser.add_argument('--expires-at', type=expirable_value, required=True,
                        metavar='WHEN',
                        help="Account lifetime: ISO 8601 ('2027-01-15') or "
                             "a relative duration from now "
                             "('+30d', '+6mo', '+1y')")
    parser.add_argument('--file', '-f', type=Path, default=None,
                        help='Write plaintext "username password" lines to '
                             'this file (created mode 0600); default prints '
                             'them to the console')
    parser.add_argument('--access', nargs='+', default=['login-ssh', 'slurm'],
                        choices=list(ACCESS_TYPES),
                        help='Access types for the accounts '
                             '(default: login-ssh slurm)')


@user_args.apply(required=True)
@email_args.apply(required=True)
@fullname_args.apply(required=True)
@password_args.apply()
@commands.register('ng', 'user', 'new', 'shared',
                   help='Create a new shared user')
async def user_new_shared(args: Namespace):
    console = Console()
    password = generate_password() if args.password else None
    user, group = await CreateSharedUser.run(
        args.db, args.author,
        name=args.user, email=args.email, fullname=args.fullname,
        password=password,
    )
    console.print(f'Created shared user [green]{user.name}[/] (uid={user.uid})')
    if password is not None:
        _announce_password(console, password)


@password_args.apply()
@commands.register('ng', 'user', 'new', 'iam',
                   help='Create a user from queried UC Davis IAM data '
                        '(uid/gid from mothra_id), then sync the IAM snapshot')
async def user_new_iam(args: Namespace):
    console = Console()
    cfg = args.config.ucdiam
    password = generate_password() if args.password else None
    try:
        async with AsyncIAMAPI(cfg) as iam_api:
            user = await create_user_from_iam(
                args.db, args.author,
                iam_api=iam_api, identifier=args.identifier,
                user_type=args.type, access=args.access, password=password,
                grace_days=cfg.grace_days,
                expiry_offset_days=cfg.expiry_offset_days,
            )
    except ValueError as e:
        console.print(f'[red]{e}[/]')
        return 1
    console.print(
        f'Created user [green]{user.name}[/] (uid={user.uid}) from IAM'
    )
    if password is not None:
        _announce_password(console, password)


@user_new_iam.args()
def _(parser: ArgParser):
    parser.add_argument('identifier',
                        help='Username or email to look up in IAM')
    parser.add_argument('--type', default='user', choices=list(USER_TYPES))
    parser.add_argument('--access', nargs='+', default=['slurm', 'login-ssh'],
                        choices=list(ACCESS_TYPES),
                        help='Access types (default: slurm login-ssh)')


@site_args.apply()
@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'set', 'status',
                   help='Set user status')
async def user_set_status(args: Namespace):
    console = Console()
    if args.reset:
        if args.site is None:
            console.print('[red]--reset requires --site[/]')
            return 1
        if args.status is not None:
            console.print('[red]--reset cannot be combined with --status[/]')
            return 1
    elif args.status is None:
        console.print('[red]--status is required (or use --reset with --site)[/]')
        return 1

    async def _one(name: str) -> None:
        await SetUserStatus.run(
            args.db, args.author,
            name=name, status=args.status,
            reason=args.reason, site=args.site, reset=args.reset,
        )

    if args.reset:
        label = f'reset per-site override ({args.site})'
    else:
        label = f'status={args.status} ({args.site or "global"})'
    return await run_per_target(console, args.user, _one, ok=label)


@user_set_status.args()
def _(parser: ArgParser):
    parser.add_argument('--status', default=None, choices=list(USER_STATUSES),
                        help='New status (required unless --reset)')
    parser.add_argument('--reset', action='store_true', default=False,
                        help='Clear the per-site status override (requires '
                             '--site)')
    parser.add_argument('--reason', required=True)


@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'set', 'type',
                   help='Set user type')
async def user_set_type(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await SetUserType.run(
            args.db, args.author,
            name=name, type=args.type,
        )

    return await run_per_target(
        console, args.user, _one, ok=f'type={args.type}',
    )


@user_set_type.args()
def _(parser: ArgParser):
    parser.add_argument('--type', required=True, choices=list(USER_TYPES))


@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'set', 'shell',
                   help='Set user shell')
async def user_set_shell(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await SetUserShell.run(
            args.db, args.author,
            name=name, shell=args.shell,
        )

    return await run_per_target(
        console, args.user, _one, ok=f'shell={args.shell}',
    )


@user_set_shell.args()
def _(parser: ArgParser):
    parser.add_argument('--shell', required=True)


@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'set', 'password',
                   help='Generate and set new passwords for one or more users')
async def user_password(args: Namespace):
    console = Console()

    # Open the password file before changing anything: an unwritable path
    # must fail while no password has been reset yet.
    fp = None
    if args.file is not None:
        fp = _open_password_file(console, args.file)
        if fp is None:
            return 1

    credentials: list[tuple[str, str]] = []

    async def _one(name: str) -> None:
        password = generate_password()
        await SetUserPassword.run(
            args.db, args.author,
            name=name, password=password,
        )
        credentials.append((name, password))

    rc = await run_per_target(console, args.user, _one, ok='password set')

    if credentials:
        _report_passwords(console, credentials, fp, args.file)
    elif fp is not None:
        # Nothing was reset: do not leave an empty 0600 file behind.
        fp.close()
        os.unlink(args.file)
    return rc


@user_password.args()
def _(parser: ArgParser):
    parser.add_argument('--file', '-f', type=Path, default=None,
                        help='Write plaintext "username password" lines to '
                             'this file (created mode 0600); default prints '
                             'them to the console')


@site_args.apply()
@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'add', 'access',
                   help='Add access type(s) to one or more users')
async def user_add_access(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await AddUserAccess.run(
            args.db, args.author,
            name=name, access=args.access, site=args.site,
        )

    return await run_per_target(
        console, args.user, _one, ok=f'added {", ".join(args.access)}',
    )


@user_add_access.args()
def _(parser: ArgParser):
    parser.add_argument('--access', '-a', nargs='+', required=True,
                        choices=list(ACCESS_TYPES))


@site_args.apply()
@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'remove', 'access',
                   help='Remove access type(s) from one or more users')
async def user_remove_access(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await RemoveUserAccess.run(
            args.db, args.author,
            name=name, access=args.access, site=args.site,
        )

    return await run_per_target(
        console, args.user, _one, ok=f'removed {", ".join(args.access)}',
    )


@user_remove_access.args()
def _(parser: ArgParser):
    parser.add_argument('--access', '-a', nargs='+', required=True,
                        choices=list(ACCESS_TYPES))


def _read_ssh_key(args: Namespace) -> str | None:
    """Resolve the key text from --key or --key-file. Returns None and
    prints the error if neither/both are given or the file is unreadable."""
    console = Console()
    if (args.key is None) == (args.key_file is None):
        console.print('[red]Specify exactly one of --key or --key-file[/]')
        return None
    if args.key is not None:
        return args.key.strip()
    try:
        return open(args.key_file).read().strip()
    except OSError as e:
        console.print(f'[red]Could not read {args.key_file}: {e}[/]')
        return None


@user_args.apply(required=True)
@commands.register('ng', 'user', 'add', 'ssh-key',
                   help='Add an SSH public key for a user')
async def user_add_ssh_key(args: Namespace):
    console = Console()
    key = _read_ssh_key(args)
    if key is None:
        return 1
    await AddUserSshKey.run(
        args.db, args.author,
        name=args.user, key=key, replace=args.replace,
    )
    if args.replace:
        console.print(
            f'Replaced ssh keys for [green]{args.user}[/] with the new key'
        )
    else:
        console.print(f'Added ssh key for [green]{args.user}[/]')


@user_add_ssh_key.args()
def _(parser: ArgParser):
    parser.add_argument('--key', '-k', default=None,
                        help='SSH public key text (quote it)')
    parser.add_argument('--key-file', '-f', default=None,
                        help='Path to a file containing the SSH public key')
    parser.add_argument('--replace', action='store_true', default=False,
                        help='Delete all existing SSH keys for this user '
                             'and replace with the new one')


@user_args.apply(required=True)
@commands.register('ng', 'user', 'remove', 'ssh-key',
                   help='Remove an SSH public key from a user; prompts if '
                        'more than one is configured')
async def user_remove_ssh_key(args: Namespace):
    console = Console()
    user = await find_user(name=args.user)
    if user is None:
        console.print(f'[red]No user found: {args.user}[/]')
        return 1
    keys = await list_user_ssh_keys(user)
    if not keys:
        console.print(f'[yellow]{args.user} has no ssh keys[/]')
        return

    if len(keys) == 1:
        target = keys[0]
        console.print(f'Removing the only ssh key for [green]{args.user}[/]:')
        console.print(f'  [dim]{target.key}[/]')
    else:
        console.print(
            f'[bold]{args.user}[/] has {len(keys)} ssh keys; pick one to '
            f'remove:'
        )
        for i, k in enumerate(keys, start=1):
            console.print(f'  [cyan]{i}[/]) {k.key}')
        try:
            choice = input(f'Number to remove [1-{len(keys)}] (or blank to abort): ').strip()
        except (EOFError, KeyboardInterrupt):
            console.print('\n[red]Aborted.[/]')
            return 1
        if not choice:
            console.print('[red]Aborted.[/]')
            return 1
        try:
            idx = int(choice) - 1
            target = keys[idx]
            assert 0 <= idx < len(keys)
        except (ValueError, AssertionError, IndexError):
            console.print(f'[red]Invalid selection: {choice!r}[/]')
            return 1

    await RemoveUserSshKey.run(
        args.db, args.author,
        name=args.user, key_id=target.id,
    )
    console.print(f'Removed ssh key from [green]{args.user}[/]')


@user_args.apply(required=True, multiple=True)
@commands.register('ng', 'user', 'add', 'comment',
                   help='Add a comment to one or more users')
async def user_add_comment(args: Namespace):
    console = Console()

    async def _one(name: str) -> None:
        await AddUserComment.run(
            args.db, args.author,
            name=name, comment=args.comment,
        )

    return await run_per_target(
        console, args.user, _one, ok='comment added',
    )


@user_add_comment.args()
def _(parser: ArgParser):
    parser.add_argument('--comment', required=True)


@site_args.apply()
@user_args.apply()
@yaml_args.apply()
@commands.register('ng', 'user', 'show',
                   help='Show one user, identified by name, uid, or email')
async def user_show(args: Namespace):
    console = Console()
    identifiers = {
        k: v for k, v in (
            ('name', args.user), ('uid', args.uid), ('email', args.email),
        ) if v is not None
    }
    try:
        user = await find_user(**identifiers)
    except ValueError as e:
        console.print(f'[red]{e}[/]')
        return 1
    if user is None:
        ident_str = ', '.join(f'{k}={v!r}' for k, v in identifiers.items())
        console.print(f'[red]No user found for {ident_str}[/]')
        return 1

    ssh_keys = await list_user_ssh_keys(user)

    site_info = None
    slurm_info = None
    group_memberships = None
    sites = None
    if args.site:
        site = await find_site_by_name(args.site)
        if site is None:
            console.print(f'[red]Site {args.site} not found[/]')
            return 1
        usi = await UserSiteInfo.find_one(
            UserSiteInfo.user.id == user.id,
            UserSiteInfo.site.id == site.id,
        )
        if usi is not None:
            site_info = {
                'site': args.site,
                'status': await resolve_status_name(usi.status),
                'access': await resolve_access_names(usi.access),
                'effective_access': await resolve_access_names(
                    effective_access_links(user, usi),
                ),
                'expires_at': usi.expires_at,
                'provisioned_at': usi.provisioned_at,
            }
        else:
            console.print(f'[red]No site info found for {args.user} at {args.site}[/]')
        group_rows = await user_groups_at_site(user, site)
        group_memberships = sorted(
            ({'group': r.group.name, 'roles': list(r.roles)}
             for r in group_rows),
            key=lambda d: d['group'],
        )
        slurm_info = await user_slurm_at_site(user, site)
    else:
        # No site given: summarize the user's per-site status/access overrides.
        sites = await user_site_overrides(user)

    data = await _user_to_dict(
        user, ssh_keys=ssh_keys, site_info=site_info,
        group_memberships=group_memberships, slurm_info=slurm_info,
        sites=sites, iam_config=args.config.ucdiam,
    )
    if args.yaml:
        print_yaml(data)
    else:
        console.print(_render_user_panel(data))


@user_show.args()
def _(parser: ArgParser):
    parser.add_argument('--uid', type=int, default=None, help='Numeric UID')
    parser.add_argument('--email', default=None, help='Email address')


@commands.register('ng', 'user', 'list',
                   help='List users matching one or more filters '
                        '(combined by --operator)')
async def user_list(args: Namespace):
    console = Console()
    operator = (args.operator or 'AND').upper()
    if operator not in ('AND', 'OR'):
        console.print(
            f'[red]--operator must be AND or OR (got {args.operator!r})[/]'
        )
        return 1

    users = await find_users(
        status=args.status,
        access=args.access,
        type=args.type,
        site=args.site,
        group=args.group,
        operator=operator,
    )

    if args.limit is not None and args.limit > 0:
        users = users[:args.limit]

    status_names = {
        sg.id: sg.status_name
        for sg in await StatusGroup.find_all().to_list()
    }
    access_names = {
        ag.id: ag.access_name
        for ag in await AccessGroup.find_all().to_list()
    }

    def _status_of(u: User) -> str | None:
        if u.status is None:
            return None
        if isinstance(u.status, StatusGroup):
            return u.status.status_name
        return status_names.get(u.status.ref.id)

    def _access_of(u: User) -> list[str]:
        out: list[str] = []
        for link in u.access:
            if isinstance(link, AccessGroup):
                out.append(link.access_name)
                continue
            name = access_names.get(link.ref.id)
            if name is not None:
                out.append(name)
        return out

    if args.yaml:
        rows = [{
            'name': u.name,
            'uid': u.uid,
            'email': u.email,
            'fullname': u.fullname,
            'type': u.type,
            'status': _status_of(u),
            'access': _access_of(u),
        } for u in users]
        print_yaml(rows)
        return

    title = f'Users (count={len(users)}, operator={operator})'
    table = Table(title=title)
    table.add_column('name', style='green', no_wrap=True)
    table.add_column('uid', justify='right')
    table.add_column('type', style='cyan')
    table.add_column('status')
    table.add_column('access')
    if args.long:
        table.add_column('fullname')
        table.add_column('email')
    for u in users:
        status = _status_of(u) or '—'
        access = ', '.join(_access_of(u)) or '—'
        row = [u.name, str(u.uid), u.type, status, access]
        if args.long:
            row += [u.fullname, u.email]
        table.add_row(*row)
    console.print(table)


@user_list.args()
def _(parser: ArgParser):
    parser.add_argument('--status', default=None,
                        help="Filter by user status shorthand "
                             "(e.g. 'active', 'inactive'). With --site, "
                             "the effective status at that site (the "
                             "per-site override if set, else the global "
                             "status)")
    parser.add_argument('--access', default=None,
                        help="Filter by access shorthand "
                             "(e.g. 'login-ssh', 'sudo'). With --site, "
                             "the effective access at that site")
    parser.add_argument('--type', default=None, choices=list(USER_TYPES),
                        help='Filter by user type')
    parser.add_argument('--site', '-s', default=None,
                        help='Filter by site membership')
    parser.add_argument('--group', '-g', default=None,
                        help='Filter by group membership')
    parser.add_argument('--operator', default='AND',
                        help='Combine filters with AND (default) or OR. '
                             'Case-insensitive.')
    parser.add_argument('--limit', type=int, default=None,
                        help='Cap the number of users shown')
    parser.add_argument('--long', '-l', action='store_true', default=False,
                        help='Show extra columns (fullname, email)')
    parser.add_argument('--yaml', action='store_true', default=False,
                        help='Output as YAML')


@commands.register('ng', 'user', 'clear-offboarding-site-statuses',
                   help='Clear per-site status overrides for all users whose '
                        'global status is offboarding (one-time backfill)')
async def user_clear_offboarding_site_statuses(args: Namespace):
    console = Console()
    result = await ClearOffboardingSiteStatuses.run(args.db, args.author)
    console.print(
        f'Cleared [yellow]{result["cleared"]}[/] per-site status override(s) '
        f'across [green]{result["users"]}[/] offboarding user(s)'
    )


@yaml_args.apply()
@commands.register('ng', 'user', 'redundant-site-statuses',
                   help='List per-site status overrides that duplicate the '
                        'user\'s global status; --clear removes them')
async def user_redundant_site_statuses(args: Namespace):
    console = Console()
    if args.clear:
        result = await ClearRedundantSiteStatuses.run(args.db, args.author)
        console.print(
            f'Cleared [yellow]{result["cleared"]}[/] redundant per-site '
            f'status override(s)'
        )
        return
    rows = await find_redundant_site_statuses()
    if args.yaml:
        print_yaml([{'user': u, 'site': s, 'status': st}
                    for u, s, st in rows])
        return
    if not rows:
        console.print('No redundant per-site status overrides.')
        return
    table = Table(show_header=True, box=None, pad_edge=False, padding=(0, 1))
    table.add_column('user', style='green')
    table.add_column('site', style='cyan')
    table.add_column('status', style='yellow')
    for username, sitename, status_name in rows:
        table.add_row(username, sitename, status_name)
    console.print(table)
    console.print(
        f'[dim]{len(rows)} redundant override(s); rerun with --clear to '
        f'remove[/]'
    )


@user_redundant_site_statuses.args()
def _(parser: ArgParser):
    parser.add_argument('--clear', action='store_true', default=False,
                        help='Clear the redundant overrides (set to None)')
