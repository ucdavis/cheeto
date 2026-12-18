from argparse import Namespace

from ponderosa import ArgParser
from rich.table import Table

from .. import commands
from ...constants import HIPPO_EVENT_ACTIONS, HIPPO_EVENT_STATUSES
from ...hippoapi.api.action import action_sync_puppet_accounts
from ...hippoapi.api.event_queue import event_queue_pending_events
from ...iam_async import AsyncIAMAPI
from ...log import Console
from ...models.group import Group
from ...models.hippo import HippoEvent
from ...models.site import Site
from ...models.user import User
from ...operations import ReprocessHippoEvent
from ...operations.hippo import (
    HippoEventProcessor,
    filter_events,
    hippoapi_client,
)
from ...queries import find_hippo_events
from ...yaml import print_yaml
from . import parent
from ._args import site_args, user_args, utc_datetime_arg, yaml_args


@commands.register('ng', 'hippo',
                   help='Interaction with the HiPPO API (async/beanie)')
def hippo_cmd(args: Namespace):
    pass


@commands.register('ng', 'hippo', 'process',
                   help='Process pending events from the HiPPO API')
async def hippo_process(args: Namespace):
    console = Console()
    # The IAM client makes no request unless a CreateAccount event arrives
    # without a Mothra ID.
    async with AsyncIAMAPI(args.config.ucdiam) as iam_api:
        processor = HippoEventProcessor(
            args.db, args.config.hippo, author=args.author, iam_api=iam_api,
        )
        await processor.process(
            post_back=args.post,
            event_type=args.type,
            event_id=args.id,
        )
    console.print('[green]Done processing events[/]')


@hippo_process.args()
def _(parser: ArgParser):
    parser.add_argument('--post', action='store_true', default=False,
                        help='Post completion status back to HiPPO')
    parser.add_argument('--id', type=int, default=None,
                        help='Process only this event id')
    parser.add_argument('--type', choices=list(HIPPO_EVENT_ACTIONS),
                        default=None,
                        help='Process only events of this action')


# ---------------------------------------------------------------------------
# `ng hippo reprocess` — run the handler again for Failed events
# ---------------------------------------------------------------------------


def _error_summary(last_error: str | None) -> str:
    """The exception line of a stored traceback."""
    lines = (last_error or '').strip().splitlines()
    return lines[-1] if lines else ''


@commands.register('ng', 'hippo', 'reprocess',
                   help='Run the handler again for Failed HippoEvents '
                        '(--id ID... or --all), from the stored payload')
async def hippo_reprocess(args: Namespace):
    console = Console()
    if args.id and (args.since or args.until or args.action):
        console.print('[red]--since, --until and --action only apply '
                      'with --all[/]')
        return 1

    endpoint = args.config.hippo.base_url
    events = await find_hippo_events(
        endpoint=endpoint, status='Failed', action=args.action,
        hippo_ids=args.id, since=args.since, until=args.until,
    )

    # An explicit ID that is not a Failed event of this endpoint is an error
    # of its own; say which case it is.
    rejected = 0
    if args.id:
        selected = {ev.hippo_id for ev in events}
        missing = [i for i in dict.fromkeys(args.id) if i not in selected]
        others = {
            ev.hippo_id: ev for ev in await find_hippo_events(
                endpoint=endpoint, hippo_ids=missing,
            )
        } if missing else {}
        for hippo_id in missing:
            rejected += 1
            if hippo_id in others:
                console.print(
                    f'  [red]{hippo_id}: status is '
                    f'{others[hippo_id].status}, not Failed[/]'
                )
            else:
                console.print(
                    f'  [red]{hippo_id}: no HippoEvent for endpoint '
                    f'{endpoint}[/]'
                )

    if not events:
        if not rejected:
            console.print('[dim](no Failed events match)[/]')
        return 1 if rejected else 0

    if args.dry_run:
        table = Table(title=f'Would reprocess {len(events)} event(s)')
        table.add_column('hippo_id', style='cyan')
        table.add_column('action', style='green')
        table.add_column('site')
        table.add_column('target', style='magenta')
        table.add_column('tries')
        table.add_column('first_seen', style='dim')
        table.add_column('last_error', style='red')
        for ev in events:
            site_name = ev.site.name if ev.site and hasattr(ev.site, 'name') else ''
            ts = ev.first_seen_at.strftime('%Y-%m-%d %H:%M') if ev.first_seen_at else ''
            table.add_row(
                str(ev.hippo_id), ev.action, site_name,
                ev.target_username or '', str(ev.n_tries), ts,
                _error_summary(ev.last_error),
            )
        console.print(table)
        return 1 if rejected else 0

    failed = 0
    async with AsyncIAMAPI(args.config.ucdiam) as iam_api:
        with hippoapi_client(args.config.hippo, quiet=args.quiet) as client:
            for ev in events:
                label = (f'[bold]{ev.hippo_id}[/] {ev.action} '
                         f'{ev.target_username or ""}')
                try:
                    result = await ReprocessHippoEvent.run(
                        args.db, args.author,
                        hippo_id=ev.hippo_id,
                        config=args.config.hippo,
                        hippo_client=client,
                        iam_api=iam_api,
                        notify=args.notify,
                        post_back=args.post,
                    )
                except ValueError as e:
                    console.print(f'  {label} -> [red]{e}[/]')
                    failed += 1
                    continue
                if result.outcome != 'complete':
                    console.print(f'  {label} -> [red]failed: {result.error}[/]')
                    failed += 1
                    continue
                posted = ''
                if args.post:
                    posted = (' (posted back)' if result.posted_back
                              else ' [yellow](postback failed)[/]')
                console.print(f'  {label} -> [green]complete[/]{posted}')

    console.print(
        f'Reprocessed {len(events)} event(s): '
        f'[green]{len(events) - failed} complete[/], '
        f'[red]{failed} failed[/]'
    )
    return 1 if failed or rejected else 0


@hippo_reprocess.args()
def _(parser: ArgParser):
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument('--id', type=int, nargs='+', default=None,
                       metavar='ID',
                       help='Reprocess these HiPPO event ids')
    which.add_argument('--all', action='store_true', default=False,
                       help='Reprocess every Failed event (narrow with '
                            '--since, --until, --action)')
    parser.add_argument('--since', type=utc_datetime_arg, default=None,
                        metavar='WHEN',
                        help='With --all: only events first seen at/after '
                             'this date or datetime (e.g. 2026-10-01 or '
                             '"2026-10-01 14:00"); naive values are UTC')
    parser.add_argument('--until', type=utc_datetime_arg, default=None,
                        metavar='WHEN',
                        help='With --all: only events first seen at/before '
                             'this date or datetime (inclusive)')
    parser.add_argument('--action', choices=list(HIPPO_EVENT_ACTIONS),
                        default=None,
                        help='With --all: only events of this action')
    parser.add_argument('--post', action='store_true', default=False,
                        help='Post Complete back to HiPPO for each event '
                             'that succeeds')
    parser.add_argument('--no-notify', dest='notify', action='store_false',
                        default=True,
                        help='Do not send the email the handler sends on '
                             'success (e.g. the new-account email)')
    parser.add_argument('--dry-run', action='store_true', default=False,
                        help='List the events that would be reprocessed; '
                             'change nothing')


@yaml_args.apply()
@commands.register('ng', 'hippo', 'list', 'pending',
                   help='List pending events from the HiPPO API (upstream)')
async def hippo_events(args: Namespace):
    console = Console()
    with hippoapi_client(args.config.hippo, quiet=args.quiet) as client:
        events = await event_queue_pending_events.asyncio(client=client) or []
    selected = list(filter_events(events, args.type, args.id))
    if args.yaml:
        print_yaml([e.to_dict() if hasattr(e, 'to_dict') else e
                    for e in selected])
        return 0
    for event in selected:
        console.print(event.to_dict() if hasattr(event, 'to_dict') else event)


@hippo_events.args()
def _(parser: ArgParser):
    parser.add_argument('--id', type=int, default=None,
                        help='Show only this event id')
    parser.add_argument('--type', choices=list(HIPPO_EVENT_ACTIONS),
                        default=None,
                        help='Show only events of this action')


@site_args.apply()
@user_args.apply()
@yaml_args.apply()
@commands.register('ng', 'hippo', 'list', 'events',
                   help='Query locally-stored HippoEvent records')
async def hippo_list(args: Namespace):
    console = Console()
    filters = []
    if args.status:
        filters.append(HippoEvent.status == args.status)
    if args.action:
        filters.append(HippoEvent.action == args.action)
    if args.user:
        user = await User.find_one(User.name == args.user)
        if user is None:
            console.print(f'[red]User {args.user} not found[/]')
            return 1
        filters.append(HippoEvent.target_user.id == user.id)
    if args.site:
        site = await Site.find_one(Site.name == args.site)
        if site is None:
            console.print(f'[red]Site {args.site} not found[/]')
            return 1
        filters.append(HippoEvent.site.id == site.id)

    events = await (
        HippoEvent.find(*filters)
        .sort('-first_seen_at')
        .limit(args.limit)
        .to_list()
    )
    if args.yaml:
        rows = []
        for ev in events:
            site_name = (ev.site.name if ev.site and hasattr(ev.site, 'name')
                         else None)
            rows.append({
                'hippo_id': ev.hippo_id, 'action': ev.action,
                'status': ev.status, 'site': site_name,
                'target': ev.target_username or None,
                'groups': list(ev.target_groupnames),
                'n_tries': ev.n_tries, 'first_seen_at': ev.first_seen_at,
            })
        print_yaml(rows)
        return 0
    if not events:
        console.print('[dim](no events match)[/]')
        return 0

    table = Table(title='HippoEvents')
    table.add_column('hippo_id', style='cyan')
    table.add_column('action', style='green')
    table.add_column('status', style='yellow')
    table.add_column('site')
    table.add_column('target', style='magenta')
    table.add_column('groups', style='dim')
    table.add_column('tries')
    table.add_column('first_seen', style='dim')

    for ev in events:
        site_name = ev.site.name if ev.site and hasattr(ev.site, 'name') else ''
        target = ev.target_username or ''
        groups = ', '.join(ev.target_groupnames)
        ts = ev.first_seen_at.strftime('%Y-%m-%d %H:%M') if ev.first_seen_at else ''
        table.add_row(
            str(ev.hippo_id), ev.action, ev.status, site_name,
            target, groups, str(ev.n_tries), ts,
        )
    console.print(table)


@hippo_list.args()
def _(parser: ArgParser):
    parser.add_argument('--status', choices=list(HIPPO_EVENT_STATUSES),
                        default=None,
                        help='Filter by status')
    parser.add_argument('--action', choices=list(HIPPO_EVENT_ACTIONS),
                        default=None,
                        help='Filter by action')
    parser.add_argument('--limit', '-n', type=int, default=50,
                        help='Maximum entries to show (default: 50)')


@yaml_args.apply()
@commands.register('ng', 'hippo', 'show',
                   help='Show a single locally-stored HippoEvent')
async def hippo_show(args: Namespace):
    console = Console()
    filters = [HippoEvent.hippo_id == args.id]
    if args.endpoint:
        filters.append(HippoEvent.hippo_endpoint == args.endpoint)
    event = await HippoEvent.find_one(*filters, fetch_links=True)
    if event is None:
        console.print(f'[red]HippoEvent id={args.id} not found[/]')
        return 1

    data = {
        'hippo_id': event.hippo_id,
        'hippo_endpoint': event.hippo_endpoint,
        'action': event.action,
        'status': event.status,
        'n_tries': event.n_tries,
        'cluster': event.cluster,
        'site': event.site.name if event.site else None,
        'target_username': event.target_username,
        'target_groupnames': event.target_groupnames,
        'sponsor_username': event.sponsor_username,
        'queued_at': event.queued_at,
        'first_seen_at': event.first_seen_at,
        'completed_at': event.completed_at,
        'last_error': event.last_error,
        'raw': event.raw,
    }
    # hippo show's only representation is the YAML dump; --yaml is accepted for
    # surface consistency but YAML is always what it emits.
    print_yaml(data)


@hippo_show.args()
def _(parser: ArgParser):
    parser.add_argument('--id', type=int, required=True,
                        help='HiPPO event id')
    parser.add_argument('--endpoint', default=None,
                        help='Optional endpoint filter (disambiguates events '
                             'across environments)')


@commands.register('ng', 'hippo', 'sync', 'puppet-accounts',
                   help='Force a HiPPO sync from puppet YAML files')
async def hippo_sync_puppet(args: Namespace):
    console = Console()
    with hippoapi_client(args.config.hippo, quiet=args.quiet) as client:
        resp = await action_sync_puppet_accounts.asyncio_detailed(client=client)
    console.print(f'status: {resp.status_code}')
    if resp.content:
        console.print(resp.content)
