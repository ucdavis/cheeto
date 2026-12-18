from argparse import Namespace

from ponderosa import ArgParser
from rich.table import Table
from rich.text import Text

from .. import commands
from ...log import Console
from ...models.user import User
from ...operations import operation_catalog, operation_names
from ...queries import find_history
from ...yaml import print_yaml
from . import parent
from ._args import parse_utc_datetime, user_args, yaml_args


@user_args.apply()
@yaml_args.apply()
@commands.register('ng', 'history',
                   help='Query operation history')
async def history_cmd(args: Namespace):
    console = Console()

    author_id = None
    if args.user:
        author = await User.find_one(User.name == args.user)
        if author is None:
            console.print(f'[red]User {args.user} not found[/]')
            return 1
        author_id = author.id

    since = until = None
    try:
        if args.since:
            since = parse_utc_datetime(args.since)
        if args.until:
            until = parse_utc_datetime(args.until)
    except (ValueError, OverflowError) as e:
        console.print(f'[red]Could not parse date/time: {e}[/]')
        return 1

    entries = await find_history(
        op=args.op, author_id=author_id,
        since=since, until=until, limit=args.limit,
    )

    if args.yaml:
        rows = []
        for entry in entries:
            if isinstance(entry.author, User):
                author = entry.author.name
            elif entry.author is None:
                author = None
            else:
                author = 'Unknown'
            rows.append({
                'timestamp': entry.timestamp,
                'op': entry.op,
                'author': author,
                'changes': entry.changes,
            })
        print_yaml(rows)
        return 0

    if not entries:
        console.print('[dim]No history entries found[/]')
        return 0

    table = Table(title='Operation History')
    table.add_column('Timestamp', style='cyan')
    table.add_column('Operation', style='green')
    table.add_column('Author', style='yellow')
    table.add_column('Changes')

    for entry in entries:
        # entry.author is a resolved User when the link still points at a
        # live record, None when it was never set, or an unresolved Link
        # when the target was dropped (e.g. collections wiped) — fetch_links
        # leaves the raw Link in place rather than raising.
        if isinstance(entry.author, User):
            author_name = entry.author.name
        elif entry.author is None:
            author_name = ''
        else:
            author_name = 'Unknown'
        ts = entry.timestamp.strftime('%Y-%m-%d %H:%M:%S')
        changes = ', '.join(f'{k}={v}' for k, v in entry.changes.items())
        table.add_row(ts, entry.op, author_name, changes)

    console.print(table)


class _OpNames:
    """Lazy `choices` container: argparse calls __contains__ to validate and
    __iter__ to list the choices in an invalid-choice error, so the op
    registry (every operations module) is only loaded when `--op` is used,
    not at `cheeto --help`.

    The argument must also set `metavar`. Without one, `add_argument` reads
    the choices to build the metavar, which loads the registry when the
    parser is built and puts every op name in the usage line."""

    def __contains__(self, item) -> bool:
        return item in operation_names()

    def __iter__(self):
        return iter(operation_names())


@history_cmd.args()
def _(parser: ArgParser):
    parser.add_argument('--op', default=None, choices=_OpNames(),
                        metavar='OP',
                        help='Filter by operation name (e.g., create_user); '
                             '`cheeto ng history list ops` lists the names')
    parser.add_argument('--since', default=None,
                        help='Only entries at/after this date or datetime '
                             '(e.g. 2026-06-01 or "2026-06-01 14:00"); '
                             'naive values are UTC')
    parser.add_argument('--until', default=None,
                        help='Only entries at/before this date or datetime '
                             '(inclusive; naive values are UTC)')
    parser.add_argument('--limit', '-n', type=int, default=50,
                        help='Maximum entries to show (default: 50; 0 for unlimited)')


# ---------------------------------------------------------------------------
# `ng history list ops` — the op names History records (the --op values)
# ---------------------------------------------------------------------------


# `ng history` stays a command of its own; `list` is a subcommand node on it.
parent('ng', 'history', 'list', help='Reference lists for the history query')


def _shorten(text: str, width: int) -> str:
    """`text` cut to `width` characters, with an ellipsis when it was cut."""
    if len(text) <= width:
        return text
    return text[:width - 1].rstrip() + '…'


@yaml_args.apply()
@commands.register('ng', 'history', 'list', 'ops',
                   help='List the operation names that History records '
                        '(the values for `ng history --op`)')
async def history_list_ops(args: Namespace):
    console = Console()
    ops = operation_catalog()
    if args.category:
        ops = [op for op in ops if op.category in args.category]

    if args.yaml:
        print_yaml([
            {'op': op.name, 'category': op.category, 'description': op.summary}
            for op in ops
        ])
        return 0

    if not ops:
        console.print('[dim](no operations match)[/]')
        return 0

    # One line per op: cut a long description to the width that is left
    # (--yaml has the full sentence). Rich cannot do this cut for us: with a
    # no-wrap column that is too wide, it shrinks the name columns as well.
    category_width = max(len('category'), *(len(op.category) for op in ops))
    op_width = max(len(op.name) for op in ops)
    # 4 border characters and 2 padding characters per column.
    room = max(console.width - category_width - op_width - 10, 20)

    table = Table(title=f'Operations ({len(ops)})')
    table.add_column('category', style='cyan', no_wrap=True)
    table.add_column('op', style='green', no_wrap=True)
    table.add_column('description', no_wrap=True)
    category = None
    for op in ops:
        # One section per category, with the category on its first row only.
        # Text, not str: a docstring is not Rich markup.
        first = op.category != category
        if first and category is not None:
            table.add_section()
        category = op.category
        table.add_row(op.category if first else '', op.name,
                      Text(_shorten(op.summary, room)))
    console.print(table)
    return 0


class _OpCategories:
    """Lazy `choices` for --category, same reason as `_OpNames`."""

    @staticmethod
    def _categories() -> list[str]:
        return sorted({op.category for op in operation_catalog()})

    def __contains__(self, item) -> bool:
        return item in self._categories()

    def __iter__(self):
        return iter(self._categories())


@history_list_ops.args()
def _(parser: ArgParser):
    parser.add_argument('--category', '-c', nargs='+', default=None,
                        choices=_OpCategories(), metavar='CATEGORY',
                        help='Only operations of these categories (the '
                             'first column, e.g. user slurm)')
