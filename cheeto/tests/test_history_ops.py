"""Tests for the operation catalog and `ng history list ops`. No DB: the
catalog comes from the op registry, not from History documents."""

import io
import re
from types import SimpleNamespace

import pytest
from rich.console import Console as RichConsole
from ruamel.yaml import YAML

import cheeto.cmds.ng  # noqa: F401 — registers the full ng command tree
from cheeto.cmds import commands
from cheeto.cmds.ng import history as history_cmds
from cheeto.operations import base, operation_catalog, operation_names
from cheeto.operations.base import _first_sentence


class TestFirstSentence:

    @pytest.mark.parametrize('doc, expected', [
        (None, ''),
        ('', ''),
        ('Remove a QOS.', 'Remove a QOS.'),
        ('No period at all', 'No period at all'),
        ('First sentence. Second sentence.', 'First sentence.'),
        # Wrapped lines and indentation collapse to one line.
        ("""Sync one user against the IAM API
        and update their state machine.

        Transient errors raise out of execute().
        """, 'Sync one user against the IAM API and update their state '
             'machine.'),
        # Only the first paragraph counts, with or without a period.
        ('One-time backfill after the model landed:\n\n  1. a step.',
         'One-time backfill after the model landed:'),
        # The period of an abbreviation does not end the sentence.
        ("An autofs table (e.g. 'home') that Storages attach to. More.",
         "An autofs table (e.g. 'home') that Storages attach to."),
        ('Old vs. new, i.e. both. More.', 'Old vs. new, i.e. both.'),
        # A period inside a name is not a sentence end.
        ('Add `alias` to `site.aliases`. More.',
         'Add `alias` to `site.aliases`.'),
    ])
    def test_first_sentence(self, doc, expected):
        assert _first_sentence(doc) == expected


class TestOperationCatalog:

    def test_has_every_registered_op_once(self):
        catalog = operation_catalog()
        assert sorted(op.name for op in catalog) == operation_names()

    def test_sorted_by_category_then_name(self):
        catalog = operation_catalog()
        keys = [(op.category, op.name) for op in catalog]
        assert keys == sorted(keys)

    def test_category_is_the_operations_module(self):
        by_name = {op.name: op for op in operation_catalog()}
        assert by_name['create_user'].category == 'user'
        assert by_name['sync_slurm'].category == 'slurm'
        assert by_name['sync_user_iam'].category == 'iam'
        assert by_name['reprocess_hippo_event'].category == 'hippo'

    def test_summary_is_the_first_docstring_sentence(self):
        by_name = {op.name: op for op in operation_catalog()}
        assert by_name['remove_slurm_qos'].summary == 'Remove a QOS.'
        assert by_name['reprocess_hippo_event'].summary == (
            'Run the handler again for one `Failed` HippoEvent.'
        )

    def test_inherited_docstring_is_not_used(self, monkeypatch):
        class Parent:
            """Parent summary."""

        class Child(Parent):
            pass

        monkeypatch.setattr(base, 'OPERATIONS',
                            {'parent_op': Parent, 'child_op': Child})
        monkeypatch.setattr(base, '_load_all_ops', lambda: None)
        by_name = {op.name: op for op in operation_catalog()}
        assert by_name['parent_op'].summary == 'Parent summary.'
        assert by_name['child_op'].summary == ''


class TestHistoryListOpsCmd:

    @staticmethod
    async def _run(**args):
        args.setdefault('category', None)
        args.setdefault('yaml', False)
        # @commands.register wraps the coroutine in a ponderosa SubCmd.
        return await history_cmds.history_list_ops.func(SimpleNamespace(**args))

    @staticmethod
    def _wide_console(monkeypatch, width):
        buf = io.StringIO()
        monkeypatch.setattr(
            history_cmds, 'Console',
            lambda: RichConsole(file=buf, width=width, color_system=None),
        )
        return buf

    async def test_yaml_lists_every_op(self, capsys):
        assert await self._run(yaml=True) == 0
        rows = YAML(typ='safe').load(capsys.readouterr().out)
        assert sorted(row['op'] for row in rows) == operation_names()
        assert set(rows[0]) == {'op', 'category', 'description'}
        qos = next(row for row in rows if row['op'] == 'remove_slurm_qos')
        assert qos == {'op': 'remove_slurm_qos', 'category': 'slurm',
                       'description': 'Remove a QOS.'}

    async def test_category_filter(self, capsys):
        assert await self._run(yaml=True, category=['iam', 'hippo']) == 0
        rows = YAML(typ='safe').load(capsys.readouterr().out)
        assert {row['category'] for row in rows} == {'iam', 'hippo'}
        assert 'sync_user_iam' in {row['op'] for row in rows}

    async def test_table_has_one_full_name_per_line(self, monkeypatch):
        buf = self._wide_console(monkeypatch, 80)
        assert await self._run() == 0
        lines = buf.getvalue().splitlines()
        assert max(len(line) for line in lines) <= 80
        text = buf.getvalue()
        assert f'Operations ({len(operation_names())})' in text
        # Names are never cut, even when the description is.
        for name in operation_names():
            assert sum(f' {name} ' in line for line in lines) == 1, name
        assert '…' in text

    async def test_table_shows_category_once(self, monkeypatch):
        buf = self._wide_console(monkeypatch, 120)
        assert await self._run(category=['iam']) == 0
        lines = [line for line in buf.getvalue().splitlines() if '_iam' in line
                 or 'reap_' in line]
        assert len(lines) == 3
        assert sum(' iam ' in line for line in lines) == 1

    async def test_wide_terminal_does_not_cut(self, monkeypatch):
        buf = self._wide_console(monkeypatch, 400)
        assert await self._run(category=['iam']) == 0
        assert '…' not in buf.getvalue()
        assert ('Sync one user against the IAM API and update their state '
                'machine.') in buf.getvalue()


class TestHistoryParser:
    """`ng history` is a command and, since `list ops`, also a parent."""

    @staticmethod
    def _parser(prog_suffix):
        return next(p for p in commands.gather_subtree('ng')
                    if p.prog.endswith(prog_suffix))

    def test_usage_does_not_list_every_op(self):
        # argparse colors the usage when FORCE_COLOR is set (CI sets it).
        usage = re.sub(r'\x1b\[[0-9;]*m', '',
                       self._parser('ng history').format_usage())
        assert '[--op OP]' in usage
        assert 'create_user' not in usage

    def test_history_still_parses_without_a_subcommand(self):
        ns = commands.root.parser.parse_args(
            ['ng', 'history', '--op', 'create_user', '--limit', '3'],
        )
        assert (ns.op, ns.limit) == ('create_user', 3)

    def test_unknown_op_is_rejected(self, capsys):
        with pytest.raises(SystemExit):
            commands.root.parser.parse_args(['ng', 'history', '--op', 'nope'])
        assert 'invalid choice' in capsys.readouterr().err

    def test_list_ops_parses(self):
        ns = commands.root.parser.parse_args(
            ['ng', 'history', 'list', 'ops', '-c', 'user', 'slurm', '--yaml'],
        )
        assert ns.category == ['user', 'slurm']
        assert ns.yaml is True

    def test_unknown_category_is_rejected(self, capsys):
        with pytest.raises(SystemExit):
            commands.root.parser.parse_args(
                ['ng', 'history', 'list', 'ops', '-c', 'nope'],
            )
        assert 'invalid choice' in capsys.readouterr().err
