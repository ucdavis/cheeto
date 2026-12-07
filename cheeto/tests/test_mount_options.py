"""NFS mount option tiers: the pure merge helpers, the operation-side edit
helpers, and the resolver. No MongoDB: the resolver reads plain attributes,
so `SimpleNamespace` stand-ins cover the documents."""

from types import SimpleNamespace

import pytest

from ..models.site import SiteStorageSettings
from ..models.storage_defaults import (
    MountOverrides,
    mount_option_key,
    mount_option_matches,
    normalize_mount_option_patterns,
    normalize_mount_options,
    overlay_mount_options,
    remove_mount_options,
)
from ..operations.base import UNSET
from ..operations.storage import apply_mount_overrides, edit_option_list
from ..queries.storage import (
    effective_mount_options,
    effective_static_mount_options,
)


MAP_OPTIONS = ['fstype=nfs', 'vers=4.2', 'actimeo=60']


def _site(*options):
    return SimpleNamespace(
        storage=SiteStorageSettings(mount_options=list(options)),
    )


def _host(**overrides):
    return SimpleNamespace(mount_overrides=MountOverrides(**overrides))


def _automount_storage(map_options=MAP_OPTIONS, **overrides):
    return SimpleNamespace(
        static_mount=None,
        automount_map=SimpleNamespace(options=list(map_options)),
        mount_overrides=MountOverrides(**overrides),
    )


def _static_storage(fstype, options):
    return SimpleNamespace(
        static_mount=SimpleNamespace(fstype=fstype, options=list(options)),
        automount_map=None,
        # Storage overrides do not apply to a static mount.
        mount_overrides=MountOverrides(add_options=['ignored=1']),
    )


class TestMergeHelpers:

    def test_key(self):
        assert mount_option_key('nconnect=4') == 'nconnect'
        assert mount_option_key('acl') == 'acl'
        assert mount_option_key('a=b=c') == 'a'

    def test_matches(self):
        assert mount_option_matches('nconnect', 'nconnect=4')
        assert mount_option_matches('acl', 'acl')
        assert mount_option_matches('vers=4.2', 'vers=4.2')
        assert not mount_option_matches('vers=3', 'vers=4.2')
        assert not mount_option_matches('ac', 'acl')

    def test_normalize(self):
        assert normalize_mount_options(
            ['vers=4.2,actimeo=60', ' acl ', 'vers=3'],
        ) == ['vers=3', 'actimeo=60', 'acl']
        assert normalize_mount_options(None) == []
        assert normalize_mount_options(['', ',']) == []

    @pytest.mark.parametrize('bad', ['a b', '=4', 'a\tb'])
    def test_normalize_rejects(self, bad):
        with pytest.raises(ValueError, match='Invalid mount option'):
            normalize_mount_options([bad])

    def test_normalize_patterns_keep_same_key(self):
        assert normalize_mount_option_patterns(
            ['vers=3', 'vers=4.2,vers=3', 'acl'],
        ) == ['vers=3', 'vers=4.2', 'acl']

    def test_overlay_replaces_by_key_in_place(self):
        base = ['fstype=nfs', 'nconnect=4', 'acl']
        assert overlay_mount_options(base, ['nconnect=8', 'noatime']) == [
            'fstype=nfs', 'nconnect=8', 'acl', 'noatime',
        ]
        # An option that is already set changes nothing, order included.
        assert overlay_mount_options(base, ['acl', 'nconnect=4']) == base
        # Stored duplicates of a key collapse to the layer's one token.
        assert overlay_mount_options(['vers=3', 'a', 'vers=4'], ['vers=4.2']) == [
            'vers=4.2', 'a',
        ]

    def test_remove_by_key_and_exact(self):
        base = ['fstype=nfs', 'vers=4.2', 'acl', 'nconnect=4']
        assert remove_mount_options(base, ['nconnect', 'acl']) == [
            'fstype=nfs', 'vers=4.2',
        ]
        assert remove_mount_options(base, ['vers=3']) == base
        assert remove_mount_options(base, ['vers=4.2']) == [
            'fstype=nfs', 'acl', 'nconnect=4',
        ]

    def test_model_validators_check_shape(self):
        with pytest.raises(ValueError, match='Invalid mount option'):
            MountOverrides(add_options=['a b'])
        with pytest.raises(ValueError, match='Invalid mount option'):
            SiteStorageSettings(mount_options=['a,b'])
        # Stored lists are not deduplicated or reordered on read.
        assert MountOverrides(options=['vers=3', 'vers=4.2']).options == [
            'vers=3', 'vers=4.2',
        ]


class TestEditOptionList:

    def test_unset_is_a_copy(self):
        current = ['a', 'b=1']
        result = edit_option_list(current)
        assert result == current and result is not current

    def test_replace_add_remove(self):
        assert edit_option_list(['a'], replace=['x=1,y']) == ['x=1', 'y']
        assert edit_option_list(MAP_OPTIONS, add=['nconnect=4']) == [
            'fstype=nfs', 'vers=4.2', 'actimeo=60', 'nconnect=4',
        ]
        assert edit_option_list(
            MAP_OPTIONS, remove=['actimeo'], add=['vers=3'],
        ) == ['fstype=nfs', 'vers=3']

    def test_add_of_a_set_option_is_a_no_op(self):
        assert edit_option_list(MAP_OPTIONS, add=['vers=4.2']) == MAP_OPTIONS
        assert edit_option_list(MAP_OPTIONS, add=['vers=3']) == [
            'fstype=nfs', 'vers=3', 'actimeo=60',
        ]

    def test_remove_then_add_same_key(self):
        assert edit_option_list(
            ['nconnect=4'], remove=['nconnect'], add=['nconnect=8'],
        ) == ['nconnect=8']

    def test_remove_missing_is_an_error(self):
        with pytest.raises(ValueError, match="'nconect' is not set"):
            edit_option_list(MAP_OPTIONS, remove=['nconect'])

    def test_clear(self):
        assert edit_option_list(MAP_OPTIONS, clear=True) == []
        with pytest.raises(ValueError, match='exclusive'):
            edit_option_list(MAP_OPTIONS, clear=True, add=['a'])
        with pytest.raises(ValueError, match='exclusive'):
            edit_option_list(MAP_OPTIONS, clear=True, replace=['a'])


class TestApplyMountOverrides:

    def test_add_and_remove(self):
        result = apply_mount_overrides(
            MountOverrides(), add=['nconnect=8'], remove=['acl'],
        )
        assert result.add_options == ['nconnect=8']
        assert result.remove_options == ['acl']
        assert result.options == []

    def test_add_replaces_key_and_drops_matching_remove(self):
        current = MountOverrides(
            add_options=['nconnect=4'], remove_options=['acl', 'vers=4.2'],
        )
        result = apply_mount_overrides(
            current, add=['nconnect=8', 'acl', 'vers=3'],
        )
        assert result.add_options == ['nconnect=8', 'acl', 'vers=3']
        # 'vers=4.2' is an exact pattern that does not match 'vers=3'.
        assert result.remove_options == ['vers=4.2']

    def test_remove_drops_matching_add(self):
        current = MountOverrides(add_options=['nconnect=8', 'noatime'])
        result = apply_mount_overrides(current, remove=['nconnect'])
        assert result.add_options == ['noatime']
        assert result.remove_options == ['nconnect']
        # Repeating the remove does not duplicate the pattern.
        again = apply_mount_overrides(result, remove=['nconnect'])
        assert again.remove_options == ['nconnect']

    def test_unset_returns_key_to_inherit(self):
        current = MountOverrides(
            add_options=['nconnect=8', 'noatime'],
            remove_options=['acl', 'vers=4.2'],
        )
        result = apply_mount_overrides(current, unset=['nconnect', 'vers'])
        assert result.add_options == ['noatime']
        assert result.remove_options == ['acl']

    def test_replace(self):
        current = MountOverrides(add_options=['noatime'])
        result = apply_mount_overrides(current, replace=['ro', 'vers=3'])
        assert result == MountOverrides(options=['ro', 'vers=3'])
        with pytest.raises(ValueError, match='exclusive'):
            apply_mount_overrides(current, replace=['ro'], add=['a'])

    def test_edits_refused_under_full_replacement(self):
        current = MountOverrides(options=['ro'])
        for kwargs in ({'add': ['a']}, {'remove': ['a']}, {'unset': ['a']}):
            with pytest.raises(ValueError, match='full mount option'):
                apply_mount_overrides(current, **kwargs)

    def test_clear(self):
        current = MountOverrides(options=['ro'])
        assert apply_mount_overrides(current, clear=True).is_empty()
        with pytest.raises(ValueError, match='exclusive'):
            apply_mount_overrides(current, clear=True, add=['a'])

    def test_no_edit_is_equal(self):
        current = MountOverrides(add_options=['a'], remove_options=['b'])
        assert apply_mount_overrides(current, replace=UNSET) == current


class TestEffectiveMountOptions:

    def test_no_mechanism(self):
        storage = SimpleNamespace(
            static_mount=None, automount_map=None,
            mount_overrides=MountOverrides(add_options=['a']),
        )
        assert effective_mount_options(
            storage, host=_host(add_options=['b']), site=_site('c'),
        ) == ([], {})

    def test_no_tiers_is_the_sorted_map(self):
        # Parity with the pre-tier behavior: sorted(map options).
        storage = _automount_storage()
        for host, site in ((None, None), (_host(), _site())):
            options, sources = effective_mount_options(
                storage, host=host, site=site,
            )
            assert options == sorted(MAP_OPTIONS)
            assert set(sources.values()) == {'map'}

    def test_site_tier_adds_to_every_map(self):
        options, sources = effective_mount_options(
            _automount_storage(), host=None, site=_site('nconnect=4'),
        )
        assert options == ['actimeo=60', 'fstype=nfs', 'nconnect=4', 'vers=4.2']
        assert sources['nconnect=4'] == 'site'

    def test_map_wins_over_site(self):
        options, sources = effective_mount_options(
            _automount_storage(), host=None,
            site=_site('actimeo=5', 'nconnect=4'),
        )
        assert 'actimeo=60' in options and 'actimeo=5' not in options
        assert sources['actimeo=60'] == 'map'

    def test_host_wins_over_site_and_map(self):
        options, sources = effective_mount_options(
            _automount_storage(MAP_OPTIONS + ['acl']),
            host=_host(add_options=['nconnect=8'], remove_options=['acl']),
            site=_site('nconnect=4'),
        )
        assert options == ['actimeo=60', 'fstype=nfs', 'nconnect=8', 'vers=4.2']
        assert sources['nconnect=8'] == 'host'

    def test_storage_wins_over_host(self):
        options, sources = effective_mount_options(
            _automount_storage(
                add_options=['nconnect=16'], remove_options=['actimeo'],
            ),
            host=_host(add_options=['nconnect=8']),
            site=_site('nconnect=4'),
        )
        assert options == ['fstype=nfs', 'nconnect=16', 'vers=4.2']
        assert sources['nconnect=16'] == 'storage'

    def test_storage_full_replacement_ignores_lower_tiers(self):
        written = ['vers=4.2', 'actimeo=60', 'sync', 'noac']
        options, sources = effective_mount_options(
            _automount_storage(options=written),
            host=_host(add_options=['nconnect=8']),
            site=_site('nconnect=4'),
        )
        assert options == written          # as written, not sorted
        assert set(sources.values()) == {'storage'}

    def test_host_full_replacement_then_storage_edit(self):
        options, _ = effective_mount_options(
            _automount_storage(add_options=['noatime']),
            host=_host(options=['fstype=nfs', 'vers=3']),
            site=_site('nconnect=4'),
        )
        assert options == ['fstype=nfs', 'noatime', 'vers=3']

    def test_duplicate_tokens_collapse(self):
        options, _ = effective_mount_options(
            _automount_storage(['vers=4.2', 'vers=4.2', 'acl']),
            host=None, site=None,
        )
        assert options == ['acl', 'vers=4.2']

    def test_static_nfs_takes_site_and_host(self):
        storage = _static_storage('nfs4', ['defaults', '_netdev', 'vers=4.2'])
        options, sources = effective_mount_options(
            storage,
            host=_host(add_options=['nconnect=8'], remove_options=['_netdev']),
            site=_site('nconnect=4', 'vers=3'),
        )
        # Layer order, not sorted; the static mount's vers wins over the site.
        assert options == ['defaults', 'vers=4.2', 'nconnect=8']
        assert sources == {
            'defaults': 'static', 'vers=4.2': 'static', 'nconnect=8': 'host',
        }

    def test_static_non_nfs_takes_no_tiers(self):
        storage = _static_storage('cvmfs', ['ro', 'nodev'])
        assert effective_mount_options(
            storage, host=_host(add_options=['nconnect=8']),
            site=_site('nconnect=4'),
        ) == (['ro', 'nodev'], {'ro': 'static', 'nodev': 'static'})

    def test_static_mount_resolver_matches_storage_path(self):
        storage = _static_storage('nfs', ['vers=4.2'])
        host, site = _host(add_options=['a']), _site('b')
        assert effective_static_mount_options(
            storage.static_mount, host=host, site=site,
        ) == effective_mount_options(storage, host=host, site=site)
