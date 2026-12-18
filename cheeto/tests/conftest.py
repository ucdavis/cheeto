from collections.abc import Sequence
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
import re

from pymongo import MongoClient, monitoring
import pytest
from ruamel.yaml import YAML

from ..config import get_config
from ..log import setup as _setup_logging
from ..types import is_listlike


class _CmdCounter(monitoring.CommandListener):
    """Counts find/aggregate/getMore commands while `enabled`, so a test can
    assert a query helper issues a bounded, constant number of round-trips
    (an N+1 / over-fetch regression guard). Registered globally at import time
    so it sees the session AsyncMongoClient created later in `beanie_client`."""

    def __init__(self):
        self.enabled = False
        self.commands: list[str] = []

    def started(self, event):
        if self.enabled and event.command_name in {'find', 'aggregate',
                                                    'getMore'}:
            self.commands.append(event.command_name)

    def succeeded(self, event):
        pass

    def failed(self, event):
        pass


CMD_COUNTER = _CmdCounter()
monitoring.register(CMD_COUNTER)


@pytest.fixture
def cmd_counter():
    """Arm CMD_COUNTER for the duration of a test; clear it on entry so only
    commands issued during the test are counted."""
    CMD_COUNTER.commands.clear()
    CMD_COUNTER.enabled = True
    try:
        yield CMD_COUNTER
    finally:
        CMD_COUNTER.enabled = False
        CMD_COUNTER.commands.clear()


def _test_port(env_var: str) -> int:
    '''Port for an ephemeral test server: `env_var` if it is set, else a free
    port picked by the kernel. Fixed ports collide when two pytest sessions
    run at the same time (for example, in two git worktrees).'''
    if value := os.environ.get(env_var):
        return int(value)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


MONGODB_PORT = _test_port('CHEETO_TEST_MONGODB_PORT')


# Default seed data for AccessGroup / StatusGroup / TypeGroup records used by
# the async test fixtures. Mirrors operations.group.DEFAULT_*_GROUPS but kept
# inline here to avoid pulling beanie at conftest-import time (operations
# import beanie's Link, which requires init_beanie). The async beanie_client
# fixtures call seed_access_status_groups() after clean_db() so every test
# starts with these records present.
TEST_DEFAULT_ACCESS_GROUPS = (
    ('login-ssh', 'login-ssh-users'),
    ('ondemand', 'ondemand-users'),
    ('compute-ssh', 'compute-ssh-users'),
    ('root-ssh', 'root-ssh-users'),
    ('sudo', 'sudo-users'),
    ('slurm', 'slurm-users'),
)
TEST_DEFAULT_STATUS_GROUPS = (
    ('active', 'active-users'),
    ('inactive', 'inactive-users'),
    ('disabled', 'disabled-users'),
    ('offboarding', 'offboarding-users'),
)
TEST_DEFAULT_TYPE_GROUPS = (
    ('user', 'normal-users'),
    ('admin', 'admin-users'),
    ('system', 'system-users'),
    ('class', 'class-users'),
    ('shared', 'shared-users'),
)
TEST_SPECIAL_GROUP_GID_START = 6000


async def seed_access_status_groups():
    """Insert the standard AccessGroup / StatusGroup / TypeGroup records used
    by tests.

    Async test fixtures call this after clean_db() so every test has the
    full set available for find_one(access_name=...) lookups in operations
    that require Links.
    """
    from cheeto.models.group import AccessGroup, StatusGroup, TypeGroup

    gid = TEST_SPECIAL_GROUP_GID_START
    for access_name, ldap_name in TEST_DEFAULT_ACCESS_GROUPS:
        await AccessGroup(
            name=ldap_name, gid=gid, access_name=access_name, type='access',
        ).insert()
        gid += 1
    for status_name, ldap_name in TEST_DEFAULT_STATUS_GROUPS:
        await StatusGroup(
            name=ldap_name, gid=gid, status_name=status_name, type='status',
        ).insert()
        gid += 1
    for user_type, ldap_name in TEST_DEFAULT_TYPE_GROUPS:
        await TypeGroup(
            name=ldap_name, gid=gid, user_type=user_type, type='usertype',
        ).insert()
        gid += 1


async def status_link(name: str):
    """Test helper: fetch the StatusGroup record by status_name."""
    from cheeto.models.group import StatusGroup
    return await StatusGroup.find_one(StatusGroup.status_name == name)


async def access_links(names: list[str]) -> list:
    """Test helper: fetch AccessGroup records for the given access_names."""
    from cheeto.models.group import AccessGroup
    out = []
    for n in names:
        ag = await AccessGroup.find_one(AccessGroup.access_name == n)
        if ag is None:
            raise RuntimeError(f'Test fixture missing AccessGroup {n!r}')
        out.append(ag)
    return out


@pytest.fixture
def testdata(tmpdir, request):
    '''
    Fixture responsible for locating the test data directory and copying it
    into a temporary directory.
    '''
    data_dir = Path(request.module.__file__).parent / 'data'

    def getter(*filenames):
        filenames = list(filenames)
        copied = tuple((shutil.copy(data_dir / filename, tmpdir) for filename in filenames))
        if len(copied) == 1:
            return copied[0]
        else:
            return copied

    return getter


def using(**kwargs):

    def pretty(val):
        return str(val)

    def wrapped(fixture_func):
        for param, value in kwargs.items():
            if is_listlike(value):
                value = list(value)
                ids = ['{0}={1}'.format(param, pretty(v)) for v in value]
            else:
                ids = ['{0}={1}'.format(param, pretty(value))]
                value = [value]
            
            fixture_func = pytest.mark.parametrize(param,
                                                   value,
                                                   indirect=True,
                                                   ids=ids)(fixture_func)

        return fixture_func

    return wrapped


def run_shell_cmd(cmd, print_stderr=True, in_directory=None):
    cwd = os.getcwd()
    if in_directory:
        os.chdir(in_directory)
    
    cmd = ' '.join((str(c) for c in cmd))
    print('running: ', cmd)
    try:
        p = subprocess.run(cmd, shell=True, check=False,
                           capture_output=True, encoding='utf-8') 
        if print_stderr:
            print('stderr:', p.stderr)
        return p.returncode, p.stderr, p
    finally:
        os.chdir(cwd)


@pytest.fixture
def run_cmd(config_file):
    def _run_cmd(*args):
        from logging import getLogger
        from ..cmds.__main__ import commands
        logger = getLogger(__name__)
        args = [str(arg) for arg in args]
        args.extend(['--config', str(config_file)])
        logger.info(f'running: {" ".join(args)}')
        try:
            retval = commands.run(args)
        except Exception as e:
            logger.error(f'command failed: {" ".join(args)}')
            raise e
        finally:
            commands.postprocessors_q = []
        return retval
    return _run_cmd


@pytest.fixture(scope='session', autouse=True)
def setup_logging():
    _setup_logging(sys.stdout)


# Timeouts for MongoDB replica set startup. Replica set election can take several
# seconds; 5ms was too short and caused intermittent ServerSelectionTimeoutError.
MONGODB_SERVER_SELECTION_TIMEOUT_MS = 30_000
MONGODB_INIT_RETRY_SLEEP_SEC = 0.5
MONGODB_INIT_MAX_WAIT_SEC = 30


@pytest.fixture(scope='session', autouse=True)
def start_mongodb(tmp_path_factory):
    '''
    Fixture that starts a MongoDB instance for the duration of the test session.
    '''
    db_dir = tmp_path_factory.mktemp('cheeto-mongodb')
    data_dir = db_dir / 'data'
    data_dir.mkdir()
    log_file = db_dir / 'mongod.log'

    proc = subprocess.Popen(
        [
            'mongod',
            '--dbpath', str(data_dir),
            '--port', str(MONGODB_PORT),
            '--logpath', str(log_file),
            '--replSet', 'cheeto',
        ]
    )
    time.sleep(2)  # Give mongod time to bind and accept connections

    n_tries = 3
    retcode = -1
    err = ''
    for _ in range(n_tries):
        retcode, err, _ = run_shell_cmd(
            ['mongosh', '--port', str(MONGODB_PORT), '--eval', '"rs.initiate()"'],
            print_stderr=False,
        )
        if retcode == 0:
            break
        time.sleep(1)

    if retcode != 0:
        print('Failed to initiate MongoDB replica set')
        print('mongosh output:', err)
        print('mongod log:')
        with open(log_file) as f:
            print(f.read())
        proc.terminate()
        proc.wait()
        raise Exception('Failed to initiate MongoDB replica set')

    # Wait for replica set to elect primary. Election can take several seconds;
    # serverSelectionTimeoutMS must be long enough for discovery + election.
    client = MongoClient(
        port=MONGODB_PORT,
        serverSelectionTimeoutMS=MONGODB_SERVER_SELECTION_TIMEOUT_MS,
    )
    deadline = time.monotonic() + MONGODB_INIT_MAX_WAIT_SEC
    last_error = None
    while time.monotonic() < deadline:
        try:
            client.server_info()
            break
        except Exception as e:
            last_error = e
            time.sleep(MONGODB_INIT_RETRY_SLEEP_SEC)
    else:
        print(f'Failed to connect to MongoDB primary: {last_error}')
        print('mongod log:')
        with open(log_file) as f:
            print(f.read())
        proc.terminate()
        proc.wait()
        raise last_error

    yield
    proc.terminate()
    proc.wait()


@pytest.fixture(scope='session')
def config_file(tmp_path_factory):
    data_dir = Path(__file__).parent / 'data'
    config_file = tmp_path_factory.mktemp('cheeto-config') / 'config.yaml'
    # Point the mongo profile at this session's ephemeral mongod.
    yaml = YAML()
    data = yaml.load(data_dir / 'config.yaml')
    data['mongo']['default']['port'] = MONGODB_PORT
    yaml.dump(data, config_file)
    return config_file


@pytest.fixture(scope='session')
def config(config_file):
    return get_config(config_file)


@pytest.fixture(scope='session')
def hippo_config(config):
    return config.hippo


# ---------------------------------------------------------------------------
# slapd: ephemeral OpenLDAP for async LDAP integration tests
# ---------------------------------------------------------------------------

SLAPD_PORT = _test_port('CHEETO_TEST_SLAPD_PORT')
SLAPD_BASE_DN = 'dc=hpc,dc=test'
SLAPD_ADMIN_DN = 'cn=admin,dc=hpc,dc=test'
SLAPD_ADMIN_PASSWORD = 'test-admin-password'


# Minimal LDAP Public Key (LPK) schema — defines `sshPublicKey` attribute and
# `ldapPublicKey` auxiliary objectClass so slapd accepts user entries that
# carry SSH keys. Inlined here because Ubuntu's slapd package doesn't ship it.
_LPK_SCHEMA = '''\
attributetype ( 1.3.6.1.4.1.24552.500.1.1.1.13
    NAME 'sshPublicKey'
    DESC 'MANDATORY: OpenSSH Public key'
    EQUALITY octetStringMatch
    SYNTAX 1.3.6.1.4.1.1466.115.121.1.40 )

objectclass ( 1.3.6.1.4.1.24552.500.1.1.2.0
    NAME 'ldapPublicKey'
    DESC 'MANDATORY: OpenSSH LPK objectclass'
    SUP top AUXILIARY
    MAY ( sshPublicKey $ uid ) )
'''

# Standard autofs/rfc2307bis automount schema — Ubuntu's nis.schema does NOT
# define automountMap/automount (only the distro autofs-ldap package ships
# them), so inline the definitions like the LPK schema above. Without these,
# automountMapName RDNs fail entry adds with "invalid DN".
_AUTOFS_SCHEMA = '''\
attributetype ( 1.3.6.1.1.1.1.31
    NAME 'automountMapName'
    DESC 'automount Map Name'
    EQUALITY caseExactIA5Match
    SUBSTR caseExactIA5SubstringsMatch
    SYNTAX 1.3.6.1.4.1.1466.115.121.1.26 SINGLE-VALUE )

attributetype ( 1.3.6.1.1.1.1.32
    NAME 'automountKey'
    DESC 'Automount Key value'
    EQUALITY caseExactIA5Match
    SUBSTR caseExactIA5SubstringsMatch
    SYNTAX 1.3.6.1.4.1.1466.115.121.1.26 SINGLE-VALUE )

attributetype ( 1.3.6.1.1.1.1.33
    NAME 'automountInformation'
    DESC 'Automount information'
    EQUALITY caseExactIA5Match
    SUBSTR caseExactIA5SubstringsMatch
    SYNTAX 1.3.6.1.4.1.1466.115.121.1.26 SINGLE-VALUE )

objectclass ( 1.3.6.1.1.1.2.16
    NAME 'automountMap'
    DESC 'automount Map information'
    SUP top STRUCTURAL
    MUST automountMapName
    MAY description )

objectclass ( 1.3.6.1.1.1.2.17
    NAME 'automount'
    DESC 'automount information'
    SUP top STRUCTURAL
    MUST ( automountKey $ automountInformation )
    MAY description )
'''

# `groupOfMembers` (RFC 2307bis companion class): a group that permits zero
# members, used as the structural class for our posix groups. Not shipped in
# any stock Ubuntu schema; OID is the canonical one from the rfc2307bis
# draft ecosystem.
_GOM_SCHEMA = '''\
objectclass ( 1.3.6.1.4.1.5322.13.1.1
    NAME 'groupOfMembers'
    DESC 'A group with an optional member list'
    SUP top STRUCTURAL
    MUST cn
    MAY ( member $ businessCategory $ seeAlso $ owner $ ou $ o $
          description ) )
'''


def _slapd_config(data_dir, schema_dir, lpk_schema_path) -> str:
    """Build a slapd.conf string. Uses the older config-file style (vs.
    cn=config) so the fixture is straightforward to write inline."""
    # rootpw is plain (no scheme prefix): slapd treats an unschemed value
    # as cleartext, while a {CLEARTEXT} prefix fails to verify on current
    # Ubuntu builds (bind gets Invalid credentials).
    return f'''\
include {schema_dir}/core.schema
include {schema_dir}/cosine.schema
include {schema_dir}/inetorgperson.schema
include {schema_dir}/nis.schema
include {lpk_schema_path}
include {schema_dir}/autofs.schema
include {schema_dir}/gom.schema

pidfile  {data_dir}/slapd.pid
argsfile {data_dir}/slapd.args

# ldif backend (built into slapd, plain files, no LMDB): Ubuntu's slapd
# apparmor profile grants rw but NOT file_lock (k) on /var/tmp/**, so the
# mdb backend fails mdb_db_open with EACCES on confined hosts. The ldif
# backend takes no locks and is plenty for an ephemeral test directory.
database   ldif
suffix     "{SLAPD_BASE_DN}"
rootdn     "{SLAPD_ADMIN_DN}"
rootpw     {SLAPD_ADMIN_PASSWORD}
directory  {data_dir}

# Permissive ACL — this is a test instance.
access to *
    by * write
    by * read
'''


def _seed_ldif(base_dn: str) -> str:
    """Bootstrap entries needed to host users/groups: the base dc, the
    cn=admin entry, ou=users."""
    parts = base_dn.split(',')
    # Build the dcObject for the base dn (dc=hpc,dc=test → dc=hpc)
    first_dc = parts[0].split('=', 1)[1]
    return f'''\
dn: {base_dn}
objectClass: dcObject
objectClass: organization
o: HPC Test
dc: {first_dc}

dn: ou=users,{base_dn}
objectClass: organizationalUnit
ou: users
'''


def _convert_schema_ldif_to_legacy(ldif_path, out_path):
    """Convert an Ubuntu slapd cn=config-style schema LDIF into the legacy
    schema include format that the older config-file style accepts.

    Ubuntu ships `core.ldif`, `cosine.ldif`, etc. instead of the .schema
    files. The conversion:
      1) Unfold LDIF line-continuations (lines starting with a single space).
      2) Drop the LDIF header (dn:/cn:/objectClass:).
      3) Rewrite `olcAttributeTypes: ...` -> `attributetype ...`,
         `olcObjectClasses: ...` -> `objectclass ...`.
      4) Strip the `{N}` index from olc entries (e.g. `{0}( 2.5.4.2 ...)`).
    """
    import re as _re
    with open(ldif_path) as f:
        content = f.read()

    # Unfold: LDIF treats a line starting with ' ' as a continuation of
    # the prior line. Join them into single logical lines.
    unfolded: list[str] = []
    for line in content.splitlines():
        if line.startswith(' ') and unfolded:
            unfolded[-1] += line[1:]
        else:
            unfolded.append(line)

    out_lines = []
    for line in unfolded:
        if line.startswith('dn:') or line.startswith('cn:'):
            continue
        if line.startswith('objectClass:'):
            continue
        # Strip "olcAttributeTypes: " / "olcObjectClasses: " prefix and
        # the `{N}` index that olcAttributeTypes uses for ordering.
        line = _re.sub(
            r'^olcAttributeTypes:\s*(\{\d+\})?', 'attributetype ', line,
        )
        line = _re.sub(
            r'^olcObjectClasses:\s*(\{\d+\})?', 'objectclass ', line,
        )
        out_lines.append(line)
    with open(out_path, 'w') as f:
        f.write('\n'.join(out_lines))


@pytest.fixture(scope='session')
def start_slapd():
    '''Start an ephemeral slapd for the duration of the test session.

    Skips with a clear reason if `slapd` isn't available. Schemas: core +
    cosine + inetorgperson + nis (for autofs/posixGroup) + an inlined LPK
    schema for sshPublicKey support.

    Uses /var/tmp instead of /tmp because Ubuntu's slapd apparmor profile
    only allows /etc/ldap, /var/lib/ldap, and /var/tmp.
    '''
    # slapd installs to sbin, which is typically not on a non-root PATH —
    # check there too so the integration suite doesn't silently skip on
    # hosts that have it.
    slapd_bin = shutil.which('slapd') or shutil.which(
        'slapd', path='/usr/sbin:/usr/local/sbin:/sbin',
    )
    if slapd_bin is None:
        pytest.skip('slapd not available; install with apt install slapd')

    import tempfile
    base_dir = Path(tempfile.mkdtemp(prefix='cheeto-slapd-', dir='/var/tmp'))
    # Loosen base perms — mkdtemp defaults to 0700 which prevents the
    # slapd child (or apparmor-confined process) from traversing.
    os.chmod(base_dir, 0o755)
    data_dir = base_dir / 'data'
    data_dir.mkdir(mode=0o755)
    schema_dir = base_dir / 'schema'
    schema_dir.mkdir(mode=0o755)

    # Convert Ubuntu's cn=config-style schema LDIFs to the legacy include
    # format slapd's older slapd.conf accepts. openldap.schema is skipped
    # because it carries `olcObjectIdentifier:` directives that don't belong
    # in a global config-file schema include (and we don't need them).
    src_schema_dir = Path('/etc/ldap/schema')
    for name in ('core', 'cosine', 'inetorgperson', 'nis'):
        src = src_schema_dir / f'{name}.ldif'
        if not src.exists():
            pytest.skip(f'missing slapd schema {src}; install slapd properly')
        _convert_schema_ldif_to_legacy(src, schema_dir / f'{name}.schema')

    # Stock nis.schema is rfc2307: posixGroup is STRUCTURAL there, which
    # cannot combine with our structural groupOfMembers. Production
    # directories follow rfc2307bis, where posixGroup is AUXILIARY — patch
    # the distro definition to match.
    nis_path = schema_dir / 'nis.schema'
    nis_text = nis_path.read_text()
    pg_start = nis_text.index("NAME 'posixGroup'")
    pg_end = nis_text.index(')', nis_text.index('MAY', pg_start))
    nis_path.write_text(
        nis_text[:pg_start]
        + nis_text[pg_start:pg_end].replace('STRUCTURAL', 'AUXILIARY')
        + nis_text[pg_end:]
    )

    lpk_schema_path = schema_dir / 'lpk.schema'
    lpk_schema_path.write_text(_LPK_SCHEMA)
    (schema_dir / 'autofs.schema').write_text(_AUTOFS_SCHEMA)
    (schema_dir / 'gom.schema').write_text(_GOM_SCHEMA)

    conf_path = base_dir / 'slapd.conf'
    conf_path.write_text(_slapd_config(data_dir, schema_dir, lpk_schema_path))

    log_path = base_dir / 'slapd.log'

    # Start slapd in the foreground (-d 0) so we can kill it cleanly.
    # Run slapd as the current user (default is openldap, which can't read
    # files we created under /var/tmp/cheeto-slapd-*).
    proc = subprocess.Popen(
        [
            slapd_bin,
            '-h', f'ldap://127.0.0.1:{SLAPD_PORT}/',
            '-f', str(conf_path),
            '-d', '256',  # config processing only — quiet but reports errors
            '-u', str(os.getuid()),
            '-g', str(os.getgid()),
        ],
        stderr=open(log_path, 'wb'),
        stdout=subprocess.DEVNULL,
    )

    # Wait for slapd to bind by polling with ldapsearch
    deadline = time.monotonic() + 15
    ready = False
    while time.monotonic() < deadline:
        rc, _, _ = run_shell_cmd(
            [
                'ldapsearch', '-x', '-LLL',
                '-H', f'ldap://127.0.0.1:{SLAPD_PORT}/',
                '-D', SLAPD_ADMIN_DN, '-w', SLAPD_ADMIN_PASSWORD,
                '-b', '""', '-s', 'base', "'(objectClass=*)'",
            ],
            print_stderr=False,
        )
        if rc == 0:
            ready = True
            break
        time.sleep(0.3)

    if not ready:
        proc.terminate()
        proc.wait()
        log_text = log_path.read_text() if log_path.exists() else '(no log)'
        # Apparmor-confined hosts can still deny the backend's file access
        # under /var/tmp; skip rather than fail so the rest of the suite
        # runs on locked-down hosts.
        if 'Permission denied' in log_text:
            shutil.rmtree(base_dir, ignore_errors=True)
            pytest.skip(
                'slapd cannot open its database under /var/tmp; likely '
                'apparmor on the host. Run integration tests in a '
                'container or disable the slapd apparmor profile.'
            )
        raise RuntimeError(f'slapd did not start in time. Log:\n{log_text}')

    # Seed the base DN and ou=users.
    seed_path = base_dir / 'seed.ldif'
    seed_path.write_text(_seed_ldif(SLAPD_BASE_DN))
    rc, err, _ = run_shell_cmd(
        [
            'ldapadd', '-x',
            '-H', f'ldap://127.0.0.1:{SLAPD_PORT}/',
            '-D', SLAPD_ADMIN_DN, '-w', SLAPD_ADMIN_PASSWORD,
            '-f', str(seed_path),
        ],
        print_stderr=False,
    )
    if rc != 0:
        proc.terminate()
        proc.wait()
        raise RuntimeError(f'ldapadd seed failed: {err}')

    yield {
        'port': SLAPD_PORT,
        'base_dn': SLAPD_BASE_DN,
        'admin_dn': SLAPD_ADMIN_DN,
        'admin_password': SLAPD_ADMIN_PASSWORD,
    }
    proc.terminate()
    proc.wait()
    shutil.rmtree(base_dir, ignore_errors=True)


@pytest.fixture
def slapd_ldap_config(start_slapd):
    """An LDAPConfig pointing at the ephemeral slapd. Matches the production
    config schema from cheeto-dev-config.yaml but with localhost:SLAPD_PORT."""
    from ..config import LDAPConfig
    info = start_slapd
    return LDAPConfig(
        servers=[f'ldap://127.0.0.1:{info["port"]}/'],
        searchbase=info['base_dn'],
        login_dn=info['admin_dn'],
        password=info['admin_password'],
        user_base=f'ou=users,{info["base_dn"]}',
        request_timeout_seconds=5.0,
        pool_max_connections=3,
        pool_idle_connections=1,
    )


def use_plain_console(monkeypatch, cmd_module) -> None:
    """Make `Console()` in a command module render without color.

    CI sets FORCE_COLOR. Rich then styles and highlights the output even
    when it is captured, and the ANSI codes split the text a test looks for
    ('1 complete' becomes '<bold>1<reset><green> complete'). The replacement
    still writes to stderr, so `capsys` sees it, and it is wide enough that
    no table cell is cut.
    """
    from rich.console import Console as RichConsole
    monkeypatch.setattr(
        cmd_module, 'Console',
        lambda: RichConsole(stderr=True, force_terminal=False,
                            soft_wrap=True, width=200),
    )
