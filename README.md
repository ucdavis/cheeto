# cheeto: UCD HPC Management Utilities

![Tests](https://github.com/ucdavis/cheeto/actions/workflows/test.yaml/badge.svg) ![Static Badge](https://img.shields.io/badge/Platforms-Linux-blue)

`cheeto` manages account and resource provisioning for the UC Davis HPC
Core Facility clusters. It owns the canonical user/group/storage/Slurm
state in MongoDB and syncs it outward: LDAP directories, Slurm accounting
databases, UC Davis IAM, the HiPPO provisioning API, Sympa mailing lists,
and puppet-consumed YAML. It also validates puppet YAML and renders
cloud-init (nocloud) installer templates.

## Architecture

### Layers

```
cheeto/cmds/        CLI (ponderosa CmdTree); `cheeto ng ...` is the async stack
cheeto/daemon/      persistent services: celery worker/beat tasks, FastAPI app
cheeto/operations/  write path: Operation classes (one per mutation/export),
                    transactional, recorded in the History collection
cheeto/queries/     read path: pure query helpers over the models
cheeto/models/      beanie (async MongoDB ODM) documents — the data model
```

External integration modules:

- `cheeto/hippoapi/`, `cheeto/iamapi/` — generated httpx clients for the
  HiPPO and UC Davis IAM APIs (do not hand-edit).
- `cheeto/ldap_async.py` — bonsai-based async LDAP client/pool.
- `cheeto/slurm_sync.py` — async `sacctmgr` driver + reconcile, built on `sh`.
- `cheeto/git_async.py` — async git wrapper (used by the puppet sync).

### Data model (v2, `cheeto/models/`)

- **Site**: an HPC cluster. Users and groups carry per-site records
  (`UserSiteInfo`, `GroupMembership`); site-wide defaults (sticky groups,
  default Slurm account, home-storage provisioning defaults) are embedded
  on the Site document.
- **Slurm**: `SlurmAccount` is `(group, site)`; `SlurmAssociation` is
  `(site, account, partition, qos)`; `SlurmQOS` holds group/user/job TRES
  limit bundles. Sync follows read state → reconcile → emit `sacctmgr`
  commands.
- **Storage**: `StorageVolume` is the provisionable backing entity (ZFS
  dataset or QuoByte volume, optionally nested under a parent volume);
  `Storage` is the user-facing record `(volume, subpath)` plus at most one
  mount mechanism — an LDAP automount entry (`AutomountMap`) or an
  fstab-style `StaticMount`.
- **History**: every Operation records an audit entry (author, op name,
  describe() payload).

### Operations vs queries

All mutations go through `Operation` subclasses
(`cheeto/operations/*.py`), invoked as
`await Op.run(client, author, **kwargs)`. Multi-document writes run in
MongoDB transactions (replica set required). Reads used by the CLI, LDAP
projection, and exports live in `cheeto/queries/`.

## CLI

Entry point: `cheeto` (`cheeto.cmds.__main__:main`). Top-level groups:

```
cheeto config            show/write configuration
cheeto daemon            persistent services: celery worker/beat and REST API
cheeto ng                beanie/async operations:
  site | user | group | slurm | storage | history | hippo | iam | ldap
cheeto puppet            legacy puppet YAML validation/merging
cheeto nocloud           cloud-init nocloud template rendering
cheeto monitor           ad-hoc monitoring helpers
cheeto ipython           REPL with the environment loaded
```

Common flags on every command: `--config <path>` (default
`~/.config/cheeto/config.yaml`), `--profile/-p <name>`, `--log [file]`,
`--log-level`, `--quiet`.

Read-only site exports: `cheeto ng site export
{puppet-legacy,root-keys,sympa,storage}`.

## Daemons

`cheeto daemon` runs the scheduled syncs and the REST API as three
process types. Celery is the task manager: RabbitMQ (amqp) is the broker;
task results land in the application database's `celery_taskmeta`
collection via celery's mongodb result backend.

| Process | Command | Where |
|---|---|---|
| beat | `cheeto daemon beat` | exactly one instance, hub host |
| hub worker | `cheeto daemon worker` | hub host; consumes the `cheeto` queue |
| site worker | `cheeto daemon worker --site <name>` | each cluster head node; consumes `slurm.<name>` |
| api | `cheeto daemon api` | hub host (uvicorn) |
| flower | `cheeto daemon flower` | hub host (monitoring UI, default :5555) |

Task → queue topology: the hub worker runs HiPPO event processing, IAM
sync, LDAP sync, account reaping, Sympa list exports, and the legacy
puppet repo sync (`puppet_sync`, which commits/pushes each site's
`domains/<fqdn>/merged/all.yaml` into a pre-cloned puppet.hpc repo).
`slurm_sync` must execute on each cluster's head node (it drives the
local `sacctmgr`), so beat routes one `slurm_sync(site)` task per site
to that site's `slurm.<site>` queue.

Schedules come from the `daemon.tasks` config block: a numeric value is
an interval in seconds, a string is a 5-field crontab, and an absent task
is disabled. Interval tasks expire after one period so a backed-up queue
drops stale ticks rather than piling them up; workers run one task at a
time (`worker_concurrency=1`, prefetch 1). Scale by adding site queues,
not by running multiple hub workers — a second hub worker would allow
overlapping syncs.

Each task run executes in a fresh event loop with a fresh beanie client
(`AsyncMongoClient` is loop-bound). Operations are attributed to the
`daemon.author` user in History. A `slurm_sync`/`ldap_sync` run that
would exceed its `max_deletions` guard fails the task instead of deleting.
An `ldap_sync` run also fails if its prune or its automount step had an
error; the user and group records are synced first in each case.

Each run writes its start and its end to the `task_status` collection
(`models/task_status.py`): one document for each (task, site), with the
state, the time of the last success and the number of failures since then.
The `/status` routes of the REST API read it; see
[Monitoring (Icinga)](#monitoring-icinga). `celery_taskmeta` keeps the
result of every run for one day.

### REST API

FastAPI app served by `cheeto daemon api`. Every route is a `GET` and
returns JSON. `{site}` is a site name, an fqdn or an alias.

```
GET /puppet/root-keys/{site}   root authorized_keys entries for site admins
GET /puppet/storage/{site}     legacy puppet zfs/nfs storage structure
GET /puppet/accounts/{site}    the site in the shape of the legacy all.yaml

GET /sites                     sites
GET /sites/{site}              one site, with its sticky groups and accounts
GET /sites/{site}/users        every user at the site (bulk)
GET /sites/{site}/groups       every group at the site (bulk)

GET /users                     users; filters: type, status, access, site, group
GET /users/{username}          global record
GET /users/{username}/ssh-keys
GET /users/{username}/sites    per-site overrides and effective values
GET /users/{username}/sites/{site}
GET /users/{username}/sites/{site}/groups|slurm|storage

GET /groups                    groups; filters: type, site, user
GET /groups/{groupname}        global record
GET /groups/{groupname}/sites/{site}
GET /groups/{groupname}/sites/{site}/members|slurm|storage

GET /sites/{site}/slurm/accounts|partitions|qos|qos/{name}
GET /sites/{site}/slurm/associations      configured (account, partition, qos)
GET /sites/{site}/slurm/allocations
GET /sites/{site}/slurm/user-associations effective per-user rows (sync state)

GET /sites/{site}/storage/storages|volumes|automount-maps

GET /health                    200 if the API can read its database (no key)
GET /version                   the cheeto version (no key)
GET /status                    the API process, the database, the daemon tasks
GET /status/tasks              last run of each daemon task
GET /status/tasks/{task}       check: one task; ?site= ?max_age=
GET /status/hippo              check: HiPPO events; ?max_failed= ?max_pending_age=
GET /status/api-keys           check: keys that end soon; ?min_days=
GET /status/ldap               check: records that wait for the LDAP sync
```

The response models are in `cheeto/daemon/schemas.py`. The app serves the
OpenAPI schema at `<prefix>/openapi.json` and a browser at `<prefix>/docs`
(below `api.prefix`, so one reverse proxy rule for the prefix covers them).

An unknown site, user or group returns 404, except on `/puppet/root-keys`,
which then returns the global key set. The API never returns a password
hash.

`/puppet/accounts/{site}` is for clients that read
`domains/<fqdn>/merged/all.yaml` from the puppet.hpc repo today. It returns
the same `user`, `group` and `share` maps as JSON, from the same code
(`queries/puppet_legacy.py`), with one difference: the user records have no
`password` key. It is the slowest route (about 2.5 s for 2200 users). The
database reads run on the event loop, and the build of the document runs in
a thread (`asyncio.to_thread`), so other requests get an answer in that
time. Use `api.cache` with it.

#### API keys and scopes

Every request must send a key in the `X-API-Key` header. The exceptions, by
design:

- The schema (`<prefix>/openapi.json`) and the two documentation pages
  (`<prefix>/docs`, `<prefix>/redoc`). They show the shape of the API and no
  data.
- `<prefix>/health` and `<prefix>/version`, for a monitoring check. They
  show no data of a user, a group or a site.

A key holds a list of scopes, and each route needs one scope:

| Scope | Routes |
|---|---|
| `puppet` | `/puppet/root-keys/*`, `/puppet/storage/*` (includes the root SSH keys) |
| `legacy` | `/puppet/accounts/*` (the legacy `all.yaml` of a site) |
| `sites` | `/sites`, `/sites/{site}` |
| `users` | `/users/*` and `/sites/{site}/users` |
| `groups` | `/groups/*` and `/sites/{site}/groups` |
| `slurm` | `/sites/{site}/slurm/*` |
| `storage` | `/sites/{site}/storage/*` |
| `status` | `/status` and `/status/*` (for the monitoring system) |

```
cheeto ng apikey new hippo --scope sites --scope users --scope groups \
                           --scope slurm --scope storage --comment 'HiPPO team'
cheeto ng apikey new puppet --scope puppet [--expires 2027-06-01]
cheeto ng apikey list [--all]
cheeto ng apikey revoke KEY_ID
```

- `new` prints the key (`cheeto_<key id>_<secret>`) one time. cheeto stores
  only a SHA-256 hash of the secret and cannot show the key again.
  `--scope ALL` gives every scope.
- `revoke` takes the key id from `list`. The API refuses the key from the
  next request. The record stays, and `list --all` shows it.
- To rotate, issue a second key with the same name, change the client, then
  revoke the old key id. `list` shows when each key was last used (the API
  records it at most one time in 5 minutes for each key).
- A missing or invalid key gets `401`. A valid key without the scope of the
  route gets `403`.
- `scripts/query-api.sh` reads the key from `$CHEETO_API_KEY` and gives it
  to curl on stdin. Do not put a key on a command line (`curl -H 'X-API-Key:
  ...'`, or the `-k` option of the script): other local users can read the
  arguments of a process with `ps`.
- `api.api_key` in the config is an optional static key with every scope.
  It exists for the change from the single shared key; remove it when each
  client has its own key. Without it the API is NOT open: only
  `api.allow_anonymous: true` turns the check off.

#### Response cache

The slow routes are CPU work in the one event loop of the API process, so
concurrent requests queue. An `api.cache` block turns on an in-process
cache of the finished responses (`cheeto/daemon/cache.py`):

```yaml
api:
  default:
    cache:
      ttl: 60           # seconds a response is fresh
      stale: 600        # more seconds it is served while one refresh runs
      max_entries: 4096
```

- Concurrent requests for one URL share one computation.
- A response older than `ttl` is still returned at once, and one background
  task replaces it. A response older than `ttl + stale` is computed again
  before the request returns.
- Only `200` responses are stored. The API key and its scope are checked
  on every request, before the cache.
- Writes come from other processes, so entries expire by time only. A
  change shows after `ttl` seconds, or after about two poll intervals for a
  client that polls at the `ttl` interval.
- Response headers: `X-Cache` (`hit`, `stale` or `miss`), `Age`, `ETag` and
  `Cache-Control`. A request with a matching `If-None-Match` gets `304`.
- To get a new response after a manual change, send `Cache-Control: no-cache`:
  `CURL_OPTS='-H Cache-Control:no-cache' scripts/query-api.sh sites/farm/users`.

Without the block, every request runs its handler.

### Monitoring (Icinga)

The API has two kinds of routes for a monitoring system. A check route says
its result with the HTTP code, so `check_http` is sufficient.

**Health, no key.** `GET /health` does one small read of the database, with
a time limit of 2 seconds. It returns `200 {"status": "ok"}` or
`503 {"status": "unavailable"}`. Set the timeout of the check above 2
seconds.

```
check_http -H cheeto.example.edu -S -u /cheeto/health -e 200 -t 5
```

In a container, use the same URL as the health check of the `api` role
only. It is a readiness check: it fails when MongoDB is down.

`GET /version` returns `{"name": "cheeto", "version": "2.8.0"}`.

**Status, scope `status`.** Issue one key for the monitoring system:
`cheeto ng apikey new icinga --scope status`. `GET /status` is the overview
and always returns `200`. The routes below it are checks. Each returns `200`
(`"status": "ok"`) or `503` (`"status": "critical"`, with the reasons in
`problems`), with the same body. The limits are query parameters, so they
are set in the service definitions of Icinga. A limit that is not sent is
not checked.

| Check | Critical when |
|---|---|
| `/status/tasks/{task}?max_age=S` | The last success of the task is older than `S` seconds, or the task has no recorded run. |
| `/status/tasks/{task}` | The last finished run of the task failed, or the task has no recorded run. |
| `/status/hippo?max_failed=N` | More than `N` events failed for good in the last `failed_window` seconds (default: one day). |
| `/status/hippo?max_pending_age=S` | A received event is pending for more than `S` seconds. |
| `/status/api-keys?min_days=D` | A key that is not revoked ends in fewer than `D` days, or is expired. |
| `/status/ldap?max_age=S` | A record that waits for the LDAP sync was last changed more than `S` seconds ago. |

```
check_http -H cheeto.example.edu -S -e 200 -t 10 -k "X-API-Key: $KEY" \
    -u '/cheeto/status/tasks/ldap_sync?site=farm&max_age=1800'
```

- `{task}` is `hippo_process`, `iam_sync`, `reap`, `ldap_sync`, `slurm_sync`,
  `sympa_export` or `puppet_sync`. For a per-site task, send `site=<name>`.
  Without `site`, each site that the task ran for is checked. A site where
  the task never ran is then not seen, so name the site.
- Use `max_age` for a scheduled task, with a value of a few intervals. It
  also finds a task that does not run at all: a worker, the beat process or
  the broker is down, or a run hangs. No connection from the API to RabbitMQ
  is necessary.
- A per-record error of the LDAP sync does not fail the task. The record
  stays in the backlog, and `/status/ldap` is the check that finds it.
  Without `site`, the check reads each site that has an `ldap_sync` run.
- An expired key stays critical until you revoke it. If the alert stopped
  when the key expired, it would stop when the client of the key breaks.
- The status routes are not cached. If the database does not answer in 5
  seconds, a status route returns `503` with `"database unavailable"`.
- A response never has the text of an error. The exception class of a failed
  task is shown (`error_type`); the text is in the worker log and in
  `celery_taskmeta`.
- `check_http` takes the key on its command line, where other local users
  of the monitoring host can read it with `ps`. Give that key the `status`
  scope only.
- Before a downgrade to a version without the `status` scope, revoke the
  keys that hold it. The older version cannot read a key with a scope that
  it does not know, and `cheeto ng apikey list` fails.

### Monitoring (Flower)

`cheeto daemon flower` launches [Flower](https://flower.readthedocs.io/), the
celery monitoring UI, on the configured celery app — so it inherits the
`broker_url`, `broker_use_ssl` (TLS), and mongodb result backend without extra
flags:

```
cheeto daemon flower                       # http://127.0.0.1:5555
cheeto daemon flower --basic-auth user:pass --address 0.0.0.0
cheeto daemon flower -- --max_tasks=10000  # pass extra flags through to flower
```

It binds `127.0.0.1:5555` by default; gate it with `--basic-auth` and/or a
reverse proxy (`--url-prefix`) before exposing it. In the container, run it as
the `flower` role and publish 5555:

```
docker run --rm -p 5555:5555 \
    -v /etc/cheeto/config.yaml:/etc/cheeto/config.yaml:ro \
    cheeto daemon flower --address 0.0.0.0
```

### RabbitMQ TLS

The broker connection can run over TLS (`amqps`). It's off by default; add a
`broker_use_ssl` block to the daemon config to enable it (maps to celery's
`broker_use_ssl`). The Mongo result backend has its own TLS (`mongo.tls`) and
is independent.

**Client (cheeto)** — `config.yaml`:

```yaml
daemon:
  default:
    broker_url: amqps://USER:PASS@broker.example.edu:5671//   # amqps + TLS port 5671
    broker_use_ssl:
      ca_file: /etc/cheeto/rabbitmq/ca.pem        # verify the broker's cert
      cert_reqs: required                          # none | optional | required
      # mutual TLS only — omit unless the broker requires client certs:
      cert_file: /etc/cheeto/rabbitmq/client.pem
      key_file:  /etc/cheeto/rabbitmq/client.key
```

Use the `amqps://` scheme and port 5671; the broker certificate's SAN must
match the host in `broker_url` (verified against `ca_file` when
`cert_reqs: required`). Server-only TLS = just `ca_file` + `cert_reqs`. Every
worker/beat picks this up via `configure_celery_app`.

**Server (RabbitMQ broker)** — `rabbitmq.conf`:

```
listeners.ssl.default            = 5671
ssl_options.cacertfile           = /etc/rabbitmq/ca.pem
ssl_options.certfile             = /etc/rabbitmq/server.pem
ssl_options.keyfile              = /etc/rabbitmq/server.key
ssl_options.verify               = verify_peer     # verify_none for server-only TLS
ssl_options.fail_if_no_peer_cert = true            # true => require client certs (mutual TLS)
# optional: drop `listeners.tcp.default` to disable plaintext 5672
```

Provision a CA + server cert/key (SAN = broker FQDN; for mutual TLS, issue
client certs from the same CA). Restart RabbitMQ and confirm with
`rabbitmq-diagnostics listeners` (expect `amqp/ssl` on 5671); open the
firewall for 5671.

### Container

The `Dockerfile` (base `python:3.15-slim-bookworm`) builds one image that runs any
daemon role; pick the role as the command. Mount the config at
`/etc/cheeto/config.yaml` (or set `CHEETO_CONFIG`):

```
docker build -t cheeto .
docker run --rm -v /etc/cheeto/config.yaml:/etc/cheeto/config.yaml:ro \
    cheeto daemon worker          # hub worker (also: beat | api --host 0.0.0.0)
```

The image sets `CHEETO_LAZY_IMPORTS=1`, which turns on PEP 810 lazy imports
(Python 3.15) for cheeto's own modules so the CLI and the workers start
faster. Pass `-e CHEETO_LAZY_IMPORTS=0` to debug with eager imports. The base
image can be overridden at build time, for example while a new Python tag is
not on Docker Hub yet:
`docker build --build-arg PYTHON_IMAGE=python:3.15-rc-slim-bookworm -t cheeto .`

The image deliberately does **not** bundle a Slurm client — Slurm's RPC is
only compatible across a few major releases, so the **site worker** binds the
head node's own Slurm install (matching the cluster's version) plus the
shared munge key. Mount the key at `/run/munge.key` (read-only is fine); the
entrypoint copies it into place and starts `munged` whenever it is present:

```
docker run --rm --network host \
    -v /etc/cheeto/config.yaml:/etc/cheeto/config.yaml:ro \
    -v /etc/munge/munge.key:/run/munge.key:ro \
    -v /usr/bin/sacctmgr:/usr/bin/sacctmgr:ro \
    -v /usr/bin/scontrol:/usr/bin/scontrol:ro \
    -v /usr/lib64/slurm:/usr/lib64/slurm:ro \
    -v /etc/slurm/slurm.conf:/etc/slurm/slurm.conf:ro \
    cheeto daemon worker --site <name>
```

Slurm install paths vary by head-node distro (the example is RHEL-style);
adjust the binary/lib mounts and `LD_LIBRARY_PATH` to match, and ensure
`libslurm.so.*` is reachable. The hub worker, beat, and api need none of the
Slurm/munge mounts.

The **hub worker** runs `puppet_sync`, which commits and pushes to the puppet.hpc
repo over SSH. The image bundles `git` + `openssh-client` and bakes GitHub's
published host keys; supply a deploy key (and, if you cloned it elsewhere, the
repo) at runtime:

```
docker run --rm \
    -v /etc/cheeto/config.yaml:/etc/cheeto/config.yaml:ro \
    -v /etc/cheeto/puppet-deploy-key:/run/cheeto/git-ssh-key:ro \
    -v /var/lib/cheeto/puppet.hpc:/var/lib/cheeto/puppet.hpc \
    -e GIT_AUTHOR_NAME="cheeto-daemon" \
    -e GIT_AUTHOR_EMAIL="cheeto-daemon@hpc.ucdavis.edu" \
    cheeto daemon worker          # hub worker
```

When the deploy key is present at `/run/cheeto/git-ssh-key` (override the path
with `GIT_SSH_KEY`), the entrypoint copies it to a private `0400` location and
exports `GIT_SSH_COMMAND` so `git` uses it with verified host keys — the SSH
user is always `git` (from the `git@github.com:…` remote), so no SSH `User`
config is needed. The repo at `daemon.tasks.puppet_sync.repo` must be **cloned
out-of-band** with a `git@github.com:…` (SSH) origin and mounted read-write; the
daemon never clones. `GIT_AUTHOR_NAME`/`GIT_AUTHOR_EMAIL` set the commit
identity (without them git can't commit). To verify a host key beyond GitHub's
baked set (e.g. during a key rotation), mount an extra file at
`/run/cheeto/known_hosts:ro` — it augments, not replaces, the baked keys.

## Configuration

YAML at `~/.config/cheeto/config.yaml` (override with `--config`).
Sections: `ldap`, `mongo`, `daemon`, and `api` are profiled
(`default` plus named profiles, selected with `--profile`); `hippo` and
`ucdiam` are global. `daemon` and `api` are optional.

```yaml
mongo:
  default:
    uri: 127.0.0.1
    port: 27017
    tls: false
    user: ''
    password: ''
    database: hpccf_v2
ldap:
  default:
    servers: [ldaps://ldap1.example.edu]
    searchbase: dc=hpc,dc=ucdavis,dc=edu
    login_dn: cn=admin,dc=hpc,dc=ucdavis,dc=edu
    password: '...'
    user_base: ou=users,dc=hpc,dc=ucdavis,dc=edu
hippo:
  base_url: https://hippo.ucdavis.edu
  api_key: '...'
  site_aliases: {caesfarm: farm}
  max_tries: 10
ucdiam:
  base_url: https://iet-ws.ucdavis.edu/api
  api_key: '...'
daemon:
  default:
    broker_url: amqp://cheeto:...@rabbit.example.edu:5672/cheeto
    author: cheeto-daemon
    sites: [farm, hive]
    beat_schedule_filename: /var/lib/cheeto/celerybeat-schedule
    tasks:
      hippo:      {schedule: 300, post_back: true}
      iam_sync:   {schedule: '0 2 * * *', concurrency: 4}
      ldap_sync:  {schedule: 600, max_deletions: 50}
      slurm_sync: {schedule: 600, apply: true, max_deletions: 50}
      reap:       {schedule: '0 3 * * *'}
      sympa:      {schedule: 3600, output_dir: /var/lib/cheeto/sympa}
      puppet_sync: {schedule: 1800, repo: /var/lib/cheeto/puppet.hpc}
api:
  default:
    host: 0.0.0.0
    port: 8810
    api_key: '...'
```

## Deployment

Requirements:

- Python >=3.13,<3.16; Poetry 2.x.
- MongoDB with a replica set (transactions are required, even
  single-node).
- RabbitMQ reachable from the hub and every cluster head node (daemon
  only).
- System packages for the LDAP bindings (bonsai builds from source):
  `libldap-dev`, `libsasl2-dev`.

Install:

```bash
poetry install
poetry run cheeto --version
```

Daemon setup:

1. Write the `daemon`/`api` config blocks on each host (profiles let one
   file serve dev and prod). Ensure `beat_schedule_filename` and the
   sympa `output_dir` are writable by the service user.
2. Create the daemon author account once (a system user named by
   `daemon.author`, e.g. `cheeto-daemon`) so History entries attribute
   correctly.
3. Run one unit per process type. Minimal systemd service sketch:

```ini
[Unit]
Description=cheeto hub worker
After=network-online.target

[Service]
User=cheeto
ExecStart=/usr/local/bin/cheeto daemon worker --profile prod --log
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

   On the hub: `worker`, `beat` (add `--pidfile`), and `api`. On each
   cluster head node: `worker --site <name>` (needs local `sacctmgr`;
   `slurm_sync` honors the `sudo` task option).

Operational notes:

- Task results and failures: `db.celery_taskmeta` in the application
  database (pruned automatically after `result_expires`).
- One-off manual runs of any sync remain available via the CLI
  (`cheeto ng slurm sync`, `cheeto ng ldap sync-site`,
  `cheeto ng iam sync-all`, `cheeto ng hippo process`).
- The API serves credential material (root keys). Every data route needs
  an API key with the scope of the route (see "API keys and scopes"); only
  the schema, the documentation pages, `/health` and `/version` need none.
  Do not set `api.allow_anonymous` in production. Bind the API to a
  management network, or put it behind a reverse proxy that forwards only
  the prefix.
- A manual `cheeto ng ldap sync-site` or `cheeto ng slurm sync` does not
  write to `task_status`. Only the runs of the daemon count for the
  `/status/tasks` checks.

## Development

```bash
poetry install
poetry run pytest                                  # full suite
poetry run pytest cheeto/tests/test_beanie.py -k name -v
```

The test suite starts an ephemeral `mongod` (port 28080, replica set) via
a session fixture in `cheeto/tests/conftest.py`; `mongod` and `mongosh`
must be on PATH. No RabbitMQ is needed — celery wiring is tested in eager
mode and the API via an in-process ASGI transport.

Versioning: `poetry version patch|minor|major` (syncs
`cheeto/__init__.py`).

See `CLAUDE.md` and `.claude/rules/` for module-specific development
conventions (Slurm accounting model, `sh` subprocess usage, beanie
patterns).
