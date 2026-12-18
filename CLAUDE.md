# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

cheeto is a Python CLI tool for managing HPC infrastructure at UC Davis. It handles user/group provisioning, SLURM resource management, LDAP synchronization, storage/automount configuration, and integration with the HiPPO provisioning API. It also validates and generates Puppet YAML and renders cloud-init (nocloud) templates.

## Build and Development

**Package manager:** Poetry (v2.5.1) | **Python:** >=3.13, <3.16

```bash
poetry install                              # Install dependencies
poetry run cheeto <subcommand>              # Run CLI
poetry run pytest                           # Run all tests
poetry run pytest cheeto/tests/test_db.py::test_name -v  # Single test
poetry run pytest -k "pattern"              # Tests matching pattern
poetry version patch|minor|major            # Bump version (syncs cheeto/__init__.py)
```

Tests require MongoDB with replica set support (for transactions). The test suite automatically starts an ephemeral `mongod` with replica set `cheeto` via the session-scoped `start_mongodb` fixture in `cheeto/tests/conftest.py`. The `mongod` and `slapd` fixtures each use a free port, or `CHEETO_TEST_MONGODB_PORT` / `CHEETO_TEST_SLAPD_PORT` when set, so two pytest sessions can run at the same time. CI installs MongoDB 8.0 plus `libldap-dev` and `libsasl2-dev`.

### Git worktrees

The editable install in the main checkout's env points at the main checkout, so a worktree needs its own Poetry-managed `.venv`:

1. Start the worktree session with no conda env or virtualenv active (`conda deactivate` or `deactivate`). Poetry uses an active conda env or `VIRTUAL_ENV` before its own venv, and `virtualenvs.in-project` does not override that.
2. In the worktree, run `poetry config --local virtualenvs.in-project true`.
3. Run `poetry env info -p`. Make sure that it prints `<worktree>/.venv` before you continue.
4. Run `poetry install`.

Do not run `poetry install` in a worktree while `poetry env info -p` prints the main checkout's env. The install points that env's editable install at the worktree and can change packages that other tools in that env need.

`.worktreeinclude` lists the gitignored files that Claude Code copies into a new worktree. A nested git repo cannot go there, so the `SessionStart` hook in `.claude/settings.json` runs `.claude/hooks/clone-admin-docs.sh`. If the main checkout has an `hpccf-admin-docs/` clone, the hook clones it into the worktree. Push docs commits before you remove a worktree. The removal deletes its clone.

## Architecture

### Layer structure

```
CLI (cheeto/cmds/, cheeto/cmds/ng/)  →  Operations (cheeto/operations/) + Queries (cheeto/queries/)  →  beanie Documents (cheeto/models/)
                                     →  External APIs: HiPPO (cheeto/hippo.py), IAM (cheeto/iam_async.py), LDAP (cheeto/ldap_async.py)
```

### CLI framework

Uses **ponderosa** `CmdTree` for hierarchical subcommands. Commands are registered via `@commands.register('parent', 'child')` decorators in `cheeto/cmds/`. Each command module registers its subtree on the shared `commands` object from `cheeto/cmds/__init__.py`. Argument groups use `@arggroup` and postprocessors run setup logic (like DB connections) before command execution. Entry point: `cheeto.cmds.__main__:main`.

### Lazy imports (Python 3.15+, PEP 810)

`cheeto/__init__.py` installs a `sys.set_lazy_imports_filter` that makes only cheeto's own import statements lazy, and switches lazy mode on when `CHEETO_LAZY_IMPORTS=1` (the Docker image sets it). The source never uses the `lazy` keyword, so it still runs on 3.13. Rules that keep the import-time registries intact under lazy mode:

- An import that exists only for its side effect (`@commands.register`, `@app.task`) must use `importlib.import_module(...)`, which is always eager. See `cheeto/cmds/__main__.py`, `cheeto/cmds/ng/__init__.py`, `cheeto/daemon/app.py`.
- A package whose from-imports must execute sets `__eager_imports__ = True` before them (`cheeto/models/__init__.py`). On a package `__init__` the marker covers every module in that package.
- The `OPERATIONS` registry is complete only after `operation_names()`, `operation_catalog()` or `get_operation()` ran (`cheeto/operations/base.py`). Do not call them at parser-build time; `cheeto/cmds/ng/history.py` shows the lazy `choices` pattern. The argument must also set `metavar`: without one, `add_argument` reads the choices when the parser is built.
- Do not copy module namespaces (`globals()`, `vars(module)`). A name that was never touched is still a lazy proxy.
- A module that `cheeto/operations/__init__.py` re-exports from is loaded when the op registry is built (`ng history --op`, `ng history list ops`). Keep its import light. `@dataclass` resolves each string annotation's name on the module, which reifies a lazy import: do not make a dataclass there with a field typed as a pymongo or beanie name (`cheeto/operations/hippo.py` uses plain classes for this reason).

`cheeto/tests/test_lazy_imports.py` is the tripwire. It runs subprocess probes in eager and lazy mode and asserts that the command tree, the celery tasks, the op registry and the model rebuilds match, and that `cheeto --help` does not load pymongo, beanie, celery, bonsai, IPython or sh.

### Data models

- **beanie documents** (`cheeto/models/`): the live async MongoDB persistence layer. Global-plus-site pattern: identity on `User`/`Group`, per-site config on `UserSiteInfo`/`GroupMembership` edges.
- **Marshmallow dataclasses** (`cheeto/types.py`, `cheeto/puppet.py`, `cheeto/config.py`): validation + YAML serialization for puppet/HiPPO/config data. Base class `_BaseModel` in `types.py` (`to_dict()`/`dumps()`/`save_yaml()`/`load_yaml()`, ruamel.yaml round-trip).

### Key modules by role

- **`cheeto/operations/`**: write-side `Operation` classes (the mutation API; each `run()` logs to History). **`cheeto/queries/`**: read-side query helpers.
- **`cheeto/cmds/ng/`**: the `cheeto ng` CLI (beanie/async) — the live command surface.
- **`cheeto/hippo.py`**: shared HiPPO API client/notifier; event handling lives in `cheeto/operations/hippo.py`.
- **`cheeto/ldap_async.py`** + **`cheeto/operations/ldap.py`**: sync beanie state to LDAP directories (bonsai async client).
- **`cheeto/puppet.py`**: Puppet YAML schema and validation with deep-merge support (`puppet_merge` in `cheeto/yaml.py`).
- **`cheeto/config.py`**: YAML config loaded from `~/.config/cheeto/config.yaml` with profile support. Sections: `ldap`, `mongo`, `hippo`, `ucdiam`, plus optional profiled `daemon` and `api`.
- **`cheeto/daemon/`**: Persistent services (`cheeto daemon worker|beat|api`). Celery periodic tasks (RabbitMQ broker, mongodb result backend) run the syncs on schedules from `daemon.tasks` config; `slurm_sync` is routed to per-site `slurm.<site>` queues consumed by cluster head-node workers (`--site`). Task bodies are plain coroutines bridged via `run_op` (fresh event loop + fresh `connect_beanie` per run — AsyncMongoClient is loop-bound). `run_op(task, body, ...)` also writes the start and the end of each run to the `models/task_status.py::TaskStatus` row of (task, sitename), best effort: a status write must never fail or hide a task. `task` is a key of `constants.TASK_SPECS` (in constants so that the API does not import celery). An op that catches an error and returns it in its result must make the TASK fail (`TaskIncomplete`; see `_ldap_sync`), or no status shows it. `daemon/api.py` builds the read-only FastAPI app (X-API-Key auth on every data route; only `api.allow_anonymous: true` turns it off): one router per resource in `daemon/routes/` (`sites`, `users`, `groups`, `slurm`, `storage`, `puppet`), plus `status` (scope `status`) and `meta` (`/health` and `/version`, no key), pydantic response models in `daemon/schemas.py`, path resolvers in `daemon/deps.py`. Routes read through `cheeto/queries/`; the bulk views are in `queries/site_view.py`. `daemon/schemas.py`, `daemon/deps.py` and `daemon/routes/` set `__eager_imports__`. `cheeto/tests/test_api.py` has tripwires for the route list (`ALL_ROUTES`, and `STATUS_ROUTES` / `OPEN_ROUTES` for the routes that are not cached), the query count and index use. `daemon/cache.py` is the optional in-process response cache (config `api.cache`; absent means off): every resource router uses `route_class=CachedRoute`, which stores `200` response bytes per (path, query) in `app.state.cache` with single-flight, stale-while-revalidate and a time limit (writes happen in other processes, so there is no invalidation). The cache key is the matched route, its path parameters and the query parameters that the route declares (`CachedRoute.cache_key`; an undeclared parameter never makes a new entry); never key on `request.url`, which is rebuilt from the `Host` header and the decoded path and can name a different route. A refresh runs the route handler in a task that outlives its request, so API dependencies must not use `yield`. `cheeto/tests/test_api_cache.py` covers it with a fake clock. Authorization is `daemon/deps.py::authorize`: every route declares one scope from `constants.API_SCOPES` with `dependencies=requires('<scope>')` (on the router, or on the route in `routes/sites.py` and `routes/puppet.py`), and a route with no scope refuses every request. There are three route classes: `deps.AuthorizedRoute` (calls `authorize` before the handler), `cache.CachedRoute` (adds the cache) and `deps.StatusRoute` (no cache, a 5-second limit, `503` when MongoDB does not answer). A route on a plain `APIRouter()` has no key check at all. The exceptions, by design, with no key: the OpenAPI schema and the two documentation pages (`<prefix>/openapi.json`, `/docs`, `/redoc`), which FastAPI serves itself, and `routes/meta.py` (`/health`, `/version`); `NO_KEY_PATHS` in `cheeto/tests/test_api_keys.py` names them. The `/status` routes (`routes/status.py`, reads in `queries/daemon_status.py`, tests in `cheeto/tests/test_api_status.py`) are checks for a monitoring system: the limits are query parameters and the answer is `200` or `503` with the same body. They are never cached, and they never return the text of an error (`TaskStatus.error`, `HippoEvent.last_error`). The scope of `ldap_backlog` must stay the scope of `SyncSiteLDAP`: a record that the sync never visits has no watermark and counts as dirty forever. `authorize` logs the request path with `%r`: it is percent-decoded client text and can hold a newline. Keys are `models/apikey.py::ApiKey` documents (format and hashing in `cheeto/apikey.py`; only a SHA-256 of the secret is stored), issued and revoked with `cheeto ng apikey new|list|revoke` (`operations/apikey.py`); the static `api.api_key` of the config still works, with every scope. `CachedRoute` calls `authorize` for every request, with the cache on or off, and before the cache lookup. The API writes `ApiKey.last_used_at` (throttled), its only write. `cheeto/tests/test_api_keys.py` has the scope matrix and the tripwire that every route declares a known scope. `/puppet/accounts/{site}` (scope `legacy`) is the legacy `all.yaml` as JSON, without the password hashes. `queries/puppet_legacy.py` has two phases for it: `load_legacy_export_data` does every database read on the event loop, and `build_puppet_legacy` is CPU work with no I/O, which the route runs with `asyncio.to_thread`. Keep `await` out of the build. Do not move beanie calls into a thread: `AsyncMongoClient` belongs to the event loop.

### Generated API clients

`cheeto/hippoapi/` and `cheeto/iamapi/` are generated httpx-based clients for the HiPPO and UC Davis IAM APIs. Do not hand-edit these.

### Module-specific rules

Scoped reference rules live in `.claude/rules/` (mirrored as Cursor `.mdc` rules in `.cursor/rules/`). Read the relevant one before editing the modules it covers:

- **`.claude/rules/slurm.md`** — Slurm accounting / sacctmgr usage (the account→association→QOS model, TRES format, `.to_slurm()` renderers). Covers `cheeto/slurm_sync.py`, `cheeto/models/slurm.py`, `cheeto/{operations,queries}/slurm.py`, `cheeto/cmds/ng/slurm.py`, `cheeto/cmds/ng/_slurm_show.py`, and the Slurm dataclasses in `cheeto/puppet.py`.
- **`.claude/rules/sh.md`** — running external commands with the `sh` library, including asyncio usage. Covers `cheeto/slurm_sync.py`, `cheeto/git_async.py`, `cheeto/mail.py`, `cheeto/monitor.py`.

### Domain concepts

- **Sites**: HPC clusters. Users and groups have per-site records.
- **Sponsor groups**: PI-led groups that control SLURM account access.
- **User types**: `user`, `admin`, `system`, `class`, `shared` — each with different UID ranges defined in `cheeto/constants.py`.
- **Access types**: `login-ssh`, `ondemand`, `compute-ssh`, `root-ssh`, `sudo`, `slurm`.
- **Transactions**: Multi-document `Operation`s run inside a beanie/pymongo session (the `Operation` base's `transactional` flag); see `cheeto/operations/base.py`.

### v1 history

v2 (beanie/async) is the only stack. The v1 mongoengine code and the v1→v2 migration
were removed on 2026-10-12. `History` documents written by the migration still carry
`migrate_*` op names; nothing registers those ops any more.

Prefer consulting `beanie` documentation before introspecting its code: https://beanie-odm.dev/.
Remember that `beanie` extends `pydantic` for its models: https://pydantic.dev/docs/

Prefer defining Indexes via the `Settings` subclass rather than using the `Indexed` class. Prefer the `Annotated` pattern for field metadata.

Two query-cost rules for `Link` fields (tripwire: `TestQueryCost` in `cheeto/tests/test_api.py`):
- A `Link` is stored as a DBRef, and `Model.link.id == x` filters on `link.$id`. Index the sub-path (`[('site.$id', ASCENDING)]`). An index on the whole field (`'site'`) enforces uniqueness but serves no read.
- With `fetch_links=True`, beanie puts every `$lookup` before the `$match`, so a filtered find joins the whole collection first. In new read paths, run a plain find and resolve the links with one `In()` query per field (`queries/storage.py::_hydrate_storage_links`, `queries/site_view.py`). Several Slurm helpers in `queries/slurm.py` still use the old pattern.

Two beanie traps with CI tripwires (`TestNoLinksInEmbeddedModels` in `cheeto/tests/test_beanie.py`):
- `Link`/`BackLink` may only be declared on `Document` classes. Beanie never walks embedded `BaseModel`s, so a nested Link silently stores an inline document snapshot. Embedded models reference documents with `DocRef` (`cheeto/models/base.py`) — a bare ObjectId with a coercing validator.
- `@before_event`/`@after_event` hook methods must NOT be underscore-prefixed — beanie's `init_actions` silently skips private attributes and the hook never fires.

## Jira scoping

This repo's Jira work lives in a single project. Scope all Atlassian MCP tool calls to these values:

- **Workspace**: `hpccf.atlassian.net`
- **cloudId**: `593ed228-c5aa-419c-92ab-19f05d49f796`
- **Project key**: `CHEETO` (id `10213`)

Rules for using `mcp__claude_ai_Atlassian__*` tools in this repo:

- When a tool requires `cloudId`, use `593ed228-c5aa-419c-92ab-19f05d49f796`.
- When creating or editing issues, the `project.key` must be `CHEETO`.
- For `searchJiraIssuesUsingJql`, always prefix the JQL with `project = CHEETO AND ...`.
- When fetching or transitioning issues, verify the issue key starts with `CHEETO-` before acting. If it doesn't, stop and ask the user — don't assume.
- Do not operate on any other project (e.g. HPC, HIVE, DM, HPC2) from this working directory, even if a user message references a non-`CHEETO-` issue key. If the user clearly asks you to cross-project, confirm first.
