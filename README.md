# esdm-2-rust

Rust codegen of the ESDM family: an ESDM model in, a runnable axum app out, with its events in
EventSourcingDB or PostgreSQL and its read models in MongoDB.

It is the fifth generator next to esdm-2-nimbus, esdm-2-symfony, esdm-2-python and esdm-2-opencqrs,
and it emits apps that behave like theirs. The spec and the shared conformance suite live in
[esdm-extensions](https://github.com/r-sw-eet/esdm-extensions).

Implements blueprint 0.3 ([esdm-extensions/blueprint](https://github.com/r-sw-eet/esdm-extensions/blob/main/blueprint/BLUEPRINT.md)).

## The ESDM generator family

All five generators consume the same ESDM model and emit behaviorally equivalent
event-sourced applications. The proposals and shared contracts live in
[esdm-extensions](https://github.com/r-sw-eet/esdm-extensions).

| Repository                                                     | Language          | Target stack                               |
|----------------------------------------------------------------|-------------------|--------------------------------------------|
| [esdm-2-nimbus](https://github.com/r-sw-eet/esdm-2-nimbus)     | TypeScript / Deno | Nimbus + Hono                              |
| [esdm-2-symfony](https://github.com/r-sw-eet/esdm-2-symfony)   | PHP               | Symfony                                    |
| [esdm-2-python](https://github.com/r-sw-eet/esdm-2-python)     | Python            | Django                                     |
| [esdm-2-opencqrs](https://github.com/r-sw-eet/esdm-2-opencqrs) | Java              | Spring Boot + OpenCQRS                     |
| [esdm-2-rust](https://github.com/r-sw-eet/esdm-2-rust)         | Rust              | axum                                       |
| [esdm-extensions](https://github.com/r-sw-eet/esdm-extensions) | -                 | ESDM family proposals and shared contracts |

Version: v0.3.1

## Targets

| Target                 | Slug (output dir)          | Event store                                                          |
|------------------------|----------------------------|----------------------------------------------------------------------|
| `rust-eventsourcingdb` | `generated/rust-esdb/`     | EventSourcingDB 1.3.0+, through the official `eventsourcingdb` crate |
| `rust-postgres`        | `generated/rust-postgres/` | PostgreSQL 16, one `eventstore` table, through `sqlx` (no macros)    |

Both targets share one emitter. Only the event store module, its feed and the consistency
boundary check differ (`runtime/store*.rs`, `runtime/dcb*.rs`, the compose file and `main.rs`'s
store setup), and an app links only its own store's crate.

The app speaks only the v2 API of EventSourcingDB. A proxy in front of the store must let the HTTP method `QUERY`
through, which reads, queries and feeds use.

The Postgres store keeps `id` (bigint identity) as the global order and `playhead` as the
per-subject version, guarded by `UNIQUE (subject, playhead)`. Appends that queue while a commit runs
share the next transaction, under one advisory lock: preconditions, then the rows, then `pg_notify`. So ids commit in order,
a feed that reads `id > cursor` never skips a late commit, and `/_dev/events` reports the real
playhead. A 0007 boundary check travels with the append and is judged inside that transaction.
Feeds wake on the notification, with a poll every 2 seconds as the fallback. Every event also
carries a hash over itself and the hash before it, and `ops verify` checks that chain. It finds a changed,
removed or swapped event in the middle. It does not find events cut off at the end, nor a chain someone wrote
anew with every hash.

The MongoDB driver (3.10) has no limit for the wait on a free connection, none for a connection's age and
none for a silent socket. The app puts its own deadline around what it reads for a query instead, and it
starts no more work at once than it has connections for.

## What the generated app is

| Part        | Choice                                                                 |
|-------------|------------------------------------------------------------------------|
| HTTP        | axum 0.8 on tokio                                                      |
| Event store | EventSourcingDB or PostgreSQL, see Targets                             |
| Read models | MongoDB 7, one `rm_<name>` collection per read model                   |
| CQRS        | no framework: deciders and folds are plain functions over a thin store |

The app is cut into the modules of the family's runtime map (esdm-extensions proposal 1001) and
follows its runtime contract (1002); `modules.json` beside the compose file lists every module with
its files and functions, and `conformance/modules.py` checks it.

Each aggregate becomes one module with its events, a folded state (`evolve`, `fold`, `admit`), one
`decide_<command>` and `run_<command>` per command, the HTTP handlers and the model's
given/when/then scenarios as unit tests (no database needed). Projectors, policies and outbound
handlers follow the event feed with a cursor in MongoDB (`subscriptions`), so a restart resumes
where it stopped; a row carries the position of the event that wrote it, so a replay never writes
an older row over a newer one. Both handle events side by side in lanes: a projector one lane per row, a policy one
lane per subject its command acts on, so events from several subjects that act on one target keep
log order (a create that mints its id acts on a fresh subject each time, so its lane is the event's
own subject).

A reaction has its effect once, also when a crash makes it run again. A policy's command names its
cause (policy, source event, command index) and a process manager's command its outbox id; the
cause is stored with the events it writes, a mutate whose cause is already among its subject's
events answers success and writes nothing, and a create mints its id from the cause, so the replay
finds its own aggregate. An outbound call stays at least once (0010) and carries the cause as its
`Idempotency-Key`. A policy's or process manager's command that the domain refuses
(`ILLEGAL_TRANSITION`, `GUARD_VIOLATION`, `INVARIANT_VIOLATION`) is sent once and logged with its id;
a command that is wrong in itself (input, id, schema) counts like any failure, and a lost race retries.

One image runs in two roles (`APP_ROLE`): `api` serves HTTP, `worker` runs every subscription and
process manager, `all` does both. The compose file builds it once and tags it
`${COMPOSE_PROJECT_NAME:-<app>}-app` for both services. Before either starts it probes every store; a setting no retry
gets past (a token, credentials, a database or table, a host that does not resolve) exits `78`.
A failure that a later try can get past (an outage, a store going down, a lost race) is retried for
ever and shows as `retrying`, after 5 minutes as `DEGRADED`; any other failure counts (a stored payload that does not fit its type's schema too), and the third
one at the same event halts that subscription or process instance. Counts and halts are stored, so
a restart keeps them; `/health` on the api reads them from the store. The repair CLI in the image:

```sh
docker compose exec worker ops status                 # JSON; exit 1 when something is halted
docker compose exec worker ops retry <subscription>
docker compose exec worker ops skip <subscription> <eventId>
docker compose exec worker ops retry-instance <pm> <instance>
docker compose exec worker ops skip-instance <pm> <instance> <id>   # of the command or the event it halted on
docker compose exec worker ops verify                 # PostgreSQL only: the hash chain of the event log
```

The worker picks a lifted halt up within seconds; `ops status --alive` is its healthcheck.

## Supported ESDM extensions

| Proposal                          | What the app does                                                                                                                           |
|-----------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------|
| 0001 state machine                | commands are refused outside their admitted states (409 `ILLEGAL_TRANSITION`)                                                               |
| 0002 FEEL rules                   | guards, invariants and constraints compile to Rust; one runtime file, `feel_runtime.rs`                                                     |
| 1003 domain console               | `/_dev/catalog`, `/_dev/bpmn`, `/_dev/events` and permissive CORS, only with `DEV_CONSOLE=true`                                             |
| 0005 reaction payloads            | a policy's FEEL mapping builds the emitted command                                                                                          |
| 0006 process managers             | a durable feed plus timers, one Mongo document per instance (`pm_<name>`)                                                                   |
| 0007 dynamic consistency boundary | ESDB: an EventQL precondition bounded by the read position, retried up to 3 times; Postgres: checked inside the append's locked transaction |
| 0008 query parameters             | Mongo filters, `{items, total}`, page, pageSize and sort with a German sort copy                                                            |
| 0009 search index                 | word fields on the row, scoring, facet counts and distance in the app                                                                       |
| 0010 external systems             | outbound calls and HMAC-checked inbound routes from the `external-systems/` wiring                                                          |

A feature adds only its own runtime module and crates, so a plain model stays small.

## Getting started

```sh
cargo build                                        # builds the generator (bin: esdmgen)
scripts/fetch-esdm.sh                              # the esdm linter, pinned, into tools/esdm
./target/debug/esdmgen generate examples/todo      # writes examples/todo/generated/rust-esdb/
./target/debug/esdmgen generate examples/todo -t rust-postgres   # writes .../generated/rust-postgres/
cd examples/todo/generated/rust-esdb
cargo test                                         # the model's scenarios
docker compose up --build                          # api on :8080, worker beside it
```

`esdmgen targets --json` lists both targets.

Before anything is written the generator checks the model against the rules of every proposal, with the names and types
of each FEEL expression. Each finding is one line, `error <code>: ...` or `warning <code>: ...`, with the code of its
proposal (`0005 E3`) or `core` for a wrong reference. All of them are printed, and one error stops the generation.
`--skip-lint` leaves out only the external `esdm lint`. `--strict` (or `lint: { strict: true }` in `esdmgen.yaml`)
makes the warnings of both errors.

```yaml
# esdmgen.yaml
target: rust-eventsourcingdb
model: model
out: generated
wiring: external-systems    # only when the folder of the external systems is not beside the model
options:
  appName: my-app
  rules:
    lang: feel              # every rule text of the model is FEEL (0002)
```

`options.reactions` has the mappings of policies (0005). A key that nothing reads is a warning.

A generation removes the files that the last one wrote and this one does not (`.generated-files` lists them). Every
other file in the folder stays. An app from before that list keeps its old files: generate it once into an empty folder.

Every service in the generated `compose.yaml` restarts unless stopped, and every store keeps its
data in a named volume, so `docker compose down` keeps the events and `down -v` drops them.

`docker compose up` is the local stack: `compose.override.yaml` has a known secret, opens the stores and the api on
127.0.0.1 and switches the domain console on. To deploy, set `ESDB_API_TOKEN` (32 characters or more) or
`POSTGRES_PASSWORD` and run `docker compose -f compose.yaml up -d --build`. Without the variable compose refuses.
The README of each app has the rest. **New in 0.3:** whoever deployed an app with a plain `docker compose up` must name
`-f compose.yaml` from now on, or the local secret and the console are live.

## Tests

```sh
scripts/test.sh                                    # the core tier, on real stores it starts in Docker
scripts/test.sh --full                             # both tiers
scripts/test.sh --target rust-postgres v_hash_chain   # app tests by name, on one target
scripts/test.sh --suite search                     # the tests of one app
scripts/test.sh --list
scripts/family.sh check                            # the shared vectors and models are the ones of the pinned spec
```

`crates/esdm2rust/tests/apps.rs` generates one app per suite, adds the test modules of `tests/apps/` to it, builds it
into `target/apps` and runs each test in a process of its own. The stores come from `scripts/stores.sh`, and nothing
skips: without them the tests fail. A line `blueprint-test: <id>` above a test names the entry of the
family's test catalog that it covers.

The tests and the conformance scripts read the spec repo from `ESDM_EXTENSIONS`; unset, from a copy of
`../esdm-extensions` at tag v0.3.1 that `scripts/spec-pin.sh` makes in `../esdm-extensions-pin/v0.3.1/` (`scripts/test.sh` runs it; before a plain `cargo test`, run it once).

## Conformance

```sh
scripts/conformance.sh --app-dir examples/<app>/generated/rust-esdb <app>
scripts/conformance.sh --target rust-postgres --force --app-dir examples/<app>/generated/rust-postgres <app>
```

`--force` is needed until the scenarios list `rust-postgres` in their `targets:`.

The runner boots the app with Docker Compose, replays the scenario from
`esdm-extensions/conformance/scenarios/` and compares the answers with the golden files. Ports are
1815x. Passing on both `rust-esdb` and `rust-postgres`: library, todo, orders, manufacturing, directory,
search, users, trials and external-systems. The one registered divergence is the `playhead` of `/_dev/events`, which
EventSourcingDB does not have.

`scripts/conformance-full.sh [app ...]` (default todo, directory, search, library, external-systems, courses) is the one entry
point for both conformance levels: C4 (`scripts/conformance.sh` on an app generated from the model of the scenario, ports 1815x) per app, then level 2, the load
conformance of the sibling `../esdm-bench` (`esdm-bench conform --target <t>`, ports 18170/18179) on
both targets: concurrent writers, search narrowing, read-model indexes, odd inputs. Every target
must pass both. Exit code 0 on a pass, 1 on a failed check. `L2_ONLY=1` skips C4.

## Roadmap

- [ ] **Event-sourcing and CQRS framework.** The generated app uses no such framework yet: its runtime is plain
  code over a thin store. A mature Rust framework or package will be adopted once one is found worthy, which
  means it can meet the family blueprint on both targets. Until then, existing frameworks serve as inspiration.

## License

[MIT](LICENSE) © 2026 Ralf Süss
