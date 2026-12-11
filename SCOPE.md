# esdm-2-rust - scope

Plan of record for the Rust codegen of the ESDM family. Written 2026-11-27, before any code existed.
Where the plan and the built system differ later, the built system wins and this document says so
inline.

---

## 1. Where it sits

The family is generators around one spec, `../esdm-extensions` (proposals plus the C4 conformance
data). Each generator is standalone, written in its own stack's language, and emits an app that
behaves like the others.

| Repo              | Language   | Emits                               | Event store(s) |
|-------------------|------------|-------------------------------------|----------------|
| `esdm-2-symfony`  | PHP        | Symfony + patchlevel/event-sourcing | Postgres, ESDB |
| `esdm-2-nimbus`   | TypeScript | Nimbus + Hono                       | ESDB, Postgres |
| `esdm-2-python`   | Python     | Django                              | Postgres, ESDB |
| `esdm-2-opencqrs` | Java       | Spring Boot + OpenCQRS              | ESDB, Postgres |
| **`esdm-2-rust`** | **Rust**   | **axum, no CQRS framework**         | **ESDB**       |

`esdm-2-nimbus` is the reference for the emission shape, `esdm-2-symfony` the C4 oracle, and
`esdm-2-opencqrs` the newest sibling, whose generated `todo` app is the template phase 0 copies.

## 2. Why no framework

The emitted app uses the official `eventsourcingdb` crate directly and no CQRS framework.

- **cqrs-es** (the best-known Rust CQRS crate) loads the events of one aggregate per command and
  guards a write with one sequence number per aggregate. A dynamic consistency boundary (0007)
  needs events from many subjects, picked by a query, and a precondition of the form "no matching
  event after the position I read". Those two parts are the core of cqrs-es, and its stores
  (Postgres, MySQL, DynamoDB) are what EventSourcingDB already is. What is worth keeping from it is
  ideas: a given/when/then test helper and upcasters, both small enough to emit.
- **The family convention is plain code over a thin client.** Commands, folds and guards are pure
  functions; the store seam is a few calls. That is also what makes emitted tests need no database.

Upstream facts (measured 2026-11-27 against crates.io): `eventsourcingdb` **4.2.0** (2026-11-13,
MIT, thenativeweb). It speaks the v1 and v2 server APIs and probes which one the server has. It has
`write_events(candidates, preconditions)`, `read_events`, `observe_events`, `run_eventql_query`, and
the preconditions `is_subject_pristine`, `is_subject_populated`, `is_subject_on_event_id` and
`is_eventql_query_true`. A refused precondition is `ClientError::DbApiError` with
`code == PRECONDITION_VIOLATED`, so the 409 mapping needs no string matching. Other crates:
axum 0.8, tokio 1, mongodb 3.

## 3. Target

| Field       | Value                                                      |
|-------------|------------------------------------------------------------|
| Target id   | `rust-eventsourcingdb`                                     |
| Slug        | `rust-esdb` (output lands in `<app>/generated/rust-esdb/`) |
| Event store | EventSourcingDB 1.2.0, via the `eventsourcingdb` crate     |
| Read models | MongoDB 7 (`rm_*` collections), the `mongodb` crate        |
| HTTP        | axum 0.8 on tokio                                          |
| Build       | cargo, both for the generator and the emitted app          |
| C4 ports    | 1815x                                                      |

One target. A Postgres target is a later option, not part of this scope (section 9).

## 4. Wire conformance

The family envelope, which makes every generator's app store-interchangeable:

```
type     <domain>.<aggregate>.<kebab-event>     e.g. todo.task.task-completion-changed
subject  /<aggregate>/<id>                      e.g. /task/9f3c...
data     { payload: {...camelCase...}, nimbusMeta: { correlationid } }
```

All three are strings the emitted code builds itself, so there is no marshaller to override.

## 5. The ESDM -> Rust mapping

| ESDM                          | Emitted Rust                                                                                                        |
|-------------------------------|---------------------------------------------------------------------------------------------------------------------|
| bounded context               | module + URL segment (`/tasks/...`)                                                                                 |
| aggregate                     | `struct TaskState` + `fn apply(&mut self, &TaskEvent)` (the fold)                                                   |
| event + fields                | `enum TaskEvent` with one serde variant per event, plus its wire type string                                        |
| command + fields              | `struct AddTask` (serde) + a pure `fn handle(&TaskState, AddTask) -> Result<Vec<TaskEvent>, DomainError>`           |
| lifecycle `create`            | precondition `is_subject_pristine`                                                                                  |
| lifecycle `mutate` / `delete` | `is_subject_on_event_id(last read id)`: optimistic concurrency                                                      |
| 0001 state machine            | a `status` field on the state struct, checked at the top of `handle`                                                |
| 0002 FEEL guard               | compiled Rust boolean over a small `guards` runtime (date/number comparison helpers)                                |
| 0005 reaction payload mapping | the policy builds its command fields from the mapping                                                               |
| read model + projection       | row struct + projector over `observe_events("/", recursive)` with a Mongo cursor                                    |
| query                         | `GET /{context}/{query}` axum handler over the collection                                                           |
| command HTTP                  | `POST /{context}/{command}` axum handler                                                                            |
| policy (reaction)             | an event handler that builds a command and runs it through the same command path                                    |
| GWT feature / scenario        | `#[test]` using an emitted `given(..).when(..).then(..)` helper over `handle`/`apply`                               |
| 1003 dev contract             | `/_dev/catalog`, `/_dev/bpmn`, `/_dev/events` + permissive CORS (tower-http)                                        |
| 0007 boundary                 | an extra `is_eventql_query_true` precondition, bounded by the read position                                         |
| 0006 process manager          | `src/processes.rs`: one `Process` per manager; feed, timers and one Mongo document per instance in `src/process.rs` |
| 0008 query parameters         | FEEL constraints as Mongo filter documents, `{ items, total }`, pages, the sort copy `_sort.<field>`                |
| 0009 search index             | words in `_words`/`_second` on the row; scoring, facets and distance in `src/search_runtime.rs`                     |
| 0010 external systems         | `src/external.rs`: typed outbound calls (reqwest), stubs, handlers, HMAC routes, idempotent answers                 |

Rejections map to HTTP status the way the family does: 409 for a refused state machine, FEEL guard,
DCB invariant or lost race; 404 for a mutate on a missing subject that no guard covers. The exact
error body copies the siblings (phase 0 reads it off the opencqrs app and the golden files).

## 6. The emitted app (for `examples/todo`)

```
generated/rust-esdb/
  Cargo.toml  Cargo.lock  Dockerfile  compose.yaml  .dockerignore  .env.example  README.md
  catalog.json  bpmn.xml
  src/
    main.rs                 config, clients, router, projector and policy tasks
    store.rs                envelope, read/append with preconditions, error mapping
    error.rs                DomainError + ApiError -> status and body
    guards.rs               FEEL runtime helpers
    projection.rs           observe loop + Mongo cursor
    dev.rs                  /_dev/catalog | /_dev/bpmn | /_dev/events
    testing.rs              given/when/then helper (cfg(test))
    tasks/
      mod.rs                router for the context
      task.rs               events, state, apply, commands, handle, POST handlers
      tasks_read.rs         row, projector, GET handler
    policies.rs
  tests/ or #[cfg(test)]    one test per GWT scenario
```

Docker build: `rust:1-slim` builder with a dependency-only layer, `debian:stable-slim` runtime.

## 7. The generator

```
esdm-2-rust/
  Cargo.toml
  src/
    main.rs  cli.rs            clap: generate, targets [--json], conformance
    model/                     loader + resolved model (YAML 1.2, so `on:` stays a string)
    feel/                      lexer, parser, validator, Rust emission
    lint.rs                    shells out to the pinned esdm binary
    adapter/                   Adapter trait, GeneratedProject, registry
    adapter/rust/              the emitter
    conformance/               C4 runner
    support/str.rs             naming helpers (they define wire strings)
  tests/                       generator unit tests
  examples/{todo,orders,commerce,factory,manufacturing}/
  reference/todo/              hand-written reference app (phase 0)
  scripts/examples.sh  conformance.sh  fetch-esdm.sh
  bin/esdmgen                  thin wrapper over the release binary, for esdm-studio
```

## 8. Phases

Each one is independently checkable.

**Phase 0 - reference app.** Hand-write `reference/todo/`, exactly the app `todo` should generate.
Boot it against ESDB + Mongo, fire the commands, watch projections converge, compare responses with
the opencqrs app and the golden file. **Do not skip this.**

**Phase 1 - generator skeleton.** cargo project, clap CLI (`generate`, `targets`), model layer port,
lint gate, `esdmgen.yaml`, the adapter seam, `examples/` copied from the family.

**Phase 2 - write side.** Events, state, fold, commands, handlers, store, errors, bootstrap files.
Gate: `todo` generates, compiles, boots; a POST appends an event with the right type, subject and
envelope.

**Phase 3 - read side.** Rows, projectors, cursor, queries, policies (with 0005). Gate: read models
converge, queries answer.

**Phase 4 - 0001 + 0002.** FEEL port and Rust guard emission, state machines, 409s.

**Phase 5 - emitted tests.** GWT features -> `#[test]`. Gate: `cargo test` green in every
generated example.

**Phase 6 - 1003 + C4.** Dev contract and the C4 runner. Gate: `todo`, `orders` and
`manufacturing` match the golden observations with no unregistered divergence. Cross-repo edit in
`esdm-extensions` (the `rust` slug in `targets:` and the runner in the README) stays uncommitted.

**Phase 7 - 0007.** The dynamic consistency boundary, on the example model and the
`users.yaml` scenario.

## 9. Non-goals

- A Postgres target. Possible later as a store seam, like nimbus and opencqrs.
- A BPMN mapper. `../bpmn-2-esdm` is the one the family shares.
- A manual-code seam in the emitted app. Change the model, regenerate.
- Publishing the generator to crates.io.
