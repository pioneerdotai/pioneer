# Database Architecture

These implementation rules apply across the repository. More specific
`AGENTS.md` files may add crate-local rules, but must not weaken the database
invariants below.

## Diagnostics

For debugging the Gateway database, use direct SQL with `psql` or a short
script. Use `sqlite3` for diagnostics of independent SQLite stores. Raw SQL
and direct connections are allowed for this work; the application architecture/ORM requirements below govern code
implementation. Do not add Rust files/crates or generate Entity/ORM scaffolding
solely to inspect a database. Use read-only connections for inspection; data
changes must stay within the task's authorized scope.

## Database Changes

Follow this dependency order: standalone migrations → database schema →
SeaORM CLI → generated Entity → CRUD. Migrations must not depend on Entity.

For any database behavior change, including callers in other crates, read
[CRUD rules](crates/crud/AGENTS.md). Also read the rules for layers you change:

- Schema: [migration](crates/migration/AGENTS.md).
- Entity generation: [entity](crates/entity/AGENTS.md).
- Database startup and maintenance: [Gateway database](crates/gateway/src/database/AGENTS.md).

## Runtime Model

The Gateway application database runs on PostgreSQL. The scoped handle and
admission queues live in [`pioneer-postgres-pools`](crates/postgres-pools).

Microsandbox uses its own SQLite database for the local Dev Apps sandbox
registry. The keystore and external CLI runtimes also own their storage
independently of the Gateway application database.

Gateway uses two independent pools for application queries:

- a reader pool with read-only sessions and transactions;
- a writer pool that admits concurrent operations under the scoped scheduling
  limits. Use PostgreSQL transaction boundaries and row locks for invariants
  shared by concurrent writers.

Only the bundled postmaster has a separate lazy pool of at most one session
for physical index maintenance. Keep its catalog queries and concurrent DDL
inside `pioneer-postgres-pools::physical`. Never route application queries
or the `Maintenance` scheduling class to this pool.

Application database access must go through the scoped database handle,
`CrudStore`, and the domain repositories. Do not open ad hoc connections,
use the writer pool directly, or acquire scheduling permits manually.

Row-returning SQL is routed from the actual statement. Ordinary reads use the
reader pool, and writes, locking reads, write transactions, and mutating
`... RETURNING` statements use the writer. Pass an open transaction to every
repository participating in one atomic operation.

## Scheduling Classes

Database handles carry their scheduling class. Queries and repositories must
inherit the class from the scoped handle instead of classifying individual
call sites.

- `Interactive` is the default for request work whose result a client is
  waiting for.
- `Interactive` also applies to history checking, preparation and necessary
  compaction that block the start of a user turn, including registration of
  legacy history metadata needed by that operation. Its ordinary reads and
  writes use the request's interactive scope.
- `Maintenance` must be selected explicitly for post-turn history checks and
  possible compression, independent background preparation, backfill,
  reconciliation, cleanup, indexing, and periodic work. Use
  `CrudStore::with_maintenance_access()` so both reads and writes are scoped
  correctly.
- `Critical` writes are reserved for narrowly defined control-plane or
  correctness work that must outrank ordinary writes. Background discovery
  that needs critical commits must use
  `with_maintenance_reads_and_critical_writes()`; it must not turn its reads
  interactive.

Choose the scope at the operation boundary and pass its scoped handle through
shared helpers and runners. Neither a helper named compaction nor a coordinator
priority changes the database class. Do not classify work from actor kind,
repository method, SQL text at the call site, or an arbitrary timeout. Do not
promote background work to interactive or critical to make a test or latency
symptom disappear.

## Background Work and Idle

- After startup/backlog reaches EOF, wait for a relevant change or a known
  domain deadline. Do not add periodic empty database discovery, TTL-based
  rescans, or longer polling intervals as a substitute for correct wakeups.
  Timers must serve a concrete obligation: due work, lease, error backoff,
  active heartbeat, or an explicitly justified periodic duty.
- Reuse existing domain owners and notification protocols. For shared database
  invalidation, use runtime-owned `WorkSignal` subscriptions; independent
  consumers need independent subscriptions. Do not add another job engine,
  durable queue, or competing worker to repair a missing wakeup.
- Acknowledge invalidation before discovery, once per finite pass, not between
  batches. A full batch is not EOF: continue with bounded quanta and yield.
  Preserve fairness when new work arrives beyond the captured frontier.
- Notify after the relevant commit and release of database resources. Preserve
  `WorkChange` handling of unknown outcomes and writer settlement after
  cancellation; a notification in `Drop` alone cannot cover a late commit.
  Successful ACK/no-change operations must not cause endless self-wakes.
- Changes to eligibility, earlier deadlines, dependencies, read holds or
  capacity must wake the affected owner, including changes behind its cursor.
  Preserve wall-clock deadline semantics and startup/restart/shutdown recovery.
- Database state, claims, leases and CAS remain authoritative; signals only
  request rediscovery. Preserve cooperative writable database ownership:
  process-local notifications cannot cover an independent process writer.
- For affected behavior, reuse or extend focused regressions for wake/sleep
  races, continuation without new input, deadlines, release and cancellation.
  A successful turn does not establish idle behavior or measured CPU savings.

## Never Hold Database Capacity During Other Work

A writer reservation, write transaction, read transaction, query stream, or
maintenance-read permit may be held only while performing the immediate,
necessary database operation.

While any of those resources is held, do not perform:

- CPU-heavy parsing, serialization, compression, hashing, diffing, ranking,
  rendering, or large collection transformations;
- filesystem access or process execution;
- network, provider, MCP, or other service calls;
- channel sends, notification fanout, task joins, sleeps, retry backoff, or
  unrelated `await` points;
- unbounded iteration or work whose cost grows with the full database.

Prepare and validate inputs before acquiring database capacity. Commit or drop
the transaction/stream/permit before doing CPU work, I/O, notifications, or
backoff. An `await` is acceptable while a transaction is open only when it is
the database call required by that transaction.

The same rule applies to readers: an open read snapshot or stream occupies a
reader connection, and a maintenance stream also retains its limiter permit.
Fetch a bounded amount of data, release the database resource, then process the
rows.

## Transactions and Batches

Use a transaction only for a write set whose atomicity is a correctness
invariant. Inside it, perform only the reads and writes required to validate and
commit that write set. Never split an atomic domain transition merely to reduce
writer hold time.

For background maintenance or foreground bulk work that does not require
whole-job atomicity:

1. discover or prepare a bounded batch;
2. open a short transaction in the operation's scoped class;
3. revalidate any state that may have changed;
4. apply the bounded write set and commit;
5. release the writer before preparing, sleeping, yielding, or processing the
   next batch.

Every batch must be bounded by an explicit row, byte, or time-oriented quantum
and must be idempotent and restart-safe. A poison row must not create an
infinite retry loop or permanently block later rows; use an explicit terminal
state such as quarantine when the domain contract permits it.

`run_background_database_quantum` supplies maintenance scope and lock-race
retry behavior for background jobs. Foreground preparation uses its request
scope and similarly bounded database quanta. Neither reserves the writer for
the entire operation.

## Deadlines, Cancellation, and Backpressure

Use the operation's end-to-end request deadline. Do not add a shorter nested
timeout solely for reader-pool or writer-queue acquisition. Queue waiting is
part of the same operation budget.

Cancellation must drop queued reservations, transactions, streams, and read
permits promptly. Never detach database work that can outlive its owning
request unless it is an explicitly owned background worker with durable,
idempotent recovery.

Keep queues and batches bounded. Surface overload honestly; do not hide it with
longer timeouts, unbounded retries, priority promotion, or extra database
connections.

## Correctness Requirements

- Preserve event order and read-your-own-write behavior inside atomic batches.
  If event B depends on event A in the same transaction, prepare/apply them in
  an order where B observes A; do not precompute B from stale pre-transaction
  state.
- Make migrations and reconciliation idempotent across retry and restart.
  Migration completion markers must reflect the actual durable outcome.
- Keep PostgreSQL reader sessions read-only with
  `default_transaction_read_only` and a restricted reader role for the bundled
  server. Route writes through the writer pool and an explicit transaction.
- Keep database observability low-cardinality and free of SQL text, payloads,
  identifiers, paths, credentials, and raw errors.

## Change and Test Discipline

Before changing a transaction boundary or moving preparation outside it,
document which state the preparation reads and prove that it cannot become
stale before commit. If it can, revalidate inside the transaction.

Database changes require focused regression coverage for:

- the intended scheduling class and physical reader/writer route;
- atomicity, event ordering, and rollback;
- cancellation without leaked queue entries or permits;
- concurrent interactive and maintenance work;
- retry/restart idempotency and poison-row progress for background jobs.

For PostgreSQL tests and schema checks, reuse the installed local PostgreSQL
service with pgvector. Use `PIONEER_TEST_POSTGRES_ADMIN_URL` (an explicit role
and the maintenance database) to create and drop uniquely named test databases.
Run migrations, codegen and tests only in those databases. Local Cargo config or
the CI job supplies the URL.

PostgreSQL integration tests run under
`cargo run --locked -p pioneer-postgres-test -- <test command>`.
The runner applies the Migrator once and closes the template pool before any
test starts. Use `with_database` for a clone, `with_empty_database` to test
migrations, and `TestDatabase::connect` for another pool on the same database.
For a test that calls nested fixture builders, use
`#[pioneer_postgres_test::postgres_test]` or wrap a custom runtime's test future
in `with_test_databases`. Each call to `scoped_database` creates an independent
fixture. Pass that fixture to concurrent workers so they share its database.
The test scope closes fixture pools and drops each database, including on panic.
The runner removes its template and any databases left by interrupted tests.

Use `cargo-nextest` for Rust unit and integration tests:

- Workspace: `cargo nextest run --locked --workspace --test-threads 2 --no-fail-fast --retries 0`.
- Focused: `cargo nextest run --locked -p <package> --test-threads 2 --no-fail-fast --retries 0 <filter>`;
  retain the required feature and target flags.
- Doctests only: `cargo test --locked --workspace --doc` (nextest does not run
  doctests).

Do not use `cargo test` for unit or integration suites. If nextest is missing,
install its pre-built binary rather than falling back to `cargo test`.

Run the narrow affected tests first. Before declaring a repository-wide
database change complete, run formatting checks and the relevant workspace
tests. Never weaken a production invariant merely to make an invalid fixture
pass; repair the fixture instead.
