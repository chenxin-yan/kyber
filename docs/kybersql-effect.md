# Proposal: `kybersql/effect`

Could an Effect application run a statement once and watch the same statement through the same client? This proposes an optional entry point for Effect 4. The examples are for discussion; the entry point does not exist yet.

```ts
import { Effect, Stream } from "effect";
import { Kyber, layer } from "kybersql/effect";

const follow = (owner: string) => Effect.gen(function* () {
  const sql = yield* Kyber;
  const todos = sql<{ id: number; title: string }>`
    select id, title from todos where owner = ${owner} order by id
  `;

  yield* Stream.runForEach(sql.watch(todos), rows => Effect.log(rows));
});

const program = (url: string) => follow("ada").pipe(Effect.provide(layer(url)));
```

| Expression | What the application reads |
| --- | --- |
| `yield* todos` | The rows once. |
| `todos.stream` | One result, row by row. |
| `sql.watch(todos)` | The initial list, even if empty, then a new list for each changed result. |

For example, if the first result is `[]` and another application inserts a matching row, the next value might be `[{ id: 1, title: "Buy tea" }]`. No application has to publish an invalidation key. Effect SQL's existing `reactive` operation keeps its own semantics.

## Ordinary SQL

The layer would provide both the generic Effect SQL client and a `Kyber` service with one additional operation, `watch`. Both use the same transaction context. Code that only needs SQL can depend on `SqlClient` and run without the Postgres extension.

```ts
const complete = (id: number) => Effect.gen(function* () {
  const sql = yield* Kyber;
  return yield* sql.withTransaction(Effect.gen(function* () {
    yield* sql`update todos set done = true where id = ${id}`;
    return yield* sql`select id, done from todos where id = ${id}`;
  }));
});
```

Use Effect's driver interfaces (`SqlClient.Base` and `SqlConnection.Connection` in Effect 4.2) over [kybersql](../kybersql/README.md). Reserve a connection for a transaction, including its savepoints. Interruption must finish cancellation and transaction cleanup before reuse. Losing a commit acknowledgement is not permission to retry a write.

## Live results

Proposed signature, using Effect's statement and stream types:

```ts
watch<A>(query: Statement<A>): Stream<ReadonlyArray<A>, SqlError | LiveError>
```

- **Input:** a statement built by this client. Apply the same statement transformations, bindings, role, settings and row decoding as ordinary execution. Refuse unsupported statements or transformations rather than silently bypassing them. Starting a watch in a transaction fails: it cannot see uncommitted writes.
- **Lifetime:** running the stream opens one [watch](../kybersql/README.md#live-queries). Attach its batch reader before emitting `initialData`. Use each batch's value, not the mutable `data` array. Interrupting acquisition or stopping after one value must release the watch, not close the client.
- **Failures:** surface SQL failures as Effect SQL errors with the original cause and preserve `LiveError` for live failures. Keep interruption distinct from failure. A reader that falls behind must fail visibly rather than silently dropping changes or adding an unbounded queue.
- **Recovery:** leave sharing, ordering, leases and repair to kybersql. A resync supplies the current result, not a replay of every missed commit. This proposal exposes snapshots only; callers needing row events or transaction IDs still have the existing handle.

The layer owns one kybersql client and ends it on scope exit. That is not a single connection limit: kybersql already uses a separate pool for live operations and a reader waiting in `kyber.next`. No new transport, ORM integration or protocol change is proposed. Effect would be an optional peer, never imported by the root entry point.

## Checks before shipping

1. Typecheck both services and load the root package without Effect. Exercise ordinary statements, raw results, value arrays, unprepared execution and cursor cancellation on Postgres without Kyber.
2. Verify both services see the same uncommitted writes, roll back a savepoint and interrupt a transaction. Check the next borrower gets a clean connection.
3. Pause consumption after the initial result and commit a change. Check the next value arrives, the earlier list is unchanged and a rollback emits nothing. At a controlled committed state, compare the synchronized watch with the ordinary statement, including custom decoders and distinct identities.
4. Interrupt startup, stop early, stall a reader and restart the worker. Check cleanup, bounded buffering and recovery against the existing [client protocol](protocol.md). Keep an unrelated query and another subscriber running throughout.

Would both services belong in `kybersql/effect`, or would a scoped stream over an existing kybersql watch be more useful on its own?
