# Design notes

## 1. Why a saga and not one transaction

The payment provider is an external system, so the charge cannot sit inside a database transaction.
The purchase is three steps with a recovery point stored on the idempotency key:

| step | in a transaction? | recovery point after |
|---|---|---|
| claim the key (or replay the stored response) | yes | `started` |
| reserve the item, create a `pending_payment` order | yes | `order_created` |
| charge the PSP (idempotent on `payment_ref`), then mark paid or cancel | PSP call, then yes | `finished` + stored response |

A request owns its key for `IdemLock` (30 s). A retry inside that window gets `409 request_in_progress`;
after it, the retry takes over from the recovery point. Because the PSP call is idempotent on the
order's `payment_ref`, re-sending it can never create a second charge.

**Unknown outcome.** If the PSP times out, the service cannot know whether the card was charged. It
returns `503 payment_pending` with `Retry-After`, keeps the order pending and releases the key. If the
client never retries, the reconciler takes over after `RECONCILE_AFTER`. It first cancels the payment
intent, which atomically either records "declined" for that key or reports the existing capture, so
a delayed charge request can no longer succeed afterwards. Then it settles the order the way the PSP saw it.

## 2. Double-selling is prevented twice

1. `UPDATE items SET status='trading' WHERE id=$1 AND status='on_sale'`: under READ COMMITTED,
   PostgreSQL re-checks the predicate after waiting for a row lock, so exactly one concurrent buyer
   gets a row back.
2. `CREATE UNIQUE INDEX … ON orders (item_id) WHERE status <> 'cancelled'`: even a future bug in (1)
   cannot create two live orders for one item.

## 3. Ledger

Every money movement is a posting whose legs sum to zero, written in one `INSERT`:

| posting | legs |
|---|---|
| `capture:{order}` | `psp:clearing −p`, `escrow +p` |
| `payout:{order}` | `escrow −p`, `seller:{id} +(p−fee)`, `platform:fee +fee` |
| `refund:{order}` | `escrow −p`, `psp:clearing +p` |

`(txn_id, account)` is unique, so a retried posting cannot be booked twice. The audit checks that
postings balance, that escrow equals the sum of paid and shipped orders, that every paid order has a
capture, and that no PSP charge lacks an order or is captured on a cancelled order without a refund booking.

## 4. Two consumers of the outbox, on purpose

| | relay | tailer |
|---|---|---|
| used for | side effects (PSP refunds) | projections (each replica's search index) |
| delivery | claims rows with `FOR UPDATE SKIP LOCKED`, marks them published; one replica handles each event | reads by id, never claims; every replica sees every event |
| failure | handler error leaves the event unpublished; retried with backoff | re-reads a window, applies by item version |

**Out-of-order commits.** Outbox ids are assigned at insert but become visible at commit, so id 12 can
appear after id 13. The tailer will not move its cursor past a missing id until the gap is older than
`GapTimeout` (by then it is a rolled-back transaction), and re-reads the window each poll. Every event
carries the item's full state and version, so applying an event twice or late does nothing.

## 5. Why the search index is in memory

At the scale this project runs at, an in-process inverted index keeps search at ~2 ms with no extra
infrastructure, and makes the indexing pipeline (outbox → tailer → versioned apply) easy to test.
At production scale the same pipeline would feed Elasticsearch/OpenSearch with a Japanese
morphological analyser (kuromoji/Sudachi). The normalisation, dictionary and versioned-apply logic
carry over unchanged.

### Making search fast

The first version kept a `map[int32]*acc` of scores per query and sorted every match. Profiling
`BenchmarkSearch20k` showed map lookups and sorting as the top CPU costs, and the per-query maps as
almost all allocated memory. The current version:

1. scores into dense arrays indexed by document ordinal, borrowed from a `sync.Pool` and cleared only
   where the query touched them;
2. carries the ordinal on each hit, so ranking reads `ix.docs[ord]` instead of `byID[id]`;
3. keeps the best `offset+limit` hits in a heap, then sorts only those.

Result on 20,000 listings: 2.15 ms → 0.42 ms per query, 9,379 → 66 allocations. A property test
compares every page and sort order against a full sort.

## 6. Why a hand-written PostgreSQL driver

The environment this was built in could not download Go modules, so the service uses only the
standard library. `internal/pgwire` implements the part of the protocol the service needs:

- the startup message and SCRAM-SHA-256 / MD5 / cleartext auth;
- simple queries for migrations, and the extended protocol (Parse/Bind/Describe/Execute/Sync) with
  text parameters;
- transactions with isolation levels;
- context cancellation, which closes the socket and discards the connection;
- errors that carry their SQLSTATE.

It is tested against a real server (types round trip, errors, cancellation, a 64-goroutine pool).
In a team codebase I would use `pgx`; swapping is a one-line import change because the rest of the
service only uses `database/sql`.

## 7. What I would do next

- OpenTelemetry tracing across the saga steps, and SLO-based alerts on purchase latency and outbox lag.
- Contract tests against a real PSP sandbox.
- Partition `outbox` by time and drop old partitions.
- Search: click-through data for ranking, a larger dictionary, kuromoji tokens alongside bigrams.
- Load-test on separate machines; the current numbers share one host between client, server and database.
