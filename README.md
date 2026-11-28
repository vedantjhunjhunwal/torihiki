# Torihiki (取引)

[![ci](https://github.com/vedantjhunjhunwal/torihiki/actions/workflows/ci.yml/badge.svg)](https://github.com/vedantjhunjhunwal/torihiki/actions/workflows/ci.yml)

**The purchase and search backend of a C2C marketplace, in Go, with exactly-once payments, an escrow ledger and Japanese-aware search.**

In a C2C marketplace every listing is one of a kind, so the two things that must never go wrong are
*selling the same item twice* and *charging a buyer twice*. Buyers also search in whatever script
they happen to type — `ナイキ`, `ﾅｲｷ`, `ＮＩＫＥ`, `ないき`, `Nike` — and expect the same results.
Torihiki is a small service that gets both right and proves it with tests, a chaos test, a
kill -9 test and an evaluation.

It uses the Go standard library only (no third-party modules), PostgreSQL 16, and includes its own
small `database/sql` driver for the PostgreSQL wire protocol.

## The transaction (取引) flow

```
 seller                     buyer                          platform
 ──────                     ─────                          ────────
 POST /v1/items  ─────────▶ on_sale
                            POST /v1/items/{id}/purchase   reserve item (one winner)
                            (Idempotency-Key)              charge via PSP → escrow
                 trading ◀─────────────────────────────────
 POST /orders/{id}/ship ──▶ shipped
                            POST /orders/{id}/receive      escrow → seller (price − 10% fee)
                            {"rating":"good"}              item sold
 POST /orders/{id}/cancel (before shipping, either side)   escrow → refund (via outbox)
```

| Problem | What goes wrong in a naive system | How Torihiki handles it |
|---|---|---|
| Two buyers press "buy" together | Both read `on_sale`, both get the item | `UPDATE items … WHERE status = 'on_sale'` returns one winner; a partial unique index (`one live order per item`) backs it up in the schema |
| Client retries after a timeout | Second order, second charge | Per-user `Idempotency-Key`; the stored response is replayed (`Idempotent-Replayed: true`); a different request with the same key gets 422 |
| PSP charges but the response is lost | Order stuck, or a retry charges again | The PSP call is idempotent on the order's `payment_ref`; the key keeps a *recovery point*, so a retry resumes the saga and the PSP returns the first charge |
| Process dies mid-purchase | Item stuck in `trading`, money in limbo | A reconciler first *cancels the payment intent* (so a late charge can no longer land), then follows what the PSP saw: mark paid, or cancel and relist |
| Refund while the PSP is down | Refund lost | Cancellation, refund booking and relisting commit in one transaction with an `order.cancelled` outbox event; a relay retries the PSP refund until it succeeds |
| Money bugs | Balances nobody can reconstruct | Double-entry ledger (`psp:clearing → escrow → seller / platform:fee`); `GET /v1/admin/audit` recomputes every invariant in one snapshot |
| Search index drifts | Sold items still searchable; edits lost | Each replica tails the outbox by id, waits on id gaps from in-flight transactions, applies events by item version (duplicates and out-of-order events are harmless) |

## Search

- **Normalisation:** full-width → ASCII, half-width katakana → full-width with voiced marks composed
  (`ﾃﾞｨ` → `ディ`), combining dakuten, hiragana → katakana, lower case.
- **Tokens:** Japanese has no spaces, so CJK runs become character bigrams; Latin/digit runs stay words.
- **Dictionary:** one Latin and one katakana/kanji form per concept (`nike ↔ ナイキ`, `black ↔ 黒 ↔ ブラック`);
  width/case/hiragana variants are left to normalisation.
- **Ranking:** BM25 with title and brand weighted ×2. Each query word must match (a CJK word by ≥70% of its
  bigrams); if nothing matches, one word may be dropped and the response says `"relaxed": true`
  instead of showing zero results.
- Filters (category, price range), sorts (relevance, newest, price), on-sale only.

## Measured results

All numbers below were produced by the code in this repository on one 16-vCPU Linux container
(PostgreSQL 16 on the same host).

**Correctness** — `go test -race ./...`: 34 tests across unit, functional (real PostgreSQL) and end-to-end, plus 6 fuzz targets, 3 runnable examples and 6 benchmarks; 83% statement coverage of `internal/`:

| Test | What it shows |
|---|---|
| `TestConcurrentBuyersExactlyOneWins` | 200 buyers at once on one item → 1 order, 1 charge, 199 × `409 sold_out` |
| `TestLostPSPResponseChargesOnce`, `TestCrashAfterChargeResumesOnRetry` | lost PSP response or crash after charging → retry with the same key, still exactly 1 charge |
| `TestReconcilerSettlesAbandonedPurchases` | abandoned sagas settled both ways; a late charge for a cancelled order is declined |
| `TestChaosInvariantsHold` | 40 buyers × 60 items with injected PSP faults, random crashes, retries and cancellations; ran 10× in a row: audit clean, nothing sold twice, nothing left pending |
| `TestTailerHandlesOutOfOrderCommits…` | outbox ids committing out of order and rolled-back ids never corrupt the index |
| `test/e2e` | builds the binary; 60 buyers race over HTTP; **kill -9 with ~40 payments in flight**, restart, reconciler settles all of them, audit clean, search agrees with the database; graceful SIGTERM |

**Load** — `cmd/loadgen`, 64 concurrent clients for 20 s, 80% searches / 20% purchases with a hot 5% of
items (load generator, server and database on the same machine):

| | requests | req/s | p50 | p95 | p99 |
|---|---|---|---|---|---|
| search | 30,978 | 1,549 | 17.9 ms | 40.2 ms | 53.2 ms |
| purchase | 7,790 | 390 | 70.4 ms | 195.3 ms | 241.0 ms |

1,717 purchases succeeded and 6,073 got `409 sold_out` on contended items; the audit afterwards was clean.

**Search quality** — `cmd/searcheval`: a synthetic catalogue of 20,000 listings and 400 queries with
graded labels, where titles and queries use independently chosen surface forms:

| system | nDCG@10 | Recall | Precision | zero-result | p50 | p95 |
|---|---|---|---|---|---|---|
| SQL `ILIKE` per word | 0.881 | 0.074 | 1.000 | 2.0% | 34.5 ms | 51.5 ms |
| **Torihiki** | **1.000** | **0.998** | 1.000 | 0.0% | 0.41 ms | 0.87 ms |
| Torihiki without dictionary | 0.980 | 0.177 | 0.998 | 0.0% | 0.28 ms | 0.79 ms |

(Latency re-measured after the profiling work below, on a 2-vCPU container; these queries return every match, not one page.)

Recall is the share of exact-match listings a buyer can reach at all. With `ILIKE`, a listing titled
`ﾅｲｷ` is invisible to a buyer who typed `ナイキ`; that is a lost sale for the seller. **Caveat:** the catalogue
is synthetic and every concept in it is in the dictionary, so this measures normalisation and the
dictionary working as designed, not real-world recall. Real traffic would need a much larger
dictionary, morphological analysis (e.g. kuromoji) and click data.

## Go engineering notes

- **Profiling-driven optimisation.** `pprof` showed search spending 25% of CPU in map lookups,
  36% in sorting every match, and allocating ~1 GB over a 3 s benchmark in per-document maps. Fixes:
  dense per-query score arrays reused through a `sync.Pool` (only touched entries are cleared), document ordinals
  carried on hits (no map lookups while ranking), and a size-k heap (`container/heap`) for the page
  instead of sorting all matches. `TestTopKMatchesFullSort` checks the heap returns exactly what a full
  sort would, for every sort order and page.

  | `BenchmarkSearch20k` (20,000 listings, 2 vCPU) | ns/op | B/op | allocs/op |
  |---|---|---|---|
  | before | 2,149,982 | 695,821 | 9,379 |
  | after | 419,988 | 161,327 | 66 |
  | | **5.1× faster** | **4.3× less** | **142× fewer** |

- **Fuzzing** (`go test -fuzz`): `Normalize` must be idempotent and emit valid UTF-8; search must respect
  limits and never return sold items; the wire-protocol parsers (errors, values, DSN, SCRAM server
  messages) must not panic on any bytes. Each target ran 20–30 s locally (~3.7 M inputs in total) with no failures.
- **Generics:** `par.Map[T, R]` (bounded worker pool, results in input order, stops on context
  cancel, never leaks goroutines) and `db.TxValue[T]` (transactions that return a value, safe under retry).
- **Concurrency:** the reconciler settles orders in parallel through `par.Map`; the race detector runs
  on every test, including the e2e binary.
- **Operations:** `DEBUG_ADDR` serves `net/http/pprof` on a separate listener, never on the public port.
- Other benchmarks: one full purchase saga ≈ 4.8 ms (4 transactions + PSP call); a driver round trip
  `SELECT $1+1` ≈ 50 µs; `Normalize` ≈ 1.3 µs for a 40-character title.

## Run it

```bash
# PostgreSQL 16 running locally
export TORIHIKI_DSN=postgres://postgres:pgpass@127.0.0.1:5432/torihiki
SEED_USERS=100 go run ./cmd/torihiki

curl -s -XPOST localhost:8080/v1/items -H 'X-User-ID: 1' \
  -d '{"title":"NIKE エアマックス90 ブラック 27cm","category":"靴","condition":"good","price":8800}'
curl -s 'localhost:8080/v1/search?q=ﾅｲｷ+ぶらっく'
curl -s -XPOST localhost:8080/v1/items/1/purchase -H 'X-User-ID: 2' -H 'Idempotency-Key: 4f1c-2e9a-77'
curl -s localhost:8080/v1/admin/audit
curl -s localhost:8080/metrics

# tests (each test gets its own fresh database)
TORIHIKI_TEST_DSN=postgres://postgres:pgpass@127.0.0.1:5432/postgres go test -race ./...

# evaluation and load test
go run ./cmd/searcheval -dsn postgres://…/empty_db
go run ./cmd/loadgen -url http://localhost:8080 -workers 64 -duration 20s
```

`X-User-ID` stands in for identity injected by an auth gateway after it verifies a token; the
service must not be exposed without one.

## Layout

```
cmd/torihiki      server: HTTP API, outbox relay, search tailer, reconciler, graceful shutdown
cmd/loadgen       load generator
cmd/searcheval    search evaluation
internal/pgwire   database/sql driver: wire protocol v3, SCRAM-SHA-256, extended queries, cancellation
internal/db       migrations (advisory-locked), transactions with retry on 40001/40P01, generic TxValue
internal/par      generic bounded worker pool
internal/market   listing, purchase saga, ship/receive/cancel, reconciler, audit
internal/psp      stand-in payment provider: idempotent charges, lookup, intent cancel, fault injection
internal/outbox   at-least-once relay (FOR UPDATE SKIP LOCKED) for side effects
internal/search   normalisation, tokens, dictionary, BM25 index, outbox tailer
internal/api      routes, errors → status codes, request ids, JSON access logs, metrics
internal/obs      Prometheus text-format metrics
deploy/k8s        Deployment (probes, PDB, HPA, zone spread, Cloud SQL proxy sidecar)
test/e2e          end-to-end test against the built binary
docs/design.md    design decisions and trade-offs
```

CI (GitHub Actions) runs gofmt, vet, every test under the race detector against PostgreSQL 16, the
search evaluation, and builds the container image. The Kubernetes manifests are written for GKE but
have not been applied to a cluster.
