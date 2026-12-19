# A retry-safe webhook inbox with FastAPI and SQLite

An HTTP timeout does not tell a webhook sender whether the receiver committed its work. The receiver may have saved an event and lost the response on the way back. Retrying is reasonable; running the business action twice often is not.

This tutorial builds a small inbox that accepts a delivery once and records the work to perform in the same database transaction. A duplicate delivery receives an acknowledgement without adding another work item. Reusing an identifier for a different payload produces a conflict, so an integration bug cannot silently overwrite the first event.

The guarantee is deliberately narrow: one retained inbox row and one durable work row per source/event identifier. It does not promise exactly-once email, payment, or other external effects. The example makes no external calls and uses synthetic data throughout.

**Authorship note:** This is an original portfolio sample prepared for Mario Carcamo with AI assistance. The code and the reported checks were run in a development environment. No independent human review or production deployment is claimed.

## 1. Make the acceptance decision durable

A Python set of previously seen identifiers can filter duplicates inside one process, but it disappears when that process restarts and does not coordinate independent workers. The database needs to own the identity constraint.

We use two tables:

| Table | Purpose | Identity |
|---|---|---|
| `inbox` | Retain the accepted payload and its digest | `(source, event_id)` |
| `work` | Record the durable obligation to process that event | `(source, event_id)` |

The source is part of the key because two providers may both issue an event called `1`. In a real integration, derive that namespace from the authenticated endpoint or provider configuration. Do not trust a caller to choose another provider's identity.

Both rows are inserted in one transaction. If the work insert fails, the inbox insert rolls back. Otherwise a receiver could acknowledge an event whose processing obligation was never saved. In the opposite direction, a separate work insert followed by a failed inbox insert could allow a retry to queue another action.

The durability claim assumes SQLite's default journal and synchronization settings and a reliable local filesystem that honors its write/flush requirements. Changing those settings can weaken that claim; SQLite documents the assumptions behind [atomic commit](https://www.sqlite.org/atomiccommit.html).

The schema also gives the work row a foreign key to the inbox. The example enables SQLite foreign-key enforcement on every connection, rather than assuming that a schema declaration alone enables it. See SQLite's [foreign-key documentation](https://www.sqlite.org/foreignkeys.html).

## 2. Run the example

Use Python 3.12 or later in a fresh virtual environment:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest -v test_inbox
python -m uvicorn inbox:app --host 127.0.0.1 --port 8000
```

On Windows, activate with `.venv\Scripts\activate` instead. The database is a local file named `webhook-demo.sqlite3`; `WEBHOOK_DEMO_DB` can select another location. The dependency versions are pinned to those used for the accompanying checks.

This is a local demonstration endpoint. It does not implement a provider's webhook signature protocol, so it should not be exposed as an authenticated production receiver. A provider-specific integration must verify authenticity against the raw request bytes before accepting a payload. That verification is separate from deduplication.

Send a synthetic delivery:

```bash
curl -i http://127.0.0.1:8000/webhooks/demo \
  -H 'Content-Type: application/json' \
  -H 'X-Delivery-ID: evt-42' \
  -d '{"kind":"item.ready","item_id":"demo-7"}'
```

The first response is `202 Accepted`, with `duplicate` set to `false`. Repeating the command also returns `202`, with `duplicate` set to `true`. Both mean the processing obligation is present; neither says the work has finished. FastAPI lets the endpoint declare its response status and schema in the generated API documentation. See its [response-status guide](https://fastapi.tiangolo.com/tutorial/response-status-code/).

## 3. Treat identifier reuse as an explicit conflict

The implementation normalizes the parsed JSON object with sorted keys and compact separators, then computes a SHA-256 digest:

```python
body = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
```

This makes a change in object-key order harmless. It is not a universal cross-language canonicalization scheme: for example, numeric representations may still differ. The API's equality rule is the normalized representation produced by this implementation. Document that rule if clients generate their own idempotency keys or expect semantically equivalent forms to compare equal.

The digest answers whether a previously accepted key has the same normalized payload. It does not authenticate the sender, encrypt the stored body, or replace a provider signature. The original normalized body remains available for later processing.

Try the same delivery identifier with another item:

```bash
curl -i http://127.0.0.1:8000/webhooks/demo \
  -H 'Content-Type: application/json' \
  -H 'X-Delivery-ID: evt-42' \
  -d '{"kind":"item.ready","item_id":"different-item"}'
```

The receiver returns `409 Conflict`. The earlier rows remain unchanged. A sender should investigate this response rather than repeatedly trying different payloads under the same identifier.

## 4. Serialize the read-and-insert decision

The interesting race occurs when two requests both ask whether an identifier exists. If each reads absence and then attempts separate inserts, the application must still resolve the collision correctly. Here the database transaction starts before the read:

```python
con.execute("BEGIN IMMEDIATE")
row = con.execute(
    "SELECT digest FROM inbox WHERE source = ? AND event_id = ?",
    (source, event_id),
).fetchone()
```

SQLite permits one writer at a time. `BEGIN IMMEDIATE` requests the write transaction at the start, so another writer cannot slip between this existence check and its insert. The primary key remains the database-level identity constraint. These are SQLite-specific choices; a PostgreSQL implementation would usually use its own unique-conflict primitives rather than copy the locking strategy directly. SQLite documents its [transaction and locking behavior](https://www.sqlite.org/lang_transaction.html).

Each request gets a separate connection. `isolation_level=None` keeps the transaction boundaries explicit in this example, and `closing` releases the connection on every path. A successful new delivery inserts both rows and commits. A matching duplicate commits the read decision and returns without inserting. Any exception rolls back before it propagates. The Python module's [transaction-control documentation](https://docs.python.org/3/library/sqlite3.html#transaction-control) explains the connection settings.

Keep this transaction short. It contains no network request, model call, or email send. Performing a slow action while holding the write transaction would make unrelated events wait and would still not make the external action atomic with the database commit.

## 5. Separate transient contention from invalid input

The HTTP contract distinguishes four cases:

| Response | Meaning | Sender behavior |
|---|---|---|
| `202` | New delivery or matching retry is durably represented | Stop retrying this acceptance request |
| `409` | Same identifier, different normalized payload | Investigate identifier reuse |
| `422` | Missing/invalid identifier or invalid payload | Correct the request |
| `503` + `Retry-After` | Write lock could not be obtained within the timeout | Retry with the same identifier and payload |

The connection waits up to two seconds for a lock. SQLite can return extended error codes, whose lowest eight bits identify the primary result. The endpoint checks that the code is an integer, extracts those bits, and converts only the busy/locked families into the retryable response. It does not label arbitrary SQL errors, a full disk, or a damaged database as ordinary contention. Those need separate operational handling and observability. See SQLite's [result-code specification](https://www.sqlite.org/rescode.html).

The header is bounded to 128 characters and required. Other limits, such as payload size and per-source request rate, belong in a production integration's request boundary; the demo keeps its scope to the durable acceptance decision.

## 6. Test the failures that define the guarantee

The included tests verify behavior against real temporary SQLite files. They do not mock a successful database response.

- A matching retry, including a reordered JSON object, leaves one inbox row and one work row.
- Reusing a key with another payload raises a conflict and preserves the first rows.
- Thirty-two concurrent store calls across sixteen threads have exactly one creator and one durable work item.
- An injected database trigger rejects the work insert. The inbox insert then rolls back, leaving both tables empty.
- Two source namespaces can use the same event identifier independently.
- The HTTP tests exercise acceptance, retry, conflict, and a missing header through FastAPI's test client.
- A deliberately held write lock produces `503`; releasing it and retrying creates the single expected item.
- Injected extended busy and locked codes still produce `503`, while an unrelated storage code, a noninteger code, and a missing code do not acquire a retry hint.

All eight tests passed in the recorded run. That result supports these specific examples; it is not a throughput benchmark or proof against every storage failure. The pinned Starlette/test-client combination emits a deprecation warning about `httpx`; the tests still pass, and the warning is retained in the validation record rather than hidden.

## 7. Define the boundary before adding a worker

The work table is an inbox-backed queue, not a complete worker system. A worker needs ownership or leases, retry limits, recovery from abandoned work, and a policy for permanently failing events. It also needs a separate idempotency strategy for external effects. If a worker sends an email and crashes before recording completion, its database cannot determine on its own whether that email was delivered.

For an external service that supports idempotency keys, pass a stable key derived from the accepted source and event identifier. Otherwise design reconciliation or an appropriate at-least-once business process. Avoid calling the system exactly once merely because its local inbox has a unique constraint.

Retention is part of the contract too. The foreign key prevents deleting an inbox row while its work row remains. A future retention policy should prune eligible completed work and its inbox record together; never discard pending obligations to free space. Once both records are removed, the remembered identity is gone and a late retry can be accepted again. Choose that window using the provider's replay behavior and the application's requirements, and document what happens afterward.

The useful result is a concrete boundary: a `202` means this service has durably accepted one processing obligation for the retained identity. Processing and its external consequences remain separate, visible responsibilities.
