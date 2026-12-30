# Table shape for a relational Store

`V1__webhook_tables.sql` is the reference DDL behind the library's `Store` interface: three tables
(`subscription`, `event`, `delivery`) whose columns match the Go types one for one.
`V2__webhook_event_correlation_id.sql` adds the event's `correlation_id` (the causing request's id,
sent as `X-Correlation-ID` on every attempt; nullable). Neither is applied by the library — copy them
into your own migration set in order, put them in your own schema, and implement `Store` over them in
whatever way your service talks to its database. A host that copied `V1` before `V2` existed adds `V2`
as its own next migration.

Two things the shape decides on purpose:

- **Secrets are references, not values.** The subscription row holds `secret_ref_current` and
  `secret_ref_previous`; your `Store` resolves them to bytes when the worker asks. Two references allow
  a rotation with an overlap, and `previous_expires_at` says when the old one stops signing.
- **The event body is kept.** A delivery is re-sent byte-identical, and a host can show a receiver what
  it missed. How long events are kept is your retention policy, not the library's.

A worker polls `delivery` for non-terminal rows whose `next_attempt_at` has passed; the partial index
serves exactly that. `Store.Due` must **claim** what it returns: move `next_attempt_at` forward by
`ClaimLease` (15 minutes) and return the rows as they were, in one statement. `$1` is the `now` the
worker passes, `$2` its limit:

```sql
WITH was AS MATERIALIZED (
    SELECT * FROM webhook.delivery
     WHERE status IN ('pending', 'retrying') AND next_attempt_at <= $1
     ORDER BY next_attempt_at, id
     LIMIT $2
       FOR UPDATE SKIP LOCKED
), claimed AS (
    UPDATE webhook.delivery AS d
       SET next_attempt_at = $1::timestamptz + interval '15 minutes'
      FROM was
     WHERE d.id = was.id
 RETURNING was.*
)
SELECT * FROM claimed ORDER BY next_attempt_at, id;
```

`MATERIALIZED` is needed: a locking subquery joined directly to the `UPDATE` may be run once for every row
(with stale statistics, for one), and then claims far more than the limit.

A `SELECT … FOR UPDATE SKIP LOCKED` on its own is not enough: its locks end with its transaction, before
the request is sent, so a second worker reads the same rows and sends the same delivery. `Store.Update`
writes the real next attempt over the claim; a worker that dies before it leaves the row to be taken
again when the claim runs out. The worker also calls `Update` with a row it did not try, as `Due` returned
it, to end its claim. No new column is needed.
