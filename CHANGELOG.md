# Changelog

Notable changes to this library, newest first, per release. Written for whoever hosts the library or
receives its deliveries.

## v0.6.0

A redirect is no longer followed, one broken delivery no longer stops the others, and two workers on one
store no longer send the same delivery. **Two changes need work from a host:** `Subscribe` answers the
subscription's ID, and a `Store` of your own has to claim in `Due`.

### You must

- **Take both results of `Subscribe`:** `id, err := disp.Subscribe(ctx, sub)`. A `Dispatcher` of your own
  returns `(string, error)` too.
- **Make your `Store`'s `Due` claim what it returns:** in one atomic step move each row's next attempt to
  `now + webhook.ClaimLease` (15 minutes) and return the rows as they were. `sql/README.md` has the
  statement; no new column. `Update` must write the next attempt it is given, and none when it is zero,
  so that it replaces the claim.

  A `Store` that does not claim still compiles, but lacks two things: two workers on it can send a
  delivery twice (and one that stops early can write an old row over another's result), and when as many
  deliveries as the limit, at the front of the queue, fail in the `Store`, those behind them wait.
- **Make your `Store` honour its context.** The worker now ends the reads before a send when the claim no
  longer has room for the send. A `Store` that reads on past that deadline cannot be helped: enough slow
  failing reads at the front of the queue keep everything behind them from being sent.
- **Answer `ErrNotFound` from `Subscription` and `Event` only for a record that does not exist:** the
  worker now gives that delivery up for good.
- **Keep `Worker.Timeout` at most half of `ClaimLease`** (7 minutes 30 seconds), or `RunOnce` refuses to
  run.

### Fixed

- **Redirects are not followed**, also with your own `http.Client` (the worker uses a copy of it). Before,
  a 301, 302 or 303 turned the call into a `GET` without the event, and a 200 to that counted as
  delivered; a 307 or 308 sent the event to an address nobody registered. `Classify` now answers retry
  for every 3xx: the delivery is tried again on the schedule and ends as dead-letter, with the redirect in
  `LastError`. Receivers must answer at the address they registered.
- **A delivery whose subscription or event is unknown ends as dead-letter** with the reason, instead of
  ending the turn and every later one. Other `Store` failures hold up only their own delivery; `RunOnce`
  sends the rest and returns the failures joined.
- **The same delivery is not sent by two workers.** `MemoryStore.Due` claims too.
- **`LastError` can always be stored.** It no longer holds the status text the receiver sent (only the code
  and its standard name), and whatever it quotes from outside is cut to 512 bytes of printable UTF-8. A
  database could refuse the old text, and the delivery was then sent over and over.
- **A redirect with a `Location` that cannot be read** is recorded with its status, not as no answer.
- **A result is recorded even if the context has ended,** so the event is not sent again for it. While the
  context lives the write has no time limit of the worker's own; once it has ended, 5 seconds more.
- **The default `User-Agent` names this version** (it still said 0.2.0).

### Changed

- While a worker holds a delivery, its `NextAttemptAt` in the store is the instant the claim runs out.
- `RunOnce` returns how many results it recorded. It stops when its context ends (a send broken off that
  way is not counted as an attempt), and when the claim could run out before another attempt's time limit
  does; the error then matches the new `ErrClaimRanOut`. What it did not try is written back as it was and
  is due at once; if the claim has already run out, nothing is written.

## v0.5.0

**Requires go-platform-kit v1.16.0**, which brings Azugo v0.53 to a service that takes this version. No source change
in this library.

### Changed

- **go-platform-kit v1.15.0 → v1.16.0.** Read go-platform-kit v1.16.0's entry for what Azugo v0.53
  changes for a service (a proxy listed by address stays trusted, `ctx.JSON` writes into a pooled buffer that must not
  be kept past the response, `ctx.Accepts` honours `q` weights).

## v0.4.0

**Requires Go 1.27.5** (was 1.27.4) **and go-platform-kit v1.15.0**, which brings Azugo v0.52 to a service that
takes this version. No source change in this library.

### Changed

- **go-platform-kit v1.15.0**, with the remaining dependency graph refreshed. Read go-platform-kit v1.15.0's entry for
  what Azugo v0.52 changes for a service (cookies secure by default and `CookieDefaultSecurity()` removed, the request
  context after the request ends, forwarded headers read from the right).

## v0.3.0

**Requires Go 1.27.4** (was 1.27.3). No source change in this library: every exported symbol, signature and behaviour is as in v0.2.3.

### Changed

- `github.com/gmb-lib/go-platform-kit` → v1.13.0, which brings Azugo v0.50 to a service that takes this version (see go-platform-kit v1.13.0 for what Azugo v0.50 changes for a service).

## v0.2.3

This release requires **Go 1.27.3** (was 1.27.2). Raise your own module's `go` directive before upgrading.
No library source or public API changed.

### Changed

- `go-platform-kit` → v1.11.5 (was v1.11.4), used for correlation helpers.

## v0.2.2

A security release with one thing to act on: **this library now needs Go 1.27.2**. No source changed
here and nothing it does behaves differently: a delivery's shape, headers and retry behaviour are
exactly what v0.2.1 shipped.

### Changed

- **The module declares `go 1.27.2`** (was `1.27.0`). Go 1.27.2 fixes standard-library
  vulnerabilities that this library's code reaches under 1.27.0. `govulncheck` found eight it calls
  before the move and none after it: GO-2026-6603, -6605, -6607, -6608, -6610, -6611, -6613 and
  -6617, in `net/http`, `crypto/tls`, `net/textproto` and `mime/multipart`. Raise your own module's
  `go` directive to `1.27.2`; from there the go command downloads and uses that toolchain by itself.

- **`go-platform-kit` → v1.11.4** (was v1.11.3). This library uses only its correlation helpers:
  the header's name and the context key. The kit release requires azugo v0.40.0, so a host that also builds on azugo moves to it;
  the kit's v1.11.4 notes list what that changes for a service.

### Notes

- **CI's linter moved to golangci-lint v2.14.0** (was v2.13.1). The earlier release cannot read Go
  1.27.2's compiled standard library and stops before linting anything. CI's pinned GitHub Actions
  also moved to their current commits.

- The gate is green on Go 1.27.2: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`,
  golangci-lint v2.14.0, `go test -race` with **0 races**, and the fuzz target for 30 seconds with no
  failing input; `govulncheck` finds nothing.

## v0.2.1

Dependency maintenance with one thing to act on: **this library now needs Go 1.27**. No source
changed here and nothing it does behaves differently — a delivery's shape, headers and retry
behaviour are exactly what v0.2.0 shipped.

### Changed

- **The module declares `go 1.27.0`** (was `1.26.6`), so your own module has to be on Go 1.27
  before it can build against this one. A dependency's `go` line does **not** make the go command
  fetch a newer toolchain for you — measured both ways: a consumer whose own `go` directive is
  lower stops with a `requires go >= 1.27.0 (running go 1.26.6)` error, and it stops there with
  `GOTOOLCHAIN` on its `auto` default just as it does under `local`. Raise your own `go` directive
  to `1.27.0` first; from there the go command downloads and uses the 1.27 toolchain by itself, so
  nobody has to install Go by hand. CI that reads `go-version-file: go.mod` follows the bump with
  no workflow edit — a workflow naming a Go version in the YAML needs that line changed.

### Notes

- **`github.com/gmb-lib/go-platform-kit` → v1.11.3** (was v1.11.1) — this library's only
  dependency, taken for its `propagation` package, the one home of the correlation header's name.
  Nothing it takes from there moved; the two releases in between are dependency maintenance and the
  same Go 1.27 requirement.

- The gate is green on the new set: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`, and
  `go test -race` with **0 races**; `govulncheck` finds nothing.

## v0.2.0

### Added — the causing act's correlation id travels with the delivery

`Event.CorrelationID` is the correlation id of the request that caused the event, when the host knew
one. It is stored with the event (`MemoryStore` keeps it; a relational `Store` gets the column from
`sql/V2__webhook_event_correlation_id.sql`) and the worker sends it as the platform's `X-Correlation-ID`
header on **every attempt** of every delivery of the event — a retry continues the same thread. An event
with no correlation id (background work) is sent without the header, never with an empty one. The header
name comes from `go-platform-kit`'s `propagation` package, which is now a dependency: the library carries
the platform kit like the platform's other libraries rather than re-declaring a concern the kit owns.

For receivers: a delivery may now carry `X-Correlation-ID`; quote it when asking the host about a
delivery. Nothing else on the wire changes.

### Fixed — the delivery header's documentation

`Headers.Delivery` was documented as "unique per attempt". The worker has always sent the delivery's own
id — one per event per endpoint, the same value on every attempt — and the README said so; the doc
comment now says the same.

## v0.1.0

Initial code.

The receiver-facing contract in one place: one signed `POST` per event with a `t=…,v1=…` HMAC-SHA256
signature header (two `v1` values during a secret rotation), an event-type header and a delivery-id
header; `2xx` is delivered, `429` and `5xx` and a transport failure are retried on the schedule
1 min · 5 min · 30 min · 2 h · 8 h · 24 h (jittered) and then dead-lettered, any other `4xx` is dropped;
at-least-once, de-duplicate on the event id. For hosts: a `Store` interface with an in-memory
implementation, an in-process `Dispatcher`, a polling `Worker`, and the reference table shape under
`sql/`. For receivers: `Verify`, with a tolerance window and constant-time comparison.
