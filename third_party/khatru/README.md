# khatru, carried by Cloistr

This is [khatru](https://github.com/fiatjaf/khatru) **v0.19.1**: the root and
`policies` packages, without `blossom`, `docs` and `examples`. Public domain,
see LICENSE. `go.mod` in the repository root points here with a `replace`.

## Why

Upstream answers a failed query with a NOTICE and then EOSE, and a failed count
with a NOTICE and then 0. Clients that read before they replace take that for
"nothing there" and overwrite what they could not see. No hook can hold back
the EOSE or the count, so the change has to be in here.

## What we changed

- `failedread.go` (ours): `FailRead`, for a query that breaks off after it
  started, and the CLOSED answers.
- `relay.go`: the `ReadErrorReason` hook, which words and logs a failed read.
- `responding.go`, `handlers.go`: a failed or refused REQ or COUNT ends in
  CLOSED. A COUNT uses HyperLogLog only if the relay has a `CountEventsHLL`;
  upstream answers 0 without one.
- `adding.go`: a `d` tag without a value counts as empty.
- `fault.go`: a fault while serving a connection closes that connection and
  calls the `OnFault` hook.
- `outgoing.go` (ours): one writer per connection with bounded queues, so that
  nobody waits for a slow client. Every write has a deadline, `WriteWait`, now
  5 s; upstream never uses it. A failed write closes the connection, and
  `OnClientDropped` is told why.
- `responding.go`: `"limit":0` no longer skips `RejectFilter`.
- `relay.go`: `MaxReads`, `MaxRunningReads` and `MaxFilters`.
- `responding.go`: new events are matched with the filter as `OverwriteFilter`
  left it; upstream uses the client's own.
- `closing.go`: `CloseConnections`, for an address that is blocked while it is connected.
- `relay.go`: the `HideEvent` hook, for stored events a client may not see, and
  `PreventListener`, for live ones that a client may not get by what it asked for.
- `adding.go`: the lookups for a deletion end when the save does, and `IsLookup`
  tells them from a client's read.
- `goodbye.go` (ours): `SayGoodbye`, for before the process stops, spread over
  `GoodbyeSpread`, 3 s.
- `listener.go`: listeners are read under the lock that guards them.
- `handlers.go`, `listener.go`, `websocket.go`: a cancelled REQ says nothing
  more. Upstream still sends its EOSE, and a client that has reused the name
  takes it for the new REQ's. REQ and CLOSE now take effect in the order they
  were sent, and a REQ replaces an open one of the same name (NIP-01). A REQ
  that is refused or fails leaves no listener behind, and a name has at most 64
  characters (NIP-01).
- `adding.go`, `handlers.go`, `relay.go`: the `DeletionRequest` hook, which
  handles a kind 5 as a whole, after the write checks; without one, khatru does
  it as before. A stored deletion stops an event only if the event's own author
  signed it.
- `handlers.go`: the log no longer names the address of a client that closed
  unexpectedly.
- `note.go` (ours): `Note`, the text of an OK true.
- `negentropy.go`: a failed NIP-77 read is an error, not an empty set.

The exact copy is its own commit, de43d1b9, so
`git diff de43d1b9 -- third_party/khatru` shows all of it.

## Updating

Raising the version in the root `go.mod` does nothing by itself. Copy the new
version's files over these, apply the changes above again, and run
`go test ./internal/relay ./internal/storage`, and `go test ./...` in here: those
tests fail on plain khatru. CI runs them.

Known upstream: `go test -race` fails here, with or without our changes.
