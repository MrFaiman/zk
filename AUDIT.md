# Phase 1 audit: go-zookeeper/zk, Shopify/zk, linkedin/go-zk

Date: 2026-12-13. Sections 1 to 6 describe the code before any of the fixes below
were made. Section 7 tells what was done about it.
Section 8 is about a later review.

| Short name | Repository | Commit | `go` line |
|---|---|---|---|
| upstream | go-zookeeper/zk | `2405141` (2026-09-29) | 1.13 |
| Shopify | Shopify/zk | `49c97c8` (2026-03-16) | 1.26.0 |
| LinkedIn | linkedin/go-zk | `6855e4f` (2024-02-06) | 1.20 |
| **this fork** | MrFaiman/zk `master` | `f8dca27` | 1.26 |

This fork is upstream plus an earlier round of fixes, so upstream's bugs are split
below into those already fixed here and those still open.

## Summary

- Nine defects are still open in this fork (B1-B9). All were reproduced, except two minor
  points in B9 found by reading. Most
  come from upstream. B6 and B8 are in code this fork added (the data loss recovery
  and `LockContext`).
- Most serious: B1 (client never recovers), B2 (a server reply can crash the
  process), B3 (a lock that can never be used again) and B4 (a committed
  transaction reported as failed).
- Most high-impact upstream issues are already fixed here, including the stale
  session `EOF` loop and the reconnect deadlock.
- The main features the forks have and this one lacks are persistent watches, watch
  removal and `MultiRead`. They are additions, not bug fixes.

## 1. How the repositories differ

Both forks branched from upstream at `abd6db4` (2022-03-23). Neither has upstream's
later work, such as the create mode rewrite and the DNS lookup timeout.

| Area | upstream | Shopify | LinkedIn | this fork |
|---|---|---|---|---|
| Module path | go-zookeeper/zk | Shopify/zk | linkedin/go-zk | go-zookeeper/zk |
| Context support | none | first parameter of every call (breaking) | none | added `...Context` methods |
| Cluster loses its data | loops forever | drops the session after the timeout | loops forever | retries without the last zxid after the timeout |
| Request completion | several senders on one channel, can block | same | same | settled exactly once |
| Persistent watches | no | `AddWatch`, bounded queue, closed on overflow | `AddPersistentWatch`, unbounded queue | no |
| Removing watches | no | `RemoveWatch` | persistent only | no |
| Watches while disconnected | silent | optional invalidation | persistent: told on restore | silent |
| Watches on expiry | all closed | all closed | persistent ones kept | all closed |
| DNS | resolved once | optional refreshing provider | resolved on every `Next` | refreshed when all servers failed |
| Logging | `Printf` interface | `slog` only (breaking) | global `slog` (breaking) | `Printf`, plus optional `WithSlog` |
| Extras | - | `TreeCache`, `TypedCache`, walkers, `MultiRead` | metrics, `MultiRead`, `GetDataAndChildren` | `TryLock`, all server error codes |

### Measured behavior

The same programs ran against the public API of each library. "Fake" is a small TCP
server; "real" is ZooKeeper 3.9.7.

| Scenario | Server | upstream | Shopify | LinkedIn | this fork |
|---|---|---|---|---|---|
| Data lost, server hangs up cleanly | fake | never recovers | recovers | never recovers | recovers |
| Data lost, connection is reset | fake | never recovers | recovers | never recovers | **never recovers** (B1) |
| Server grants a timeout of 0 | fake | panic | panic | panic | **panic** (B2) |
| Lock again after the lock node vanished | real | `ErrDeadlock` | `ErrDeadlock` | `ErrDeadlock` | **`ErrDeadlock`** (B3) |
| `Multi` creating a container | real | API error | API error | API error | **API error** (B4) |
| 3 servers that accept, then hang up, for 2 s | fake | 1536 connects | 1149 | 1137 | **1224** (B5) |
| `FLWCons` | real | reports failure | reports failure | reports failure | **reports failure** (B9) |
| `FLWSrvr` | real | cannot parse | cannot parse | cannot parse | works |
| Goroutines left by 20 connect/close | real | 0 | 0 | 0 | 0 |

"Never recovers" means not within 12 s, with a session timeout of 0.6 s.

### Test suites

Each suite ran in full with `-race` on Go 1.27 and ZooKeeper 3.6.3:

| Repository | Passed | Failed | Skipped | Races |
|---|---|---|---|---|
| upstream | 48 | 0 | 0 | 0 |
| Shopify | 106 | 0 | 0 | 0 |
| LinkedIn | 52 | 0 | 0 | 0 |

- Upstream's suite cannot run on 3.9.7: its cluster helper fails its health check,
  and the library's `FLWSrvr` cannot parse that version's `srvr` output.
- This fork's suite passed in CI on 3.8.8 and 3.9.7. It was not run on 3.6.3.
- `go vet` reports `t.Fatal` calls from other goroutines in the tests of upstream
  and LinkedIn. It is clean here.

## 2. Open bugs in this fork

Ordered by impact. "Test" means a throwaway test in a scratch copy of this fork.

### B1. Endless loop if a stale session is refused with a reset (high)
`refusedZxid`, `conn.go`. Recovery from lost data only starts on `io.EOF`. If the
connection is reset instead (`ECONNRESET`, which a proxy or load balancer can cause),
the client repeats the same handshake forever. This is upstream #36 and #117 again
in another form.
*Evidence:* test, no recovery in 12 s; the same test with a clean close recovers.
*Fix:* treat every way the server can drop the handshake alike.

### B2. A session timeout of zero crashes or spins (high)
- A server reply granting a timeout of 0 panics in `time.NewTicker`, in a background
  goroutine. The application cannot recover from that.
- `Connect` with a timeout of 0 is accepted and then dials in a tight loop: 24,689
  dials in 300 ms, with a custom host provider that never asks for a pause.
- `WithMaxConnBufferSize(0)` panics on the first request.

*Evidence:* tests; the first also through the public API.
*Fix:* reject bad arguments in `Connect`, and fail the handshake on a bad reply.

### B3. A lock becomes unusable once its node is gone (high)
`Lock.Unlock`, `lock.go`. If the node no longer exists, `Unlock` returns `ErrNoNode`
and keeps the lock marked as held. From then on `Unlock` always returns `ErrNoNode`
and `Lock` always returns `ErrDeadlock`. This happens after a session expiry, or when
the reply to a successful `Unlock` is lost and the caller retries.
*Evidence:* real server, all four libraries.
*Fix:* clear the state on `ErrNoNode`. What `Unlock` returns then is a choice; I
suggest still returning `ErrNoNode`, so that callers learn they had lost the lock.

### B4. `Multi` reports a committed transaction as failed (high)
`MultiContext` and `multiResponse.Decode`. With `FlagContainer`, the server commits
the transaction but the client returns `ErrAPIError`, because it does not know that
result type. A TTL flag fails with a marshalling error. Upstream fixed this for
`Create` only.
*Evidence:* real server: error returned, node exists.
*Correction:* an earlier version of this report said that the node was not a container.
It is one: 3.9.7 removed it once it was empty. The owner of 0 that led to that claim is
what the server reports for every container.
*Fix:* decode the result, send the opcode meant for containers, and reject TTL flags
up front.

### B5. No pause between reconnects with several servers (medium)
`loop` and `connect`, `conn.go`. The pause only applies when a round of servers
failed without any success, and an accepted handshake counts as success. If servers
accept the session and then drop it, the client reconnects as fast as it can, which
hurts most when the cluster is already struggling.
*Evidence:* 1224 connects in 2 s through the public API.
*Fix:* a short random delay that grows while connections end early. A first reconnect
after a healthy connection stays immediate.

### B6. Changes missed after a server was rolled back (medium, rare)
`setWatchesRequests`, `conn.go`. After a handshake without the last zxid, watches are
still restored relative to the old, higher one. If the session survived, the server
then considers the watches up to date and does not report earlier changes.
*Evidence:* test: server at zxid 5, watches restored relative to 1000.
*Fix:* restore relative to 0 in that case. Watches may then fire without a change,
which is safe.

### B7. Watches that cannot be restored die silently (medium)
`sendSetWatches`, `conn.go`. If a restore request fails, the error is logged and the
remaining batches are skipped. The owners wait on their channels and never hear
anything. This could be one cause of upstream #123, which lacks the detail to confirm.
*Evidence:* test with a 1 KiB send buffer: of 20 watches, 0 restored, 0 owners told.
*Fix:* keep batches below the buffer size, and drop the connection if a restore
fails, so that it is tried again.

### B8. Abandoned lock attempts leave watches behind (medium)
`Lock.wait` and `addWatcher`. Each `LockContext` that times out leaves a channel
registered until the watched node changes. They add up while one client holds the lock
for long. There is no way to remove a watch (upstream #76, PRs #82 and #91).
*Evidence:* real server: 50 channels left after 50 attempts.
*Fix:* forget the channel locally when giving up. Needs no new API.

### B9. Smaller defects (low)
- `FLWCons` reports failure on a healthy 3.9.7 server. Already known from the earlier
  work; I think it fails to parse the line for its own connection.
- `Exists` returns `true` together with an error, for example `ErrNoAuth`.
  *Evidence:* test.
- Repeating `AddAuth` with the same credentials stores them again each time, and all
  copies are sent on every reconnect. Found by reading.
- If the events channel is full, session events are dropped without notice, including
  `StateExpired`. Found by reading. Suggest documenting it.

## 3. Upstream issues already fixed in this fork

| Upstream | Problem | Covered by |
|---|---|---|
| #36, #117, PR #37 | stale session `EOF` loop (clean close; see B1) | `TestRecoverFromLostData`, `TestIntegration_ServerLosesData` |
| PR #163 | deadlock if re-sending credentials fails | `TestReauthWriteFailureDoesNotDeadlock` |
| #115 | crash on a nil logger | `TestNilLogger` |
| #78, PRs #107, #144, #156 | DNS failures, changed addresses | `TestDNSHostProvider*` |
| #116, PR #138 | `TryLock` | `TestIntegration_TryLock` |
| PR #44 | foreign nodes below a lock | `TestIntegration_LockForeignChildren` |
| #12, PRs #67, #135 | contexts | `context_test.go` |
| #54, PR #167 | missing error codes | `TestErrCodes` |
| PR #57 | `readOnly` in the handshake | `TestHandshakeReadOnly` |
| #157, PR #160 | `EOF` logged on close, unexported option type | in the code, no own test |

Not client bugs, or not worth changing:
- **#83, PR #84** (watches silent while disconnected): matches the Java client, and
  watches are restored on reconnect. Closing them, as the PR does, would break users.
  Shopify's opt-in is the better model.
- **#159** (the connection keeps working after expiry): intended here. Watches are
  closed with `ErrSessionExpired`, and a new session starts. Worth documenting.
- **#109, #71**: how ZooKeeper itself defines watch events.
- **#145**: an unrecovered panic ends the whole process, so there is nobody to tell.
- **#47**: a new read deadline is set before every read.
- **PR #58**: would keep the client running after `Close`.

## 4. What is worth taking from the forks

| Feature | Source | Suggestion |
|---|---|---|
| Persistent and recursive watches (#155) | both | Good next feature; its own change |
| Removing watches (#76) | Shopify | Together with the above |
| Optional invalidation on disconnect (#83) | Shopify | Together with the above |
| `MultiRead` | both | Optional |
| Metrics hook | LinkedIn | Only if needed |
| `TreeCache`, `TypedCache`, walkers | Shopify | Leave out; large, and can live outside the package |
| SASL (#40, #139, #158), Kerberos, TLS helper | upstream PRs | Out of scope; TLS works through `WithDialer` |

Do not copy these parts as they are:
- **Shopify:** recursive watches match by plain prefix, so a watch on `/p` also gets
  events for `/p-sibling` (reproduced on a real server).
- **Shopify:** `invalidateWatchersOnDisconnect` removes entries from a slice while
  ranging over it, so it can skip watchers (found by reading).
- **LinkedIn:** the persistent watch queue has no limit, and `RemovePersistentWatch`
  only checks the watch on the server without removing it (found by reading).

In the other direction, both forks lack upstream's corrected create modes: their
`FlagTTL` is 4, which is the value for containers.

## 5. Go 1.27

Tried in a scratch copy with `go 1.27`: `go vet` is clean, the unit tests pass
(without `-race` there), and `go fix` has nothing left to suggest. There is no
`go.sum` because there are no dependencies.

| Change | Breaking? |
|---|---|
| `go 1.27` in `go.mod` | **Yes, for users on Go 1.26**, which the CI matrix tests today |
| Drop `oldstable` (1.26) from the CI matrix | No, but required by the line above |
| README: minimum version | No |
| B1, B4-B8 | No API change |
| B2: `Connect` rejects a timeout that is not positive | Only for calls that could never work |
| B3: `Lock` works again after `Unlock` returned `ErrNoNode` | No |
| B9: `Exists` returns `false` with an error | Only for callers that ignore the error |

Raising the minimum brings no code improvement today, since nothing in the package
needs 1.27. The cost is losing users on 1.26.

## 6. Proposed next steps

1. Phase 2: `go 1.27`, CI matrix, README.
2. Phase 3, one commit each with a test that fails first: B1, B2, B3, B4, B5, B6 with
   B7, B8, B9.
3. Phase 4: `go vet`, `go test -race`, lint, and the full suite on ZooKeeper 3.8.8
   and 3.9.7.

Persistent watches and the other features in section 4 are left out unless requested.

## 7. Outcome

The minimum version became **Go 1.25**, not 1.27, at the maintainer's request. The fixes
are on the branch `audit-fixes`, one commit each.

| Bug | What changed | Tests |
|---|---|---|
| B1 | A reset counts as a refusal, like a clean close | `TestRecoverFromLostDataAfterReset` |
| B2 | Bad timeouts and buffer sizes are errors; huge timeouts are capped | `TestInvalidGrantedTimeout`, `TestConnectInvalidArguments`, `TestHugeSessionTimeout` |
| B3 | `Unlock` still returns `ErrNoNode`, but releases the instance | `TestIntegration_UnlockAfterNodeIsGone` |
| B4 | Containers work in `Multi`; TTL flags are rejected | `TestIntegration_MultiContainer`, `TestMultiCreate2Response`, `TestMultiCreateOpcodes`, `TestMultiInvalidCreate` |
| B5 | Random pause of up to 1 s after short-lived connections | `TestNoReconnectStorm` |
| B6 | Watches are restored relative to 0 after a rollback | `TestRecoverFromLostData` |
| B7 | Requests fit the buffer; owners are told if restoring fails | `TestRestoreWatchesWithSmallBuffer`, `TestRestoreWatchesFailure` |
| B8 | Giving up on a lock forgets its watch | `TestIntegration_AbandonedLockWatches` |
| B9 | `FLWCons`, `Exists`, `AddAuth` fixed; event loss documented | `TestFLWConsWithoutSession`, `TestIntegration_FLWCons`, `TestExistsFailure`, `TestAddAuthRemembersOnce` |
| new | A failed write now returns `ErrConnectionClosed` with the cause | `TestWriteFailureIsConnectionClosed` |

Except for `TestMultiCreateOpcodes`, which was added later, each of these tests was
also run against the code from just before its commit, and failed there.

Changes that callers may notice:
- `Connect` returns an error for a session timeout below 1 ms.
- `FLWCons` also lists connections without a session, such as its own.
- After a server rollback, watches can fire without a change.
- Lowering the minimum version also removed `reflect.Value.Fields`, which had made
  encoding and decoding slower than upstream.

Left alone: `FLWCons` reads `est` and `lresp` as seconds although servers send
milliseconds, so `Established` and `LastResponse` are far in the future. Fixing it would
break callers that already compensate.

### Verification

Run on commit `f8f77f8`, the last code change:

| Check | Result |
|---|---|
| `go vet ./...`, `make lint`, `make build` | clean |
| golangci-lint 2.16 | 0 issues |
| `go test -race ./...` on ZooKeeper 3.9.7 with Go 1.25, 1.26 and 1.27 | 100 passed, 0 failed, 0 skipped, no races (each) |
| `go test -race ./...` on ZooKeeper 3.8.8 with Go 1.25 and 1.27 | 100 passed, 0 failed, 0 skipped, no races (each) |

## 8. Second review

Date: 2026-12-23, of commit `a25341c`. Each fix has a test that failed on that commit.
"Real" means that the bug was also reproduced on ZooKeeper 3.9.7; the others were
reproduced with a fake server or a unit test only.

| Severity | Problem | Tests |
|---|---|---|
| high | A lock was granted although its node was gone (session expired, or somebody deleted it), so two clients could hold it. Real | `TestLockNodeVanished`, `TestLockSessionExpires`, `TestIntegration_LockNodeDeleted` |
| high | A lock node given up during an outage longer than the session timeout stayed in line if the session survived, and blocked everybody behind it | `TestAbandonGivesUp` |
| high | Changes were missed for good if the connection dropped before all watches were restored | `TestRestoreWatchesCutShort`, `TestRestoreWatchesAfterOtherRequest`, `TestSessionRestoreCutShort` |
| medium | A write that was cancelled while being encoded could be sent with data the caller had already overwritten | `TestGiveUpWhileEncoding` |
| medium | Credentials rejected on reconnect left requests waiting forever | `TestRejectedCredentials` |
| medium | The greeting of another protocol was taken for a packet length, and over 1 GB allocated for it | `TestHandshakeWithOtherProtocol` |
| medium | `Lock` panicked if the parent node kept vanishing | `TestLockParentKeepsVanishing` |
| medium | `FLWSrvr` and `FLWCons` rejected valid output, and session IDs with the top bit set were wrong | `TestFLWSrvrVariants`, `TestFLWConsVariants` |
| medium | Addresses that can't work, such as `host:2181/chroot`, were accepted | `TestConnectInvalidAddress`, `TestFormatServers` |
| low | Truncated packets were completed with old data from the buffer | `TestDecodeTruncated` |
| low | `AddAuth` could forget credentials if the connection dropped at once | `TestAddAuthRemembersBeforeReturning` |
| low | The session timeout to ask for shrank to the smallest one ever granted | `TestSessionResume` |
| low | `validatePath` differed from Java's `PathUtils`, and `Multi` and `Lock` didn't check paths | `TestValidatePath`, `TestMultiInvalidPath`, `TestLockInvalidPath` |
| low | `Lock` failed below a node that may not be read | `TestLockParentNotReadable` |
| low | `Server` blocked during DNS lookups, and a nil dialer crashed the process | `TestServerDuringLookup`, `TestNilDialer` |

Changes that callers may notice:
- `Lock` can return `ErrNoNode` if its node disappears while waiting.
- Requests can fail with `ErrAuthFailed`, and there is an event with `StateAuthFailed`.
- `Connect` returns an error for invalid ports, and `Multi` for invalid paths.

Left alone:
- **Overflow of the sequence number in locks** (after 2^31 attempts on one path): from
  reading the server's source, the counter gets stuck, and several clients then get the
  same number and all hold the lock. Not tested on a real server.
- **A single server** counts as "all servers failed" on each reconnect, so waiting requests
  fail with `ErrNoServer`, and the client pauses for a second first.
- **A cancelled write** no longer sends overwritten data, but the client can still read the
  caller's slice for a moment after the call has returned, which is a data race.
