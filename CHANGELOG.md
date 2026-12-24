# Changelog

All notable changes to `arbitro-go` are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/). Module versions are published
as git tags (`vX.Y.Z`); this file is the source of truth for what each tag
contains.

## [0.9.0] — 2026-12-24

The client now does what the Rust client does when a connection breaks, a
subscription is slow or a process dies. The wire protocol is the same.

### Breaking

- **"Already exists" is an error** of `CreateConsumer`, `UpsertConsumer`,
  `UpsertStream` and `Subscribe`. The broker says it when it has no place for a
  name, and nothing was created; the client took it for "it is there" and gave
  you something that did not exist. Creating what is there was never an error,
  and still is none. If you swallow `IsAlreadyExists`, stop doing that.
- **`PublishAsync`, `Stream.PublishAsync` and `PublishBatchAsync` refuse a stream
  that the client does not know** (`ErrCodeStreamNotFound`). They sent the message
  to stream 0 and returned nil. Create the stream with this client, publish to it
  once with `Publish`, or call `ResolveStreamID` before.
- **`Subscribe` returns the refusal of the broker.** It gave you a subscription
  that never received anything.
- `KeepData` and `DeleteStreamOption` are gone. A stream deleted with `KeepData`
  lost its messages like any other: no broker can keep them.
- `MetricsSnapshot` has no `AcksDeferred`, `AcksConfirmed` and `AcksExpired` any
  more: what they counted is gone. New are `AckStoreErrors` and `UnknownFrames`.
- **A `MaxInflight` of zero is 1000**, with an older broker too; it was no limit.
  More is up to 65,535. The same goes for a queue, a service and a workflow.
  **Upgrade the broker first:** an older one answers with
  `ErrCodeInvalidConsumerConfig` when the consumer was created without a limit.
- A service that sets no `SetMaxInflight` has 1000, it was 1024. A workflow without
  `MaxInflight` has 1000, it was 10: set less if its steps call something that
  cannot take as many.
- `ServiceBuilder.SetMaxInflight` with more than 65,535 is an error of `Build`:
  65,536 meant no limit.
- `Service.Handle` returns a `*ServiceHandle`.
- `WorkflowBuilder.MaxRetries` counts the retries after the first call, as in the
  Rust client. A builder without a step, or with a compensation for a step that is
  not there, is an error of `Start`.
- `WorkflowHandle.Stop` waits for the handlers that run, and returns the error of
  its context when that ends first.

### Added

- **`Msg.AckSync`** — an ack that waits until the broker has it, and says whether
  the broker waited for it. It needs a broker that answers acks; an older one
  does not, and the call times out. `Ack` is as it was.
- **`Client.Closed()`** — a channel that is closed when the client is over for
  good, because of `Close` or because it gave up.
- **`ErrClosed`** and **`ErrDisconnected`** — for `errors.Is`. The first says that
  the client, service or subscription is over. The second says that the
  connection broke while the call was waiting: the broker may have carried it out
  or not, and the call can be made again.
- **`Subscription.RecvBatch`** — takes the messages that are here, and waits only
  when there is none. `Fetch` waits for all it was asked for.
- **`WithMaxBufferedBytes`** — how much the subscriptions may hold of what you have
  not taken yet, 64 MiB unless set, beside the 4,096 messages in the channel of
  each. Past it the client stops reading.
- `ServiceHandle.Stop` takes a handler away. `Service.Stopped()` is closed when the
  last one has finished.
- `StreamConfig.Retention` and `StreamConfig.Discard`, with their constants.
- `PublishDelayed` takes options, so `WithMsgID` works with it.
- `ErrCodePermissionDenied` (`0x0103`) and `ErrCodeInvalidSchedule` (`0x0601`).

### Fixed — lost messages

- With thousands of acks at once, some never left, and an ack right before
  `Subscription.Close` or `Client.Close` was often lost: the broker delivered those
  messages again. Of 20,000 acks before a `Close`, 7,081 were missing. Acks, nacks,
  publishes and the rest now leave in the order of the calls, and `Close` waits
  until the broker has read them.
- `PublishAsync` messages that were queued when the client closed were dropped.
- What was acked while the client was reconnecting was lost.
- `PublishBatch` with more than 256 entries looked at the answer to the last part
  only, and returned nil when an earlier one was refused.
- A `*Stream` kept the id of its stream for ever. When somebody deleted the stream
  and created it again, every `Publish` failed and `PublishAsync` went nowhere.
- A subject or message id over 65,535 bytes was cut without a word. It is refused.
- Closing one of several subscriptions of a consumer closed all of them on the
  broker.
- A `MaxAge` under a second kept the messages for ever. It is rounded up.

### Fixed — calls that hung

- One subscription that nobody drained stopped the whole client: no other
  subscription got anything, and no call got its answer. `Subscribe` with more than
  4,096 messages waiting never returned, and a handler could not publish and wait.
- A call without a deadline waited for ever when the broker did not answer, and so
  did `Connect` with TLS when the other side accepted the connection and said
  nothing. `WithTimeout` counts for both.
- `Close` left callers waiting, and could itself hang while the client was
  reconnecting.
- A subscription that the broker refused after a reconnect stayed open for
  nothing, and so did those of a consumer that was deleted. They end.
- The client did not answer the broker's own Ping.

### Fixed — workflows

**No workflow could start** on a broker that keeps streams apart (`0x0208`): two of
its streams shared their subjects. Behind that, a workflow lost work whenever its
process died:

- All workers of a workflow share its tasks, and take over from one that died.
  Several instances are handled at the same time; `MaxInflight` counts for all
  workers together.
- An instance that waits, and its timeout, are kept by the broker. They outlive the
  process, and any worker can resume them.
- An old timeout could end a later wait of the same instance, and an instance could
  be resumed or cancelled only once.
- Two processes gave their first instances the same ids, so one of the two was
  dropped as a duplicate.
- A handler that panicked ended the process. It is called again like one that
  returns an error. A compensation, a resume and a timeout handler that fail are
  tried again too.
- A timeout without `OnTimeout`, and a context over the limit, are dead letters. The
  instance just stopped.
- Finished tasks no longer stay on the disk.

If your broker still has streams of an older workflow, **delete
`_wf_<name>_dlq` and `_wf_<name>_state`**: their subjects have moved, and `Start`
fails with `0x0208` while they are there.

### Fixed — services

- Two processes of a service gave themselves the same number, and one could get the
  reply to the request of the other.
- Every instance left two consumers on the broker for ever. All instances share two
  now. Old and new instances work side by side. **Delete the old consumers**,
  `_svc-<name>-worker-<n>` and `_svc-<name>-reply-<n>`, when the last old instance
  is gone and a new one has started. Without either, the new one handles the
  requests of the last hour again.
- Replies come in below `_svc.<name>._re.`; it was `_r.`. The reply address in a
  request says where, so nobody has to know.
- A handler for `get` was also called for `get_all`. It gets `get` and
  `get.<anything>`, and of two that match the longer name counts.
- A handler that panicked ended the process. It is called again after 250 ms, like
  one that returns an error. A request that nobody could handle came back at once,
  thousands of times a second.
- `Service.Close` ends the requests that wait for a reply, and takes no more. It
  went on taking requests that nobody answered.
- A reply over 256 MiB cost the connection.

### Fixed — crons

- A handler that panicked ended the process. A panic is a failure of that fire.
- The first fire could come before the handler was there, and got no answer. Nor
  did a fire that no handler wanted.
- A `Stop` that the broker refused left the cron without a handler.

### Fixed — redelivery dedup

- The client forgot what it had acked only when it subscribed, so one that stayed
  connected remembered every message for ever.
- With acks out of order, a message that was acked could run again.
- The log could lose the name of a consumer when it was rewritten, and what that
  one had acked with it.
- The log is rewritten from 8 MiB on, not 64, and only when it has doubled. Acks
  wait while that happens: about 35 ms instead of 230.
- `MaxCap` also holds after a restart. Everything that was still in the log came
  back.

### Fixed — `WithPrefix`

- `Subscribe` and `QueueSubscribe` without a filter were refused (`0x0003`). They get
  everything below the prefix.
- The patterns of `MaxSubjectInflights` went without the prefix, so the limits did
  nothing.

### Performance

- 5,000 subscriptions on one consumer open in 0.06 s instead of 0.47, are back
  0.02 s after a cut instead of 2.3, and close in 2 ms instead of 0.46 s. The
  client asks for them again in `SubscribeBatch` frames, so **a reconnect needs a
  broker 0.8.0 or newer**.

### Documentation

- Every example of the README compiles. It described a `WithHeaders` option and
  `BatchEntry.Headers`, which never existed: use `PublishWithHeaders`.
- Go 1.25 is what `go.mod` asks for. The README said 1.22.

## [0.8.0] — 2026-08-17

### Added — `SubscribeBatch`: N subscriptions in one round-trip

- **`Client.SubscribeBatch(ctx, stream, cfg, entries)`** opens N filtered
  subscriptions on one consumer in a SINGLE round-trip. A hundred `Subscribe`
  calls cost a hundred round-trips; the broker's work per subscription is a
  filter check and a binding, so the trip is nearly the whole cost. Every
  entry runs the same admission rules as `Subscribe`.
  ```go
  subs, err := c.SubscribeBatch(ctx, "orders", cfg, []arbitro.BatchSubscribeEntry{
      {Filter: "orders.premium.*", Handler: onPremium},
      {Filter: "orders.pay.*",     Handler: onPay},
      {Handler: onAll},  // no Filter — inherits the consumer's
  })
  ```
- Refused entries return **`*SubscribeBatchError`**, naming the offending
  **index**, filter and wire code, and carrying the accepted subscriptions so
  they can still be closed. A refusal is per entry, not all-or-nothing.
- Adds the four catalog error codes the broker has emitted since the admission
  rules landed and no client could name: `ErrCodeInvalidStreamFilter`,
  `ErrCodeStreamFilterConflict`, `ErrCodeInvalidConsumerFilter`,
  `ErrCodeInvalidSubscriptionFilter`.
- Requires a broker with `SubscribeBatch` (0x0303). `Subscribe` is unchanged.

### Breaking
- **`Client.PublishAsync`, `Stream.PublishAsync`, and `Client.PublishBatchAsync`
  now return `error`.** They used to return nothing -- a failed enqueue was
  counted in a metric and discarded, so a caller had no way to learn a
  message never left. Fire-and-forget means not waiting for the **broker**;
  it was never a license to drop work silently. Update call sites that
  ignored the return value.

### Added
- **`arbitro.ErrQueueFull`** -- the sentinel for "the outbound queue had no
  room", exported at the package root so `errors.Is` has something to test
  against. The error itself is returned from `internal/conn`, which nothing
  outside this module can import, so the contract was documented and
  untestable at the same time. Same re-export pattern as
  `arbitro.ErrAckStoreLocked`. It is **transient** -- the writer is draining
  and a retry may succeed -- which is exactly what it exists to distinguish
  from a closed connection.
- **`WithWriteQueue(cap, maxBlock)`** -- sets the outbound queue depth and how
  long a blocking `Send` (used by `Publish`, request/reply, and the tail
  chunks of `PublishBatch`) waits for room before giving up. `cap` is the
  memory-vs-tolerance dial; `maxBlock` bounds the wait when the caller's
  `context.Context` carries no deadline of its own, after which it returns
  `arbitro.ErrQueueFull` (a negative value restores the old wait-forever
  behaviour). Mirrors the Rust client's `write_queue_capacity` + `max_block`.
- **`Connection.TrySend`** -- enqueues a frame without ever blocking; returns
  `arbitro.ErrQueueFull` immediately if there is no room. Takes no
  `context.Context` by design: it cannot wait, so there is nothing to
  cancel. `PublishAsync`, `Stream.PublishAsync`, and `PublishBatchAsync` use
  it internally.
- First integration test (`replay_backlog_test.go`) -- the Go twin of the
  Rust replay bench and of the TypeScript/C replay tests. Skips
  automatically unless a broker is reachable at `127.0.0.1:9898`; point it
  elsewhere with `ARBITRO_ADDR`.

### Fixed
- **`Connection.Send` could block forever.** It waited on the write channel
  with only the connection dying as an escape, so a broker that stalled
  while its socket stayed open held the publisher forever -- the caller's
  own `ctx` was never consulted on this path even though `Publish` had one.
  `Send` is now bounded by ctx cancellation, ctx deadline, or `MaxBlock`
  (see `WithWriteQueue`) when the context sets no deadline of its own. A
  deadline reached while still waiting for room returns `arbitro.ErrQueueFull`,
  which is transient backpressure, not a dead connection -- the two must
  not be conflated.
- **A sibling's `>` filter matched differently from the broker's, and one
  sibling's narrowing leaked into the others.** Local fan-out classified `>`
  by its own rules instead of the server's, so a subject the broker had
  accepted for a subscription could be dropped on arrival; and the slice
  shared between siblings was rewritten in place while routing, so whichever
  sibling ran first decided what the rest saw. Matching now follows the
  server and the shared slice is left alone.

## [0.7.1] - 2026-08-08

### Added
- **`WithAuthToken`** — a bearer token sent once per connection, right after
  Hello, and again on every reconnect. Falls back to `ARBITRO_TOKEN` so
  authentication can be enabled without a code change. Unset sends no `Auth`
  frame at all, which is what a broker with auth disabled expects.

  Authentication happens **once**, at connect. Nothing on the delivery path
  re-checks it — the TCP connection is the security boundary, so once the peer
  is established every later frame is from the same peer. The hot path is
  untouched. Rotating a credential means reconnecting.

  The token rides inside `Dial`, which the reconnect supervisor also calls, so a
  reconnect cannot silently drop it.

  A wrong token is terminal: `superviseConnection` checks `AuthRejected()`
  before the reconnect branch and marks the client dead instead of redialing
  with a credential that will never work. Requires `arbitro-server >= 0.7.1`
  when the broker has auth disabled — older brokers drop a connection that
  sends an unsolicited `Auth` frame.

## [0.7.0] - 2026-08-08

### Breaking
- **Wire error codes corrected.** The `ErrCode*` constants were a generation
  behind the protocol — `ErrCodeStreamNotFound` was `0x0010` where the broker
  sends `0x0201`, `ErrCodeIdempotencyDuplicate` was `0x0015` against `0x0206`,
  and so on across the table. Nothing crashed: `IsNotFound`, `IsAlreadyExists`
  and `IsDuplicate` compared against numbers the broker stopped emitting and
  answered `false` forever, so a missing stream read as an unrecognised failure
  and a duplicate publish was never detected as one. All values now match
  `arbitro-proto`'s `ErrorCode`, and a test pins the numbers so future drift
  fails loudly instead of silently.

  If you compare `ErrCode*` constants, no change is needed — they are correct
  now. If you hardcoded the numeric values, they must be updated.
- **Six error constants removed**: `ErrCodeStreamFilterOverlap`,
  `ErrCodeSubjectNotFound`, `ErrCodeConsumerFilterOverlap`,
  `ErrCodeInvalidSequence`, `ErrCodeMaxInflightReached`, `ErrCodeAckTimeout`.
  The broker deleted these codes and never sends them; keeping them would leave
  comparisons that can only ever be false.
- **Client-side codes moved out of the wire range.** `ErrCodeTimeout` and
  `ErrCodeInvalidConfig` are now `0xFF01`/`0xFF02` (were `0x00FF`/`0x00FE`) so
  they cannot collide with a future broker code.

### Fixed
- **`PauseConsumer` and `ResumeConsumer` never worked.** Both sent
  `{stream_id, name}`; the wire declares `{consumer_id}`. The broker answers a
  body it cannot deserialize with `InternalError`, so every pause and resume
  failed. They now resolve the consumer ID first.
- **Stopping a cron never worked.** `DeleteCron` sent a JSON body where the
  wire wants the raw name bytes, so the broker looked up the JSON verbatim as a
  cron name, missed, and returned `InternalError`.
- **`StreamExists` returned an error for a stream that does not exist**
  instead of `false`. "No such stream" is the answer to the question, not a
  failure to answer it — matching `stream_exists` in the Rust client.
- **`DeleteMessage` swallowed broker errors** into `(false, nil)`. "Nothing to
  delete" and "the delete never ran" are different answers, and reporting the
  second as the first leaves the message deliverable while the caller believes
  it is gone. Only `StreamNotFound` maps to `false` now.
- **Workflow: a step whose retry could not be queued was acked anyway.**
  `handleStepError` re-published the task with `attempt+1` and then discarded
  the publish error. The republish *is* the retry, so a failed publish silently
  dropped the step — the workflow stopped at a failed step and reported
  nothing. A failed republish now nacks, falling back to redelivery.
- The error predicates now use `errors.As`, so a `%w`-wrapped broker error is
  still classified correctly.

### Added
- **JSON helpers on `StepContext`** — `JSON`, `JSONOrDefault`, `JSONMerge`,
  `JSONReplace`. The workflow context is opaque bytes, so every step carrying
  JSON was Unmarshal/Marshal boilerplate around one line of work. `JSONMerge`
  and `JSONReplace` return `([]byte, error)` to hand straight back from a step:
  `return step.JSONMerge(...)`. Merge is shallow by design — a deep merge has
  to guess whether arrays replace or concatenate, and guessing wrong is silent.
  Uses `encoding/json`; no new dependency. At parity with the Rust client's
  `StepContext` helpers.
- **`WithAckStoreDir(dir)`** — the ack-store WAL's storage location is now part
  of the normal option surface. `""` selects the platform default:
  `$ARBITRO_ACKSTORE_DIR`, else `$XDG_STATE_HOME/arbitro/ackstore` (Linux/BSD),
  `~/Library/Application Support/arbitro/ackstore` (macOS), or
  `%LOCALAPPDATA%\arbitro\ackstore` (Windows). Never the cwd, never a temp dir
  — both silently defeat restart survival, so an unresolvable default is a hard
  error instead.
- **`DefaultAckStoreDir()`** — report the resolved path without opening
  anything; log it at startup.
- **Single-writer directory lock** — `OpenWAL` takes an OS advisory lock
  (`flock` on unix, exclusive share-mode open on Windows) on
  `<dir>/ackstore.lock`. A second client on the same directory now fails with
  `ErrAckStoreLocked` instead of interleaving frames into one log, which after
  a restart misattributed records between slots and could skip real work. The
  kernel releases the lock on process exit, so a crash never wedges the store.
- **`WAL.Dir()`** — the directory the store actually resolved to.
- **`ErrAckStoreLocked` / `ErrNoDefaultAckStoreDir`** — matchable with
  `errors.Is` on the error returned by `Connect`.

### Changed
- **`ListConsumers` documents that it returns IDs only.** The reply is a fixed
  13-byte binary entry (`consumer_id`, `stream_id`, `queue_id`, `paused`) with
  no name field, so `ConsumerInfo.Name` and `.Filter` come back empty. Match on
  `ConsumerID`, or use `ConsumerInfo(stream, name)` when the name matters.
  Behaviour is unchanged — this was previously undocumented, and a name match
  here silently never succeeded.
- `ackstore.Config.Dir` may now be empty (resolves the default) instead of
  erroring with "Config.Dir required".
- An unusable store directory (a regular file, a path under a file, no write
  permission) now reports the path and the specific problem instead of an
  opaque `*PathError`.
- `Connect` validates the ack-store configuration **before** dialling, and
  closes an already-opened store when the dial fails — previously a transient
  network error leaked the WAL's file handle (and now its directory lock) for
  the life of the process, so a retry loop would have hit `ErrAckStoreLocked`.

### Unchanged
- On-disk WAL format and store semantics. This is configuration only.
- Default dedup is still the in-memory store; no files appear unless a durable
  store is explicitly requested.

## [0.6.2] - 2026-07-18

Reliability and parity release. Brings the Go client's ack-reliability, cron,
heartbeat/reconnect, and request/reply behaviour to parity with the Rust
reference client. Pairs with `arbitro-server >= 0.6.2` (uses the `AckState`
frames `0x0A01`–`0x0A04`).

### Added
- **Ack reliability hot tier** — pending state, wire frames `0x0A0x`, and
  `seen` dedup.
- **`Client.Request`** — correlated request/reply (Wave4b fix) plus
  `publish_with_headers`.
- **Heartbeat + reconnect supervisor** — dead-connection detection, supervisor
  loop, resubscribe, and cron replay on reconnect.
- **Cron end-to-end** — wire bodies, dispatch, and timeout enforcement.
- **`ConsumerExists` / `UpsertConsumer`** and a **`PublishWait`** name-alias for
  the Rust `publish_wait` rename.
- **Stats + metrics, TLS, consumer validation.**
- `List*` implementations, `DeleteConsumer` body, `msgId` propagation, batch
  chunking, and `Hello` padding.

### Fixed
- **`G05`** — flipped `AckPolicy` / `DeliverPolicy` constants so the wire values
  now match `arbitro-proto` in the broker.

### Docs
- Documented the ack-reliability cold-tier out-of-scope boundary.

[Unreleased]: https://github.com/arbitro-io/arbitro-go/compare/v0.7.1...HEAD
[0.7.1]: https://github.com/arbitro-io/arbitro-go/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/arbitro-io/arbitro-go/compare/v0.6.2...v0.7.0
[0.6.2]: https://github.com/arbitro-io/arbitro-go/compare/v0.6.1...v0.6.2
