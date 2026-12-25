# Detailed guidance — flink-connector-gcp-pubsub

Module-scoped guidance, read when working in this module. Repository-wide rules
(build, workflow, version policy, licensing, package layout) stay in the root `AGENTS.md`.
This file holds the rules a session must follow; each decision's record — context, evidence,
declined alternatives — is the named ADR under `docs/adr/` or the docs page.

## Provenance

- The module began as an adaptation of `GoogleCloudPlatform/pubsub` `flink-connector/` (issues #17
  and #31); the Apache connector is only a design reference (table-factory plumbing, emulator
  harness). All packages are normalized to `io.github.flink.gcp.connector.pubsub.*`.
- Parts of it have since been rewritten. **Nine files still carry `Copyright 2023 Google LLC` and
  must keep it** — `StreamingPullSubscriber` (formerly `PubSubNotifyingPullSubscriber`) was
  re-measured after the #755 rewrite split its teardown out, and its two residues survive the
  split, so its deferral is resolved as kept. Four files were retired on an audit against upstream
  (`docs/adr/0123`), which also states the rule and its bias: a notice goes only when nothing
  upstream-specific survives, never because a lot has changed, and where the audit leaves room for
  judgement the notice stays. Keep the README's provenance section and `NOTICE` accurate on any
  further adaptation, and re-measure rather than assume when a rewrite touches one of the nine.

## Sink (`docs/adr/0004`–`0008`, `0052`)

- Publisher-based flush-on-checkpoint stateless writer; `AsyncSinkBase` was rejected — do not
  re-propose it (`docs/adr/0004`).
- The writer owns **both** in-flight caps (`maxInFlightMessages`, `maxInFlightBytes`); the SDK
  `flowControl*` knobs are removed, not deprecated, and must not come back (`docs/adr/0004`).
- The three drains (`InFlightTracker.drainToEmpty()`, named apart from `awaitCapacity()`) must
  keep meaning
  "empty, and `checkAsyncError`". Admission is "below the cap", never "does this message fit" —
  a fits-predicate hangs the task. A repair republishes its parked batch exempt from both caps.
- **The sink's two mailbox waits (`InFlightTracker.awaitCapacity`, `drainToEmpty`) are bounded on
  *progress*,
  never on the call** (#333; `docs/adr/0052`): `publishProgressTimeout` restarts on every
  completion, progress is stamped on the SDK thread (the tracker's one `volatile` field), the
  budget is read only after `tryYield()` comes back empty, and the loop reads
  `Thread.interrupted()` itself. Blocking at the in-flight cap flushes the SDK's batcher once,
  or its `batchDelayThreshold` would sit inside the budget. A stalled wait WARNs at a tenth of the
  budget — the answer to the default racing Flink's checkpoint timeout, chosen over ADR-0009's
  smaller default, which with ordering would turn a short outage into a restart loop. It bounds a
  stalled publisher, not a checkpoint's total spend.
- **Per-key order is restored by sorting the parked batch on a publish sequence, never by
  observation order** — anything derived from mail order is a race (#78; `docs/adr/0004`).
- **Exactly two failures are routed**: a record the serializer rejects, and a publish rejected
  `INVALID_ARGUMENT`. Outage-shaped and configuration-shaped failures are never routed
  (`docs/adr/0005`). A serializer `null` is a skip, not a failure (`docs/adr/0001`); the check
  sits ahead of `stateFor(...)`.
- Ordering beside a dropping policy is allowed; parking a cascade never depends on the create
  disposition, the repair's topic creation is gated by `DestinationState.topicMissing` alone,
  and a dropped key's resume happens in the repair, never in `routeFailedMessage`
  (`docs/adr/0006`).
- A non-solo `INVALID_ARGUMENT` is parked and confirmed by the isolation pass; only a message
  rejected solo reaches the handler, and a batched report is not counted by the error metrics
  (`docs/adr/0008`, which also carries `maxConsecutiveRejections`, the #361 bound on a dropping
  policy's pass: consecutive solo-confirmed rejections, reset by any successful publish, never
  serializer rejections, and never the recovery budget — that one caps a repair's unproductive
  attempts).
- The publisher teardown is two-phase on a daemon thread with a real bound; the deadline runs
  from `start()`; `awaitTermination` runs on the teardown thread; `retryTotalTimeout`/
  `retryMaxAttempts` are rejected beside `enableMessageOrdering(true)` (`docs/adr/0007`).
  `publisherShutdownsAbandoned` counts the **sink's** closes that overran their budget, reading the
  module-root `PubSubShutdownResidue` adder — the base class holds no count; the dead-letter
  queue's own closes are a second adder under a second name (#329, below).
- The `retry*` knobs overlay the SDK publisher's defaults, which `DefaultPublisherFactory` mirrors
  (a drift test pins the mirror). Each maximum is checked against its initial value, set or the
  mirror's, by `DefaultPublisherFactory.checkRetryPairs`, which `PubSubSinkBuilder.build()` and
  `PublisherOptionsMapper` both call before submission, each with its own names (#1570;
  `docs/adr/0068`). Do not leave a pair to gax: its refusal names no option and fires on the
  TaskManager. The publisher's own minimums (`MIN_TOTAL_TIMEOUT` 10 s, `MIN_RPC_TIMEOUT` 10 ms,
  enforced by `Publisher.Builder.setRetrySettings`) are the floors of `retryTotalTimeout`,
  `retryInitialRpcTimeout` and `retryMaxRpcTimeout`, mirrored in `PubSubPublisherOptions` and
  pinned by a drift test; a test of the retry settings must go through `configure` onto a real
  `Publisher.Builder`, since gax alone does not see them.
- **A table-layer check that fires inside `createDynamicTable{Source,Sink}` is wrapped by
  `FactoryUtil`. A single value the builder rejects is renamed to its option key through the
  shared `base.table.OptionSetters`** (`docs/adr/0133`); the restate-in-DDL-keys judgment remains
  only for cross-field checks (`docs/adr/0007`, refined by `docs/adr/0133`). Never assert on an
  option key through the wrapper's own message in a factory test.

## Dead-letter queue (`docs/adr/0009`)

- `PubSubDeadLetterQueue` lives in the top-level `pubsub.deadletter` package, uses the SDK
  `Publisher` directly, and never auto-creates its topic. The envelope's `dlq-error` truncates
  on a character boundary; the cause chain stays out of the envelope.
- Both its budgets (`shutdownTimeout`, `flushTimeout`) are wait-side, one deadline per wait —
  never one per future — and both reject a `Duration` too large for `toNanos()`. Expiry throws;
  futures are not cancelled. Its knobs are documented once, as a
  `## PubSubDeadLetterQueue.builder()` section of `reference/pubsub.md`, with the other three
  reference pages linking to it; the datastream pages' dead-lettering prose keeps what they are
  *for*. `check-option-docs` reaches the class only because `option-docs.toml` names its file in
  pubsub's `sources` — nothing about the file matches `SOURCE_GLOBS` (#328).
- Its optional service-account key path is independent of the host connector's credentials.
  The queue loads the service-account-only credential in `open()`, so the path, rather than parsed
  credentials, crosses the job graph and every eligible TaskManager must mount it.
  An absent path leaves ADC in effect; emulator mode remains plaintext and credential-free and is
  rejected beside the key path (#546).
- **Its five metrics register on the *host* sink writer's group** (#329, #405) — the only group
  `FailureHandlerContext` carries — so a BigQuery job reports them beside BigQuery's own, which is
  why every one of the names carries `deadLetter`. They are `PubSubMetricNames`', by the argument
  that already puts the options on `reference/pubsub.md`. Three rules not to re-derive:
  `deadLettersPublished` counts **confirmations**, never hand-offs — the hand-off count is already
  `numRecordsSendErrors`, which every writer here increments immediately before calling the
  handler, so the premise #329 was filed on ("leaves that accounting entirely") is false;
  `deadLetterFlushMillis` is written in a `finally`, so the expiry is not the case it skips, and is
  `volatile` because a `long` is read from the reporter thread — with an empty `flush()` recording
  nothing, and `longestDeadLetterFlushMillis` beside it (#405) because waits happen faster than
  scrapes, once per *element* under `WRITE_THROUGH`; and the queue's abandoned teardowns
  count into a **second** `PubSubShutdownResidue` adder, since one name on the host's group would
  collide with the sink's and Flink drops the later registration.

## gRPC event-loop group (`docs/adr/0208`, #2263)

- Every client runs on base's `GrpcEventLoops` group. `Publisher` and `Subscriber` are not gax
  `BackgroundResource`s, so they take a `PubSubTransports.Transport` (a channel provider plus the
  lease or emulator-channel holder) and their owner closes it after the client: the sink adapter
  through `BoundedShutdown`'s release slot, the dead-letter queue as the next `close()` entry,
  `StreamingPullSubscriber` after its bounded termination wait and after a failed start.
  `SubscriberFactory.create` returns a `SubscriberClient` for that reason, the source's counterpart
  of the sink's `TopicPublisher`: `DefaultSubscriberFactory.SubscriberAdapter` holds the SDK client
  and its transport, and its `close()` releases only the transport.
- The production providers restate the SDK builders' private defaults
  (`PubSubTransports.publisherDefaults()`/`subscriberDefaults()`); `PubSubTransportsTest` is the
  drift guard. Never set a provider on a `Publisher`/`Subscriber` builder without one of them.
- Emulator arms are caller-owned channels with the API's channel settings, never an
  instantiating provider pointed at the emulator (`dns:///` and client-certificate failures,
  `docs/adr/0208`).
- **A production endpoint is a `ClientEndpoint`, never a second nullable beside the emulator's**
  (`docs/adr/0213`, #2447). Every client constructor below the builders takes the one value;
  `PubSubTransports` sets a service endpoint on the production provider built from the mirrors,
  so the mirrors and the lease stay, and the admins set it on their settings. The dead-letter
  queue has its own `endpoint` and never follows the host's. The Java client reads no
  `PUBSUB_EMULATOR_HOST`, so there is nothing in the environment to refuse; re-check on a BOM bump
  before assuming so.
- The topic and subscription admins open a client per call. `PubSubSubscriptionAdmin` runs on the
  JobManager, so its calls go through base's `PerCallClientRunner` (#2312): `ApiFuture`s awaited
  interruptibly, and a `close()` that cancels the call in flight; keep every new admin call on that
  path (`call(...)`), not on the client's synchronous method. A client that fails to close with an
  exception after a successful call is logged, not reported as the call's failure (a seek wrongly
  reported failed is re-run on restart and discards more messages).
- `PubSubSplitEnumerator.close()` logs a failure to close the subscription admin at WARN, an
  `Error` included, before it throws it: `SourceCoordinator.close()` closes an enumerator through
  `IOUtils.closeQuietly`, which drops what `close()` throws (`docs/adr/0208`, #2370). The admin
  logs an ordinary close failure itself, so the enumerator's line matters for an `Error`; keep it.
- A startup check failure the enumerator closed before reporting goes through base's
  `AsyncStartupFailureReporter` (#2369): WARN from `close()` if the check failed while the
  enumerator was open, INFO where it fails after the close, whose close of the admin may have
  caused it. A deterministic rejection that lands after the close is logged at INFO too, and the
  next start rejects it again.

## OpenTelemetry tracing (`docs/adr/0214`, #2013, #2460)

- Tracing is the client library's: the factories set both `setOpenTelemetry` and
  `setEnableOpenTelemetryTracing(true)` in `newBuilder`, and set neither when the instance is
  `null`. Never add connector-made spans or touch `googclient_` attributes; the record declines
  carrying context through the job.
- Resolve the base `OpenTelemetrySupplier` through `PubSubTracing.TRACING.resolve` once per writer
  or reader, in `createWriter`/`createReader`, and hand the instance to the factory; never per
  client and never on the client side, where `GlobalOpenTelemetry.get()` would pin the no-op
  global. The connector never closes the instance.
- The checks are base's `ClientTracing` (#2452), configured once in `PubSubTracing.TRACING`; keep
  no tracing check of the connector's own. The relocation check builds its prefix from the module
  word `pubsub` at run time. A literal naming `io.opentelemetry` is rewritten by the shade plugin
  and compares equal inside the jar; only `PubSubSqlConnectorSmokeITCase`, run in the
  `integration-tests` execution after packaging, can show the jar case.
- `PubSubDeadLetterQueue` has its own `enableOpenTelemetryTracing` switch, checked in `build()` and
  resolved in `open()` before the transport; it never follows the host's setting, because the host
  may be a connector with no tracing switch.
- `PubSubTopicAdmin` takes the writer's resolved instance and installs gax's
  `OpenTelemetryTracingFactory` through the `@BetaApi` `setTracerFactory` on both arms. gax falls
  back to a no-op tracer without a word when the stub settings declare no library metadata;
  `PubSubTracingSupplierITCase` holds the `CreateTopic` span, so rerun it on a BOM bump.
- `PubSubSubscriptionAdmin` runs on the JobManager and stays untraced: resolving there would fail
  a TaskManager-only agent deployment, and skipping would be the silent no-op the record refuses.

## Metrics (`docs/adr/0010`; conventions in the base module's detailed guidance)

- Plain counters — every sink increment is on the task thread. `numRecordsSend` is counted
  inside `publishTo` under `firstAttempt`; `parkedMessages` is a plain field zeroed in
  `close()`; cascade cancellations are never counted; per-destination handles resolve once per
  `DestinationState`.

## Source (`docs/adr/0011`, `0012`, `0066`)

- **The reader checkpoints no consuming split** — the enumerator owns assignment and recomputes
  the plan on every start (`docs/adr/0011`). The only split a snapshot may hold is a
  restore-deduplication ledger chunk, which consumes nothing (`docs/adr/0198`).
- **Restore deduplication (`docs/adr/0198`) records message ids, never acknowledgement ids** —
  the streaming-pull `Subscriber` exposes none, and `stop()` nacks every lease. The ledger is
  `AckTracker.checkpointedMessageIds()` after `addCheckpoint`: bound and unacknowledged only,
  never a received-but-unprocessed message, which would be loss; a message `DROP` discarded is
  processed and is included (#2383). Message ids are opaque strings;
  never assume digits: `DecimalMessageIds` packs digit-only ids of up to 17 characters as an
  optimization, and every path keeps a string fallback for any other id. A restored chunk's split output is released on the next `pollNext`, or it
  pins the watermark; every reader reports `LedgerUploadedEvent` even with nothing restored; the
  enumerator forwards chunks before `assignSplits` on the same gateway and only while its restore
  wait is open. That wait opens on a restored enumerator and on every `addSplitsBack`, because a
  region failover restores subtask state without recreating the enumerator; its timeout counts
  from the first registration. Forwarded chunks are kept until a checkpoint completes outside a
  wait, for a subtask that resets alone before then; the reader takes each restored chunk's
  payload out of the split, because `SourceOperator` retains restored splits for the execution.
  Forwarding goes through `LedgerForwarder` (#2507): batches of up to 1 MiB, the next one only
  after the reader's `LedgerBatchProcessedEvent`, at most 1,024 chunks a batch (each chunk's
  envelope is about 1 KiB at Pub/Sub's longest names, and the enumerator's chunks share no
  strings), at most `restoreDeduplicationMaxBatchesInFlight` (default 32) in flight across a
  source's readers, keyed by reader, not by TaskManager location
  (a location is a host, so TaskManagers sharing one would be served one reader at a time). The
  per-reader and summary log lines report queue wait, transfer time and the longest batch
  answer; read them before changing the window. The readers of one subscription that one
  wait releases share one unmodifiable chunk list; a copy per reader is readers × chunks
  references. Never
  send readers their ledgers in one burst: under `NONE` the forwarded volume is ledger × readers,
  it shares the RPC connections with the heartbeats, and a restore that loses them restores the
  same ledger again. A reader answers every batch, unreadable chunks included. There is no
  forwarding timeout: a lost batch or answer fails the subtask, a dead TaskManager is failed by its
  heartbeat; a global recovery recreates the enumerator, and a regional one cancels the transfer
  through `addSplitsBack`. Do not route restored chunks through `SupportsSplitReassignmentOnRecovery`: one
  registration event would carry a reader's whole ledger, and a failed send restarts into the same
  state. The restored ledger is never written into later checkpoints. With the setting off the
  reader snapshot stays empty, which is what keeps checkpoint bytes unchanged.
- The subscriber shutdown mode is not exposed (`NACK_IMMEDIATELY` fixed); the
  running-without-checkpointing guard is `MissingCheckpointDetector`, evaluated from
  `PubSubSplitReader.fetch()`, never the record path; its budget starts at first split
  assignment and retires at the first barrier (`docs/adr/0011`).
- Two subscriber surfaces the reader rides are `@BetaApi` in the pinned client:
  `AckReplyConsumerWithResponse` (the exactly-once-delivery preview the ack path is built on)
  and `Subscriber.Builder.setSubscriberShutdownSettings` (the settings type itself is
  unannotated). Both are internal calls, tier-irrelevant under `docs/adr/0141`; reread them on a
  BOM bump.
- Teardown rules (`docs/adr/0012`): shutdowns and closes go in **one `Closers.closeAll` list**
  (#297/#350 — never a loop then a call, at every level); the budget's clock starts once
  `shutdown()` has asked the client to stop and is never restarted, so `awaitTerminated()` waits
  only for the remainder and stuck clients share one budget (#2302); `awaitTerminated()` absorbs
  the client's re-report and discriminates by `permanentErrorReported`, a flag set where the failure
  is **handed to a caller** — never replace it with a pre-shutdown snapshot; a paused split is
  still watched via `checkFailure()` from `fetch()` (#348); the failed-start release's stop is kept
  although mostly a no-op (#349), and the release first returns, in `shutdown()`'s order, what the
  client admitted before its start failed (#2307); `BoundedShutdown` is deliberately not adopted
  here.
- **Two of the teardown's four outcomes are counted, and the other two never will be by symmetry**
  (#358, `docs/adr/0012`): an expired wait is `subscriberShutdownsAbandoned` — the sink's spelling,
  because it is the sink's meaning — and a failure the teardown was the only report of is
  `subscriberFailuresUnreported`, named for that property because the same branch also catches a
  streaming failure that landed after the reader's last pull. The re-report and the failed-start
  release stay log-only: each accompanies a louder report of the same incident, which is the
  argument to engage before adding a third counter. Both counts are `PubSubShutdownResidue` adders
  read through `ResidueCounter`, registered by `PubSubSourceReaderMetrics` and
  incremented by nothing there — so **the reader's group reports a class-loader total, not this
  subtask's**, and a park's close increments them like any other teardown.
- **A paused split's buffer is bounded by parking its subscriber** (`docs/adr/0066`): past
  `pausedSplitBufferMaxMessages`/`MaxBytes` — either one, each defaulting to **twice** the
  flow-control limit it shadows (one lease-expiry wave is worth a whole window, and a bound at the
  limit itself parks healthy splits — `docs/adr/0066` lists the three ways) — `fetch()` stops that
  split's client and `pauseOrResumeSplits` opens a fresh one on resume. Three orderings are
  load-bearing and none is obvious: the failure check runs **before** the park (a park closes, and
  `close()` absorbs the failure); every split parked in one fetch goes through **one
  `Closers.closeAll` list, every shutdown before any close** (#297's shape — parking one at a time
  costs `splits × shutdownTimeout` serially, and alignment pauses splits as a group), with each
  `checkFailure` heading its own entries; and
  `pauseOrResumeSplits` **ends by raising the data-available signal
  (`DataAvailabilitySignal.raise()`)**, or a split paused while already over its bound leaves the
  next fetch waiting forever, with every guard sitting after that wait. The SDK
  defaults are read live from `Subscriber.Builder.getDefaultFlowControlSettings()` — never
  mirrored, unlike `maxAckExtensionPeriod`'s, whose SDK constant is package-private. What this
  costs is that #348 does not hold while a split is parked.
- **A reader-wide callback budget now covers the complete-stall gap** (#1138, refinement of
  `docs/adr/0066`).
  One `SubscriberBufferBudget` is shared by every split subscriber in the reader and admits a
  delivery only when both the aggregate message and serialized-byte totals remain at or below
  `subscriberBufferMaxMessages` / `subscriberBufferMaxBytes`.
  **Left unset, both are twice the effective flow-control limits per registered or starting
  subscriber** (#2020) — raised to an explicit paused-split bound where that is larger, and in
  bytes never below twice the largest message received, since the client admits one message
  larger than its byte limit. `SubscriberBufferLimits` resolves them; the paused-split default is
  the twice-flow-control lapse bound alone. The getters return the configured baseline, not the
  run-time widened cap. Never reintroduce a fixed default — any value below one flow-control window is crossed by
  ordinary backpressure and becomes a restart loop over the backlog. An explicit budget is not
  scaled; `build()` rejects one below twice the effective flow-control limit, the table mapper runs the same check
  under the DDL keys first, and a reader whose subscribers outgrow an explicit budget warns once.
  The `@Public` getters keep `long` and return the one-subscriber value when unset; equality
  compares the configured fields.
  The crossing delivery is NACKed before `AckTracker` or the deque sees it, and every subscriber is
  asked to stop asynchronously.
  If every assigned split is alignment-paused, the fetcher completes the existing park lifecycle;
  otherwise the callback sends `SubscriberBufferLimitExceededEvent` to the coordinator and the
  enumerator throws so `SourceCoordinator` fails the job without `pollNext()` or `fetch()`.
  Do not replace that event with a fetcher failure: a complete downstream stall polls neither.
- **Subscriber and fetcher retention are deliberately separate.**
  `bufferedMessages` / `bufferedBytes` sum the exact deques governed by the hard budget.
  `fetcherBufferedMessages` / `fetcherBufferedBytes` count records already pulled into Flink's
  element queue, current fetch and blocked batch until `SourceReaderBase` takes or recycles them.
  Their count envelope remains `(source.reader.element.queue.capacity + 2) × maxRecordsPerFetch ×
  assigned splits`, measured at 3999 under the defaults; the connector cannot impose a byte cap on
  Flink-owned queues.
- **The old backpressure evidence still explains why the callback is the boundary.**
  A slow downstream frees one element-queue slot and therefore one more `fetch()`, but a complete
  stall freezes that loop while acknowledgement expiry and real-service redelivery keep callback
  delivery live.
  The emulator never redelivers expired messages, so real Pub/Sub is the authority for the stop's
  redelivery, ordering and dead-letter-attempt behavior.
  `PubSubBackpressuredSplitBufferRealGcpITCase` is the gated probe for that behavior; its successful
  2026-08-29 run makes the #1138 path service-verified, as recorded in ADR-0066.
- The real-GCP gated suite (#82) is the **only** coverage of ordered dispatch, dead-letter
  forwarding, ordered seek, create-option persistence, nack-redelivery promptness and the
  permission-denied message texts. Gating annotations go on every concrete class, never the
  abstract base (`docs/adr/0011`).
- The emulator never answers the keepalive ping — idle streams cycle ~every 20 s and the log
  line is routine, not a fault (`docs/adr/0013`).

## Table API / SQL (`docs/adr/0014`; no-restated-default repo-wide since `docs/adr/0139`)

- The `table` layer maps onto the DataStream builders, never re-implements: one `ConfigOption`
  per setter, applied through `OptionSetters` (`docs/adr/0133`), no default restated, enums carry their DDL
  spelling in `toString()`, and the reflective completeness test holds the two sets equal.
  "No default restated" covers the *description* as well as `defaultValue()`, and covers a
  derived default too — `reference/pubsub.md` carries the derivation and the resolved value.
  `PubSubConnectorOptionsTest` checks the `ConfigOption` half directly and guards the description
  half through `OptionDescriptionAssertions`; that shared utility owns the phrases for all five
  connectors (`docs/adr/0139`), and a new observed form extends its list once. A failure there is
  the rule speaking (#866). Correct the description, not the test.
- No `properties.*` passthrough; metadata is not forwarded to formats;
  `applyReadableMetadata` is guarded on the format *declaring* metadata. When writable
  `ordering-key` metadata is selected, the table sink inserts keyed routing before the writer;
  non-empty keys are stable, null and empty keys are spread, and parallelism one skips the
  exchange (#143). This is not bucketing: `sink.parallelism` is the writer count and no bucket
  count is exposed.
- Preserve both `DataStreamSinkProvider` and `SinkV2Provider` on the ordering-key provider:
  Flink 2.3/2.4 use the latter for lineage; all supported planners use the former for routing.
  Carry the catalog identity through Table copies/equality into the runtime's `LineageMetadata`
  and retain every subscription in the shared facet. Keep subscription/topic identity construction
  in the connector.
  Read ADR-0014 and ADR-0160 before changing these paths. `PubSubDynamicSinkTest` checks routing
  on both majors; `PubSubLineageGraphTest` checks native metadata and planner routing on Flink 2.x.
- The two directions spell resource creation differently on purpose (sink: disposition gate +
  `sink.auto-create.*` settings; source: presence of `scan.auto-create.*` settings is the
  authorization), and **the source never creates a topic**. The `expirationTtl`/`neverExpire`
  pair is rejected only in the table layer — the builder is last-writer-wins by design.
- `scan.auto-create.topics` maps every configured subscription to its own pre-existing topic.
  Its key set must equal `subscription`; the remaining `scan.auto-create.*` settings are shared
  across the per-subscription creation objects, and an absent map requires all subscriptions to
  exist.
- **Watermark push-down is a class the option selects, never a flag** (`docs/adr/0207`). The
  planner pushes into any source implementing `SupportsWatermarkPushDown`, so only
  `scan.watermark-push-down.enabled` returns `PubSubWatermarkPushDownSource`. It keeps the
  `SourceProvider` until `applyWatermark` runs, then returns the `fromSource` stream itself from a
  `DataStreamScanProvider` with `generateUid("source")`. `applyWatermark` refuses a positive idle
  timeout resolved with the planner's precedence (table value of zero or more, else
  `table.exec.source.idle-timeout`), reading the session value from the live session
  configuration at that moment, never from a value captured in the factory: a `sqlQuery` table is
  optimized after later session changes. Source idleness is FLINK-40234's path. The lineage loss on
  Flink 2.x is accepted and pinned by `PubSubLineageGraphTest`; do not build a virtual-transformation
  workaround. #2223 tracks contributing FLINK-19722; #2232 tracks FLINK-39219, whose open
  pull request would restore the dataset with no change here and fail that test.

## SQL uber-jar (`docs/adr/0015` — the record every later `flink-sql-connector-gcp-*` inherits)

- Bundled implementation classes are relocated; ADR-0160 exempts only the two shared lineage
  listener values. `grpc-netty-shaded` is relocated too (two `META-INF/native` path
  renames; the shaded prefix must not grow an underscore); `artifactSet` stays `*:*`; never
  declare a Google artifact at `test` scope in a SQL module; invoke the licence goal through a
  phase, never bare. Read `docs/adr/0015` before changing any SQL module's pom or adding a
  third module; what is specific to a tree belongs beside that connector (the BigQuery jar's
  record is in its module).
- **A SQL module's pom carries its `<relocations>`, its surefire `integration-tests` override
  and its dependencies — nothing else.** The shade `artifactSet`, `filters` and
  `transformers`, both `maven-dependency-plugin` executions and the licence execution are in the
  root pom's `pluginManagement`, so a bundle-shape change reaches both jars at once; a module
  declares each plugin to switch it on, empty but for the shade one's relocations. That list is
  the part that must not be shared — a pattern wider than a module's own tree rewrites references
  nothing can then supply, and a union of the two lists is measured to do exactly that
  (`docs/adr/0015`). The shade plugin is configured at three levels once you count
  `flink-connector-parent`, so verify any change to that block by comparing entry names and CRCs
  of both built uber-jars against the previous build, and accept only a zero delta.
- NOTICE prose is hand-written in `NOTICE.template`; everything mechanical is generated
  (`just update-notice` / `check-notice`) and licence texts are sha256-pinned in
  `scripts/config/licence-sources.toml` — curation follows the ladder in
  `.agents/skills/curate-licence-source/`, and there is no rung 4.
