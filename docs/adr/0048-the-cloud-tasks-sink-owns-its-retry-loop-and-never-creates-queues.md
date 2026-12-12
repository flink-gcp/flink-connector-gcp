<!--
Copyright 2026 The flink-gcp authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ADR-0048: The Cloud Tasks sink owns its retry loop and never creates queues

- Status: Accepted
- Date: 2026-07-25 ([#23] design, [#24] implementation via PR
  [#107](https://github.com/flink-gcp/flink-connector-gcp/pull/107)); revised 2026-08-12
  ([#545]), 2026-08-13 ([#608], [#628]) and 2026-08-14 ([#632]); the batching bullet's premise
  updated 2026-08-22 ([#937], see ADR-0129); retention interpretation clarified 2026-09-06
  ([#1239], see ADR-0104 and ADR-0154); scoped to the default delivery mode 2026-09-06 ([#1240],
  see ADR-0158); `INTERNAL` made transient 2026-10-16 ([#1794]); `CANCELLED` made transient
  2026-10-17 ([#1796]); the retry-config clause scoped to the queue's default 2026-12-12 ([#1996],
  see ADR-0218)
- Issues: [#23], [#24], [#25], [#545], [#608], [#628], [#632], [#937], [#1239], [#1240], [#1794],
  [#1796], [#1996]
- Modules: cloudtasks
- Current behavior: `docs/content/docs/connectors/datastream/cloudtasks.md`

## Decision

- Cloud Tasks is an HTTP dispatch queue whose **pacing lives on the queue**
  (`maxDispatchesPerSecond`, `maxConcurrentDispatches`, the default retry config, which a task's
  own `retry_config` may replace per ADR-0218), so the sink has no rate
  knobs and there is **no queue auto-creation** — an auto-created queue would carry default
  limits, discarding the throttling that is the reason to use the service. A deleted queue name
  can be temporarily unavailable for reuse; ADR-0104 explains why this delay is not task-name
  retention across queue generations.
- The serializer supports both request-target arms of the task `oneof`: external HTTP and App
  Engine. HTTP targets need a publicly routable endpoint and choose OIDC or OAuth from what they
  call, so the builder rejects setting both tokens. App Engine targets use a relative URI and
  optional service/version/instance routing within the queue's project; the queue location must
  correspond to the App Engine application's permanent region. Fixed **and** per-record queue
  destinations remain available — unlike Pub/Sub topics and BigQuery tables this costs nothing,
  since one `CloudTasksClient` serves every queue with no per-destination stream.
- **Unnamed tasks by default**; `taskIdExtractor(...)` **on the sink builder, not the
  serializer** (a `Task` has no id field — only the full `name` path, which needs the resolved
  queue) opts into deduplication (`ALREADY_EXISTS` = success), and the sink **hashes the
  extracted key with SHA-256**, because Google documents that sequential ids raise latency *and*
  error rates. The serializer never sets a name, so there is no second path around the hashing.
  The deduplication scope follows Google's published specification: the
  [v2 creation reference](https://docs.cloud.google.com/tasks/docs/reference/rest/v2/projects.locations.queues.tasks/create)
  describes name reuse, and the
  [v2beta3 Queue reference](https://docs.cloud.google.com/tasks/docs/reference/rest/v2beta3/projects.locations.queues)
  defines configured `tombstoneTtl` retention after deletion or execution.
  The sink uses v2 task creation; this field belongs to v2beta3 queue administration and is absent from the v2 Queue resource.
  ADR-0154 records the support boundary; the sink neither administers retention nor enforces a recovery deadline.
- **Retries are the sink's responsibility**: the generated client gives `CreateTask` an empty
  retryable-code set and a 20 s timeout (verified in `CloudTasksStubSettings` 2.94.0, unchanged
  at 2.95.0), as it
  does every mutating method. Retrying is **one sink-owned loop in the writer**, not gax
  `createTaskSettings` retry — gax has a single retryable-code set and schedule per method,
  which cannot express the separate short `NOT_FOUND` budget (a 30-day-idle queue re-activates
  slowly, but a mistyped queue must not burn the full budget per record), and a sink-owned loop
  is testable against a fake client. A failed create is **parked with a due time** and
  re-dispatched unchanged from the next `write()`/`flush()`; parked creates count against
  `maxInFlightTasks` (records the service has not accepted) and are dropped on close (not
  covered by a checkpoint, so the restart replays them).
- **`INTERNAL` is transient** ([#1794], 2026-10-16), beside `UNAVAILABLE`, `DEADLINE_EXCEEDED`
  and `RESOURCE_EXHAUSTED`, on the same main budget and in both delivery modes.
  The deployed Cloud Tasks trials of [#1778] met a single `INTERNAL` from `CreateTask` twice in
  about 360,000 creates, on 2026-10-15 and 2026-10-16, and each failed the staged commit and
  restarted the job from its last checkpoint.
  No generated Cloud Tasks retry policy includes `INTERNAL` (`CloudTasksStubSettings` 2.99.0), and
  [AIP-194](https://google.aip.dev/194) advises against retrying both `INTERNAL` and
  `DEADLINE_EXCEEDED` automatically.
  This loop already retries `DEADLINE_EXCEEDED` because a retried create cannot do worse than the
  delivery guarantee allows: a named create resolves to `OK` or `ALREADY_EXISTS`, and an unnamed
  one may duplicate, which at-least-once accepts.
  The same reasoning covers `INTERNAL`.
  Declined: retrying `INTERNAL` only in the checkpointed-creation mode, where every create is
  named; at-least-once already prefers a duplicate to failing the job, so the eager writer gains
  the same retry.
  A chain carrying `INTERNAL` anywhere is therefore never routed to the failed-task handler, as
  for every transient status (ADR-0049).
- **`CANCELLED` is transient** ([#1796], 2026-10-17) on the same terms as `INTERNAL`: the main
  budget, both delivery modes.
  After [#1794], the [#1778] trials met a single `CANCELLED` from `CreateTask` on 2026-10-17: the
  staged commit failed with `status=CANCELLED` and the job restarted from its last checkpoint.
  The status was not the sink's cancelling its own create.
  gax 2.87.0 completes a future its caller cancelled with a `CancellationException`, which carries
  no status; the eager writer cancels no create, and the committer discards the completion of an
  attempt it cancelled at its own deadline.
  The one `CANCELLED` the sink can cause is at close, where the emulator arm's `shutdownNow()`
  cancels calls still waiting for their channel, and after close nothing dispatches a retry.
  While the sink runs, a `CANCELLED` is the call's: in grpc-java 1.83.0 a unary call reports it,
  for example, when the peer resets the stream with `RST_STREAM` `CANCEL` (which the client
  records as possibly processed by the server) or when the server answers with that status.
  Either may follow a create the service performed, which is the ambiguity a named retry resolves
  and an unnamed retry may duplicate, as for `INTERNAL`.
  The generated Pub/Sub publisher retries `CANCELLED` on `Publish`, a call that may duplicate
  just as an unnamed create does (`PublisherStubSettings` 1.157.0).
  A loopback test pins both halves through the production client factory's emulator arm: a reset
  stream is classified as a transient `CANCELLED`, and a caller's cancel carries no status.
  A chain carrying `CANCELLED` anywhere is therefore never routed to the failed-task handler
  either (ADR-0049).
- One RPC per record with a mailbox-based in-flight cap. When this was decided,
  `BatchCreateTasks` and `BufferTask` were both REST-only and absent from the Java client;
  `google-cloud-tasks` 2.95.0 later exposed `BatchCreateTasks` on v2beta3 and ADR-0129 measured
  and declined it — `BufferTask` remains absent, and no method is configured with gax batching.
  Queue-level `httpTarget.uriOverride` can silently override per-task URLs and, when this was
  decided, **could not be detected through the v2 client at all** (the field did not exist in the
  v2 proto). In `google-cloud-tasks` 2.99.0 the v2 `Queue` has `http_target`; the sink still
  does not check it.
- The external HTTP serializer uses a two-stage immutable API: `httpTarget(url)` returns a
  non-generic body-binding stage, and `withBody(SerializationSchema<T>)` returns the configured
  schema.
  App Engine uses a conventional mutable `AppEngineTargetBuilder`: `withBody(...)` binds `T`,
  optional `with*` methods accumulate settings on the builder, and `build()` snapshots them into
  an immutable `AppEngineTargetSerializationSchema` with no configuration methods.
  HTTP URLs and App Engine relative URIs/routing can be resolved per record.
  HTTP bodies
  are sent only under POST/PUT/PATCH; App Engine bodies only under POST/PUT, matching the distinct
  proto contracts.
- Queue-level `appEngineRoutingOverride` always replaces task-level App Engine routing. Unlike the
  REST-only HTTP target override, this field is visible in the v2 `Queue` proto, but the sink does
  not fetch queue configuration before each write. The documented queue configuration therefore
  remains authoritative.
- App Engine dispatch and queue-level routing have a gated real-service acceptance suite to
  establish their behavior against the service.
  The gated suite creates one isolated queue per case and inspects requests while queues are
  paused before selectively resuming them for dispatch.
  Its manually scaled App Engine fixture is started only around that suite and is stopped and
  verified at zero instances on success, failure or handled interruption.
  The scheduled sweep restores that state after a hard cancellation that cannot run shell cleanup.
- Production uses application-default credentials unless `serviceAccountKeyFile(path)` selects a
  service-account JSON key. Only the path enters the job graph; each writer loads and scopes the
  key when it starts, so every eligible TaskManager must see the same path. Missing, malformed and
  non-service-account credentials fail with one sanitized message that carries no path, key
  material or parser cause. Emulator mode stays plaintext and credential-free, and the builder
  rejects configuring both modes. The loader stays internal to the Cloud Tasks module: its scope
  and failure identify this client family, while a shared public provider surface would admit
  credential forms outside the connector contract.
- At-least-once, stateless writer, flush on checkpoint. These are the properties of the default
  delivery mode. The opt-in checkpointed-creation mode defined by ADR-0158 stages named tasks as
  committables in the committer's checkpoint state and creates them from that committer, where the
  retry loop then runs.

[#23]: https://github.com/flink-gcp/flink-connector-gcp/issues/23
[#24]: https://github.com/flink-gcp/flink-connector-gcp/issues/24
[#25]: https://github.com/flink-gcp/flink-connector-gcp/issues/25
[#545]: https://github.com/flink-gcp/flink-connector-gcp/issues/545
[#608]: https://github.com/flink-gcp/flink-connector-gcp/issues/608
[#628]: https://github.com/flink-gcp/flink-connector-gcp/issues/628
[#632]: https://github.com/flink-gcp/flink-connector-gcp/issues/632
[#937]: https://github.com/flink-gcp/flink-connector-gcp/issues/937
[#1239]: https://github.com/flink-gcp/flink-connector-gcp/issues/1239
[#1240]: https://github.com/flink-gcp/flink-connector-gcp/issues/1240
[#1778]: https://github.com/flink-gcp/flink-connector-gcp/issues/1778
[#1794]: https://github.com/flink-gcp/flink-connector-gcp/issues/1794
[#1796]: https://github.com/flink-gcp/flink-connector-gcp/issues/1796
[#1996]: https://github.com/flink-gcp/flink-connector-gcp/issues/1996
