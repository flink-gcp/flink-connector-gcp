---
title: Flink Cloud Tasks Connector Options
linkTitle: Cloud Tasks
type: docs
weight: 30
---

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

# Cloud Tasks options

Every option the Cloud Tasks sink and App Engine target builder take. What each one is *for* is on the
[Cloud Tasks connector]({{< relref "docs/connectors/datastream/cloudtasks" >}}) page; the three
forms of the Default column are explained
[here]({{< relref "docs/reference" >}}#what-a-default-means).

**There are no rate knobs here.**
`maxDispatchesPerSecond`, `maxConcurrentDispatches` and the default retry policy are *queue* configuration,
applied by whoever creates the queue — the sink writes tasks and the queue decides how fast they
execute. That inversion is the connector's whole reason for existing, and it is set out under
[What this connector is for]({{< relref "docs/connectors/datastream/cloudtasks" >}}#what-this-connector-is-for).
A task may carry its own retry configuration in place of the queue's, which the target serializers
below set.

## `CloudTasksSink.builder()`

| Option | Default | What it does |
|---|---|---|
| `queue` | **required**, unless `destinationResolver` is set | Writes every task to one fixed queue |
| `destinationResolver` | — | Resolves the queue per record. One client serves every queue, so routing allocates no per-queue service-client state |
| `serializer` | **required** | Builds the `Task` — HTTP URL or App Engine relative URI/routing, method, headers, body, schedule, retry configuration, authorization — or returns `null` to skip the record. It must carry no name |
| `taskIdExtractor` | — | Selects the SHA-256 stable-key identity. Without it, at-least-once creates unnamed tasks and exactly-once persists a random identity for each accepted record |
| `deliveryGuarantee` | `AT_LEAST_ONCE` | Selects eager creation or `EXACTLY_ONCE` checkpointed named creation within its documented recovery window; the latter requires a fixed queue and `failJob()` |
| `stagedOptions` | *unset ⇒ default staged settings in `EXACTLY_ONCE`* | The staging and recovery settings below; specifying this object in `AT_LEAST_ONCE` is rejected |
| `writerOptions` | [defaults](#cloudtaskswriteroptions) | The in-flight cap, the transport channel pool and the two retry budgets |
| `failedTaskHandler` | `FailureHandler.failJob()` | What happens to a task that terminally fails — fail, drop, or dead-letter. The queue behind `sendToDeadLetterQueue(...)` has [options of its own]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder) |
| `serviceAccountKeyFile` | *unset ⇒ application-default credentials* | Reads a service-account JSON key on each TaskManager when the writer or committer starts. Every eligible TaskManager must see the same path. Rejected beside `emulatorEndpoint`; see the [deployment note]({{< relref "docs/connectors/datastream/cloudtasks" >}}#credential-file-deployment) |
| `endpoint` | *unset ⇒ the client library's default, `cloudtasks.googleapis.com` in Google's default universe* | Sends the task-creation client and the `EXACTLY_ONCE` retention readback to a Private Service Connect endpoint or a TLS proxy over TLS with the sink's credentials. Given as `host`, `host:port`, `https://host` or `https://host:port`, 443 when the port is left out, and rejected at the setter otherwise; rejected beside `emulatorEndpoint`. A dead-letter queue has [its own setting]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder); see [Private endpoints]({{< relref "docs/connectors/datastream/cloudtasks" >}}#private-endpoints) |
| `emulatorEndpoint` | — | Points the sink at an emulator over a plaintext channel with **no credentials**. Never production. Given as `host:port`, and rejected at the setter if it is not. Rejected beside `endpoint` |
| `exportClientMetricsToFlink` | `false` | Reports the client's `CreateTask` call count and total duration as `rpcMethod.CreateTask.*` counters on the metric group of the writer, or of the committer in `EXACTLY_ONCE`; see [Client RPC metrics]({{< relref "docs/connectors/datastream/cloudtasks" >}}#client-rpc-metrics) |
| `enableOpenTelemetryTracing` | *unset ⇒ no spans* | The client records [OpenTelemetry spans]({{< relref "docs/connectors/datastream/cloudtasks" >}}#opentelemetry-tracing) for its `CreateTask` calls, and in `EXACTLY_ONCE` for the committer's retention readback, into the TaskManager's global instance, or into the one an `OpenTelemetrySupplier` returns. The writer, or the committer in `EXACTLY_ONCE`, fails to start if its instance has a no-op tracer provider. A dead-letter queue has [its own setting]({{< relref "docs/reference/pubsub" >}}#pubsubdeadletterqueuebuilder). Refused in the SQL connector jar |

**The task itself is configured outside the sink builder.** `httpTarget(url)` starts the immutable
HTTP schema chain (`withBody`, `withMethod`, `withUrl`, `withHeaders`, `withOidcToken`,
`withOAuthToken`, `withRetryConfig`). `appEngineTarget(relativeUri)` starts `AppEngineTargetBuilder`
(`withBody`, `withMethod`, `withRelativeUri`, `withHeaders`, `withRouting`, `withRetryConfig`, then
`build`). Each API composes the
`Task` a record becomes, and the sink builder takes the resulting schema as its single `serializer`
option above. The APIs are described under
[API notes]({{< relref "docs/connectors/datastream/cloudtasks" >}}#api-notes) and typed in the
[Java API reference]({{< api-docs-url >}}).

## `CloudTasksStagedOptions`

Set through `stagedOptions(...)` with `deliveryGuarantee(EXACTLY_ONCE)`.
The [Table staging settings]({{< relref "docs/connectors/table/cloudtasks" >}}#checkpointed-creation-settings) map the same knobs through `sink.staged.*`, with identical defaults and runtime validation.
Build immutable settings with `CloudTasksStagedOptions.builder().build()`.
The new delivery-guarantee enum and staging options are experimental APIs; their recovery and performance release gates remain pending.
The [checkpointed-creation guide]({{< relref "docs/connectors/datastream/cloudtasks" >}}#checkpointed-task-creation) describes the guarantee, deployment requirements and recovery decisions.

| Option | Default | What it does |
|---|---|---|
| `nameRetention` | 1 h | Assumed queue name retention H; configure the queue and this value together |
| `clockSkewAllowance` | 5 min | Relative writer/committer clock error E; a deployment convention, not a service guarantee |
| `requestTimeout` | 20 s | Client-side upper budget S for each create; the absolute deadline is fixed at authorization |
| `maxStagedTasks` | 100,000 | Maximum accepted records in one writer batch |
| `maxStagedBytes` | 64 MiB | Maximum named Task wire bytes plus 256 bytes per envelope in one writer batch |
| `verifyQueueRetention` | `true` | Reads v2beta3 `GetQueue` before committing and requires retention at least H; skipped for emulators |
| `expiredEnvelopePolicy` | `FAIL` | Explicit expired-state decision: `FAIL`, `ASSUME_COMMITTED`, `CREATE_ANYWAY` or `DROP`; the overrides accept loss or duplicate risk |

Durations cannot exceed `Duration.ofNanos(Long.MAX_VALUE)` (about 292 years).
Retention and request timeout must be positive; clock skew may be zero.
`nameRetention - clockSkewAllowance - requestTimeout`, rounded down to milliseconds, must remain at least one millisecond.
The runtime revalidates these settings after job-graph deserialization.
The task wire-size limit is 100,000 bytes including its assigned name, independently of the configurable batch caps.
An overflowing batch fails immediately with a sizing diagnostic; it never waits for a checkpoint barrier behind the blocked record.

The buffer caps bound one batch, not the number of batches retained by Flink, and the checkpoint timeout must account for every pending batch and request wave.
See [heap and checkpoint sizing]({{< relref "docs/connectors/datastream/cloudtasks" >}}#heap-and-checkpoint-sizing).

## `AppEngineTargetBuilder`

`appEngineTarget(relativeUri)` supplies the fixed relative URI, `withBody(...)` binds the record
type and required body serializer, and `build()` snapshots the current settings into the immutable
serialization schema.

| Option | Default | What it does |
|---|---|---|
| `withMethod` | `POST` | Sets the App Engine request method. Only `POST` and `PUT` carry the serialized body |
| `withRelativeUri` | fixed URI passed to `appEngineTarget(...)` | Resolves the relative URI per record instead |
| `withHeaders` | — | Resolves request headers per record; reserved App Engine and transport headers are rejected |
| `withRouting` | *unset ⇒ App Engine default service and version* | Sets fixed routing, or resolves service/version/instance routing per record. Queue-level `appEngineRoutingOverride` takes precedence |
| `withRetryConfig` | *unset ⇒ the queue's retry configuration* | Sets the task-level `RetryConfig` on every task, replacing the queue's as a whole; its unset fields take Cloud Tasks' defaults, not the queue's. See [Task-level retry configuration]({{< relref "docs/connectors/datastream/cloudtasks" >}}#task-level-retry-configuration) |

In the default at-least-once mode, naming is off because Google documents deduplication as costing *"significantly increased
latency"*, and the id is hashed because sequential ids raise latency and error rates across the
whole queue — see
[Task naming and deduplication]({{< relref "docs/connectors/datastream/cloudtasks" >}}#task-naming-and-deduplication).

**The sink never creates a queue**, so there is no create disposition and no creation-options object,
unlike the BigQuery and Pub/Sub sinks. An auto-created queue would carry Cloud Tasks' default rate
limits, silently discarding the pacing that is the reason to use the service.
A deleted queue name can also remain temporarily unavailable for reuse.

## `CloudTasksWriterOptions`

Set through `writerOptions(...)`; every knob is defaulted. Retries are this sink's own
responsibility, unlike every other connector here, because the generated client gives `CreateTask`
an *empty* set of retryable status codes — the reasoning, and which status lands in which budget,
is under [Delivery guarantees and state]({{< relref "docs/connectors/datastream/cloudtasks" >}}#delivery-guarantees-and-state).

| Option | Default | What it does |
|---|---|---|
| `maxInFlightTasks` | 1000 | Caps outstanding creates, in flight plus parked. At the cap the eager writer yields to its mailbox; the staged committer waits for an in-flight slot |
| `channelPoolSize` | *unset ⇒ the client's single channel* | Sizes the client's gRPC channel pool, which bounds how much of the in-flight cap the transport actually carries; the sizing rule and ramp caution are under [Tuning]({{< relref "docs/connectors/datastream/cloudtasks" >}}#tuning). Rejected beside `emulatorEndpoint` |
| `recoveryInitialBackoff` | 100 ms | First backoff for `UNAVAILABLE` / `DEADLINE_EXCEEDED` / `RESOURCE_EXHAUSTED` / `INTERNAL` / `CANCELLED` |
| `recoveryMaxBackoff` | 10 s | Cap that backoff doubles up to, before ±25% jitter |
| `recoveryMaxAttempts` | 8 | Total attempts, the first create included. Exhausting the budget fails the job |
| `notFoundRecoveryInitialBackoff` | 500 ms | First backoff of the separate `NOT_FOUND` budget |
| `notFoundRecoveryMaxBackoff` | 2 s | Cap of that backoff, before jitter |
| `notFoundRecoveryMaxAttempts` | 3 | `NOT_FOUND` attempts. Short on purpose, so a mistyped queue name fails quickly |
| `perDestinationMetrics` | `false` | Registers per-queue `recordsSend` and `sendErrors` counters on the writer, or the staged committer for `EXACTLY_ONCE`. The staged counts cover first submission per commit invocation and terminal RPC failure, respectively; restored submissions can count again. Off by default: Flink cannot unregister a metric, so with a per-record `destinationResolver` every queue the job writes to keeps a row in the registry for the task's lifetime. See [Metrics]({{< relref "docs/connectors/datastream/cloudtasks" >}}#metrics) |

`NOT_FOUND` has its own short budget because a queue idle for 30 days takes a few minutes to
reactivate and may answer `NOT_FOUND` meanwhile — so it is not proof of a misconfigured queue, but a
mistyped one must not burn the full budget per record. A queue taking minutes to reactivate outlives
this budget by design; recovering from that is the job's restart strategy, not the writer's.
