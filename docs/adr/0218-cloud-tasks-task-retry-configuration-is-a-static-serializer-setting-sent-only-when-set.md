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

# ADR-0218: Cloud Tasks task retry configuration is a static serializer setting sent only when set

- Status: Accepted
- Date: 2026-12-12
- Issues: [#1996](https://github.com/flink-gcp/flink-connector-gcp/issues/1996)
- Modules: cloudtasks (`sink`, `sink.serializer`, `table`, `table.sink`)
- Current behavior: `docs/content/docs/connectors/datastream/cloudtasks.md` § Task-level retry configuration, and the `task.retry.*` rows of `docs/content/docs/connectors/table/cloudtasks.md` § Options

## Context

Cloud Tasks retries a failed dispatch according to a **retry configuration**: a maximum attempt count, a maximum retry duration, a minimum and maximum backoff, and a number of interval doublings.
Until this record the connector documented that configuration mostly as the queue's; only its paragraph on failed tasks noted that a custom serializer could set a task's own.
Google's [procedure for a task](https://docs.cloud.google.com/tasks/docs/configure-retry-task) now sets the same five fields on a single task, and states that "this task-level retry configuration overrides the queue-level retry configuration for the task", for both HTTP and App Engine targets.
The pinned `proto-google-cloud-tasks-v2` 2.104.0 carries the field as `Task.retry_config` (field 12, optional), although the same jar's `Queue.retry_config` comment still says "retry settings cannot be set on individual tasks"; that sentence predates the task-level field.

A custom `CloudTasksSerializationSchema` could already set the field, because the writer forwards the whole `Task` and assigns only its name.
The built-in HTTP and App Engine serializers had no setter, and the Table API had neither an option nor a metadata column.

Two properties of the field shape every decision below, and no published page states either.
The `RetryConfig` reference describes what an unset field means only "when the queue is created", and the procedure page's one example sets all five fields.
`max_attempts` and `max_doublings` are proto3 `int32` fields without presence, so the generated code cannot tell a zero from an unset value and serializes neither; the three durations are messages and do have presence.

## Evidence

Three probes against the v2 REST API in a test project settled what the service does with a partial task-level configuration.
Each created a queue, created tasks against a URL that answers 404, read the tasks back with the `FULL` view, and deleted the queue.

The first queue kept Cloud Tasks' default retry configuration (100 attempts, 0.1 s and 3600 s backoff, 16 doublings) and the probe polled it for about nine minutes:

| Task's `retryConfig` as sent | As stored | Dispatches observed |
|---|---|---|
| `maxAttempts: 2` | 2, 0.1 s, 3600 s, 16 | two, then the task was deleted |
| `minBackoff: 1s` | 100, 1 s, 3600 s, 16 | nine and continuing, the interval doubling from one second |
| `{}` | 100, 0.1 s, 3600 s, 16 | the same schedule as a task without the field |
| `maxAttempts: 20`, `minBackoff: 1s`, `maxBackoff: 60s` | 20, 1 s, 60 s, 16 | the same schedule as the next row |
| the previous row plus `maxDoublings: 16` | 20, 1 s, 60 s, 16 | the same schedule as the previous row |

The stored values matched the dispatch schedule in every row, so the second probe read only the stored values.
Its queue was paused and configured with 3 attempts and 5 s backoff on both bounds, values distinct from the defaults; it was also given 0 doublings, which the service stored as 16, so the doublings column cannot tell the queue's value from the default:

| Task's `retryConfig` as sent | As stored |
|---|---|
| `minBackoff: 1s` | 100, 1 s, 3600 s, 16 |
| `maxAttempts: 20` | 20, 0.1 s, 3600 s, 16 |
| `{}` | 100, 0.1 s, 3600 s, 16 |

The third queue, also paused, set every field away from its default: 3 attempts, 5 s backoff on both bounds, 5 doublings and a 600 s retry duration.
Its stored values, read the same way, list the retry duration last, where "none" means the field came back absent:

| Target | Task's `retryConfig` as sent | As stored |
|---|---|---|
| HTTP | `maxAttempts: 7` | 7, 0.1 s, 3600 s, 16, none |
| App Engine | `maxAttempts: 7` | 7, 0.1 s, 3600 s, 16, none |
| HTTP | `minBackoff: 0s` | 100, 0.1 s, 3600 s, 16, none |
| HTTP | `maxBackoff: 0s` | 100, 0.1 s, 3600 s, 16, none |
| HTTP | `maxRetryDuration: 0s` | 100, 0.1 s, 3600 s, 16, none |
| HTTP | `minBackoff: 0.5s` | 100, 0.5 s, 3600 s, 16, none |
| HTTP | `minBackoff: 7200s` | refused: `INVALID_ARGUMENT`, "RetryConfig.minBackoff must be less than or equal to RetryConfig.maxBackoff." |

Four facts follow.
A field the task leaves unset takes Cloud Tasks' default for that field, not the queue's value: for every one of the five fields on HTTP tasks, and for the four the App Engine row leaves unset; a present configuration therefore replaces the queue's as a whole.
A zero `max_attempts`, `max_doublings`, `min_backoff` or `max_backoff` is read as unset rather than taken literally, and the queue's own `maxDoublings: 0` was stored as 16 as well; a zero `max_retry_duration` is stored as absent, which is the unlimited default the field documents for zero.
An empty configuration therefore gives a task the service defaults, which differs from omitting the field, which keeps the queue's policy.
The service fills an unset bound with its default before it compares the backoffs, and refuses a task whose minimum exceeds its maximum.

The emulator the integration tests use (`aertje/cloud-tasks-emulator` 2.0.1) accepts a task carrying the field and reads it back empty, so it can show that creation succeeds but not that the field arrived.

## Decision

**The built-in serializers take a static `RetryConfig`, and the Table API maps five static options onto one.**
`HttpTargetSerializationSchema.withRetryConfig(RetryConfig)` and `AppEngineTargetBuilder.withRetryConfig(RetryConfig)` take the SDK's proto, the shape `withRouting(AppEngineRouting)` already established, and set it on every task the schema produces.
The Table API takes `task.retry.max-attempts`, `task.retry.max-retry-duration`, `task.retry.min-backoff`, `task.retry.max-backoff` and `task.retry.max-doublings` for both target types.
The leaf words are the proto's field names ([ADR-0137](0137-a-cross-connector-name-diverges-only-to-name-a-real-difference.md)'s vendor word at an SDK-owned seam), and the `task.` prefix names the object the setting belongs to, as `http.` and `app-engine.` do; the `sink.recovery.*` keys keep governing the connector's own `CreateTask` attempts.

**The field is sent only when something is set.**
No setter call, and no `task.retry.*` key, leaves field 12 absent, so the queue's policy applies unchanged.
A DataStream caller who passes an empty `RetryConfig` gets the service defaults, which is what the service does with it; the setter's Javadoc says so.

**A partial configuration is forwarded as given.**
The Table mapper sets only the leaves whose keys appear, and the DataStream setters forward the proto untouched.
Completing it from the queue would require reading the queue at planning time and would freeze a value the queue's owner may later change; completing it from the measured defaults would turn numbers no reference page commits to into connector behavior.
The documentation quotes those numbers only as an observation dated by its measurement.
The documentation says instead that a present configuration replaces the queue's and that its unset fields take the service defaults.

**Checks refuse what the service documents as invalid, what it rejects, what it would silently reinterpret, and a negative count or duration, and nothing else ([ADR-0127](0127-a-configured-name-is-checked-for-what-this-project-will-do-with-it.md)).**
The shared `TaskRetryConfigChecks` refuses `max_attempts` below -1 (the proto's documented bound), a negative `max_doublings`, a duration that is negative or outside the range protobuf defines for `Duration`, and a `min_backoff` above `max_backoff`, in both serializers and in the staged envelope check.
The backoff comparison counts an unset or zero bound at the measured default, as the service does, so a `min_backoff` set alone above 3600 s is refused; the case of a `max_backoff` set alone below 0.1 s follows from the same filling but was not probed.
The Table mapper applies the same per-field checks under each option key through `OptionSetters` ([ADR-0133](0133-a-table-option-value-the-builder-rejects-is-renamed-to-its-option-key.md)), so a bound changed in one place reaches both APIs.
A static value the service rejected would fail every record with `INVALID_ARGUMENT`, a routed per-record failure ([ADR-0049](0049-exactly-three-cloud-tasks-failures-are-routed-and-the-argument-half-never-scans.md)), which is the failure a configuration-time check exists to prevent.
The backoff comparison names both keys in the Table layer, because neither value is wrong alone.
The Table mapper additionally refuses a written `0` for `task.retry.max-attempts`, `task.retry.max-doublings`, `task.retry.min-backoff` and `task.retry.max-backoff`, naming the key, because Cloud Tasks would silently substitute its default.
The DataStream setters accept those zeros and document the reading: the proto cannot tell a deliberate zero count from an untouched one, and the shared check also runs on a custom serializer's tasks in staged mode, where refusing a zero backoff the service accepts would add a failure only that mode has.
No ceiling on a count is checked, because no published page states one.
[ADR-0068](0068-duration-budgets-are-bounded-at-the-setter-by-what-a-nanosecond-clock-can-express.md)'s nanosecond bound does not apply: these durations become protobuf `Duration` messages, never nanoseconds.

**The staged envelope check covers the field.**
`CloudTasksCommittable` already re-checks, when a task is staged and when an envelope, restored or not, is committed, the target constraints the serializers own, so that no envelope the committer can never send is staged ([ADR-0158](0158-cloud-tasks-checkpointed-creation-stages-named-tasks-and-commits-after-the-checkpoint.md)).
The retry checks join it, which reaches a custom serializer's out-of-range value before it is checkpointed.

## Alternatives declined

- **A per-row metadata column.**
  No request so far needs a policy that varies by row, and a static setting covers the policy a table's endpoint wants.
  A column could carry one: the HTTP `url` metadata already lets rows address different endpoints, and a nullable `ROW` of five fields could express a partial configuration by leaving a null leaf unset, as the mapper does for an omitted key.
  It would add a per-row contract (a null rule and a zero rule for each leaf, and a rejection that fails the record rather than the plan) that nothing yet justifies.
  A DataStream job that needs per-record policy keeps the custom-schema path.
  Reopen this when a user needs per-row policy from SQL.
- **All five Table keys or none.**
  This was the conservative choice while the service's reading of a partial configuration was unmeasured; the probes showed that a partial configuration is honoured field by field, so the restriction would only make a user restate defaults.
- **A sink-wide setting applied by the writer.**
  Setting the field where the writer names the task would cover custom schemas too, but it moves a task property into the sink builder and needs a rule for a task that already carries one.
  The serializer is where the task's other request properties are configured.

## Consequences

- Retry exhaustion deletes a task like a successful dispatch does, so staged creation's recovery window is unchanged; [ADR-0158](0158-cloud-tasks-checkpointed-creation-stages-named-tasks-and-commits-after-the-checkpoint.md) records why.
- A dispatch that exhausts its retries happens after the task was created, outside the sink's failure handler, dead-letter queue and metrics, as before.
- The emulator test proves only that creation succeeds; the staged Table integration test asserts the field on the requests its fake service records, including requests resent from a restored checkpoint.
- A `libraries-bom` bump that changes `Task.retry_config` or its presence semantics should re-run the probe shape above before the documented reading is trusted.
