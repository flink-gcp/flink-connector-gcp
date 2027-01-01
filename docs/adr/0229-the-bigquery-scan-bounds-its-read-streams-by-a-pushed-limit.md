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

# ADR-0229: The BigQuery scan bounds its read streams by a pushed limit

- Status: Accepted
- Date: 2027-01-01 (planner behavior pinned on the repository's default Flink version in batch and streaming mode; service behavior measured against BigQuery)
- Issues: [#2588]
- Modules: bigquery (`io.github.flink.gcp.connector.bigquery.table.source`, `bigquery.source.reader`)
- Current behavior: `docs/content/docs/connectors/table/bigquery.md` § Limit pushdown

## Context

The `bigquery` scan did not implement `SupportsLimitPushDown`, so `SELECT * FROM t LIMIT 10` read the table to its end.
Flink's limit operator does not stop a bounded source early, and Flink keeps that operator above a source that accepts a limit ([ADR-0201]).
A pushed limit therefore only has to bound the read.

A Storage Read session has no row limit, so the Firestore answer, a limit in the query, is not available: the reader has to stop.
A reader stops one stream, not the session, and BigQuery decides how many streams a session has.
One stream is read by one subtask, and a read session lives six hours.

## Evidence

Measured on 2027-01-01 from a workstation outside Google Cloud, with Avro responses read through the connector's own stream opener.
The public table `bigquery-public-data.samples.natality` holds 137,826,763 rows, and its session estimated 23.6 GB.

| Read | Streams opened | Rows received | Serialized bytes received |
|---|---|---|---|
| One stream, stopped after the first response | 1 | 960 | 64 KB |
| Every stream of a default session, each stopped after its first response | 138 | 132,480 | 8.9 MB |
| One stream, stopped after 1,000,000 rows | 1 | 1,000,503 | 77 MB in 3.4 s |
| One stream, stopped after 20 s | 1 | 6,616,095 | 509 MB |

The rate, 25 MB/s, is that of the workstation's connection and not a property of the service.

The final code ran three statements over the same table at parallelism 4.
`LIMIT 10` and `LIMIT 100000` each opened one stream and finished it at the limit.
``SELECT `year` ... LIMIT 150000`` got 28 streams, finished each opened one at 150,000 rows, and returned 150,000 rows.

BigQuery's pricing page says that cancelling a `ReadRows` call is charged for the data read before the cancellation, and that this can include data read but not returned.
How much that is was not observable.
In the audit log, a call read to its end wrote a closing entry with its row count and serialized bytes, and the calls stopped early had written no closing entry four minutes later.
Neither entry carried a scanned-bytes field.

## Decision

The scan implements `SupportsLimitPushDown`, and its reader finishes a stream once the stream's offset reaches the limit, then cancels the call.

**The limit bounds each stream.**
The offset already counts the rows handed over from the stream and is already checkpointed, so the limit adds no state.
A restored stream reads what remains, and one restored at the limit finishes without being opened.

**A limit of up to 100,000 rows asks for one stream.**
`scan.max-stream-count` and `scan.preferred-min-stream-count` do not apply to it, because every further stream would read the limit again.
A value the unlimited scan refuses is still refused, so a `LIMIT` does not hide a wrong option.

**A larger limit keeps the streams the scan would otherwise ask for.**
Each stream stops at the limit and Flink's own limit takes the rows it needs, so the result is the same.
The scan reads every stream to its end when none holds more rows than the limit.
No stream reads more than it did before the push.
One stream for any limit would turn a parallel read into a serial one, and a large enough limit would outlive the session's six hours and fail a statement that completed before.
The boundary is a row count because the row's size is not known when the limit is applied.
At 100,000 rows of 1 MB, one stream reads 100 GB, which needs about 5 MB/s to finish inside six hours.

**A scan that carries a pushed filter drops the limit.**
Such a filter is a necessary condition, so Flink may reject rows the scan returns, and a limit would stop before the rows it keeps.
The planner does not push both, because every predicate stays above the scan ([ADR-0100]); a unit test holds the guard.
`scan.row-restriction` is compatible with a limit: BigQuery applies it before rows reach the reader, and Flink evaluates nothing of it.

**A query or view source is bounded in the read of its result only.**
The SQL is not rewritten, so the query scans and costs the same.

**The limit is held by the source object, not by its configuration.**
The `FULL` lookup cache builds its load from the configuration ([ADR-0209]), so it cannot receive a limit.
The DataStream builder offers no limit.

## Consequences

- A small preview can finish after one response or a few, which may hold the whole result of a small table.
- Which rows a limit returns is unspecified, as in SQL without `ORDER BY`.
- The documentation states no saving: what BigQuery reads ahead of a cancelled call is not reported.
- `rowsRead` and `bytesRead` count whole responses, so a limited read reports more rows than the limit.
- `BigQueryTableLimitPushDownPlanTest` pins the accepted and declined statement shapes, and `BigQuerySplitReaderTest` and `BigQuerySourceReaderTest` hold the stop inside a response, across fetches and after a restore.

## Alternatives declined

- **One stream for every limit**, as [ADR-0201] reads one split. It makes a large limit serial and exposes it to the session's expiry.
- **Declining a limit above the boundary.** It would read every stream to its end, where bounding each can only read less.
- **The limit on every stream for every size.** The default session above would open 138 streams to preview ten rows.
- **A count shared between readers**, to stop all streams once together they reached the limit. Flink's source readers would need a protocol through the enumerator and checkpointed state for it, for statements that the one-stream read already serves.
- **An option to turn the push off or move the boundary.** No case needs one: a statement that wants the whole table can drop the `LIMIT`.

[ADR-0100]: 0100-the-bigquery-table-source-maps-ddl-rows-onto-the-bounded-source.md
[ADR-0201]: 0201-the-firestore-and-datastore-scans-push-a-limit-as-one-split.md
[ADR-0209]: 0209-the-bigquery-table-source-serves-lookups-only-through-flinks-full-cache.md
[#2588]: https://github.com/flink-gcp/flink-connector-gcp/issues/2588
