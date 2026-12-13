---
title: Bigtable
type: docs
weight: 40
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

# Bigtable examples

The [Bigtable quickstart]({{< relref "docs/quickstart/bigtable" >}}) owns the basic source and sink jobs.
The cases below change one direction or compose it with another connector.

The [async SQL functions]({{< relref "docs/connectors/table/bigtable-functions" >}}) return
conditional outcomes and changed cells to Flink 2.x streaming queries, with SQL-only registration
and named request settings.

## DataStream source

The [Quickstart read job]({{< relref "docs/quickstart/bigtable" >}}#read-a-table-back) is the canonical bounded source example.
The worked cases below narrow its rows, filter its cells, or route it through another application profile.

### Reading a key range

A prefix and an explicit range are the same thing said two ways, and both are repeatable:

{{< java-snippet file="BigtableExamplesKeyRange.java" tag="bigtable-examples-key-range" >}}

What a checkpoint carries is the range that is **left**: after emitting the row `2026-08-14#9`, the
split covers `(2026-08-14#9, 2026-09-)`.
That is what makes a restore resume rather than replay, and it is why the source needs no offset of its own.

### Filtering on the server

What a filter excludes never leaves Bigtable, so it is the cheapest thing a scan can carry.
Every per-cell decision belongs in that filter because the source has no separate knobs for families, qualifiers, timestamps, or versions:

{{< java-snippet file="BigtableExamplesServerFilter.java" tag="bigtable-examples-server-filter" >}}

### Reading through an application profile

{{< java-snippet file="BigtableExamplesApplicationProfile.java" tag="bigtable-examples-application-profile" >}}

A [Data Boost]({{< relref "docs/connectors/datastream/bigtable" >}}#serverless-reads-with-data-boost)
profile is named here like any other.
Bigtable guarantees no data written less than 35 minutes before a Data Boost read, so a job that writes with the sink and reads back through it may not see its own recent writes.
The profile is read-only, so using it on the sink fails the job.

## DataStream sink

The [Quickstart write job]({{< relref "docs/quickstart/bigtable" >}}#write-a-stream-of-row-mutations) is the canonical fixed-table sink example.
The worked cases below change the mutation, destination, rejection policy, or memory bounds.

### Several cells, and a delete, per record

One `RowMutationEntry` may carry up to 100,000 mutations, and they apply to the row atomically —
which is the one atomicity guarantee Bigtable offers, and the reason a record that updates several
columns should build one entry rather than be split upstream:

{{< java-snippet file="BigtableExamplesSeveralCellsAndDelete.java" tag="bigtable-examples-several-cells-and-delete" >}}

### Updating aggregate cells

Bigtable can combine inputs inside an [aggregate column family](https://cloud.google.com/bigtable/docs/aggregates).
The first example opts into creation of `counters` with an Int64 Sum family named `totals` and retains two bucket versions.
An existing `totals` family must have the same aggregate type; its GC rule is left unchanged.
The merge example below uses that same provisioned table.

`CounterUpdate` carries a row key, a bucket start in epoch milliseconds, and a signed delta.
All updates for one counter bucket use the same row key, qualifier and bucket timestamp, so they address the same aggregate cell:

{{< java-snippet file="BigtableExamplesAggregateUpdates.java" tag="bigtable-examples-aggregate-add" >}}

`addToCell` contributes an input to the family's aggregation function.
`MergeToCell` contributes an already accumulated state, such as the bytes read from an Int64 Sum cell in another table.
Before google-cloud-bigtable 2.91.0, the Java SDK's `mergeToCell` convenience overload encoded that state as `raw_value`, and its typed `Value` model had no `bytes_value` variant.
An Int64 Sum write to real Bigtable on 2026-09-05 rejected that input with `INVALID_ARGUMENT: ... must use bytes_value`; ADR-0041 records the observation and the successful `bytes_value` rerun.
Since 2.91.0 the overload sends `bytes_value` and the typed model has `Value.bytesValue`, but no write through either has been measured against real Bigtable yet.
The example therefore still builds the protobuf input with `bytes_value` and wraps the mutation through the SDK's public beta `fromProtoUnsafe` and `createFromMutationUnsafe` methods.
These methods bypass the mutation builder's 200 MiB byte-size guard and permit server-side timestamps on subsequently chained `setCell` calls.
They must not be used to infer a size bound or retry idempotence; this example supplies one mutation with an explicit timestamp and a service-produced Int64 Sum accumulator.
`CounterState` carries the destination key, bucket start and those accumulator bytes; the state must match the destination family's aggregate type.

`Mutation` and `Value` below are the protobuf types from `com.google.bigtable.v2`.

{{< java-snippet file="BigtableExamplesAggregateUpdates.java" tag="bigtable-examples-aggregate-merge" >}}

A stable bucket timestamp selects the same cell after replay; it does not identify a unique input or prevent a Sum input from being added again.
The sink remains at-least-once, so use these examples only when the application can tolerate repeated contributions or prevents them outside this sink.
See [replay semantics]({{< relref "docs/connectors/datastream/bigtable" >}}#delivery-guarantees-and-state).

A Flink aggregation that emits ordinary `setCell` upserts has a different meaning: it writes computed totals, while these operations ask Bigtable to combine inputs or states.
Do not feed repeatedly emitted running totals into `addToCell` as deltas; each total would contribute again.
The [bounded SQL example](#writing-a-bounded-aggregate-as-upserts) uses ordinary cells.

### Replacing a column immediately

A [delete-then-write](https://cloud.google.com/bigtable/docs/keep-only-latest-value) removes all versions of one column and writes its replacement in one atomic row entry.
Create the `orders` table with the ordinary family `cf` first, as in the Quickstart.
The deletion must precede `setCell` in the same `RowMutationEntry`:

{{< java-snippet file="BigtableExamplesKeepLatest.java" tag="bigtable-examples-keep-latest" >}}

After this entry succeeds, `cf:status` contains the replacement version and other columns are unchanged.
A `maxVersions(1)` garbage-collection policy alone does not give that immediate result because garbage collection runs later.
Other writers can subsequently add versions again.

By default, separate entries remain unordered, including entries for the same row and entries in different concurrent requests; [`orderingMode(OrderingMode.PER_KEY)`]({{< relref "docs/connectors/datastream/bigtable" >}}#what-this-connector-is-for) keeps one subtask's entries for a row in the order it received them.
An older event replayed after a newer replacement can delete that newer value, even if both carry explicit timestamps.
This pattern keeps one version at the time it is applied; applications requiring event-order winners must separate dependent writes so each completes before the next begins, or encode versions in their row keys.

### A table per day, from the record

The [dynamic destinations guide]({{< relref "docs/examples/dynamic-destinations" >}}#bigtable-tables) defines the shared resolver contract and compares the batcher's lifetime with the other sinks.
The resolver names the table, while the serializer still builds the whole mutation.
The resolver runs once per record, so this map avoids reconstructing equal `TableDestination` values for repeated days.
Equality rather than object identity keys the writer's batcher pool, so the cache is an allocation optimization rather than a correctness requirement.

{{< java-snippet file="BigtableExamplesTablePerDay.java" tag="bigtable-examples-table-per-day" >}}

The map is captured by the resolver's closure, so it has to reach the task manager: a `HashMap` built where the job is assembled travels fine, while an instance field of a class that is not serializable does not.
Idle eviction closes the writer's batcher but does not remove entries from this resolver-owned map, so the example retains one entry per observed day.
Every table the resolver can name must already exist unless the sink is opted into [auto-creation]({{< relref "docs/connectors/datastream/bigtable" >}}#table-auto-creation).
Read that section beside a resolver because one schema serves every table the sink creates, and a resolver keyed on something unbounded creates one table per value.

### Skipping records instead of filtering upstream

Returning `null` writes nothing and is not a failure, so a filter whose condition is only known
while building the mutation belongs in the serializer:

{{< java-snippet file="BigtableExamplesSkippingRecords.java" tag="bigtable-examples-skipping-records" >}}

### Dropping bad rows instead of failing the job

Only two failures are droppable — a record the serializer rejects, and a mutation the service
rejects as invalid. Everything else, an outage or a missing column family included, still fails the
job; the [Bigtable connector]({{< relref "docs/connectors/datastream/bigtable" >}}#error-handling)
page sets out why that line is where it is.

{{< java-snippet file="BigtableExamplesDroppingBadRows.java" tag="bigtable-examples-dropping-bad-rows" >}}

A dead-letter destination is the same setter with
`FailureHandler.sendToDeadLetterQueue(...)`. What arrives there is the serialized
`MutateRowsRequest.Entry`, so a consumer replays the whole row mutation rather than reconstructing
it from a row key.

### Bounding memory on large mutations

The default byte bound is 64 MiB of unacknowledged entries. A pipeline whose rows are large — or
one running many subtasks per TaskManager — sets it explicitly, and lowering the batch element count
shortens the delay before a mutation reaches the service at low volume:

{{< java-snippet file="BigtableExamplesBoundingMemory.java" tag="bigtable-examples-bounding-memory" >}}

Raising `maxInFlightEntries` well past its default is the one direction that does not help: the
client's own flow controller then becomes the binding limit, and it blocks the task thread rather
than yielding to the mailbox — see
[Tuning]({{< relref "docs/connectors/datastream/bigtable" >}}#tuning).

## Table source

### Scanning a Bigtable table with SQL

A bounded scan treats the row key as one column and every selected column family as a nested row.
Only the families selected by the query leave Bigtable.
The quickstart creates the instance but not this table, so create the physical table and its families first:

```sh
cbt -project my-project -instance my-instance createtable profiles families=profile,usage,state
```

{{< sql-snippet file="flink/BigtableExamples.sql" tag="batch-source" >}}

The row-key bounds are pushed into the scan.
The family projection is pushed down separately.
Selecting any field from `profile` reads that whole family; the connector discards undeclared or unselected qualifiers after the row arrives.

## Table sink

### SQL aggregate contributions

This sink contributes each input to four Bigtable aggregate families at an explicit bucket timestamp.
All four columns take integers, including the HLL input.
Repeated row keys remain separate INSERT contributions; the primary key does not deduplicate them.

{{< sql-snippet file="flink/BigtableExamples.sql" tag="aggregate-contributions" >}}

After these three contributions, SUM is `11`, MIN is `3`, MAX is `5`, and HLL represents the distinct integer inputs `3` and `5`.
Submitting the same inputs again at the same timestamp doubles SUM; the other three aggregate results remain unchanged unless GC or deletion removed state.
Omitting the metadata column or supplying null uses the writer clock per written cell, which can produce different versions rather than one shared bucket.
Supply event bucket timestamps when contributions must combine, and account for at-least-once replay.

The input DDL is sink-only because aggregate input and stored state have different types.
Use a separate read DDL with numeric states declared as `BIGINT` and HLL state as `BYTES`:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="aggregate-read-state" >}}

The read returns HLL sketch bytes, not cardinality.
Use Bigtable SQL's [HLL_COUNT.EXTRACT](https://docs.cloud.google.com/bigtable/docs/reference/sql/hll_functions) to estimate the distinct count.
See the [aggregate mode contract]({{< relref "docs/connectors/table/bigtable" >}}#aggregate-contributions) for nulls, validation, provisioning permissions, and accepted input types.

### Writing a bounded aggregate as upserts

Bigtable writes are row-key upserts by construction.
Declaring `rowkey` as the primary key tells the planner that the query and destination use the same upsert key.
For a bounded aggregation, the planner can emit one final total per key and the sink overwrites the cells for that row key.

Create the destination table before submitting the statement:

```sh
cbt -project my-project -instance my-instance createtable profile-totals families=stats
```

{{< sql-snippet file="flink/BigtableExamples.sql" tag="batch-upsert" >}}

The aggregate's upsert key is `user_id`, which maps directly to the sink's `rowkey`, so Flink 2.3 can plan this statement without an `ON CONFLICT` clause.
Flink 2.3 requires an `ON CONFLICT DO DEDUPLICATE`, `DO ERROR`, or `DO NOTHING` strategy when the query key differs from the sink key or the planner cannot infer one.

The default `sink.insert-only-input-mode = upsert` exposes those conflict strategies for an insert-only input too.
An updating input remains upsert-shaped under either option value.

By default the writer does not order two entries for the same row key, including entries in concurrent requests, so a streaming aggregation that emits repeated updates for one key has no latest-input-value guarantee.
Use this bounded form only when the aggregate emits at most one final mutation per key for the entire write, not merely per window, or set [`'sink.ordering-mode' = 'per-key'`]({{< relref "docs/connectors/table/bigtable" >}}#two-rows-for-one-key-in-one-batch-have-no-defined-winner) so each sink subtask applies a key's updates in the order it receives them.

### Keeping a plain insert portable

The table-local `insert-only` mode narrows an input containing inserts alone to an insert-only planner contract:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="insert-only-sink" >}}

This mode keeps the clause-less statement portable across Flink 1.20, 2.2, and 2.3.
It does not make Bigtable insert-if-absent because a physical write still overwrites cells under an existing row key.
The option does not narrow an updating query, and the planner continues to request upserts and deletes for one.

### Writing a stable cell timestamp

Writable `timestamp` metadata applies one `TIMESTAMP_LTZ(6)` value to every cell the row writes:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="cell-timestamp-sink" >}}

The explicit timestamp makes a replay address the same cell version after Flink serializes the record again.
The value above already has millisecond granularity, which Bigtable accepts without enabling `sink.cell-timestamp.truncate-to-millis`.
A missing or null metadata value leaves the client to use the TaskManager's wall clock instead.

## Lookup joins

### Joining a Bigtable lookup table

A processing-time temporal join turns each input row into a Bigtable point read.
This example reuses the `profiles` table above and adds a generated facts table with a processing-time column:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="lookup-join" >}}

The equality condition must cover the single Bigtable row-key column.
Bigtable has one atomic row key, so the connector rejects composite lookup keys and nested family fields as lookup keys.
The default is a synchronous point read without a cache.

### Enriching Pub/Sub events before creating tasks

This pipeline treats Bigtable as a low-latency attribute store keyed by the user ID.
It consumes JSON events from Pub/Sub, reads the matching `profile` family, and creates a Cloud Tasks request for an external API:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="attribute-enrichment-pipeline" >}}

The inner join creates no task when the lookup finds no row or when `scan.row-prefix` excludes the user ID.
The selected `profile` fields make that family the projection; an unselected family does not leave Bigtable.
The example uses asynchronous PARTIAL caching, so cache misses start non-blocking point reads and results are retained under the configured row and expiry bounds.

The lookup choices change this pipeline at distinct boundaries:

| Choice | Effect on the enrichment |
|---|---|
| `lookup.async = false` | Each lookup call is synchronous; this is the default and can be combined with NONE, PARTIAL, or FULL caching |
| `lookup.async = true` | Point reads may overlap; FULL caching rejects this setting because a FULL lookup is synchronous |
| `lookup.cache = NONE` | Every event performs a point read |
| `lookup.cache = PARTIAL` | Entries are loaded on demand and retained under at least one configured cache bound |
| `lookup.cache = FULL` | Each lookup task loads all projected rows in the configured key bounds and refreshes them periodically or at a configured time |
| `scan.row-prefix` or `scan.row-ranges` | The same bounds restrict point reads and the rows loaded by FULL caching |

The [Table connector lookup section]({{< relref "docs/connectors/table/bigtable" >}}#lookup-joins) owns the complete cache and retry behavior.
Pub/Sub source acknowledgements and Cloud Tasks creation remain independently at-least-once; the lookup join does not strengthen either endpoint's delivery guarantee.

## Change Streams

Before these examples run, enable Change Streams on the physical `profiles` table and create the single-cluster routing application profile named `single-cluster-profile`.
The SQL DDL registers a Flink table but does not provision either prerequisite.

### Consuming Change Streams with SQL

Envelope mode emits one insert row for every Bigtable mutation.
The physical columns carry the row key and ordered mutation entries, while virtual metadata columns expose mutation identity and service timestamps:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="change-stream-envelope" >}}

The `entries` array preserves the service order, and `entry_index` preserves that position after `UNNEST`.
The envelope is a mutation record rather than a reconstructed current row, so deletes also arrive as inserted envelope rows.
It declares no primary key and cannot feed a keyed upsert sink without a stateful transformation that owns row reconstruction.

### Producing a selected cell with keep-latest

Store the complete non-key part of each logical profile as a JSON object in `state:current`.
The producer's `state` family has one string qualifier, `current`; the consumer's flat `name` and `tier` columns are decoded from its JSON contents.
Writing `name` and `tier` as separate qualifiers would require a different row-reconstruction protocol.

Create the ordinary `state` family without a garbage-collection rule and enable Change Streams before writing any example data.
The selected-cell source rejects GC mutations affecting its cell, and SQL table auto-creation requires a GC rule, so provision this table separately.
Supply the Flink JSON format jar as described in [Table setup]({{< relref "docs/connectors/table/bigtable" >}}#getting-the-connector-onto-the-classpath).
Use the same single-cluster application profile for both jobs, and replace `cluster-a` below with that profile's actual cluster ID.

Choose an epoch-millisecond startup timestamp after Change Streams was enabled and before the first write.
Replace the example timestamp in the consumer DDL with that value, still within the table's retained history.
A fresh timestamp-based consumer can then read these writes even if it starts after the producer finishes; it does not take a snapshot of older rows.

Run this producer statement and wait for its job to finish:

{{< sql-snippet file="flink/BigtableSelectedCellInterop.sql" tag="producer" >}}

`keep-latest` deletes all versions of `state:current` and sets the JSON replacement in the same row entry.
Run the next statement only after the first job has completed, then wait for this job too:

{{< sql-snippet file="flink/BigtableSelectedCellInterop.sql" tag="replacement" >}}

`NULL ON NULL` retains the `name` field with a JSON null value.
The JSON object still contains every non-key field, so the source can decode the complete replacement without consulting an earlier row.
Submitting this replacement again writes another mutation and can produce another identical `UPDATE_AFTER`.
Separate same-row entries remain unordered under the default `sink.ordering-mode`; these completed jobs demonstrate sequential application, not event-time arbitration or exactly-once effects.

Register and query the consumer in another SQL session:

{{< sql-snippet file="flink/BigtableSelectedCellInterop.sql" tag="consumer" >}}

The source emits keyed `UPDATE_AFTER` values `('profile#1', 'Alice', 'gold')` and `('profile#1', NULL, 'silver')` for the two writes.
SQL result collection can normalize that changelog into an initial insert, before/after updates and deletes carrying the previous value, and omit identical replacements.
Interpret the displayed operations according to the SQL client's result mode.
The JSON format rejects missing fields and malformed values instead of silently dropping an incomplete replacement.
The source keeps consuming until the job is cancelled or a bounded end timestamp is configured.

To remove the logical value, the producer protocol requires a full selected-column or selected-family delete without a following set, which the source emits as a key-only `DELETE`.
A whole-cell SQL NULL is not that operation: the sink writes its null-string encoding and still emits delete-then-set.
Use JSON null fields inside a complete object for nullable values.
A null family skips that family; a row with no non-null family fails serialization.
`sink.insert-only-input-mode = insert-only` applies only when a statement's input contains inserts alone; it does not forbid updating queries.
If an upstream changelog supplies a `DELETE`, this keep-latest sink deletes the entire Bigtable row, including unrelated cells.
See the [selected-cell protocol]({{< relref "docs/connectors/table/bigtable" >}}#selected-cell-upserts) for the accepted mutation forms and failure conditions.

### Replicating a selected cell into BigQuery

Selected-cell mode interprets one configured cell as the complete logical value for its row key.
The producer must atomically delete the complete selected column or family before setting the replacement cell; arbitrary Bigtable writers do not automatically satisfy that protocol.

The source declares exactly one primary key and emits keyed `UPDATE_AFTER` or `DELETE` rows.
That changelog can feed a BigQuery table with the same primary key and CDC enabled:

{{< sql-snippet file="flink/BigtableExamples.sql" tag="selected-cell-bigquery-cdc" >}}

The source fills `commit_ts` and `tie_breaker` from each mutation, a delete included ([a delete's own commit time]({{< relref "docs/connectors/table/bigtable" >}}#a-deletes-own-commit-time)).
They are physical columns rather than metadata columns because reading a metadata column makes the planner put a `ChangelogNormalize` operator between the source and the sink, and that operator completes a key-only `DELETE` from the last row it holds, so the delete would carry the commit time of the change it deletes.
The query reads no metadata column and filters nothing, so on Flink 2.x a key-only `DELETE` reaches the BigQuery sink as it is, with its own commit time.
Both tables declare `name` and `tier` nullable, which keeps the delete clear of the Flink 2.2 and 2.3 bugs the [selected-cell reference]({{< relref "docs/connectors/table/bigtable" >}}#selected-cell-upserts) describes.

The checkpoint interval persists the Change Streams position and flushes the BigQuery default
stream, so it must remain enabled for at-least-once recovery.
The example selects one source cluster so multi-cluster conflict resolution cannot reorder the selected-cell changelog.
Each change carries a BigQuery [sequence]({{< relref "docs/connectors/table/bigquery" >}}#what-the-sequence-value-looks-like) built from its Bigtable commit timestamp and tie breaker, so BigQuery applies a key's change with the larger sequence even when an earlier one reaches it later, as a replay after a restart does; it keeps a delete for two days to resolve one that arrives out of order.
The minutes since the epoch stay in a section of their own because Flink's `TIMESTAMPDIFF` returns an `INT`, which a count of seconds outgrows in 2038.
On Flink 2.x every change, a delete included, carries its own sequence, so the order in which the changes reach BigQuery does not matter: a change read across a Change Streams partition split or merge, or an append attempt that timed out on the client and was committed later, loses to the change with the larger sequence.

Flink 1.20 keeps the `ChangelogNormalize` after every upsert source, so there a delete still carries the sequence of the change it deletes and wins only by reaching BigQuery after that change.
`'sink.ordering-mode' = 'per-table'` makes the sink commit a key's changes in the order it receives them, a delete included ([Commit order of a table's rows]({{< relref "docs/connectors/table/bigquery" >}}#commit-order-of-a-tables-rows)); Flink 2.x does not need it, and the example keeps it so the same statements stay correct on 1.20.
Two cases stay outside that order on 1.20, and in each a delete can lose to an earlier change and leave the row in BigQuery.
Change Streams order a key's changes within one partition, and when the service splits or merges a partition, the source by default starts the successor only after a checkpoint covering the parent's close completes ([One row key's changes across a partition split or merge]({{< relref "docs/connectors/datastream/bigtable" >}}#one-row-keys-changes-across-a-partition-split-or-merge)), so the parent's changes reach `ChangelogNormalize` first.
A failover's replay, or `'scan.change-stream.partition-handoff' = 'immediate'`, can still deliver a change read from the parent after one read from its successor; BigQuery still keeps the later change by its sequence, but the operator then holds the earlier one, so the key's next delete, whenever it comes before the key is written again, carries the earlier sequence and loses.
And an append attempt that timed out on the client can still be committed by the service after a later one, so the change before a delete can land after it.

Because Change Streams startup defaults to `latest`, a fresh job materializes only mutations that
arrive after it starts.
A populated source needs a separate initial snapshot or backfill coordinated with a Change Streams
handoff before the BigQuery table contains every existing key.
On Flink 1.20, a key that only the backfill wrote is not in `ChangelogNormalize` state, so its
first Bigtable delete is dropped and the row stays in BigQuery until the key is written again; on
Flink 2.x the delete reaches BigQuery.

## Local development

### Running against the emulator

Google's Bigtable emulator ships with the Cloud SDK, and the sink reaches it over a plaintext
channel with no credentials:

```sh
gcloud beta emulators bigtable start --host-port=localhost:8086
```

```sh
# The admin surface works too, so the table can be created against the emulator.
BIGTABLE_EMULATOR_HOST=localhost:8086 \
    cbt -project my-project -instance my-instance createtable orders families=cf
```

`cbt` finds the emulator through `BIGTABLE_EMULATOR_HOST`; the connector does not, and refuses to
open a client in a process where the variable is set to a non-empty value unless the emulator
endpoint is configured, so set it for `cbt` alone, as above.

{{< java-snippet file="BigtableExamplesEmulatorSink.java" tag="bigtable-examples-emulator-sink" >}}

The source reaches it the same way:

{{< java-snippet file="BigtableExamplesEmulatorSource.java" tag="bigtable-examples-emulator-source" >}}

The project and instance ids are opaque path segments to the emulator; neither has to exist. It
implements `MutateRows`, `CheckAndMutateRow`, `ReadModifyWriteRow`, `ReadRows` and the table admin
surface, which is enough to develop against — but it validates far less than the service does, so
a mutation it accepts is not evidence that Bigtable would.

One read-path difference is worth knowing while developing: the emulator models no tablets, so it
offers almost no split boundaries and a job against it runs on **one** split whatever the
parallelism. Reading in parallel is something only real Bigtable shows.
