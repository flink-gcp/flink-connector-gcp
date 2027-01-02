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

# ADR-0231: The Spanner table sink runs a DELETE as partitioned DML where it selects the same rows, and by key otherwise

- Status: Accepted
- Date: 2027-01-02
- Issues: [#2007], [#2632], [#2633]
- Modules: spanner (`table`, `table.sink`, `table.source`)
- Current behavior: `docs/content/docs/connectors/table/spanner.md` § DELETE, UPDATE and TRUNCATE TABLE

## Context

Flink SQL has batch statements that change existing rows, and a table sink opts into each through an ability interface.
None of this project's sinks implemented any of them, and [#2007] asked which should.
The Flink facts below were read in the 1.20.6 and 2.4.0 sources, and the results measured against the emulator on 2027-01-01 and 2027-01-02.

- **A delete can be handed to the sink whole.**
  For `SupportsDeletePushDown`, Flink resolves the `WHERE` clause into filters and asks the sink to accept all of them or none.
  A `DELETE` without a `WHERE` clause arrives as an empty list, or is not offered at all if the table has a computed column.
  An accepted delete, like `SupportsTruncate`, runs in the process that submits the statement and not in a job.
- **The filters can select more rows than the statement.**
  Flink first removes a condition it takes for always true, and it treats every primary-key column as `NOT NULL`.
  Spanner lets a GoogleSQL key column hold `NULL`, and the `spanner` catalog has to declare such a column `NOT NULL` too.
  In a prototype that accepted the empty list, `DELETE FROM t WHERE tenant IS NOT NULL` deleted the row whose `tenant` was `NULL`, without an error.
- **The sink is not told about an `OPTIONS` hint.**
  Flink applies the hint to the scan of the statement and creates the sink from the table's own options.
  A hinted read timestamp would be lost without an error, and a hinted `table` would read the keys of one table and change those rows of another.
- **Otherwise the statement becomes a scan and a write.**
  For `SupportsRowLevelDelete` and `SupportsRowLevelUpdate`, the sink names the columns it requires, and the job hands it rows holding those columns only, in the order the sink listed them.
  The sink learns which columns an `UPDATE` assigns, but not the expressions.
- **Flink's generated code replaces an unexpected `NULL`.**
  It does not check a `NOT NULL` column and writes a default value, such as an empty string, in place of a `NULL`.
  In a prototype, `DELETE FROM t WHERE total = 10` on a row whose key was `NULL` deleted the row whose key was the empty string, which did not match, without an error.
  Flink's not-null enforcer runs after that code and does not see the `NULL`.
- **State handed to a source can be lost.**
  If a plan scans a table twice, Flink rebuilds one source from the table's options.
  Its optimizer can also add the second scan, for a correlated subquery.
- **Spanner limits a commit to 80,000 mutations.**
  Partitioned DML has no such limit for a table as a whole.
  It is atomic per partition, applies each partition at least once, and reports a lower bound of the row count.

## Decision

**`TRUNCATE TABLE` runs one partitioned DML statement, `DELETE FROM <table> WHERE true`.**
It reads no row through Flink, and it is idempotent, which its at-least-once execution requires.

**A `DELETE` runs as partitioned DML if two things prove that it selects the rows the statement does.**

1. The scan that Flink planned for the statement reads this table without a timestamp bound.
   The source records it in a thread-local variable, which the sink consumes.
   Flink converts the scan and offers the filters in one call, and its own channel from a source to its sink does not reach a pushed-down delete.
   If that order ever changes, nothing is recorded and the statement is scanned.
2. Every filter has a translation whose result is the same in Flink and in both dialects.
   Values are bound as parameters.
   The list of forms is short on purpose, and an emulator test compares every operator and type with Flink's evaluation of the same rows.
   A column whose value the condition evaluates must also have the declared type in Spanner, because Spanner converts a parameter to the type of its column.

A `DELETE` that fails either runs as a job.

**Any other `DELETE`, and every `UPDATE`, scans the matching rows and writes them by key through the existing `BatchWrite` sink.**
The rows carry the declared primary key and, for an `UPDATE`, the assigned columns.
An `UPDATE` uses Spanner's `update` mutation.
With `insertOrUpdate`, a row deleted after the scan would come back holding only the written columns.

**A `DELETE` or an `UPDATE` is refused while planning unless Spanner keeps `NULL` out of every column that is `NOT NULL` in the Flink table.**
Then a condition that Flink removed was true, and its generated code has no `NULL` to replace.
The sink reads the declarations from `INFORMATION_SCHEMA`, and refuses the statement if it cannot.
The declarations decide and not the data, because a row with a `NULL` could be written between a check and the scan.

**A job that could address the wrong row is refused while planning.**
That covers a table without a declared primary key, a declared key with other columns or another order than Spanner's, a key column declared as `TIMESTAMP_LTZ` below precision 9, whose truncated value names a different key, and a key column with a declared length while Flink is configured to trim or pad values to it.
Spanner answers the delete of an absent key with success, so a `DELETE` with such a mistake would not surface at run time, and an `UPDATE` would change another row if the altered key exists.
A statement whose hint makes a scan of the changed Flink table read another Spanner table is refused as well.
The source passes every scan to the sink, which compares them by the Flink table, because Flink can convert the scan of a subquery before the one of the changed table.
Flink keeps one such value for the statement, so a job is refused too if the source of another connector set it first or replaced it.
An `UPDATE` also refuses to assign a key, generated or computed column, and refuses a table with a generated key column, because Spanner accepts no value for it.

**Repeating a job whose condition or value depends on what it changes is the user's to make safe, with `scan.timestamp-bound.read-timestamp`.**
The connector cannot recognise such a statement, because its sink receives neither the condition nor the assigned expressions, and it cannot pin the snapshot itself.
The table option survives the rebuild of the source, which `SpannerRowLevelModificationITCase` holds with a statement that scans the table twice.

## Consequences

- A `DELETE` that runs as a job costs a read and a write per row, and so does every `UPDATE`. The difference in speed from partitioned DML has not been measured against Spanner.
- Planning a `DELETE` or an `UPDATE`, even with `TableEnvironment.explainSql`, needs access to Spanner from the submitting process.
- `TableEnvironment.explainSql` throws for a pushed-down `DELETE`, because Flink has no plan for one.
- A job is not a transaction: a row changed between the scan and the write is deleted or overwritten, and an `UPDATE` of a row deleted in between fails with `NOT_FOUND`.
- A GoogleSQL table whose key columns are not declared `NOT NULL` can be truncated and queried, but a `DELETE` or an `UPDATE` has to run in Spanner. Revisit if Flink lets a source or a sink see the `NULL`, or lets a key be nullable.
- The check covers the changed table only. A subquery on another table with such a declaration can still return a wrong value, as it does in a query.
- A call from the submitting process opens its own client. Writer options that describe batching, ordering and recovery do not apply to it, and it reports no Flink metrics or spans.

## Alternatives declined

- **Run every `DELETE` as a job.**
  An earlier revision did, because of the removed conditions. It transfers every deleted row through Flink, which the nullability check makes unnecessary.
- **Translate more conditions.**
  `OR` and `IN` were left out to keep the first list small, and they have no known difference in meaning.
  Floating-point values and the order of strings can compare differently, a PostgreSQL `numeric` can hold a value that fails a scan, and a `TIMESTAMP` literal or `CURRENT_TIMESTAMP` reaches the sink unevaluated.
  Revisit when a user needs one of them.
- **Let the scan of a row-level statement fail at an unexpected `NULL`, instead of refusing the table.**
  An earlier revision did, so that a table with a nullable key could be changed as long as no key held `NULL`.
  The scan does not read a column that only a removed condition named, and the rebuilt source has lost the instruction to fail.
- **Refuse a `NULL` in a `NOT NULL` column in every scan.**
  That would break queries that work today.
- **Run an `UPDATE` as partitioned DML.**
  The sink does not receive the assigned expressions, so it has no statement to send.
  Revisit if Flink adds them to `SupportsRowLevelUpdate`.
- **Warn about or refuse a statement that is not safe to repeat.**
  The sink cannot tell it from one that is.

## Other connectors

[#2007] covers every table sink, and the answer differs by service.

- **BigQuery**: `TRUNCATE TABLE` and `DELETE` are tracked in [#2007]. `UPDATE` is not built: it needs a staging table and a `MERGE`. Revisit on a user's request.
- **Bigtable** and **Firestore**: tracked in [#2632] and [#2633].
- **Pub/Sub** and **Cloud Tasks**: nothing to build, because a published message or a task is not a row a statement can address.

[#2007]: https://github.com/flink-gcp/flink-connector-gcp/issues/2007
[#2632]: https://github.com/flink-gcp/flink-connector-gcp/issues/2632
[#2633]: https://github.com/flink-gcp/flink-connector-gcp/issues/2633
