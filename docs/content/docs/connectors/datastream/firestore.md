---
title: Flink Firestore Connector for the DataStream API
linkTitle: Firestore
description: "Read and write Google Cloud Firestore from Apache Flink with the DataStream API, in Native mode and in Datastore mode."
type: docs
weight: 60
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

# Firestore connector

The connector reads and writes a Firestore database in Native mode or in Datastore mode.
A bounded source reads a whole collection group or one query at a single snapshot time, and finishes.
An at-least-once sink applies one document write per record, through the client library's `BulkWriter`, which batches writes into `BatchWrite` requests and throttles them to Firestore's ramp-up guidance.
A second bounded source and a second at-least-once sink read and write a database in Datastore mode; [Datastore mode](#datastore-mode) covers both.

The Datastore-mode source and sink live under their own package root, `io.github.flink.gcp.connector.datastore`, and reach the database through the Datastore client library.
Every option is listed on the [Firestore options]({{< relref "docs/reference/firestore" >}}) page.

## Credentials

Both sources and both sinks use Application Default Credentials when neither `serviceAccountKeyFile(...)` nor `emulatorEndpoint(...)` is set.
Set the key file only when the job must select a service-account JSON key that the runtime environment cannot supply through ADC.

{{< java-snippet file="FirestoreConnectorCredentials.java" tag="firestore-connector-credentials" >}}

The connector serializes only the path into the job graph, and each TaskManager reads the file when a writer or a source reader starts; the JobManager reads it too, whenever it creates or restores the source's enumerator.
A deployment must therefore mount the same path in every container that runs the job.
`serviceAccountKeyFile(...)` and `emulatorEndpoint(...)` are mutually exclusive, because the emulator channel carries no credentials.
A loading failure is sanitized, so neither the path nor the key's contents enter the exception.

The client library also reads the `FIRESTORE_EMULATOR_HOST` environment variable on its own, and sends every request to the host it names, over plaintext, with the emulator's placeholder token in place of the job's credentials.
The connector keeps that behaviour where the library would apply it: a writer or a source that starts in an environment carrying the variable, with neither `emulatorEndpoint(...)` nor `endpoint(...)` configured, sends every request to that emulator, and logs a warning naming the variable and its value; the variable must then hold the emulator's `host:port`, or the client fails to start with a message naming it, and a `dns:///` or `http://` prefix, which the library could not dial, is accepted as in `emulatorEndpoint(...)`.
With an emulator endpoint configured, the variable is ignored, with a warning naming both.
With a production endpoint configured, the client fails to start instead, as [Regional and private endpoints](#regional-and-private-endpoints) describes.
Either way the client runs on the connector's own channel and event-loop group ([gRPC threads and job shutdown]({{< relref "docs/connectors" >}}#grpc-threads-and-job-shutdown)).
Without either, a job reaches the Firestore service, so unset the variable unless the job is meant to reach the emulator.
With `GOOGLE_API_USE_CLIENT_CERTIFICATE=true`, the client libraries still read the client-certificate configuration while an emulator client of either mode is built, for a TLS channel provider the emulator client never uses, so a `GOOGLE_API_CERTIFICATE_CONFIG` that names a missing file makes the client fail to start, while with the variable unset and no certificate configuration in its default location the client starts (measured 2026-11-27 and 2026-11-28); the emulator channel itself stays plaintext.
The Datastore-mode source and sink are not exposed to the same lookup: they always give their clients a host, the service's own or the emulator's, and the Datastore client library takes its endpoint from `DATASTORE_EMULATOR_HOST` only when none is given.

The identity the job runs as needs permission to read documents for the sources, and to create, update and delete them for the sinks; [`roles/datastore.user`](https://cloud.google.com/firestore/docs/security/iam) carries all four, in either mode (the Datastore-mode sink also reads, through the lookup it makes before routing an update's `NOT_FOUND`), and `roles/datastore.viewer` is enough for a job that only reads.
Nothing creates anything else: collections and kinds need no creating, and the database must exist.

## Regional and private endpoints

Both sources and both sinks reach the service's global endpoint, `firestore.googleapis.com` in Native mode and `datastore.googleapis.com` in Datastore mode, unless `endpoint(...)` names another one.
The endpoint the builder takes is a production endpoint, which the clients reach over TLS with the job's credentials: a regional or multi-regional endpoint such as `firestore.us-east1.rep.googleapis.com` or `datastore.us-east1.rep.googleapis.com`, or a Private Service Connect endpoint.
It is written as `host`, `host:port`, `https://host` or `https://host:port`, with an IPv6 address in brackets, and a value without a port takes 443.
The builder refuses `http://`, any other scheme, a path, user information, a port outside 1..65535, and a host that is not a host name of ASCII letters, digits, hyphens and dots or an IP address when it is given the value; it does not check that the host exists, so whether the endpoint serves the database is the service's answer.
The service answers a request sent to a regional endpoint that does not serve the database, such as one of another region, with `PERMISSION_DENIED: Not authorized.` in both modes (measured on 2026-12-12); a missing grant gets the same status, so with an endpoint set the Datastore-mode sink names the endpoint beside the grant as a possible cause when the service refuses a commit.

{{< java-snippet file="FirestoreConnectorEndpoint.java" tag="firestore-connector-endpoint" >}}

Every client the connector builds follows the endpoint: the sink's writer, the source's planner and readers, the Table API lookup, and in Datastore mode also the HTTP client that the planner's query splitter calls.
Whoever sets an endpoint therefore chooses where the job's access token is sent: the clients present the configured or application-default credentials to that host, and any host with a valid certificate for its name receives them, even when the request then fails.
The connector checks the value's form, not who may set it, so an endpoint is a setting for the job's authors, and a SQL deployment that lets untrusted users write `OPTIONS` hints on tables it defines for them lets them redirect those tables' credentials.
Flink's `table.dynamic-table-options.enabled = false`, set where those users cannot change it in their session, refuses hints only on the tables a statement reads: measured on Flink 1.20.6 and 2.2.1, a hint on an `INSERT` target still reaches the sink whatever the option's value, so such a deployment has to keep those users' hints from setting an endpoint on the tables they write to by other means, such as by checking their statements before they reach Flink.
The endpoint moves the API calls only, not the requests the credentials make to obtain an access token, so a network that admits only the API endpoint must still let those through.
`endpoint(...)` and `emulatorEndpoint(...)` are mutually exclusive, and `serviceAccountKeyFile(...)` combines with an endpoint as it does with the global one.

In Native mode, a client configured with an endpoint fails to start in a process whose environment sets `FIRESTORE_EMULATOR_HOST`, whatever its value.
The client library reads the variable while it builds the client and replaces the channel and the credentials with the emulator's, so the client would otherwise send every request to the emulator over plaintext without the job's credentials.
The Native-mode client takes the endpoint on its channel rather than as the library's host, because the library opens a plaintext channel without credentials for any host whose name contains `localhost`; the library's tracing, when enabled, therefore records the global host in its `settings.host` attribute ([ADR-0213]({{< param BookRepo >}}/blob/main/docs/adr/0213-connectors-reach-a-configured-production-endpoint-over-tls.md)).

## Lineage

Both sources and both sinks implement Flink's `LineageVertexProvider`, and extraction opens no client.
A collection-group scan reports the group, with namespace `firestore://{project}/{database}`, the group id as its name, and a `gcp` physical-resource facet.
A Datastore-mode source whose kind is known when the job is built (a `kind(...)`, or a `query(...)` naming exactly one kind) reports the kind as its name, with namespace `datastore://{project}/{database}`, followed by `/{namespace}` outside the default namespace; the namespace belongs there rather than in the name because a kind may contain `/` and a namespace may not.
A Native-mode source that reads a query reports an empty dataset list, and so do a Datastore-mode GQL query, which the service parses only when the read is planned, a Datastore-mode query naming no kind or several, and both sinks: a database does not establish which collections or kinds a query factory or a serializer will address, and extraction calls neither.
Flink 2.x extracts lineage automatically; Flink 1.20 supports direct inspection but not native listener delivery.

## Source

The Native-mode source is bounded: it reads a snapshot of the database and finishes.
Bounded is not batch-only; the source runs inside a streaming job too, and ends there.
The Datastore-mode source is described under [Reading in Datastore mode](#reading-in-datastore-mode).
It reads one of two things, set on the builder as `collectionGroup(...)` or `query(...)`.

A **collection-group scan** reads every document of every collection with one id, at any depth of the database.
The service cuts it into partitions, so the scan reads in parallel.

{{< java-snippet file="FirestoreConnectorSource.java" tag="firestore-connector-source" >}}

A **query** reads what one query of your own returns: filters, ordering, a projection, cursors, `limit` and `offset` are all honoured.
The service partitions only a whole collection group, so a query is read as one split, by one subtask.

{{< java-snippet file="FirestoreConnectorSourceQuery.java" tag="firestore-connector-source-query" >}}

The factory runs on the JobManager when the read is planned, and builds the query from the client the source hands it; a query addressing another database is refused.
An `offset` is resolved once, when the read is planned, into a position after the documents it skips, so the service reads and bills those documents then, as it would for the offset itself.
A `limitToLast` query reads the same documents in the reverse of its stated order, because the client library carries that reversal outside the query the source ships to its readers.

### One snapshot for the whole read

Every split reads at the same read time, so the job sees the database as it stood at one instant, whatever is written while it runs.
Without `readTime(...)`, the source takes the service's own time when it plans the read, rather than the JobManager's clock, which could run ahead of the service's: the service refuses a read time in the future.

The service keeps old versions for one hour, or for seven days when [point-in-time recovery](https://cloud.google.com/firestore/native/docs/pitr) is enabled, and a read time older than an hour must then fall on a whole minute.
The read time the source takes by default is the service's own, to the microsecond, so it is good for about an hour whatever the database's settings: a read that may run, or be restored, later than that needs point-in-time recovery and a `readTime(...)` on a whole minute.
Measured once on 2026-10-10, in both modes, on databases more than an hour old: without point-in-time recovery, a read time about an hour old or older was refused with `FAILED_PRECONDITION` ("The requested 'read_time' is too old."), whole minute or not; with it, such a read time on a whole minute was answered and one with seconds or microseconds was refused with `FAILED_PRECONDITION` ("The requested 'read_time' is not a whole minute.").
With point-in-time recovery the whole-minute rule began between 59 minutes 33 seconds and 59 minutes 51 seconds back, so a microsecond read time a little under an hour old may already be refused; without it, the refusal began between 59 minutes 43 seconds and 60 minutes 1 second back.
A read time from before the database was created is refused with `INVALID_ARGUMENT` ("The requested 'read_time' cannot be before database creation time.").
Rounding the default down to a minute was declined, because it would hide what was written in the minute before the job started.
A configured read time outside that window fails the job when it plans the read.
The window keeps moving while the job runs, so a read that takes longer than the window, or a restore from a checkpoint that recorded the plan and is older than it, fails every remaining read with an error naming the split and the read time.
Such a job has to start over; nothing can resume a snapshot the service no longer holds.

A configured read time is truncated to the microsecond: the API takes only a microsecond-precision read time, so a finer instant could never be read as given, and `Instant.now()` carries nanoseconds on some platforms.
Truncation picks the latest microsecond at or before the one given.
That time sees every write made at or before the one given, because the API requires a precondition's update time to be microsecond-aligned, which implies update times are whole microseconds; they are, on the emulator and on the service, where a read at a document's update time sees the write and a read one microsecond earlier does not (measured 2026-10-10).

The plan, and with it the read time, is recorded in the enumerator's checkpoint.
If a failover rebuilds the split enumerator before a checkpoint has recorded the plan, the read is planned again, at a new read time unless `readTime(...)` is set, and a sink that already wrote the first attempt's records then holds records of two snapshots.
A JobManager failover rebuilds the enumerator; under the default scheduler, a task failure does not.
A checkpoint taken before planning finished records no plan.
Set `readTime(...)` when that matters.

### Splits, pages and recovery

A scan asks the service for `partitionCount` partitions, the source's parallelism by default.
It is an upper bound: a small collection group comes back in fewer partitions, and the subtasks left without one finish immediately, which the JobManager logs.
Asking for more partitions than subtasks lets a subtask that finishes early take another partition while a slower one is still reading.
The partitions are cut by document name at the time of planning, not at the read time, because the partitioning call carries none, as the client library's never did; that moves nothing, because together they cover every name, so a document of the snapshot falls in exactly one of them.
An Enterprise-edition database does not partition: the service answers the partitioning call with `FAILED_PRECONDITION` ("Service not implemented for Enterprise DB: PartitionQuery", measured 2026-11-07), so a scan that asks for more than one partition fails when it is planned, with a message naming the setting.
Read such a group with `partitionCount(1)`, which takes no partitioning call and reads the group in one subtask.

A reader fetches a split in pages of `pageSize` documents, one request each, continuing after the last document of the page before.
The position after a document is taken in the query's own ordering, then by each field the query filters with an inequality (`!= null` and `!= NaN` included), then by document name, so every page has to read the query in that order, the first page included.
The source therefore writes that ordering into every query before it reads it.
The service applies the same ordering to a query that states none in a Standard-edition database, but answers such a query in no particular order in an Enterprise-edition database, where a read of more than one page would otherwise skip documents ([#2088]({{< param BookRepo >}}/issues/2088)).
The written ordering is the one the service applies anyway, so it needs no index the query did not already need.
In an Enterprise-edition database, ordering by a field also narrows a not-equal query: an unordered `!=` or `!= null` query there also matches documents that lack the field (measured for both; [ADR-0197]({{< param BookRepo >}}/blob/main/docs/adr/0197-the-firestore-scan-pushes-equalities-as-necessary-conditions.md)), while the ordered one, like any such query in a Standard-edition database, does not.
A stored null still matches an ordered `!=` query in an Enterprise-edition database, and matches no ordered `!= null` query.
The source reads the narrower result on every page; before [#2088]({{< param BookRepo >}}/issues/2088), a read of such a query longer than one page was not consistent either way: a `!=` query's first page alone was unordered, and a `!= null` query repeated and skipped documents.
The client library retries a page whose stream breaks, from the page's last document, without lowering its limit; the reader keeps only the documents the page asked for, and the next page reads the rest.
A page is held in memory whole before any of its documents is handed on, so `pageSize` times the largest document is what one fetch ordinarily holds; lower it for large documents.
Until the reader cuts it, a retried page holds the retry's documents as well, up to one page more for each break, so a fetch that meets breaks can briefly hold a multiple of that bound.

A checkpoint records, for each split being read, the query that is left: its start moved to just after the last document the job has passed, its `limit` reduced by the documents already passed, and its `offset` dropped.
A restore resumes there, without reading a document twice and without skipping one.
The one query this cannot continue is one whose projection leaves out a field it orders by or filters with an inequality (`<`, `<=`, `>`, `>=`, `!=`, `not-in`, `!= null`, `!= NaN`), because the position after a document is made of those fields' values.
The source reads a document when it plans the read, and refuses such a query then, with a message naming the field to add.

The design, and the alternatives it declined, are recorded in [ADR-0173]({{< param BookRepo >}}/blob/main/docs/adr/0173-the-firestore-source-reads-partition-cursor-ranges-at-one-read-time.md).

### Deserialization

A `FirestoreDocumentDeserializationSchema` turns each document into zero or more records.
It receives the client library's `DocumentSnapshot`, whose read time is the job's and which holds only the projected fields when the scan sets `select(...)`.
The source passes the library's decoding of the values through unchecked.
A reference value decodes to the client library's `DocumentReference` (the sink writes one from a `FirestoreDocumentReference`).
Besides that and the other types the sink writes, a field can decode to a `Blob` with a BSON binary subtype and, in an Enterprise-edition database, to one of the library's BSON value classes (`MinKey`, `MaxKey`, `RegexValue`, `BsonObjectId`, `BsonTimestamp`, `Int32Value`, `Decimal128Value`), which the Firestore API carries as a reserved single-key map such as `{"__int__": 5}`; a Standard-edition database refuses to store those classes ([#1589]({{< param BookRepo >}}/issues/1589)).

{{< java-snippet file="FirestoreConnectorSourceDeserializer.java" tag="firestore-connector-source-deserializer" >}}

A document that produces no record is skipped, counted in `recordsSkipped`, and still passed: a restore does not read it again.
A deserializer that throws fails the job, and the document is read again after the restore.

### Source metrics

Registered on the Native-mode source reader's and split enumerator's metric groups.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a failover or a restart builds adds to the counters the first one registered.
A JobManager failover, or a JobManager that loses and regains leadership, starts them again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsIn` | counter (Flink standard) | Documents handed to the deserializer, one per document whatever it produced, counted before it runs |
| `documentsRead` | counter | Documents the reader handed on from its pages, counted when a page arrives; a page the client library's retry overfilled counts only what the reader kept |
| `recordsSkipped` | counter | Documents the deserializer produced no record for |
| `splitsAssigned` | counter | Splits the enumerator handed to a reader |
| `splitsReturned` | counter | Splits a failed reader gave back to the enumerator |
| `readsPlanned` | counter | Planning calls that completed: one each time an enumerator's planning call completes, none for one restored from a checkpoint that recorded the plan. A checkpoint that starts after a rise records the plan unless the job restarts first, so once such a checkpoint has completed with no restart in between, a further rise means the plan was recomputed; in a run started from a savepoint or a checkpoint that recorded the plan, any rise does. Inside a `HybridSource`, each sub-source that plans adds its own rise |

### Not here yet

There is no unbounded source; [Change data capture](#change-data-capture) explains why.

## Sink

### The destination is a database, not a collection

The sink is configured with a `DatabaseDestination`: a project and a database id, `(default)` unless another is named.
Which document a record goes to is not configured at all.
The serializer returns a `FirestoreWrite`, and a write names its own document by a path relative to the database, such as `orders/o-1` or `customers/c-1/orders/o-1`.
One sink therefore writes to as many collections as its serializer produces, and there is no destination resolver to configure.
There is nothing to create either: Firestore creates a collection with its first document, and creating a database is a provisioning step outside a job's reach.

{{< java-snippet file="FirestoreConnectorSink.java" tag="firestore-connector-sink" >}}

### Operations and field values

A `FirestoreWrite` is built by one of six factories.

| Factory | Effect |
|---|---|
| `set` | Replaces the document, creating it if it is missing |
| `setMerge` | Merges the fields into the document, creating it if it is missing; a nested map is merged key by key |
| `create` | Creates the document; refused with `ALREADY_EXISTS` if it exists |
| `add` | Creates a new document in a collection under an id the write draws; never replaces an existing document |
| `update` | Replaces the named top-level fields of an existing document; refused with `NOT_FOUND` if it is missing |
| `delete` | Deletes the document; deleting a missing document succeeds |

`add` takes a collection path, such as `users/alice/orders`, and draws a document id of 20 letters and digits from a `SecureRandom`, as the client library does for `CollectionReference.add`.
The write is a `create` of that document, so Firestore refuses it with `ALREADY_EXISTS` rather than replace a document the id happens to name.
The sink then sends the record again under a new id instead of routing it.
That refusal also answers the library's retry of a create that was applied but whose answer was lost, and the sink cannot tell the two apart without reading the document, so the retry leaves the record stored twice, under two ids.
A `set` under an id the serializer draws itself would never be stored twice by a retry, but it replaces whatever document the id names.

Every field name is literal in every operation.
`a.b` names one top-level field whose name contains a dot, never field `b` inside map `a`, although the client library would read an update's keys as dotted paths.
One spelling meaning two things depending on the operation is the confusion this rules out.
To change one key of a nested map, use `setMerge`.

A field value is `null`, a `String`, `Long`, `Double`, `Boolean`, `com.google.cloud.Timestamp`, `GeoPoint`, `Blob`, `VectorValue` (from `FieldValue.vector(double[])`) or `FirestoreDocumentReference`, a `List` of values, or a `Map` from non-empty field names to values.
An `Integer`, a `Float`, a `java.util.Date` and a `java.time.Instant` are accepted too, and converted when the write is built to the `Long`, `Double` or `Timestamp` they are sent as, which is what `getFields()` returns.
A `Date` or an `Instant` outside the years 1 to 9999 is rejected, and a `java.sql.Timestamp` is converted with its nanoseconds, of which Firestore stores the microseconds.
A `Date` before 1970 that is not a whole second is written correctly only through this conversion: the client library sends one with a negative nanosecond count, which the emulator refuses as an invalid timestamp ([googleapis/google-cloud-java#14635](https://github.com/googleapis/google-cloud-java/issues/14635)).
Any other value is rejected when the write is built, which the sink reports as a failure to serialize that record.
The check runs then because the client library throws on a value it cannot encode, such as a `Short` or a `byte[]`, without naming the field, and a failure there fails the job instead of reporting that record.
Write a `short` as a `Long` and bytes as `Blob.fromBytes(...)`.
A `BigDecimal` or an enum constant is rejected too, although the library would store it as a string: write its `toString()` or `name()` when a string is what the document should hold.
A reference to a document is written as `FirestoreDocumentReference.of("users/alice")`, and Firestore stores it as a reference value, which the source hands back as the client library's `DocumentReference`.
The library's own `DocumentReference` is rejected, because it belongs to one client and cannot be serialized; the sink makes one from its own client when it sends the write, so a reference always points into the database the sink writes to.
A `Blob` must have subtype 0, and the library's BSON value classes (`Int32Value`, `Decimal128Value` and the rest) are not accepted.
The library encodes both as a reserved map rather than as the value itself, and the sink's request-size accounting does not count that form ([#1589]({{< param BookRepo >}}/issues/1589)).
A document the source read can therefore hold a value the sink refuses: a subtyped `Blob`, which a Standard-edition database stores too, or one of the classes an Enterprise-edition database stores.
A reference read by the source arrives as the library's `DocumentReference`, which the sink refuses too; a pipeline that copies documents writes it back as `FirestoreDocumentReference.of(reference.getPath())`.

Firestore's own limits stay the service's to enforce.
A document over 1 MiB, a reserved `__name__`-style field or document id, or a map nested more than 20 levels deep is refused with `INVALID_ARGUMENT`, and the next section says what the sink does with that.
A Standard-edition database may also refuse an array directly inside an array with `INVALID_ARGUMENT: Nested arrays are not allowed`, as Google's documentation says; only an Enterprise-edition database is documented to store one, and the emulator stores one too.
The service has answered both ways in a Standard-edition database: it stored one on 2026-10-10 and 2026-10-24 and refused one on 2026-10-17.
The sink does not know the database's edition, so it leaves that refusal to the service too.

`update` and `delete` also take a `lastUpdateTime` precondition: the write applies only if the document was last updated at exactly that time, and Firestore refuses it with `FAILED_PRECONDITION` otherwise.
That is the only precondition the client library exposes publicly.
`FieldValue` transforms such as `serverTimestamp()` and `increment()` are not supported yet; the reopen condition is recorded on [#355]({{< param BookRepo >}}/issues/355).

### How the sink writes

Each writer subtask holds one `BulkWriter` and hands it every write.
The library sends a request once it holds 20 writes (10 once it holds a retried write, and fewer under a [starting rate](#throttling) below 20), or when the writer asks it to.
It sends on no timer, and a write it retries after a backoff joins whatever batch is open at that moment, so the writer asks on every pass of every wait: at each checkpoint barrier, and whenever its in-flight bounds are full.
It also asks before the writes since the last request would pass 9 MiB on the wire, because Firestore documents a 10 MiB limit on an API request, and 20 documents of up to 1 MiB each can exceed that.
The service did not enforce that limit when measured: it applied a request of about 10.5 MiB (twelve documents of 900 KiB, 2026-10-10), so the budget is a margin under the documented figure, not a measured ceiling.
The writer counts a write's size as the protobuf message the library sends for it, masks and preconditions included; Firestore's storage-size formula, the unit of the 1 MiB document limit, can undercount that by half for a document of many small fields.
A retried write rejoins a later batch outside that count, where the library's own cap of 10 MiB per batch applies; a single write larger than that is sent alone.

The writer bounds what it has handed over and not yet seen answered, by count (`maxInFlightWrites`) and by size (`maxInFlightBytes`), and yields to the Flink mailbox at either bound.
The client library offers no backpressure of its own: past 500 pending writes it queues further ones without limit.
`maxInFlightWrites` is therefore capped at 500, and defaults to half that, for the reason the [pending-operation leak](#the-client-librarys-pending-operation-leak) section gives.

Returning `null` from the serializer skips the record: it is written nowhere, is not a failure, never reaches the failure handler, and is counted by `recordsSkipped`.
Throwing marks the record as failed and routes it instead.
This is the same contract every connector here follows.

## Delivery guarantee

See [Write and key-collision semantics]({{< relref "docs/connectors/delivery-guarantees" >}}#write-and-key-collision-semantics) for the comparison with the other connectors.

The sink is at-least-once and stateless.
At each checkpoint barrier it sends everything the library holds and waits until every write is answered, so a completed checkpoint means every record up to it was applied, skipped by the serializer, or handed to the failure handler.
A record can nonetheless reach the database twice: after a job restart, and also within one attempt, when the library retries a request whose outcome never arrived.
Which operation the serializer builds decides whether that matters.

| Operation | Same write replayed |
|---|---|
| `set`, `setMerge` | Idempotent for that write |
| `delete` | Idempotent, and deleting a missing document succeeds |
| `create` | Refused with `ALREADY_EXISTS`, routed to the failure handler |
| `add` | Stored again under a new id: a restart's serializer draws a new id, and the library's retry is refused and sent again under one |
| `update` | Idempotent, but if the document was deleted in between, Firestore answers `NOT_FOUND`, which fails the job |
| Any write with `lastUpdateTime` | Refused with `FAILED_PRECONDITION`, because the first application changed the update time; `preconditionFailurePolicy` decides |

Two consequences are worth planning for.
Under the default `FailureHandler.failJob()`, a stream of `create` writes fails again on every restart whose replay reaches a create that had already been applied; a handler that drops or dead-letters is what lets such a job recover.
The same holds for conditional writes, with `preconditionFailurePolicy(ROUTE_TO_FAILURE_HANDLER)` in addition.

This per-write property is not an ordering guarantee.
The library sends several requests at once, `BatchWrite` applies the writes of one request in no guaranteed order, and a failed write is retried in a later request.
By default, two writes to the same document can therefore be applied in either order, even within one subtask; a `set` followed by a `delete` can leave the document in place.

`FirestoreWriterOptions.builder().orderingMode(OrderingMode.PER_KEY)`, passed to the sink builder's `writerOptions`, makes each subtask apply writes to one document in the order it received them.
The writer then holds a write back while an earlier write to the same document is unanswered, and sends it once that write is applied or routed to the failure handler; a write parked to be [confirmed alone](#invalid-writes-are-confirmed-alone) keeps its place until the solo re-send is answered.
Writes to other documents are not held back, and an `add` is never held, because its drawn id names a document no other write addresses.
The order is only as good as the input's: it is the order one subtask received, so the stream must already be ordered per document and keyed by document path before the sink.

The mode costs a round trip per held write.
A document written n times in a row takes n round trips, one after another, where the default would send them together.
Measured against the service from one writer outside Google Cloud (2026-10-27), 100 writes to one document took about 44 seconds in `per-key`, against about 3 seconds without it, where the document ended at an earlier write in each of four runs; 2,000 writes to distinct documents took the same time in both modes, and 200 documents changed five times each took about 1.3 times as long on average.
Held writes count against `maxInFlightWrites` and `maxInFlightBytes`, so a document written faster than one write per round trip fills the bounds, and the subtask's other documents then wait behind it; `bufferedWrites` shows how many writes are held.
Firestore itself [limits how fast one document can be updated](https://cloud.google.com/firestore/native/docs/best-practices#updates_to_a_single_document), by a rate that depends on the workload, so a stream that writes one document at a high rate meets contention with or without the mode.

There is no exactly-once mode.
Firestore offers a primitive that could support one (a transaction that binds a ledger document to its writes with an update-time precondition), and the design comment on [#355]({{< param BookRepo >}}/issues/355) records it, but [ADR-0104]({{< param BookRepo >}}/blob/main/docs/adr/0104-exactly-once-modes-use-service-native-replay-protection-and-pass-a-performance-gate.md) requires a concrete requirement that idempotent writes cannot meet, and correctness and performance gates, before one is built.

## Error handling

The client library retries a write itself (see [Retries](#retries)), so a failure that reaches the writer is one the library gave up on.
The writer sorts those three ways.

**Sent again under a new id**: `ALREADY_EXISTS` for an `add`, which is not the record's failure, because the existing document was left in place.
`idsRedrawn` counts these re-sends, and neither `numRecordsSendErrors` nor `errorClass` sees them.
If ten ids drawn for one record are refused in a row, the job fails, because chance does not explain that.

**Routed to the `failedWriteHandler`**, because the service refused this one write and would refuse it again:

- `INVALID_ARGUMENT`, after it is confirmed alone (see below).
- `ALREADY_EXISTS` for a `create` whose id the serializer chose.
- `FAILED_PRECONDITION` for a write carrying a `lastUpdateTime`, only under `preconditionFailurePolicy(ROUTE_TO_FAILURE_HANDLER)`.

**Fails the job**: everything else, including those statuses on any other write, any status the library's retries gave up on, and a failure carrying no status at all.
`INVALID_ARGUMENT` may reach a handler that might drop it because gRPC defines it as problematic whatever the system's state. `ALREADY_EXISTS` for a create and a failed `lastUpdateTime` precondition do depend on state, but on a state the write itself chose: its own earlier application, or the precondition the pipeline set (the reasoning of [ADR-0076]({{< param BookRepo >}}/blob/main/docs/adr/0076-two-spanner-statuses-are-routed-and-a-request-failure-never-is.md)). No transient status ever reaches a handler, so an unstable service can never produce a dead letter.
A chain that carries a transient status anywhere is never routed, and the first classifiable status in the chain decides the rest.

{{< java-snippet file="FirestoreConnectorFailedWritePolicy.java" tag="firestore-connector-failed-write-policy" >}}

### Invalid writes are confirmed alone

The library reports a failure of a whole `BatchWrite` request against every write the request carried, so an `INVALID_ARGUMENT` may describe the request rather than the write.
Measured against the service, one invalid write among five valid ones answered all six with `INVALID_ARGUMENT`, for each of the shapes above (2026-10-10); the emulator does the same for a reserved field name.
The writer therefore parks a write refused this way and, before the next record, re-sends each parked write as the only write of its request.
Only a refusal that repeats alone is routed; a write that succeeds alone is simply applied.
`parkedWrites` shows the queue, and `writesConfirmedAlone` counts every re-send, including those that turn out to be applied, which is the only trace a request refused as a whole leaves.
`ALREADY_EXISTS`, `NOT_FOUND` and `FAILED_PRECONDITION` came back for their own write only, with the other writes of the request applied, which is why those are acted on as they arrive.

### What does not reach the failure handler, and why

Measured against the emulator, one run, 2026-09-27, and confirmed row by row against the service, one run, 2026-10-10:

| What the write did | Status | What the sink does |
|---|---|---|
| `create` of a document that exists | `ALREADY_EXISTS` | Routed |
| A document over 1 MiB, a reserved field name or id, a map nested past 20 levels | `INVALID_ARGUMENT` | Confirmed alone, then routed |
| `update` or `delete` with a stale `lastUpdateTime`, whether or not the document exists | `FAILED_PRECONDITION` | **Fails the job** by default |
| `update` of a missing document | `NOT_FOUND` | Fails the job |
| `delete` of a missing document | *applied* | None |

An `add` whose drawn id names an existing document was measured on 2026-10-10 (one run, emulator): the create came back `ALREADY_EXISTS`, the existing document kept its fields, and the record was stored under a new id.

`preconditionFailurePolicy(ROUTE_TO_FAILURE_HANDLER)` moves the stale-precondition row into the failure handler, which then decides between failing, dropping and dead-lettering.
The default is `FAIL_JOB`, because it cannot lose a record: a stream in which every precondition fails says the pipeline reads stale update times, and shedding those records one at a time would hide that behind a green job.
The policy never covers a `FAILED_PRECONDITION` answering a write without a precondition.
That status then describes the database rather than the record; a database in Datastore mode refuses Firestore API writes with it, every write alike (measured 2026-10-10).
A stream made only of conditional writes to such a database would still have every write routed under the policy, which is one more reason the policy is an opt-in.

`NOT_FOUND` is never routed, although an `update` of a document deleted in the meantime is data.
The status does not say whether the document or the database is missing, and a job pointed at a database that does not exist sees it for every write, whether the id is well formed or not (measured 2026-10-10; the emulator serves any id), so routing it would drop every record of such a job.
A stream that can legitimately update documents that may be gone should use `setMerge`, which creates the document instead.

`maxConsecutiveRejections` fails the job once that many confirmed refusals arrive with no write applied between them, after routing each of them.
It matters only beside a handler that does not fail the job, dropping or dead-lettering, where it stops a stream whose writes Firestore refuses wholesale from being shed one record at a time.
`ALREADY_EXISTS` for a create and `FAILED_PRECONDITION` for a conditional write do not count toward it, because a restart's replay answers exactly those for every create and conditional write it repeats; without that, a replay window longer than the bound would fail the job again on every restart.
Records the serializer rejects do not count either: the bound is about Firestore's refusals.

The reasoning and the declined alternatives are in [ADR-0171]({{< param BookRepo >}}/blob/main/docs/adr/0171-the-firestore-sink-writes-through-bulkwriter-and-confirms-invalid-writes-alone.md).

### Dead-letter payloads

`FailedWrite.getPayloadBytes()` is the Java-serialized `FirestoreWrite`, not the Firestore `Write` protobuf.
The client library's conversion from Java values to the wire form is package-private or marked internal, so its supported public API offers no route to the protobuf; `FirestoreWrite` is the connector's own serializable value.
A handler that wants the write itself should take `FailureHandler<FailedWrite>` and read `getWrite()`; the bytes exist for the cross-connector dead-letter queue, which sees only the shared `FailedElement` view.

## Retries, throttling and metrics

### Retries

The client library retries a write refused with `RESOURCE_EXHAUSTED`, `UNAVAILABLE` or `ABORTED`, with a jittered backoff that starts at one second and grows by half up to a minute, except that after `RESOURCE_EXHAUSTED` it waits the full minute from the first retry.
`writeMaxAttempts` is the one part of that loop the library lets a caller decide; it counts the first attempt, and its default of 11 is the library's own ten retries.
The sink owns no retry loop, and this loop's backoff has no knobs, because the library exposes none.
A write the database keeps refusing with `RESOURCE_EXHAUSTED` can therefore take about ten minutes to exhaust the default budget, close to Flink's default checkpoint timeout, and every failed attempt counts as an answer, which while the sink waits comes about two minutes after the one before it at most (a minute of backoff and a 60-second attempt) plus any wait for the throttle, so the stall warning below stays silent; `writesRetried` is the signal that shows it, together with `errorClass.RESOURCE_EXHAUSTED.errors` once a write gives up.
Underneath, the library's transport also retries each `BatchWrite` call, and by default bounds each call, its own retries included, at 60 seconds.
The `retry*` options set that layer, as the Pub/Sub sink's options of the same names set its publish call; the [reference]({{< relref "docs/reference/firestore" >}}#transport-retries) lists the library's values they replace.
The two-minute gap above assumes those values: a longer `retryTotalTimeout` or per-attempt timeout lengthens it, and a gap past three minutes then logs the warning below for a write that is still being retried.
Zero per-attempt timeouts, which gax reads as no deadline, remove the bound on an attempt altogether.

A wait that goes three minutes without the library answering anything logs a warning naming the database and the writes in flight.
The sink does not fail such a wait, because every attempt is bounded by the `BatchWrite` call's timeouts unless they are set to zero.
The library can still stall on a defect of its own: its rate limiter throws, inside a scheduled task whose failure nothing reads, if the wall clock steps backwards, and it overflows after [a long pause](#a-long-pause-stalls-the-sink).
A streaming job's checkpoint timeout then fails the job, with a message that names nothing about Firestore; a bounded job has no such backstop, and the warning is what names the cause.

### Throttling

The library throttles itself to Firestore's 500/50/5 ramp-up guidance: it starts at 500 operations per second and raises the rate by half every five minutes.
The rate is per writer subtask, so a sink of parallelism 4 starts at 2,000 operations per second across the job.
The ramp stops at 10,000 operations per second.
`initialOpsPerSecond` and `maxOpsPerSecond` move the start and the end of the ramp.
`throttlingEnabled(false)` removes it: a subtask then sends at up to 20,000 operations per second from the start, and a database without the warm-up it paces may then answer a burst with `RESOURCE_EXHAUSTED`.
Either rate can be as low as 1.
A checkpoint waits for every write in flight, so a low ceiling lengthens checkpoints: the default `maxInFlightWrites` of 250 takes roughly 50 seconds at 5 operations per second.
Lower `maxInFlightWrites` with the ceiling to keep checkpoints short.
A starting rate below 20, the library's batch size, also becomes the size of the batches the writer sends, and stays so while the rate ramps up.

{{< java-snippet file="FirestoreConnectorTuning.java" tag="firestore-connector-tuning" >}}

Throughput is also bounded by the documents a stream writes to.
Firestore limits how fast one document can be updated, at a rate that depends on the workload, and document ids that increase monotonically, such as timestamps or sequence numbers, concentrate writes on one key range; the [best practices](https://cloud.google.com/firestore/docs/best-practices) page describes both.
A serializer that derives ids from a hash, or that spreads a hot document's updates across several documents, avoids both limits.

#### A long pause stalls the sink

The library's rate limiter overflows a 32-bit integer ([googleapis/google-cloud-java#15693](https://github.com/googleapis/google-cloud-java/issues/15693)).
It does so once the rate, multiplied by the seconds since the last request, passes about 2,147,483,647.
It then sends the writes it still has room for, at most one second's worth, and can then stop for up to as long as the pause in this table:

| Rate | Pause that stalls the sink |
|---|---|
| 10,000, the default ceiling | about 60 hours |
| 20,000, throttling disabled | about 30 hours |
| 100,000 | about 6 hours |
| 1,000,000 | about 36 minutes |

The sink always sets a ceiling on the rate, so at the default rates a job that keeps writing never gets there; a subtask that receives no record for that long does.
A `maxOpsPerSecond` near a thousand million can overflow without any pause, so do not set `Integer.MAX_VALUE` to mean no limit.

No write is lost.
If the stall outlasts the checkpoint timeout, the checkpoint that waits for the writes fails, and once Flink fails the job for it, the restart begins with a new rate limiter and replays the records.
A job that tolerates failed checkpoints restarts later, and one without checkpointing waits the stall out unless it is restarted by hand.
A lower `maxOpsPerSecond` makes the pause longer.

### The client library's pending-operation leak

The library never releases the pending-operation slot of a failed write: it frees a failed write's slot only in a handler for gax's `ApiException`, and a failed write completes with a `BulkWriterException`, which is not one.
After 500 failed writes in one `BulkWriter`'s life, it sends nothing more.
The writer counts the failures of its `BulkWriter` and, once nothing is in flight, replaces it before a submission could reach that ceiling.
A new `BulkWriter` starts its throttle's ramp-up again, and `bulkWritersReplaced` counts the replacements.
That cost is why `maxInFlightWrites` defaults to 250 rather than to the ceiling: the other 250 slots absorb failed writes, such as the creates a restart replays, without a replacement for each one.
`BulkWriterDefectsITCase` pins this defect, so a library release that fixes it fails that test.

### Sink metrics

Registered on the sink writer's metric group.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | Records handed to the client library. Counted once per record, never again for a retry or a solo re-send |
| `numBytesSend` | counter (Flink standard) | Their size in the `BatchWrite` request, computed from the protobuf message the library sends for each |
| `numRecordsSendErrors` | counter (Flink standard) | Records routed to the failure handler, whether the serializer rejected them or the service refused the write |
| `recordsSkipped` | counter | Records the serializer returned `null` for |
| `writesRetried` | counter | Write attempts the client library retried, one per write per retry |
| `writesConfirmedAlone` | counter | Writes re-sent alone to confirm an `INVALID_ARGUMENT`, whatever the verdict. A rise with no matching `errorClass.INVALID_ARGUMENT.errors` means requests refused as a whole whose writes were fine alone |
| `idsRedrawn` | counter | `add` writes sent again under a new id after `ALREADY_EXISTS`. Each is either a drawn id that named an existing document, which was left in place, or a retried create that had been applied, which leaves its record stored twice |
| `bulkWritersReplaced` | counter | Times the writer replaced its `BulkWriter` to clear the library's failed-write slots; each replacement restarts the throttle's ramp-up |
| `inFlightWrites` | gauge | Writes handed to the client library and not yet answered |
| `inFlightBytes` | gauge | Their size in the request |
| `parkedWrites` | gauge | Writes waiting to be re-sent alone to confirm an `INVALID_ARGUMENT` |
| `bufferedWrites` | gauge | Writes held back under `OrderingMode.PER_KEY` and not yet handed to the client library, because an earlier write to their document was unanswered when they arrived; always `0` under the default |
| `errorClass.CODE.errors` | counter | Failed writes by status code, `CODE` being a gRPC status name or `UNCLASSIFIED`, counted once a write's verdict is final |

There is no `batchesSent`: the library batches internally and exposes no hook for a request it sends.
There are no per-destination counters, because the sink writes any number of collections and that cardinality is the serializer's to choose.
`currentSendTime` is unset, as on the sibling sinks, because a request's latency covers unrelated writes.

## OpenTelemetry tracing

The Firestore client can record OpenTelemetry spans for the calls the connector makes through it.
`enableOpenTelemetryTracing()` on `FirestoreSink.builder()` or `FirestoreSource.builder()` turns that on for that sink or source, and `'opentelemetry-tracing.enabled' = 'true'` on a [`firestore` table]({{< relref "docs/connectors/table/firestore" >}}) turns it on for every direction the table is used in.
Left unset, the client records no spans.

The client library itself traces by default: given no instance, it reads the global OpenTelemetry instance each time a client's settings are built.
The connector does not let it.
Reading the global instance when nothing has registered one registers the no-op instance in its place, and a later registration in the same class loader then throws.
Which component opens a client first on a TaskManager is not fixed, so a Firestore client could decide whether another operator's code, or a library it calls, can register an SDK at all.
The connector therefore hands every client it opens the no-op instance unless tracing is enabled, and with tracing off the client neither reads the global instance nor records spans of its own into it, even when an OpenTelemetry Java agent is attached.
An agent's own instrumentation of gRPC channels is outside this setting, and the connector does not govern it.

### Where the instance comes from in Native mode

Without an argument, the client records into the global OpenTelemetry instance of each TaskManager, which `GlobalOpenTelemetry.get()` returns there.
An [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to the TaskManager JVMs provides that instance, and so does code that registers a global SDK on the TaskManager before the job's Firestore components start.
`enableOpenTelemetryTracing(OpenTelemetrySupplier)` records into an instance the job supplies instead; `OpenTelemetrySupplier` is in the `io.github.flink.gcp.connector.base.tracing` package of `flink-connector-gcp-base`.
The Pub/Sub page describes [what either choice requires]({{< relref "docs/connectors/datastream/pubsub" >}}#where-the-instance-comes-from) of the job, which is the same for every connector.

Each component that opens a client on the TaskManager calls the supplier once, as it starts, and fails to start if the instance has a no-op tracer provider, which is what the global instance is when no agent is attached and nothing registered one.
Those components are the sink's writer, the source's reader and the table's lookup function, and a `FULL` lookup cache, which calls it when the lookup opens, for the planning of every load, and once more for each load's read.
A `FULL` cache that gets a no-op instance therefore fails the lookup as it opens, before Flink schedules a first load whose failure lookups could miss.
The traced calls are the writer's batches, the reader's pages, each lookup, and a load's snapshot-time query, the query that probes it, and its pages.

Each of those components also fails to start, before it calls the supplier, if `FIRESTORE_ENABLE_TRACING` is set to `false` or `off`, in any case, in its process's environment.
The client library reads that variable and then records no spans into any instance, so the job would run without the spans it asked for.
With tracing off the variable changes nothing, since the client is given the no-op instance either way.

Planning a source's read is not traced.
The enumerator plans on the JobManager, where the instance the job configures for its TaskManagers need not exist, so its client is given the no-op instance whether or not tracing is enabled, and the enumerator never calls the supplier.

The SQL connector jar relocates the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance its client would record into.
The option and the builder methods are refused there when the job is planned; use the plain `flink-connector-gcp-firestore` artifact with its dependencies for tracing.
A [Pub/Sub dead-letter queue]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic) set as the sink's failure handler does not follow the sink's setting; it has a switch of its own.

### The spans the client records

The spans are the client library's, and their names and attributes may change with it.
For each library method a component calls, the library records a span named after it, such as `BulkWriter.Commit` for a writer's batch, `Query.Get` for a page or a planning query, and `DocumentReference.Get` for a lookup.
Against the service, the library's gRPC instrumentation also records a span of kind `CLIENT` for each RPC, named after the RPC, such as `google.firestore.v1.Firestore/BatchGetDocuments`.
An emulator client sends its calls over a channel the connector opens, which carries no such instrumentation, so against an emulator only the method spans are recorded.
A write the writer sends again goes out in a later batch, which has a span of its own, though two writes sent again can share one, and a lookup the table function retries is a call of its own; the spans count batches and calls, not records.
The sampler of the instance decides which spans are recorded and exported, and the spans carry resource names and the client's settings, such as its host, so review what an exporter sends before pointing it at a shared backend.
The connector adds no spans of its own.

## Datastore mode

A database in Datastore mode answers the Datastore API (`datastore.v1`) rather than the Firestore one, and refuses Firestore API writes.
The module reads it through a source of its own, `DatastoreSource`, and writes it through a sink of its own, `DatastoreSink`, which share nothing with the Native-mode source and sink beyond the credentials and emulator conventions above.
Both reach the database through the Datastore client library: the sink carries its entity and key types, and the source hands its `Entity` to the deserializer while taking a query in the API's own protobuf form.

### Keys address the entity

The sink is configured with the Datastore root's own `DatabaseDestination` (`io.github.flink.gcp.connector.datastore.DatabaseDestination`, not the Native-mode type of the same name): a project and a database id.
The Datastore API names the default database with an empty id and refuses the spelling `(default)`, so `DatabaseDestination.of(project)` and `DatabaseDestination.of(project, "(default)")` both address the default database with the empty id.
The serializer returns a `DatastoreMutation`, and its key names the entity: project, database, namespace, kind, ancestors and a name or an id.
One sink therefore writes to as many kinds and namespaces as its serializer produces, and nothing needs creating.
A key must address the sink's own project and database; one that does not is routed to the failure handler before it is sent, because the service would refuse the whole commit it joined (the emulator answers `INVALID_ARGUMENT`, "mismatched databases within request").

{{< java-snippet file="DatastoreConnectorSink.java" tag="datastore-connector-sink" >}}

A `DatastoreMutation` carries one of six operations, named after the Datastore API's mutations; `upsertMerge` is the API's `upsert` with a property mask, and `updateProperties` its `update` with one.

| Operation | Effect |
|---|---|
| `upsert` | Writes the entity, replacing whatever the key held |
| `upsertMerge` | Merges the entity into the one the key holds, creating it if it is missing: each property the entity holds replaces the stored one, an embedded entity is merged property by property, and properties the entity does not hold keep their values |
| `insert` | Writes the entity; refused with `ALREADY_EXISTS` if the key holds one |
| `update` | Replaces the entity whole; refused with `NOT_FOUND` if the key holds none |
| `updateProperties` | Replaces each property the entity holds, an embedded entity whole, and keeps the properties it does not hold; refused with `NOT_FOUND` if the key holds none |
| `delete` | Deletes the entity; deleting a missing entity succeeds |

The key must be complete, a name or an id rather than a key the service fills in.
An id allocated on the first attempt would be lost to a retry, which would then write a second entity, so the sink leaves id allocation to the pipeline.
An `upsertMerge` is an `upsert` whose property mask names every value the entity holds, one path per value, so an array and a null replace the stored property whole, and an embedded entity without properties leaves it as it is, as the Native-mode `setMerge` treats an empty map; it can set a property, to null included, but not remove one.
An `updateProperties` is an `update` whose property mask names each property the entity holds, one path per top-level name, so it neither merges into an embedded entity nor creates a missing entity; an entity without properties is refused when the write is built, since it would change nothing.
Property values are the client library's own value types, and the service enforces its limits: an indexed string over 1,500 bytes, an entity over 1 MiB, or a reserved `__name__`-style kind or property is refused with `INVALID_ARGUMENT`.
`setExcludeFromIndexes(true)` lifts the 1,500-byte limit for a property that no query filters on.

The four operations that can change an existing entity differ in which stored properties survive; an `insert` is refused when the key holds one.
Take a key holding `{name: "Alice", tier: "silver", address: {city: "Tokyo", zip: "100"}}`, an entity's properties written here as JSON-like shorthand with `address` an embedded entity, and a write of `{tier: "gold", address: {city: "Osaka"}}` to that key:

| Operation | The key holds afterwards |
|---|---|
| `upsert` | `{tier: "gold", address: {city: "Osaka"}}` |
| `update` | `{tier: "gold", address: {city: "Osaka"}}` |
| `updateProperties` | `{name: "Alice", tier: "gold", address: {city: "Osaka"}}` |
| `upsertMerge` | `{name: "Alice", tier: "gold", address: {city: "Osaka", zip: "100"}}` |

`upsert` and `update` replace the entity, so `name` is gone.
`updateProperties` replaces only `tier` and `address` and keeps `name`, but replaces `address` whole, so `zip` is gone.
`upsertMerge` also merges into `address`, so `zip` stays.
Had the key held no entity, `update` and `updateProperties` would be refused with `NOT_FOUND`, while `upsert` and `upsertMerge` would create it.
None of them removes a property the write names: a null value is stored as a null.

### How the Datastore sink writes

Each writer subtask buffers writes and applies them in one non-transactional `Commit` at a time, waiting for each before it sends the next.
It commits the buffer at every checkpoint barrier, when the next write would take it past `maxBatchMutations` (500 by default) or `maxBatchBytes` (9,000,000 bytes by default, against the documented 10 MiB request limit), and before a write to a key the buffer already holds.
The service applied a commit of about 10.5 MiB when measured (2026-10-11), as it applied a Native-mode request of that size, so the budget is a margin under the documented figure rather than under a refusal anyone has seen.
The size is the request's protobuf size on the wire: each mutation's, property mask included, plus the request's project, database and mode fields.
The writer encodes each mutation itself and sends the request as one `Commit` call, in the order the serializer returned the writes; the client library's `Batch` cannot carry a property mask, and its conversion of an entity to protobuf is package-private.
It encodes a mutation once, when it enters the buffer, and every commit carrying it sends that encoding, including retries and the re-sends of a refused commit one write at a time.
The buffer therefore holds each write twice, as the entity the serializer returned and as its encoding, which share their strings and, for a blob made by `Blob.copyFrom`, its bytes.
Measured (2026-10-11), a full buffer took about `maxBatchBytes` of heap when large values filled it, and 11 to 26 times `maxBatchBytes` (up to about 230 MB per subtask at the default) when it held only small values, each costing more in objects than on the wire, the most for arrays of small numbers; lower `maxBatchBytes` for such entities if a subtask's heap is tight.
A commit names each key at most once, which the Datastore API requires of a non-transactional commit, and that rule has a useful side effect: the writes of one subtask to one key are applied in the order the serializer returned them, including across retries.
The one exception is a commit that timed out on the client: the writer retries it and moves on, and the service may still apply the abandoned attempt after a later commit to the same key.
Writes from different subtasks are not ordered against each other.

Returning `null` from the serializer skips the record, as on every sink here, and throwing routes it.

### Delivery guarantee in Datastore mode

The Datastore sink is at-least-once and stateless, with the same checkpoint behavior as the Native-mode sink: a completed checkpoint means every record up to it was applied, skipped, or handed to the failure handler.
A record can reach the database twice: after a job restart, when a commit whose outcome never arrived is retried, and when a refused commit is re-sent one write at a time (see below).
A failed non-transactional commit "may not apply as all or none", in the service's own words, so a re-send can repeat a write that was already applied.

| Operation | Same write replayed |
|---|---|
| `upsert`, `upsertMerge`, `delete` | Idempotent for that write |
| `insert` | Applied when the key already holds exactly the entity the insert writes; otherwise refused with `ALREADY_EXISTS` and routed to the failure handler |
| `update`, `updateProperties` | Idempotent, but if the entity was deleted in between, Datastore answers `NOT_FOUND`, routed to the failure handler and counted toward `maxConsecutiveRejections` |

Under the default `FailureHandler.failJob()`, a stream of `update` or `updateProperties` writes followed by deletes of the same keys fails again on every restart whose replay reaches a write already applied, and so does a stream of `insert` writes whose entity for a key differs between the write and its replay.
Under a dropping or dead-lettering handler, the updates fail the same way once `maxConsecutiveRejections` of them come ahead of their deletes with no write applied between them, as when a stream updates a set of entities and then deletes them all.
What decides it is the order, not the time between them: on a stream keyed so that a key's writes reach one subtask, each replayed delete is applied and ends the run its update began, so a stream that deletes each key before it updates the next one never counts more than one miss in a row.
`upsert` and `upsertMerge` are the operations for a stream that needs neither failure.
There is no exactly-once mode, for the reasons the Native-mode section gives.

### Refused writes in Datastore mode

A `Commit` reports no outcome per mutation: a refusal is the request's, and does not say which write earned it.
The writer therefore confirms a refusal before it routes anything.
When a commit is refused with a status one of its writes could have earned, the writer re-sends each write of the commit as a commit of its own, in order.
A write that succeeds alone is applied; a write refused alone is routed if the status is one that write can earn.

| What the write did | Status | What the sink does |
|---|---|---|
| `insert` of a key that holds an entity | `ALREADY_EXISTS` | Confirmed alone and looked up: counted as applied when the key holds exactly the entity the insert writes, routed otherwise |
| `update` or `updateProperties` of a key that holds none | `NOT_FOUND` | Confirmed alone, checked with a lookup, then routed |
| An indexed string over 1,500 bytes, an entity over 1 MiB, a reserved kind or property name | `INVALID_ARGUMENT` | Confirmed alone, then routed |
| `delete` of a key that holds none | *applied* | None |
| `ALREADY_EXISTS` or `NOT_FOUND` for any other operation, and every other status | | **Fails the job** |

Measured against the service, 2026-10-11: a commit refused with `ALREADY_EXISTS` or `NOT_FOUND` applied every other write it carried, wherever the refused write sat in the request, while a commit refused with `INVALID_ARGUMENT` for any shape in the table applied none.
The emulator applies the writes ahead of the refused one in the request in the first case, and in the second only those ahead of an entity over 1 MiB; a request holds the writes in the order the serializer returned them.
That is why the confirmation pass re-sends every write of a refused commit rather than only the ones it suspects: a write the commit already applied is applied again, which `upsert`, `upsertMerge`, `update`, `updateProperties` and `delete` absorb.
An `insert` the commit already applied answers its re-send with `ALREADY_EXISTS`, so before routing that refusal the writer looks the key up, and counts the insert as applied when the key holds exactly the entity it writes, every property value and index flag alike.
A retried commit that had in fact been applied, and the replay of an identical insert, look the same to the writer and are counted as applied too; an insert whose key holds a different entity is routed, and so is one whose lookup still fails after the recovery budget's retries, with the lookup's failure attached.
A match ends a run of refusals counted toward `maxConsecutiveRejections`, as an applied write does; a routed insert neither counts toward it nor ends one.
A timestamp finer than a microsecond is stored floored, so an insert carrying one never matches what it wrote and is routed as before.

`NOT_FOUND` is routed only after a lookup of the same key is answered.
The status alone does not say whether the entity or the database is missing, and a job pointed at a missing database could otherwise drop every update it makes.
A lookup of a missing entity is an ordinary answer, while a missing database refuses the lookup as it refused the update, so a refused lookup fails the job instead.
Measured against the service, 2026-10-11: a database that does not exist, and a malformed id such as `Bad_Id`, refuse the update and the lookup alike with `NOT_FOUND`; the emulator serves any database id.

Confirming costs one commit per write of the refused commit, sequentially on the task thread, plus one lookup for each insert refused alone with `ALREADY_EXISTS` and for each update refused alone with `NOT_FOUND`; `mutationsConfirmedAlone` counts the commits.
`maxConsecutiveRejections` (100 by default) fails the job once that many confirmed `INVALID_ARGUMENT` refusals, keys addressing another database, or routed `NOT_FOUND` refusals arrive in a row, after routing each of them; a dropping or dead-lettering handler is where it matters.
A commit the service applies ends the run, and so does an insert found holding exactly the entity it writes.
A key addressing another database counts because it is what the service would refuse with `INVALID_ARGUMENT`, and a sink whose every key names the wrong database is a configuration error.
A `NOT_FOUND` counts because a serializer naming the wrong kind or namespace earns it for every update, and the lookup answers that as a missing entity rather than a missing database.
A restart's replay earns it too, for an update of an entity the stream deleted afterwards, but on a keyed stream the replayed delete ends the run, so a replay fails only as the paragraph under the replay table above describes.
A stream that expects its updates to miss, because a TTL policy or another writer deletes its entities, needs a larger bound or `-1`, which loosens the bound for `INVALID_ARGUMENT` refusals too.
A stream that mixes updates with writes the service applies, such as upserts, inserts or deletes, is not protected: each applied write ends the run, wherever its key points.
`ALREADY_EXISTS` does not count, because it is what a restart's replay answers for an insert.
A transient status anywhere in a failure's cause chain is never routed, and a failure of the request itself, such as `PERMISSION_DENIED`, fails the job.
A database in Native mode does not refuse the Datastore API: measured on 2026-10-11, one applied a commit and answered a lookup and a query, and the entity was then readable through the Firestore API as a document.

`FailedMutation.getPayloadBytes()` is the Java-serialized `DatastoreMutation`; reading it back takes an `ObjectInputStream` with this connector and the Datastore client library on the classpath.
A handler that wants the mutation itself should take `FailureHandler<FailedMutation>` and read `getMutation()`; the bytes exist for the cross-connector dead-letter queue, which sees only the shared `FailedElement` view.
The client library's conversion of an entity to its protobuf is package-private, while its entity and key types are serializable, so this is the only encoding its public API supports.
The reasoning and the declined alternatives are in [ADR-0175]({{< param BookRepo >}}/blob/main/docs/adr/0175-the-datastore-sink-commits-batches-and-confirms-a-refusal-one-write-at-a-time.md).

### Retries and ramp-up in Datastore mode

The writer owns the retry loop, and its client makes one attempt per call.
The client library's own retries would re-send a commit on their own schedule, and the writer has to see each refusal to confirm it.
A commit that failed with `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `ABORTED` or `RESOURCE_EXHAUSTED` is re-sent whole, on the `recovery*` schedule (500 ms doubling to 10 s, jittered, at most 10 attempts by default); exhausting it fails the job, naming `recoveryMaxAttempts`.
Each attempt is bounded by `requestTimeout`, 60 seconds by default.
With the defaults, a service answering every attempt at once with a transient status spends the budget in about a minute of backoff, while one whose every attempt times out takes about eleven minutes, longer than Flink's default checkpoint timeout; each solo re-send of a refused commit has a budget of its own, so size the two settings and the checkpoint timeout together.
The writer logs nothing while it retries; `mutationsRetried` and `errorClass.CODE.errors` are the signal.

By default each writer subtask paces itself with the 500/50/5 rule from Datastore's [best practices](https://cloud.google.com/datastore/docs/best-practices): start new traffic at 500 operations per second, and raise it by at most 50% every five minutes.
The sink as a whole starts at 500, shared among `throttlingParallelism` subtasks (the sink's parallelism unless set), and the budget grows by half for every five minutes past the first five since a subtask's first write.
A restarted job ramps up again from its first write.
`throttlingEnabled(false)` removes the pacing, and a burst may then be answered with `RESOURCE_EXHAUSTED`, which the retry loop absorbs within its budget; the same status for an exhausted quota is not cured by retrying, and fails the job once the budget is spent.
Set `throttlingParallelism` above the sink's parallelism when other writers share the database, so that together they start where the guidance says.

{{< java-snippet file="DatastoreConnectorTuning.java" tag="datastore-connector-tuning" >}}

The same best practices warn that writing one entity at a high rate causes contention, and against keys that increase monotonically; a serializer that derives names from a hash avoids the second.

### Datastore sink metrics

Registered on the Datastore sink writer's metric group.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsSend` | counter (Flink standard) | Records added to a commit. Counted once per record, never again for a retry or a solo re-send |
| `numBytesSend` | counter (Flink standard) | Their size on the wire, computed from each mutation's protobuf size |
| `numRecordsSendErrors` | counter (Flink standard) | Records routed to the failure handler, whether the serializer rejected them, their key addressed another database, or the service refused the write |
| `recordsSkipped` | counter | Records the serializer returned `null` for |
| `batchesSent` | counter | Commit requests sent: first attempts, retries and solo re-sends alike |
| `mutationsRetried` | counter | Mutations re-sent after a transient failure, one per mutation per retry |
| `mutationsConfirmedAlone` | counter | Mutations re-sent alone to confirm a refused commit, whatever the verdict |
| `throttledMillis` | counter | Cumulative milliseconds the ramp-up throttle has held the writer; its rate is the share of time spent waiting |
| `bufferedMutations` | gauge | Mutations waiting for the next commit |
| `bufferedBytes` | gauge | Their size on the wire |
| `errorClass.CODE.errors` | counter | Failed calls by status code, `CODE` being a gRPC status name or `UNCLASSIFIED`: every transient failure the writer retries, and every final verdict. A refused commit that is then confirmed write by write is counted by those confirmations. A verdict that fails the job is counted as the task fails, so the job's failure cause, rather than this counter, is where it shows reliably |

`errorClass` counts the transient failures the writer recovered from, because the writer sees its own retries; on the Native-mode sink the client library absorbs those.

### Reading in Datastore mode

The Datastore source is bounded, as the Native-mode source is, and reads one of three things, set on the builder as `kind(...)`, `query(...)` or `gqlQuery(...)`, in the namespace `namespace(...)` names (the default namespace when unset).
A **kind** reads every entity of one kind, cut into key ranges read in parallel.

{{< java-snippet file="DatastoreConnectorSource.java" tag="datastore-connector-source" >}}

A **query** is the Datastore API's protobuf `com.google.datastore.v1.Query`, the form the service and the client library's query splitter take; the client library's own `com.google.cloud.datastore.Query` is not accepted, because its conversion to this form is not public API.
The `DatastoreHelper` class the example uses to build a filter comes from `com.google.datastore.v1.client`, in the `datastore-v1-proto-client` library that the Datastore client library brings.
The source cuts a query into key ranges only when it names exactly one kind and filters only with equality (`EQUAL`) and ancestor (`HAS_ANCESTOR`) filters, combined with `AND`, because each range is the query with `__key__ >= start AND __key__ < end` added to it.
A query with an ordering, a `limit`, an `offset`, a cursor, a `DISTINCT ON`, an `OR`, a projection of properties, or a filter with another operator or of no type, or one naming no kind or several, is read as one split, by one subtask, which the JobManager logs with the reason.
The splitter itself refuses only an ordering, the `<`, `<=`, `>` and `>=` filters, a filter of no type, and a query not naming one kind; the source refuses the rest too, because `limit`, `offset` and cursors are positions in the whole result rather than in a key range, `!=` and `NOT_IN` are inequalities that a second inequality on `__key__` would meet, and `IN` and `OR` are disjunctions the key range would have to distribute over.
A projection of properties is read whole because the service refused it in key ranges when measured: a key range ANDed onto such a projection needs a composite index of `__key__` and the projected property, which the projection alone does not, so splitting it would fail where reading it whole succeeds.
A keys-only projection is split like a kind, and `splitCount(...)` on a projection of properties is refused when the source is built.
A nearest-neighbour search (`find_nearest`) is refused when the source is built: the service applies a query's cursor and limit before the search, so the page limit and the resume cursor every read sets would change which entities it finds.

The metadata kinds `__namespace__`, `__kind__` and `__property__` are refused too, by `kind(...)` and `query(...)` when they are called, with a message naming the kind.
The service answers all three with a cursor on every result and an end cursor, and holds all three to the read time (both measured 2026-10-11), so the refusal is a choice of scope rather than a limit of the service.
Read metadata with the client library instead, for example while the job is built, as Google's [metadata queries](https://cloud.google.com/datastore/docs/concepts/metadataqueries) page describes.
The statistics kinds, such as `__Stat_Kind__` and `__Stat_Total__`, are stored entities and are not refused.
The service answers a read of one with a cursor on every result and an end cursor, and the source pages and resumes it like any other kind, in the default namespace and in a named one (measured 2026-10-12, [#1719]({{< param BookRepo >}}/issues/1719)).
A statistics kind has no statistics of its own, so the split-count estimate below takes its lower bound.

{{< java-snippet file="DatastoreConnectorSource.java" tag="datastore-connector-source-query" >}}

A query that needs an index the database does not have fails the job when the read is planned, because the planner reads one entity of it first, and the error then carries the service's answer, which names the index it recommends.

A **GQL query** is parsed by the service when the read is planned, and the source then reads the query it was parsed into, by the same rules.
Literals are allowed and bindings are not.
To parse it without reading an entity, the source asks for the query with `LIMIT 0` appended; a GQL query that already ends in a `LIMIT` or an `OFFSET` clause cannot take another (the service refuses it with `INVALID_ARGUMENT`), so the source parses it by running it as written, which reads and bills its first batch of entities once more.
A GQL query the service refuses fails the job when the read is planned, with the query's text in the message, and so does one that parses into a nearest-neighbour search or a query of a metadata kind.

{{< java-snippet file="DatastoreConnectorSource.java" tag="datastore-connector-source-gql" >}}

The snapshot works as the [Native-mode one](#one-snapshot-for-the-whole-read) does: every split reads at one read time, the service's own unless `readTime(...)` sets it after truncating it to the microsecond; the time lies inside the same one-hour or seven-day window, and if a failover rebuilds the split enumerator before a checkpoint has recorded the plan, the read is planned again, at a new read time unless `readTime(...)` is set.
The planner takes the read time from a one-entity probe of the query, which also fails the job at planning when a configured read time lies outside the window.
The Datastore API does not document the precision of an entity's update time; on the emulator and on the service it is a whole microsecond (measured 2026-10-11), so a truncated read time sees every write made at or before the one given.

### Key ranges and the split count

A kind, or a query that can be split, is cut by the client library's `QuerySplitter`, which samples the kind's keys through the `__scatter__` property, 32 for each boundary, and picks the range boundaries among them.
The splitter sorts what it samples by comparing kind names and key names as Java strings, while the service sorts them by their UTF-8 bytes (measured 2026-10-11: `a！` before `a😀`), and the two orders differ for a name holding a character above U+FFFF beside one holding a character from U+E000 to U+FFFF.
The source therefore lays the splitter's ranges out again in the service's order, so that they still cover each key once.

`splitCount(...)` sets how many ranges to ask for, at most 50,000; it is an upper bound, because a small kind yields fewer sampled keys.
The subtasks left without a range finish immediately, and the JobManager logs a warning; a `splitCount(...)` below the parallelism has the same effect, and so does the emulator, which samples no keys.
Unset, the count is estimated from the database's statistics: the kind's `entity_bytes` in the latest `__Stat_Kind__` entry (`__Stat_Ns_Kind__` in a namespace), one split per 64 MiB, at least 12, at least the source's parallelism, and at most 50,000.
The estimate is the whole kind's size, whatever the query's filter, so an equality query that matches a few entities of a large kind still asks for as many ranges as the kind would; set `splitCount(...)` for such a query.
Both statistics reads are served by the built-in indexes, in the default namespace and in a named one, so the estimate needs no composite index (measured 2026-10-12, [#1719]({{< param BookRepo >}}/issues/1719)).
The service computes statistics periodically rather than as entities are written, and Google does not document how often: a database created on 2026-10-11 had its first statistics about six hours later and none newer a day after that.
So a new kind has none, and the estimate then asks for the lower bound and logs that it found none.
A failure to read the statistics fails the job when the read is planned, with a message naming `splitCount(...)` as the way to skip the estimate.
The 12, the 64 MiB and the 50,000 are Apache Beam's `DatastoreIO` defaults; the parallelism as a further floor is this source's, so that a job of high parallelism over a kind without statistics still gives each subtask a range to read.
At 50,000 ranges the splitter samples and holds about 1.6 million keys on the JobManager while it plans.
A `splitCount(...)` on a query that cannot be split is refused when the source is built, or, for a GQL query, when the read is planned.

The splitter samples the keys at the current time, not at the read time: its read-time variant is a beta API, and the ranges cover the whole key space between them, so an entity of the snapshot falls in exactly one range however the kind has changed since.
The splitter runs over its own HTTP client, the one the `datastore-v1-proto-client` library takes, built on the JobManager only while the read is planned, with the source's credentials at the global endpoint or the configured `endpoint(...)`, or at the emulator endpoint.
The readers use a gRPC client built as the sink's is, except that it keeps the client library's retries where the sink's makes one attempt per call.

### Pages and recovery in Datastore mode

A reader fetches a split in pages of `pageSize` entities (500 by default), one `RunQuery` call each, at the split's read time.
The service may answer a call with fewer entities than the page asked for and say more remain, and the next page then starts at the cursor the answer ended at.
A page is held in memory whole before any of its entities is handed on, so `pageSize` times the largest entity bounds what one fetch holds.
An `offset` the service had not finished skipping in one page is carried, reduced, into the next.

The client library retries a call that fails with `UNAVAILABLE` or `DEADLINE_EXCEEDED`, on its default schedule of up to six attempts within 50 seconds; a retried call is the same request at the same read time, so it reads the same entities.
Any other failure, or a call still failing at the end of that schedule, fails the job, which restarts from its last checkpoint under Flink's restart strategy.
No metric or log line counts these retries; a page that is being retried shows only as a lower `entitiesRead` rate.
A reader that closes while a call runs waits for its fetcher up to Flink's `source.reader.close.timeout` (30 seconds by default), which does not interrupt it; after that, the page reader ends the wait of a page still in flight, a retry waiting for its turn included, before it closes its client, and the fetcher ends.

The service sets a cursor on every entity it returns, and a checkpoint records, for each split being read, the query started at the cursor after the last entity the job has passed, its `limit` reduced by the entities passed, and its `offset` dropped, because the service returns an entity only once the whole offset is skipped.
A restore resumes there, without reading an entity twice and without skipping one, with one exception the service documents: a query that orders by, or filters with an inequality on, a property holding a list of values removes the duplicates such a property produces only within one request, so across pages, and across a restore, it can return an entity again, and each repeat counts toward the query's `limit`.
The source passes such repeats on as the service returns them.
A job that must not see one either avoids ordering and inequality filters on list properties, or removes repeats downstream in checkpointed state, for example by keying the stream by the entity key and keeping a flag per key; a set kept in the deserializer does not survive a restore, because the deserializer's fields are not checkpointed.
Continuing needs no knowledge of the query, because the cursor is the service's; the emulator tests restore a kind scan across a failure, and continue queries with an ordering, a filter, an `offset`, a `limit` and an end cursor across pages.
The reasoning and the declined alternatives are in [ADR-0177]({{< param BookRepo >}}/blob/main/docs/adr/0177-the-datastore-source-reads-key-ranges-the-client-librarys-splitter-cuts.md).

### Deserializing entities

A `DatastoreEntityDeserializationSchema` turns each entity into zero or more records.
It receives the client library's `Entity`, whose key names it, namespace included, and which holds only the projected properties when the query projects some.
A projection returns a timestamp as an integer of microseconds and a blob as a string, both marked as index values (measured against the emulator, 2026-10-03, and the service, 2026-10-11).
The API also allows a projection result without a key, which an `Entity` cannot hold; the source fails the job on one with a message saying so (none has been observed against the emulator or the service).
For a query that projects, the reader replaces those two with the timestamp and the blob they stand for before the deserializer sees the entity, by the rules the client library's own projection results read them back with, so `getTimestamp` and `getBlob` answer on a projected property as on a whole entity; `getLong` and `getString` no longer answer on them.

{{< java-snippet file="DatastoreConnectorSourceDeserializer.java" tag="datastore-connector-source-deserializer" >}}

An entity that produces no record is skipped, counted in `recordsSkipped`, and still passed; a deserializer that throws fails the job, and the entity is read again after the restore.

### Datastore source metrics

Registered on the Datastore source reader's and split enumerator's metric groups.
The enumerator's counters count for as long as the JobManager leads the job: an enumerator that a failover or a restart builds adds to the counters the first one registered.
A JobManager failover, or a JobManager that loses and regains leadership, starts them again from zero.

| Metric | Type | Meaning |
|---|---|---|
| `numRecordsIn` | counter (Flink standard) | Entities handed to the deserializer, one per entity whatever it produced, counted before it runs |
| `entitiesRead` | counter | Entities the reader handed on from its pages, counted when a page arrives |
| `recordsSkipped` | counter | Entities the deserializer produced no record for |
| `splitsAssigned` | counter | Splits the enumerator handed to a reader |
| `splitsReturned` | counter | Splits a failed reader gave back to the enumerator |
| `readsPlanned` | counter | Planning calls that completed: one each time an enumerator's planning call completes, none for one restored from a checkpoint that recorded the plan. A checkpoint that starts after a rise records the plan unless the job restarts first, so once such a checkpoint has completed with no restart in between, a further rise means the plan was recomputed; in a run started from a savepoint or a checkpoint that recorded the plan, any rise does. Inside a `HybridSource`, each sub-source that plans adds its own rise |

### OpenTelemetry tracing in Datastore mode

The Datastore client can record OpenTelemetry spans for the calls the connector makes through it.
`enableOpenTelemetryTracing()` on `DatastoreSink.builder()` or `DatastoreSource.builder()` turns that on for that sink or source, and `'opentelemetry-tracing.enabled' = 'true'` on a [`datastore` table]({{< relref "docs/connectors/table/datastore" >}}) turns it on for every direction the table is used in.
Left unset, the client records no spans.

Without an argument, the client records into the global OpenTelemetry instance of each TaskManager, which `GlobalOpenTelemetry.get()` returns there.
An [OpenTelemetry Java agent](https://opentelemetry.io/docs/zero-code/java/agent/) attached to the TaskManager JVMs provides that instance, and so does code that registers a global SDK on the TaskManager before the job's Datastore components start.
`enableOpenTelemetryTracing(OpenTelemetrySupplier)` records into an instance the job supplies instead; `OpenTelemetrySupplier` is in the `io.github.flink.gcp.connector.base.tracing` package of `flink-connector-gcp-base`.
The Pub/Sub page describes [what either choice requires]({{< relref "docs/connectors/datastream/pubsub" >}}#where-the-instance-comes-from) of the job, which is the same for every connector.

Each component that opens a client on the TaskManager calls the supplier once, as it starts, and fails to start if the instance has a no-op tracer provider, which is what the global instance is when no agent is attached and nothing registered one.
Those components are the sink's writer, the source's reader and the table's lookup function, and a `FULL` lookup cache, which calls it when the lookup opens, for the planning of every load, and once more for each load's read.
A `FULL` cache that gets a no-op instance therefore fails the lookup as it opens, before Flink schedules a first load whose failure lookups could miss.
The traced calls are therefore the writer's commits, the lookups that confirm a refused write and the id allocations for entities written under an allocated id; the reader's pages; each lookup; and a load's snapshot-time query and pages.

Planning a source's read is not traced.
The enumerator plans on the JobManager, where the instance the job configures for its TaskManagers need not exist, so its query parse, snapshot-time query and statistics queries record nothing, and the enumerator never calls the supplier.
The query splitter's `__scatter__` sampling, which only the enumerator calls, is not traced either: its HTTP client has no tracing seam.

The SQL connector jar relocates the OpenTelemetry API, so neither an agent nor an SDK outside the jar can reach the instance its client would record into.
The option and the builder methods are refused there when the job is planned; use the plain `flink-connector-gcp-firestore` artifact with its dependencies for tracing.
A [Pub/Sub dead-letter queue]({{< relref "docs/connectors/datastream/pubsub" >}}#dead-lettering-to-a-pubsub-topic) set as the sink's failure handler does not follow the sink's setting; it has a switch of its own.

The client has no tracing of its own, so the spans are those of gax, the library beneath it, and gax marks its tracing as not yet stable: their names and attributes may change with the library.
For each call gax starts an operation span, of kind `INTERNAL`, and a child of kind `CLIENT` for each attempt, both carrying the `rpc.method` attribute, such as `google.datastore.v1.Datastore/Commit`, `google.datastore.v1.Datastore/RunQuery` or `google.datastore.v1.Datastore/Lookup`.
The reader's and the lookup's clients retry a call on `UNAVAILABLE` and `DEADLINE_EXCEEDED`, so one of their calls can carry more than one attempt span.
A retry the writer makes, a write it sends again alone to confirm a refusal, and a lookup the table function retries are calls of their own, with spans of their own, so the spans count calls, not records.
The sampler of the instance decides which spans are recorded and exported, and gax warns that its spans can carry sensitive data, such as resource names and error messages, so review what an exporter sends before pointing it at a shared backend.
The connector adds no spans of its own and links no retries into one trace.

## Testing

Functional coverage runs against the Firestore emulator, the `gcloud emulators firestore` binary in the same `google-cloud-cli` image the Bigtable and Pub/Sub tests use, through testcontainers.
The sink tests drive the production writer-creation path, so the client and `BulkWriter` are the real ones, and a MiniCluster job covers checkpoint-driven and end-of-input flushes.
The source tests read through the production planner and page reader, and a MiniCluster job that fails once after a checkpoint shows a restored split resuming after its last document.
The emulator endpoint reaches the client through the builder, never through `FIRESTORE_EMULATOR_HOST`.

The gated suite runs the Native-mode sink and source against the service, over application-default credentials, when `FIRESTORE_IT_PROJECT` names a project and only through `just e2e`.
Each gated class creates a Standard-edition database of its own, and an Enterprise-edition one where a test measures that edition, and deletes them afterwards ([ADR-0185]({{< param BookRepo >}}/blob/main/docs/adr/0185-the-firestore-e2e-suite-creates-an-ephemeral-database-per-gated-class.md)).
A fresh database can answer a write `RESOURCE_EXHAUSTED` or `UNAVAILABLE` and ask for a retry with backoff, so the suite's own direct writes are sent again while it does; the connector calls under test are not.
It asserts the rejection table above, the request size and edition findings below, the service's partitioning, the Enterprise edition's query order and partitioning refusal, the read times it refuses, and the microsecond precision of version times and timestamp values.
The Datastore-mode tests run the same binary under `--database-mode=datastore-mode`, through the production client and MiniCluster jobs, the source's failing once after a checkpoint as the Native-mode one does; the legacy Datastore emulator, which Google's documentation directs Datastore-mode users away from, is not used.
The gated suite covers Datastore mode as well, each class in a Datastore-mode database of its own: the refusal table above and what a refused commit applies, the writer's confirmation pass against it, the splitter's sampling, the key order, which query shapes the source can split, and the raw answers the source relies on.

### Emulator deviations

An emulator is a convenience for fast feedback, never evidence about the service.
Where the two disagree, the service decides.

| Deviation | Consequence |
|---|---|
| An array inside an array is stored | The emulator stores one, as an Enterprise-edition database does, where Google's documentation says a Standard-edition database refuses one, so the emulator tests cannot show that refusal; the gated suite accepts either answer from a Standard-edition database, and the sink handles such a refusal as any other `INVALID_ARGUMENT` |
| A refused Datastore-mode commit applies the writes ahead of the refusal | A commit refused with `ALREADY_EXISTS` or `NOT_FOUND` applies only the writes ahead of the refused one, where the service applies all of its other writes; one refused with `INVALID_ARGUMENT` applies nothing, or the writes ahead of an entity over 1 MiB, where the service applies none. The writer's handling of the service's behavior is exercised only by the gated suite |
| No IAM checks | The emulator accepts its placeholder token for everything, so `PERMISSION_DENIED` is not exercised |
| No ramp-up or quota behavior | Throttling and `RESOURCE_EXHAUSTED` handling are not exercised |
| `PartitionQuery` is not implemented | Asking for two partitions fails with `UNIMPLEMENTED`; one partition is the source's own answer, made without a call, as the client library's was. The source's emulator tests choose partition boundaries themselves, so the service's partitioning and its partition counts are exercised only by the gated suite, where a collection group of 3,000 documents came back in all eight partitions asked for and a group of five in fewer. A scan against the emulator needs a partition count of one |
| Any Datastore-mode database id is served | A database that was never created answered a lookup and an update alike, where the service refuses both with `NOT_FOUND`, so the lookup that tells a missing entity from a missing database before a `NOT_FOUND` is routed is exercised only by the gated suite |
| Old read times are answered | A read time two hours old was answered, in both modes, where the service refuses one older than about an hour without point-in-time recovery, or one older than that not on a whole minute with it (see [One snapshot for the whole read](#one-snapshot-for-the-whole-read)). The gated suite cannot reach the window, because a database it creates is younger than an hour; the window was measured once by hand |
| `__scatter__` sampling finds no keys | The splitter's sampling query of a kind the source reads answers with no entity, so the splitter answers every request with the whole query. The Datastore source's emulator tests choose key-range boundaries themselves, so the service's sampling and its range counts are exercised only by the gated suite, where a kind of 3,000 entities came back in all eight ranges asked for |
| No statistics | `__Stat_Total__` and `__Stat_Kind__` are empty, and so are a namespace's `__Stat_Ns_Total__` and `__Stat_Ns_Kind__`, so the split-count estimate always takes its lower bound against the emulator. Unit tests cover the estimate from statistics shaped as the service documents them; a database the gated suite creates has no statistics either, so the estimate from real statistics was measured by hand ([#1719]({{< param BookRepo >}}/issues/1719)) |
| An offset-only batch carries no cursor | A `RunQuery` with an `offset` and a limit of zero reports the entities it skipped with neither a skipped cursor nor an end cursor, where the service documents a skipped cursor. No page the source reads asks for a limit of zero (only the GQL parse does, and it takes no cursor from the answer), and a batch of a kind the source reads that returned entities does carry its end cursor. The service carries the skipped cursor |
| Metadata queries carry no cursor | `__kind__` and `__namespace__` answer without a per-result or an end cursor, and `__property__` with nothing, where the service carries both cursors for all three. The source refuses the three kinds, so its readers never page through one |

## Scope and provenance

The [module README]({{< param BookRepo >}}/blob/main/flink-connector-gcp-firestore/README.md) records implementation status and provenance.
Why one module holds both the Native-mode and the Datastore-mode surfaces is recorded in [ADR-0170]({{< param BookRepo >}}/blob/main/docs/adr/0170-firestore-and-datastore-share-one-module-with-two-package-roots.md).

### Change data capture

There is no change-stream source, and the reason is the service rather than the connector.
The `firestore.v1` API has no change-stream read, its `Listen` call reports the state of what it watches rather than its history (one change can stand for several writes, and after a restart a delete made while the job was down may arrive only as a digest from which the job has to work out which documents are gone), and the Datastore API has no listener at all.
Firestore's change streams are documented only for Enterprise edition, through the MongoDB-compatible API, and in Preview (checked 2026-10-18).
[ADR-0170]({{< param BookRepo >}}/blob/main/docs/adr/0170-firestore-and-datastore-share-one-module-with-two-package-roots.md#no-change-stream-source) records the conditions that would reopen the question: a change-stream read on the Firestore API, or change streams reaching general availability in any edition.

Until then, the supported way to stream Firestore changes into Flink is through Pub/Sub.
An [Eventarc trigger](https://cloud.google.com/firestore/native/docs/eventarc) on `google.cloud.firestore.document.v1.written` invokes a Cloud Run function, the function publishes the event to a Pub/Sub topic, and this repository's [Pub/Sub source]({{< relref "docs/connectors/datastream/pubsub" >}}) reads it.
Eventarc delivers those events at least once and in no guaranteed order, so the job has to tolerate duplicates and reordering.
