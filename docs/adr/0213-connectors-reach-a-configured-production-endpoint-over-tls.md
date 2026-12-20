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

# ADR-0213: Connectors reach a configured production endpoint over TLS

- Status: Accepted
- Date: 2026-12-10; extended to BigQuery for [#2448] (2026-12-12), to Cloud Tasks for [#2489]
  (2026-12-12), to Spanner for [#2490] (2026-12-12) and to Bigtable for [#2491] (2026-12-12);
  refined for [#2496], [#2497] and [#2498] (2026-12-13)
- Issues: [#1993], [#2430], [#2447], [#2448], [#2489], [#2490], [#2491], [#2496], [#2497], [#2498]
- Modules: base (`base.rpc`), firestore (`connector.firestore`, `connector.datastore`), pubsub,
  bigquery, cloudtasks, spanner, bigtable
- Current behavior: `docs/content/docs/connectors/datastream/firestore.md`,
  `docs/content/docs/connectors/datastream/pubsub.md`,
  `docs/content/docs/connectors/datastream/bigquery.md`,
  `docs/content/docs/connectors/datastream/spanner.md` and
  `docs/content/docs/connectors/datastream/bigtable.md` § Regional and private endpoints;
  `docs/content/docs/connectors/datastream/cloudtasks.md` § Private endpoints

## Context

Until this change a connector could be pointed only at the API's global endpoint or at an
emulator, and the emulator endpoint means plaintext without credentials.
Google Cloud documents production endpoints a deployment may be required to use instead:
Firestore and Datastore regional and multi-regional endpoints
(`firestore.REGION.rep.googleapis.com`, `datastore.REGION.rep.googleapis.com`), Spanner and
BigQuery regional endpoints, Pub/Sub locational endpoints, and Private Service Connect endpoints
whose names the operator chooses.

The client libraries disagree on how such an endpoint is written.
gax's `InstantiatingGrpcChannelProvider` requires `host:port` and refuses a value without a colon
(gax-grpc 2.91.0); Spanner's `SpannerOptions.setHost` parses a URL; the Datastore proto client's
`DatastoreOptions.Builder.host` takes an authority and refuses a scheme
(datastore-v1-proto-client 3.11.0).

The Firestore client library has two behaviours that decide how a Native-mode client can take an
endpoint (google-cloud-firestore 3.53.0):

- `GrpcFirestoreRpc` opens a plaintext channel of its own, without credentials and outside the
  connector's event-loop group (ADR-0208), whenever the options' host contains `localhost`.
  Measured 2026-12-10: with the endpoint set through `setHost`, a client configured with
  `localhost:<port>` sent HTTP/2's plaintext preface (first byte 80) to the port, where the
  endpoint set on the channel provider sent a TLS handshake record (first byte 22).
- `FirestoreOptions.Builder.build()` reads `FIRESTORE_EMULATOR_HOST` whenever no emulator host was
  set, and when the variable is present replaces the channel provider with a plaintext one and the
  credentials with the emulator's placeholder token.
  ADR-0171 keeps following the variable when no endpoint is configured.

## Decision

- **One value type per endpoint.** `base.rpc.ServiceEndpoint` holds a production endpoint the
  clients reach over TLS with the connector's usual credentials; it is a different type from
  `EmulatorEndpoint`. `parse(value, name)` names the setting the caller wrote, as
  `EmulatorEndpoint.parse` does.
- **A lenient grammar reduced to one form.** It accepts `host`, `host:port`, `https://host` and
  `https://host:port`, an IPv6 address only in brackets, and gives a value without a port, or
  with an empty one, 443. `java.net.URI` parses it, with `https://` put in front of a value that
  names no scheme, and the result must be a host and an optional port alone; the connector keeps
  no grammar of its own beyond that. It refuses `http://` with a message pointing at the emulator
  endpoint, any other scheme (gRPC's `dns:///` included, since gax dials a host and port), a
  path, a query, a fragment, user information, what `URI` does not parse as a host (whitespace,
  an underscore or a non-ASCII character in a name, an IPv6 literal without brackets or malformed
  within them), and a port outside 1..65535.
  A refusal quotes the value unless it contains an `@` anywhere, since it may then carry user
  information holding a password; the check is not narrowed to the authority, whose end a
  malformed value does not reliably mark. That holds for the builder and for the connector's own message only: in SQL, Flink's
  `FactoryUtil` wraps a factory's failure in a message listing the table's options with their
  values, and masks only keys it deems sensitive, which `endpoint` is not (Flink 2.2.1); it wraps
  a catalog factory's failure in `CREATE CATALOG` the same way.
  Every gRPC client takes `getTarget()`, the `host:port` gax requires, which is also the authority
  an HTTPS client addresses; a client that takes a root URL takes `getHttpsUrl()` (§ BigQuery).
  This is ADR-0127's second shape, a value the connector parses: no suffix such as
  `googleapis.com` is required and no universe domain is inferred, because a Private Service
  Connect endpoint's name is the operator's own and gax compares the credentials' universe with
  the settings' independently of the endpoint.
- **The choice travels as one value.** `base.rpc.ClientEndpoint` is the API's default endpoint, a
  `ServiceEndpoint`, or an `EmulatorEndpoint`, never both of the last two. A builder refuses the
  pair in `build()` and hands every client it assembles the one value. The table layer carries the
  two option strings, as it carried the emulator endpoint alone, into the builder it assembles or
  into a lookup, which parses both under their option keys and makes the choice when it opens.
- **The setting is `endpoint`.** A builder setter `endpoint(String)` and a Table API option
  `endpoint`, beside `emulatorEndpoint(String)` and `emulator-endpoint` (ADR-0137), checked where
  the emulator endpoint is checked: in the setter, and in the table factory under the option key.
  The factory refuses the pair before either value is parsed, and parses both behind every check
  of the direction that refuses an option outright, as the base module's rule for endpoint parses
  asks; this change moved the `emulator-endpoint` parse there from the factory's shared validation,
  which ran ahead of those checks. A builder's setter parses its value at once, so a builder
  refuses the pair in `build()`.
- **Native mode sets the endpoint on the channel provider**, in `FirestoreClients.serviceOptions`,
  on the provider the library built, so its channel defaults and its tracing configurator stay;
  the options keep the default host, which the library's `settings.host` trace attribute then
  reports.
- **Native mode refuses `FIRESTORE_EMULATOR_HOST` beside a configured endpoint**, whatever the
  variable's value, when the client opens: only the process opening the client can see its own
  environment, and the library would otherwise replace the endpoint with the emulator.
  Without a configured endpoint, ADR-0171's behaviour stays.
- **Datastore mode moves every client**: the generated gRPC client through
  `DatastoreSettings.Builder.setEndpoint`, and the planner's HTTP query splitter through
  `DatastoreOptions.Builder.host`, which yields `https://<host:port>/v1/projects/<project>`.
  The generated client never reads `DATASTORE_EMULATOR_HOST`, so Datastore mode has no variable to
  refuse.

### Pub/Sub

Google's Pub/Sub page lists three kinds of endpoint (checked 2026-12-12, page updated
2026-12-03): the global `pubsub.googleapis.com`, regional `pubsub.REGION.rep.googleapis.com`,
through which a publish succeeds only for a topic whose message storage policy enforces its
regions in transit and allows that region, and locational `REGION-pubsub.googleapis.com`, which
routes a request to its region in almost every case without strong residency. The page marks
neither as a preview or deprecated, and recommends either for ordered publishing and exactly-once
subscribing. The repository's real-service ordering tests already publish through a locational
endpoint for that reason, which a user's sink could not do until this change.

- **One `endpoint` per builder moves every client that builder assembles**: the sink's publishers
  and its topic admin, the source's subscribers and its subscription admin. Pub/Sub has one API
  host, so no qualified setting is needed.
- **The publishers and subscribers take the endpoint on the production channel provider** that
  `PubSubTransports` builds from the SDK default mirrors with the connector's event-loop group
  (ADR-0208), so the mirrors and the group stay as they were. gax resolves a provider's endpoint
  ahead of the client settings' through the same resolver (gax 2.92.0 `EndpointContext`), so this
  is equivalent to `Publisher.Builder.setEndpoint`, and keeps the choice in the class that already
  chooses between production and the emulator. The admin clients, which do not run on
  `PubSubTransports`, take it through `TopicAdminSettings.Builder.setEndpoint` and
  `SubscriptionAdminSettings.Builder.setEndpoint`.
- **The dead-letter queue takes an `endpoint` of its own** and never follows the host sink's, as
  it already takes its own credentials, emulator endpoint and tracing switch (ADR-0214): the queue
  serves every connector's sink, and the failure-handler contract carries none of the host's client
  settings. A sink with an endpoint beside a queue without one is therefore not refused as a
  half-moved configuration (the rule below): the queue is a component configured on its own, with
  its own topic and identity, and the sink cannot see the queue's settings through that contract.
  The documentation says the queue reaches the default endpoint unless it names another.
- **Nothing in the environment is refused.** The Java client library contains no reference to
  `PUBSUB_EMULATOR_HOST` (google-cloud-pubsub 1.162.0), and the connector has never honoured it,
  so no emulator variable can replace a configured endpoint as `FIRESTORE_EMULATOR_HOST` can in
  Native mode. gax's own transport settings still apply as they do to the default endpoint: an
  endpoint whose target is the default `pubsub.googleapis.com:443` stays eligible for S2A under
  the experimental `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA`, which can dial the API's mTLS host
  instead (gax 2.92.0 `EndpointContext.shouldUseS2A`).

### Rule for the connectors that follow

`endpoint` moves exactly the clients `emulator-endpoint` moves, and also a client the emulator
setting never reached because no emulator serves it, such as BigQuery's FILE_LOADS job client and
Bigtable's Change Streams clients.
A connector whose production API spans more than one host the emulator setting does not
distinguish, such as Bigtable's data and admin APIs or BigQuery's Storage, REST and Cloud Storage
clients, gives each further host a qualified setting, as ADR-0029 qualified `emulatorRestEndpoint`.
A configuration that moves only some of a connector's clients, where a residency requirement would
be met by half of the job, is refused rather than defaulted; a further host is never derived from
the first one, because a Private Service Connect endpoint's names follow no pattern.
Each connector's names are settled in its own change under this rule.

### BigQuery

Google documents separate regional hosts for the APIs the BigQuery connector calls:
`bigquery.LOCATION.rep.googleapis.com` for the BigQuery API (REST),
`bigquerystorage.LOCATION.rep.googleapis.com` for the Storage API (gRPC), and
`storage.LOCATION.rep.googleapis.com` for Cloud Storage, whose JSON API the FILE_LOADS staging
client uses. BigQuery's regional endpoints are listed for single regions only, not for the `US` and
`EU` multi-regions. Google documents them for operations on resources stored in their own location,
and they do not restrict creating resources elsewhere.

- **Three settings, one per host.** `endpoint` / `endpoint(String)` moves the Storage API clients
  (the read session, the read streams, and the Storage Write connections of both stream write
  methods), as `emulator-endpoint` does. `rest-endpoint` / `restEndpoint(String)` moves the REST
  clients, as `emulator-rest-endpoint` does, and also the FILE_LOADS job client, which the emulator
  setting never reached because FILE_LOADS refuses an emulator.
  `sink.file-loads.staging-endpoint` / `FileLoadsOptions.Builder.stagingEndpoint(String)` moves the
  Cloud Storage client. It sits with the staging path, in the FILE_LOADS family, because the bucket
  decides the endpoint's region, and a statement over a catalog table names both in its hint. The
  name avoids `storage-endpoint`, which this module would read as the Storage API.
- **Half-moved configurations are refused per path**, under the rule above: a `table(...)` source
  takes `endpoint`; a `query(...)` or `materializeViews()` source takes `endpoint` and
  `rest-endpoint` together; a Storage Write sink takes `endpoint` and `rest-endpoint` together; a
  FILE_LOADS sink takes `rest-endpoint` and the staging endpoint together, and accepts `endpoint`
  beside them, with no client to move, because a catalog carries it into every table, but refuses it
  alone. This is stricter than the emulator pair, which a Storage Write sink accepts one at a time:
  such a sink reaches the REST API only to create a table, reconcile a schema or manage a CDC table,
  so with one production endpoint it could pass every test and still send that traffic to a global
  endpoint later. A direct table scan in SQL validates every endpoint option before it drops the
  REST endpoint it leaves unused, so `rest-endpoint` alone is refused there rather than read as an
  unconfigured scan.
- **The default-stream sink keeps the SDK's connection pool.** google-cloud-bigquerystorage 3.40.0
  keys the pool by endpoint and universe domain as well as by location and credentials, and builds
  every pooled connection from the writer's settings, so the endpoint is set on the pooled writer
  (ADR-0029). A non-pooled path for configured endpoints was not needed.
- **The REST and Cloud Storage clients take the endpoint as their host**, `https://host:port`,
  through `ServiceEndpoint.getHttpsUrl()`, which this change adds (the alternative below). The CDC
  label update the connector builds from that host follows it too. The FILE_LOADS job client, which
  built its options three ways, the library's default instance among them, now always goes through
  `BigQueryTableAdmin.productionOptions`, so that it can carry the host.
- **With a staging endpoint, staged files are deleted one request per object.** Cloud Storage's
  regional endpoints refuse JSON batch requests: measured on 2026-12-12, a batch sent to
  `storage.us-central1.rep.googleapis.com/batch/storage/v1` was answered
  `404 Invalid batch request URL path` and deleted nothing, where the same request to the global
  endpoint deleted its object, and single `DELETE` requests to the regional endpoint succeeded;
  Google's page lists JSON batch operations among those regional endpoints cannot perform. The
  connector does not tell a regional endpoint from a Private Service Connect one, whose name says
  nothing about the service behind it (ADR-0127), so every configured staging endpoint takes this
  path. Trying a batch first and falling back on its 404 was
  declined: the whole-request 404 can be told from a per-object one, but the switch would rest on
  the service's current error shape, and a change to it would leave staged files undeleted, where
  the cost of never batching is only slower clean-up. An upload opened at the regional endpoint was
  given a session URL on the same host, so its chunks stay there.
- **A mismatched Storage Write API endpoint keeps the missing-table repair and names the endpoint**
  ([#2497]). The service answers an append through another region's endpoint with the masked
  `PERMISSION_DENIED` it gives a missing table (measured in [#1993]'s check of 2026-12-12, with the
  REST endpoint in the dataset's region). Under `CREATE_IF_NEEDED` the writer therefore attempts a
  creation, which the REST API answers with a conflict, and fails once its recovery budget is
  spent, which took 57 to 69 seconds. Stopping at the conflict was considered and declined: the
  repair retries past a conflict because a table another writer has just created gives the same
  two answers while it propagates (an inference from the writers' measured propagation window).
  `AppendErrorClassifier.endpointHint` instead adds the configured endpoint to the writers'
  masked-denial failures, and to the buffered-stream committer's, whose flushes of restored
  committables reach a changed endpoint before any writer does (ADR-0030's repair, refined). A
  `query(...)` source's job, without `queryLocation(...)`, was accepted
  at another region's REST endpoint and failed there on the missing dataset ([#2498]), measured
  before ADR-0087's 2026-12-20 revision made the location required; a job that names its location
  was not measured there. The connector reads no region from an endpoint's name, since a Private
  Service Connect name is the operator's own, so it leaves a query job at a mismatched endpoint to
  the service rather than refusing it, and the DataStream page says that case was not measured.

### Cloud Tasks

Google lists no regional or locational endpoint for Cloud Tasks (checked 2026-12-12: the regional
and locational service endpoint lists, both updated 2026-12-03, name 83 services, not this one),
and the API reference names `cloudtasks.googleapis.com` as the one service endpoint for v2 and
v2beta3. The setting serves a Private Service Connect endpoint for Google APIs under the service's
`p.googleapis.com` name, which Google creates for only some APIs, or a TLS proxy.

- **One `endpoint` moves both clients the sink opens**: the v2 client that creates tasks, in the
  eager writer or the staged committer, and the v2beta3 client the staged committer reads the
  queue's retention with. Both versions are served from the one host
  (`CloudTasksStubSettings.getDefaultEndpoint()` is `cloudtasks.googleapis.com:443` in both,
  google-cloud-tasks 2.104.0), so no qualified setting is needed. Only an emulator endpoint skips
  the readback, because the emulator implements v2 only; a configured endpoint keeps it, so a proxy
  has to pass v2beta3's `GetQueue` too unless the operator turns verification off. This keeps the
  rule above: an emulator endpoint opens no readback client to leave on production, as it opens no
  FILE_LOADS job client in BigQuery.
- **The endpoint is set on each client's settings**, through `CloudTasksSettings.Builder.setEndpoint`
  and its v2beta3 counterpart, not on a transport provider as for Pub/Sub's publishers and
  subscribers. The readback has no provider of its own, and the resized provider `channelPoolSize`
  installs (ADR-0134) carries no endpoint, so gax resolves the settings' endpoint and gives it to
  the provider when the client opens; the event-loop lease's copy of the provider keeps that empty
  endpoint (gax 2.92.0 `StubSettings`, `EndpointContext`, `ClientContext`). An endpoint set on the
  settings also turns off gax's switch to the API's mTLS host, which an endpoint set only on a
  provider leaves on. gax's experimental S2A path stays as it is for the default endpoint: under
  `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA`, a configured target that the default
  `cloudtasks.googleapis.com:443` contains, such as the default itself, remains eligible and can
  dial `cloudtasks.mtls.googleapis.com` instead (gax 2.92.0 `EndpointContext.shouldUseS2A`).
- **Nothing beside the emulator pair is refused.** A configured endpoint takes a key file and a
  channel pool as the default endpoint does, and the emulator keeps its own refusals of both.
  The client library contains no reference to an emulator variable (google-cloud-tasks 2.104.0), so
  no emulator variable can replace a configured endpoint; the S2A path above is gax's, not an
  emulator's, and the documentation names it.
- **A Pub/Sub dead-letter queue used as the failed-task handler keeps its own `endpoint`**, as the
  Pub/Sub section above records for every host sink.

### Spanner

Google's Spanner page (checked 2026-12-12, page updated 2026-12-03) lists the global endpoint and
regional endpoints `spanner.REGION.rep.googleapis.com`, which serve only an instance in the matching
regional instance configuration: a request for an instance in another regional configuration is
rejected with `InvalidRegionalRequest`, an instance in a dual-region or multi-region configuration
must be reached through the global endpoint, and moving an instance affects the requests sent
through its regional endpoint. The page documents no locational form and marks
neither form as a preview or deprecated.

- **One `endpoint` moves every client**: the bounded source's planner and readers, the Change
  Streams coordinator and query readers, the sink's writers, the Table API lookups and the full
  lookup cache, and the catalog. Spanner's data and admin stubs take one host: `GapicSpannerRpc`
  builds the admin stubs on the data provider or on a sibling built from the same options
  (google-cloud-spanner 6.129.0), so the catalog's `DatabaseAdminClient` follows the same setting
  and no qualified one is needed.
- **The endpoint becomes the settings' host**, `https://host:port` through `getHttpsUrl()`, which
  `SpannerOptions.getEndpoint()` turns into the `host:port` the base channel provider dials. It is
  not set on a channel provider, which the client would use in place of the channel configurator
  that puts the channels on the connector's event-loop group (ADR-0208), and which
  `SpannerClients.open` therefore refuses. `GapicSpannerRpc` has no plaintext switch for a host
  containing `localhost`, unlike Firestore's `GrpcFirestoreRpc`; a loopback TLS test holds it.
- **`SPANNER_EMULATOR_HOST` is not refused.** The settings builder reads it when it is created, and
  `setHost` clears it ("Setting a host should override any SPANNER_EMULATOR_HOST setting"), so
  `build()` takes the production branch; `GapicSpannerRpc`'s own reads of the variable apply only
  to a host beginning with `http://localhost`. A test in a JVM of its own, with the variable naming
  the endpoint's own authority, holds this against a client-library bump.
- **DirectPath is turned off with an endpoint.** `GOOGLE_SPANNER_ENABLE_DIRECT_ACCESS` turns it on
  for every client the process builds, and on Compute Engine gax would then dial a host containing
  `googleapis.com`, which a Private Service Connect name for Google APIs also does, as a
  `google-c2p` target through Google's xDS control plane, without the configured port, instead of
  the configured address (gax-grpc 2.92.0). As with the emulator variable, the configured endpoint
  takes precedence over the environment, through `setEnableDirectAccess(false)`; a regional
  endpoint therefore runs without DirectPath, which the connector does not log.
- **The experimental location API is refused beside an endpoint.** With
  `GOOGLE_SPANNER_EXPERIMENTAL_LOCATION_API=true`, the client wraps the provider in a key-aware one
  that starts at the endpoint and also opens channels to addresses the service returns
  (`GrpcChannelEndpointCache`), and the library has no setter that turns it off again, so settings for an endpoint fail to build while it is on, in the process that opens
  the client.
- **The built-in Cloud Monitoring export stays the library's decision.** The library keeps it beside
  a host only for the service's default `spanner.<universe>:443` or with a monitoring host, which
  `SPANNER_MONITORING_HOST` can supply, and otherwise turns it off, logging a `WARNING` at each
  build of settings that carry credentials, which is each client a component opens. `exportClientMetricsToCloudMonitoring`
  still turns it off, without the `WARNING`.
- **gax's experimental S2A path stays as it is for the default endpoint**, as for Pub/Sub: under
  `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA`, a configured target that the default
  `spanner.googleapis.com:443` contains, such as the default itself, remains eligible and can dial
  `spanner.mtls.googleapis.com` instead (gax 2.92.0 `EndpointContext.shouldUseS2A`); a name the
  default does not contain, such as a regional endpoint's, is not.

### Bigtable

Google's page on Bigtable endpoints (checked 2026-12-12, page updated 2026-12-10) lists the global
Data API endpoint `bigtable.googleapis.com` and regional Data API endpoints
`bigtable.REGION.rep.googleapis.com`, which serve a request only from the instance's clusters in
that region; they do not stop replication to a cluster elsewhere, which the instance's cluster
locations decide. It offers no regional endpoint for the Admin API (`bigtableadmin.googleapis.com`),
and a regional endpoint serves no Data Boost profile. A regional endpoint serves only clusters in
its region: a request whose application profile routes elsewhere fails with `FAILED_PRECONDITION`,
and a multi-cluster profile is confined to the region. Neither kind is marked as a preview. The
`cbt` tool takes the two hosts as `data-endpoint` and `admin-endpoint`.

- **Two settings, one per API.** `endpoint` / `endpoint(String)` moves the Data API clients, as the
  rule above names; `admin-endpoint` / `adminEndpoint(String)` moves both Admin API clients, the
  table admin and the instance admin. `emulator-endpoint` keeps moving both, since one emulator
  serves both APIs on one port.
- **Half-moved configurations are refused per component.** A component that opens clients of both
  APIs takes the two together: the MutateRows sink, whose writer creates a missing table under
  `CREATE_IF_NEEDED` and checks an aggregate SQL table's families through the table admin, the
  staged exactly-once sink, which reads the application profile and the table, the Change Streams
  source, whose coordinator checks the profile and reads the stream's retention and whose readers
  read the retention again on restore, and the catalog. A MutateRows sink takes the pair whatever
  its create disposition, as a BigQuery Storage Write sink does: whether it calls the Admin API
  follows from options that a hint on a catalog table can change, and a rule that followed them
  would let a configuration pass every test and send its first admin call to the global host later.
  The scan source, the conditional and read-modify-write sinks and Async I/O functions, the Async
  SQL functions, the lookups and the full cache open Data API clients only. Their builders take
  `endpoint` alone and have no admin setting; a table declared with both options accepts
  `admin-endpoint` there without effect, because a catalog carries both into every table, and
  refuses it alone. Beside a regional data endpoint the admin endpoint is the global host, written
  out: the connector does not default it, which would leave a deployment that reaches Bigtable only
  through Private Service Connect one unset option away from sending its admin calls to the global
  host, nor derive it from the data host.
- **The Change Streams source takes both** although it has no emulator setting (the emulator has no
  change streams), under the refined rule above. It is the source a regional deployment reads with:
  it already requires a single-cluster profile, which is what a regional endpoint serves.
- **The endpoint is set on the settings, not on the channel provider:** on the data client's stub
  settings in `BigtableDataClients.settings` and on each `Base*AdminSettings` in `BigtableClients`.
  gax turns off its switch to the API's mTLS host for an endpoint set on the settings (gax 2.92.0
  `StubSettings.Builder.setEndpoint`), where the generated admin settings would otherwise allow it;
  an admin endpoint that is the default target `bigtableadmin.googleapis.com:443`, such as the
  global admin host written out beside a regional data endpoint, stays eligible for S2A under the
  experimental `EXPERIMENTAL_GOOGLE_API_USE_S2A_JAVA`, as at the default endpoint
  (`EndpointContext.shouldUseS2A`; the data client's provider does not take S2A), and the provider
  keeps the library's defaults and the event-loop lease (ADR-0208), as at the default endpoint. The
  data client's session channels take the stub settings' endpoint (google-cloud-bigtable 2.90.0
  `ShimImpl`), so they follow it too. The library's JWT audience for self-signed credentials stays
  the service's `https://bigtable.googleapis.com/` whatever the endpoint.
- **`BIGTABLE_EMULATOR_HOST` is refused beside a configured endpoint**, as it already is beside the
  default one (`EmulatorHostVariableChecks`, #2322): `BigtableDataSettings.newBuilder()` reads the
  variable and would build the data client for an emulator, over a plaintext channel. The check
  keys on whether the client reaches an emulator, not on whether an endpoint is configured.
- **Two paths the endpoint does not move are documented, not changed.** The client's built-in export
  of its metrics to Cloud Monitoring has an endpoint of its own, and the existing
  `exportClientMetricsToCloudMonitoring(false)` turns it off. Since google-cloud-bigtable 2.91.0
  the export beside a configured endpoint is the library's decision, as it is for Spanner: it keeps
  the export only for a port-443 host under the universe domain that is not regional (`*.rep.`),
  Private Service Connect (`*.p.`), `private` or `restricted`, and otherwise turns it off, logging a
  `WARNING` for each client a component opens; `exportClientMetricsToCloudMonitoring(false)`
  still turns it off without the `WARNING`. The library attempts DirectPath, and
  may use it, for an endpoint whose name contains `googleapis.com` when its own eligibility checks
  pass (on Compute Engine, or over Interconnect when that is enabled), as it does for the default
  endpoint (gax-grpc 2.92.0 `InstantiatingGrpcChannelProvider.canUseDirectPath`); its session path
  attempts DirectPath with a fallback as well. A Private Service Connect name under
  `p.googleapis.com` is eligible too, and a DirectPath channel does not dial the endpoint as written
  (`createChannelBuilder`), so an endpoint that must be reached as written, such as a proxy's, needs
  DirectPath off. The connector has no public setting that turns either off, and the process-wide
  `GOOGLE_CLOUD_DISABLE_DIRECT_PATH=true` does. The real-service check ran off Compute Engine, so
  it did not exercise DirectPath.
- **A Data Boost profile at a regional endpoint is refused when the component starts** ([#2496]).
  The service answers every call through one with `UNAVAILABLE: The service is currently
  unavailable.` and no error details (measured 2026-12-13 with the client's retries off), which the
  client retries for up to ten minutes per `SampleRowKeys` or point read by default
  (google-cloud-bigtable 2.90.0 `ClientOperationSettings`): in #1993's check of 2026-12-12 a scan's
  planning failed after 592 seconds, and a lookup would have blocked its task for as long per read
  or failed on Flink's async timeout with no cause. Reading the profile's kind would take the Admin
  API, which a read job is not expected to be granted (the DataStream page's Data Boost section),
  and the answer alone does not tell the profile from an outage. `ProfileEndpointChecks` therefore
  compares calls: with an endpoint and a profile set, the scan's planning, each lookup and each
  load of the FULL cache send a `SampleRowKeys` through the profile without retries; when that is
  answered `UNAVAILABLE`, one through the instance's default profile; and when the endpoint serves
  that one, the profile again. The component fails at once only when the profile is answered
  `UNAVAILABLE` both times. A momentary failure of the first call passes on the third, and an
  outage fails the default profile's call and leaves the client's retries as they were. One case
  remains ambiguous and is accepted: a single-cluster profile whose cluster is down while a
  multi-cluster default profile fails over to another cluster in the same region is refused as if
  it were Data Boost, which a restart retries. Explaining the failure after the client gave up was the first version, and was
  dropped: a lookup's explanation would seldom be read, because Flink's async timeout (three
  minutes by default) fails an async lookup first, with no cause, and with checkpointing enabled
  the checkpoint timeout fails a blocked synchronous lookup first. A scan restored with its plan
  does not sample, and its readers keep the bare status after the client's ten `ReadRows` attempts.

## Alternatives considered

- **`FirestoreOptions.setHost` for Native mode.** It is the library's own setting, but it reaches
  `GrpcFirestoreRpc`'s `localhost` check, which silently turns a TLS endpoint such as a local proxy
  into a plaintext channel without credentials, as measured above.
- **Ignoring `FIRESTORE_EMULATOR_HOST` with a warning beside an endpoint**, as beside an emulator
  endpoint. The library reads the variable inside `build()` and replaces the channel and the
  credentials, so a warning would describe a precedence the client does not follow.
  Removing the variable from the library's view would take a hand-built production RPC in place of
  `GrpcFirestoreRpc`, which gives up `ClientContext.create` and the headers it sets.
- **A strict `host:port` grammar.** It matches gax, but the client libraries the later connectors
  configure take a URL (Spanner) or a bare authority (the Datastore proto client), so a user copying
  a value from one of them would be refused, and the connector can supply 443 once.
- **A nullable `ServiceEndpoint` beside each nullable `EmulatorEndpoint` below the builders.**
  About twenty-five classes carry the emulator endpoint, and each would have to re-decide the
  exclusion.
- **An HTTPS URL accessor on `ServiceEndpoint`.** Its only consumer here, the query splitter, takes
  an authority; a URL form is added with the first client that needs one. BigQuery's REST and Cloud
  Storage clients take a root URL, so `getHttpsUrl()` was added with them ([#2448]).

- **Turning the Cloud Monitoring export off for every Spanner endpoint**, which would also have
  removed the library's `WARNING`. It would override `SPANNER_MONITORING_HOST`, with which an
  operator keeps the export beside a regional endpoint, and turn the export off for the default
  host written out explicitly ([#2490]).
- **One Bigtable `endpoint` for both APIs, or an admin host derived from it.** Bigtable's two APIs
  have separate hosts, and a Private Service Connect endpoint's names follow no pattern, so neither
  one value nor a derivation can name both ([#2491]).
- **Defaulting Bigtable's admin endpoint to the global host beside a regional data endpoint.** It
  would spare a regional deployment one option, but a deployment that reaches Bigtable only through
  Private Service Connect and forgets the option would send its admin calls to the global host,
  which a sink makes only when it creates or checks a table, long after its first test passed.
- **Requiring Bigtable's admin endpoint on every component.** The scan source, the single-row
  writes and the lookups open no Admin API client, so the setting would move nothing there.

## Consequences

- Whoever sets an endpoint chooses where the job's credentials are presented: the clients send the
  configured or application-default credentials' access token to that host, which any host holding
  a valid certificate for its name receives, even when the request then fails. The connector checks
  the value's form, not who may set it, and it cannot hold a list of allowed hosts, because a
  Private Service Connect endpoint's name is the operator's own. An endpoint is therefore a setting
  for the job's authors; in SQL, an `OPTIONS` hint on a catalog table can set one under the
  catalog's identity. Flink's `table.dynamic-table-options.enabled` (on by default) refuses hints
  only on the tables a statement reads: measured on 2026-12-12 with Flink 1.20.6 and 2.2.1, a hint
  on an `INSERT` target reached the sink factory with the option off. The Firestore, Datastore,
  Pub/Sub, BigQuery, Cloud Tasks, Spanner and Bigtable endpoint documentation says so ([#2448],
  [#2489], [#2490], [#2491]).
- The endpoint moves the API calls only. Credentials that obtain an access token still call the
  OAuth token endpoint or the metadata server, so a network that admits only the API endpoint must
  let those through.
- The connector checks the value's form, not whether the endpoint serves the database: a request
  to a regional endpoint for a database it does not serve fails as the service answers it.
- Tests show the endpoint reaching each client's settings and, for the Native-mode client, the
  Datastore-mode gRPC client and the query splitter, a TLS handshake reaching a loopback server, the
  Native-mode client dialling it as `localhost`, for Pub/Sub's publisher, subscriber and both admin
  clients, for Cloud Tasks' creation client, with and without a channel pool, and its retention
  readback, for a Spanner client under both `localhost` and `127.0.0.1` and the Spanner catalog's
  metadata requests, and for Bigtable's data client and both admin clients. No emulator can exercise
  a regional endpoint or TLS, so the real-service check ran once, on 2026-12-12, after every
  connector's part of #1993 was in ([results][#1993-check]). Each client family it exercised
  completed a round trip through a `us-central1` regional or locational endpoint and failed through
  the `us-east1` form of the same host, except in Cloud Tasks, which has no regional endpoint: there
  the global host set explicitly served the round trip, and a regional-looking host that does not
  resolve failed. So no family was left on the global endpoint. Its findings about how a mismatch
  fails are #1993's sub-issues.

[#1993]: https://github.com/flink-gcp/flink-connector-gcp/issues/1993
[#1993-check]: https://github.com/flink-gcp/flink-connector-gcp/issues/1993#issuecomment-7653491649
[#2430]: https://github.com/flink-gcp/flink-connector-gcp/issues/2430
[#2447]: https://github.com/flink-gcp/flink-connector-gcp/issues/2447
[#2448]: https://github.com/flink-gcp/flink-connector-gcp/issues/2448
[#2489]: https://github.com/flink-gcp/flink-connector-gcp/issues/2489
[#2490]: https://github.com/flink-gcp/flink-connector-gcp/issues/2490
[#2491]: https://github.com/flink-gcp/flink-connector-gcp/issues/2491
[#2496]: https://github.com/flink-gcp/flink-connector-gcp/issues/2496
[#2497]: https://github.com/flink-gcp/flink-connector-gcp/issues/2497
[#2498]: https://github.com/flink-gcp/flink-connector-gcp/issues/2498
