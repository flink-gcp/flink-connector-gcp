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
- Date: 2026-12-10
- Issues: [#1993], [#2430]
- Modules: base (`base.rpc`), firestore (`connector.firestore`, `connector.datastore`)
- Current behavior: `docs/content/docs/connectors/datastream/firestore.md` § Regional and private endpoints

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
  values, and masks only keys it deems sensitive, which `endpoint` is not (Flink 2.2.1).
  Every client takes `getTarget()`, the `host:port` gax requires and the authority an HTTPS client
  addresses.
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

### Rule for the connectors that follow

`endpoint` moves exactly the clients `emulator-endpoint` moves.
A connector whose production API spans more than one host the emulator setting does not
distinguish, such as Bigtable's data and admin APIs or BigQuery's Storage, REST and Cloud Storage
clients, gives each further host a qualified setting, as ADR-0029 qualified `emulatorRestEndpoint`.
A configuration that moves only some of a connector's clients, where a residency requirement would
be met by half of the job, is refused rather than defaulted; a further host is never derived from
the first one, because a Private Service Connect endpoint's names follow no pattern.
Each connector's names are settled in its own change under this rule.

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
  an authority; a URL form is added with the first client that needs one.

## Consequences

- The endpoint moves the API calls only. Credentials that obtain an access token still call the
  OAuth token endpoint or the metadata server, so a network that admits only the API endpoint must
  let those through.
- The connector checks the value's form, not whether the endpoint serves the database: a request
  to a regional endpoint for a database it does not serve fails as the service answers it.
- Tests show the endpoint reaching each client's settings and, for the Native-mode client, the
  Datastore-mode gRPC client and the query splitter, a TLS handshake reaching a loopback server, the
  Native-mode client dialling it as `localhost`. No emulator can exercise a regional endpoint or TLS; the real-service check runs
  once, after every connector's part of #1993 is in.

[#1993]: https://github.com/flink-gcp/flink-connector-gcp/issues/1993
[#2430]: https://github.com/flink-gcp/flink-connector-gcp/issues/2430
