-- Copyright 2026 The flink-gcp authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.


-- tag::conditional-command[]
CREATE TABLE conditional_updates (
  row_key STRING,
  expected_status BYTES,
  new_status BYTES,
  activation_delta BIGINT,
  mismatch_reason BYTES
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'users',
  'sink.app-profile-id' = 'single-cluster',
  'sink.write-mode' = 'conditional',
  'sink.conditional.row-key-column' = 'row_key',
  'sink.conditional.predicate' = 'latest-cell-value-equals',
  'sink.conditional.predicate.family' = 'profile',
  'sink.conditional.predicate.qualifier' = 'status',
  'sink.conditional.predicate.value-column' = 'expected_status',
  'sink.conditional.then.0.operation' = 'set-cell',
  'sink.conditional.then.0.family' = 'profile',
  'sink.conditional.then.0.qualifier' = 'status',
  'sink.conditional.then.0.value-column' = 'new_status',
  'sink.conditional.then.1.operation' = 'add-to-cell',
  'sink.conditional.then.1.family' = 'stats',
  'sink.conditional.then.1.qualifier' = 'activated',
  'sink.conditional.then.1.timestamp-micros' = '0',
  'sink.conditional.then.1.value-column' = 'activation_delta',
  'sink.conditional.otherwise.0.operation' = 'set-cell',
  'sink.conditional.otherwise.0.family' = 'audit',
  'sink.conditional.otherwise.0.qualifier' = 'reason',
  'sink.conditional.otherwise.0.value-column' = 'mismatch_reason'
);

INSERT INTO conditional_updates VALUES (
  'u1',
  CAST('pending' AS BYTES),
  CAST('active' AS BYTES),
  1,
  CAST('status mismatch' AS BYTES)
);
-- end::conditional-command[]

-- tag::overview[]
CREATE TABLE profiles (
  rowkey STRING,
  profile ROW<name STRING, email STRING>,
  usage ROW<requests BIGINT, last_seen TIMESTAMP_LTZ(3)>,
  PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'sink.insert-only-input-mode' = 'insert-only'
);

INSERT INTO profiles
SELECT user_id, ROW(name, email), ROW(requests, last_seen) FROM staged_profiles;

-- A bounded scan of the same table; only the families the query reads leave the server.
SELECT rowkey, profile FROM profiles;
-- end::overview[]

-- tag::map-families[]
CREATE TABLE profile_attributes (
  rowkey STRING,
  profile ROW<name STRING>,
  attributes MAP<STRING, STRING>,
  PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'sink.insert-only-input-mode' = 'insert-only'
);

INSERT INTO profile_attributes
VALUES ('user-1', ROW('Alice'), MAP['plan', 'pro', 'region', 'eu']);

-- The GoogleSQL shape of the same families: qualifiers and values as bytes, cast in the query.
CREATE TABLE profiles_as_maps (
  rowkey STRING,
  profile MAP<BYTES, BYTES>,
  attributes MAP<BYTES, BYTES>
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles'
);

SELECT rowkey, CAST(profile[CAST('name' AS BYTES)] AS STRING) AS name
FROM profiles_as_maps;
-- end::map-families[]

-- tag::materialized-view[]
CREATE TABLE order_totals (
  customer_id STRING,
  `default` ROW<order_count BIGINT, total BIGINT, mean DOUBLE, last_order_at BIGINT>,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'materialized-view-id' = 'order-totals'
);

-- last_order_at holds the view's TIMESTAMP as microseconds since the epoch.
SELECT
  customer_id,
  t.`default`.total,
  TO_TIMESTAMP_LTZ(t.`default`.last_order_at / 1000, 3) AS last_order_at
FROM order_totals AS t;
-- end::materialized-view[]

-- tag::aggregate-map-family[]
CREATE TABLE page_activity (
  rowkey STRING,
  visits MAP<STRING, BIGINT>,
  visitors MAP<STRING, BIGINT>,
  bucket TIMESTAMP_LTZ(6) METADATA FROM 'timestamp'
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'pages',
  'sink.write-mode' = 'aggregate',
  'sink.aggregate.column-family-types' = 'visits:int64-sum,visitors:int64-hll'
);

-- The day and the campaign are data: each entry adds to the qualifier its key names.
-- A fixed bucket timestamp makes every contribution address the same cell version.
INSERT INTO page_activity
VALUES ('page-1',
        MAP['2026-09-30', CAST(1 AS BIGINT)],
        MAP['spring-sale', CAST(4211 AS BIGINT)],
        TO_TIMESTAMP_LTZ(0, 3));
-- end::aggregate-map-family[]

-- tag::change-stream-envelope[]
CREATE TABLE profile_mutations (
  row_key BYTES,
  entries ARRAY<ROW<
    entry_index INT,
    kind STRING,
    family STRING,
    qualifier ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
    `timestamp` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
    `value` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
    delete_range ROW<
      start_bound STRING,
      start_micros BIGINT,
      end_bound STRING,
      end_micros BIGINT
    >
  >>,
  mutation_type STRING NOT NULL
    METADATA FROM 'mutation-type' VIRTUAL,
  source_cluster_id STRING
    METADATA FROM 'source-cluster-id' VIRTUAL,
  commit_timestamp TIMESTAMP_LTZ(9) NOT NULL
    METADATA FROM 'commit-timestamp' VIRTUAL,
  tie_breaker INT NOT NULL
    METADATA FROM 'tie-breaker' VIRTUAL,
  estimated_low_watermark TIMESTAMP_LTZ(9) NOT NULL
    METADATA FROM 'estimated-low-watermark' VIRTUAL
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.change-stream.changelog-mode' = 'envelope',
  'scan.app-profile-id' = 'single-cluster-profile'
);
-- end::change-stream-envelope[]

-- tag::unnest-change-stream-entries[]
SELECT
  row_key,
  mutation_type,
  commit_timestamp,
  entry_index,
  kind,
  family,
  qualifier,
  entry_timestamp,
  entry_value,
  delete_range
FROM profile_mutations
CROSS JOIN UNNEST(entries) AS entry_table(
  entry_index,
  kind,
  family,
  qualifier,
  entry_timestamp,
  entry_value,
  delete_range
);
-- end::unnest-change-stream-entries[]

-- tag::selected-cell-upserts[]
CREATE TABLE current_profiles (
  name STRING,
  profile_id STRING NOT NULL,
  score INT,
  source_cluster_id STRING
    METADATA FROM 'source-cluster-id' VIRTUAL,
  commit_timestamp TIMESTAMP_LTZ(9) NOT NULL
    METADATA FROM 'commit-timestamp' VIRTUAL,
  PRIMARY KEY (profile_id) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.change-stream.changelog-mode' = 'selected-cell',
  'scan.app-profile-id' = 'single-cluster-profile',
  'scan.change-stream.selected-cell.family' = 'state',
  -- Base64 for the qualifier "current"; an empty qualifier is ''.
  'scan.change-stream.selected-cell.qualifier-base64' = 'Y3VycmVudA==',
  'scan.change-stream.selected-cell.source-cluster-id' = 'cluster-a',
  'value.format' = 'json'
);
-- end::selected-cell-upserts[]

-- tag::selected-cell-commit-columns[]
CREATE TABLE profile_changes (
  profile_id STRING NOT NULL,
  name STRING,
  score INT,
  -- Ordinary physical columns: the source writes the mutation's values into them.
  commit_ts TIMESTAMP_LTZ(9) NOT NULL,
  tie_breaker INT NOT NULL,
  PRIMARY KEY (profile_id) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.change-stream.changelog-mode' = 'selected-cell',
  'scan.app-profile-id' = 'single-cluster-profile',
  'scan.change-stream.selected-cell.family' = 'state',
  'scan.change-stream.selected-cell.qualifier-base64' = 'Y3VycmVudA==',
  'scan.change-stream.selected-cell.source-cluster-id' = 'cluster-a',
  -- Name the columns above; any non-key column names of these types will do.
  'scan.change-stream.commit-timestamp-column' = 'commit_ts',
  'scan.change-stream.tie-breaker-column' = 'tie_breaker',
  'value.format' = 'json'
);
-- end::selected-cell-commit-columns[]

-- tag::change-stream-debezium-envelope[]
CREATE TABLE profile_mutation_records (
  `before` ROW<
    row_key BYTES,
    entries ARRAY<ROW<
      entry_index INT,
      kind STRING,
      family STRING,
      qualifier ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      `timestamp` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      `value` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      delete_range ROW<
        start_bound STRING,
        start_micros BIGINT,
        end_bound STRING,
        end_micros BIGINT
      >
    >>
  >,
  `after` ROW<
    row_key BYTES,
    entries ARRAY<ROW<
      entry_index INT,
      kind STRING,
      family STRING,
      qualifier ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      `timestamp` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      `value` ROW<value_type STRING, bytes_value BYTES, long_value BIGINT>,
      delete_range ROW<
        start_bound STRING,
        start_micros BIGINT,
        end_bound STRING,
        end_micros BIGINT
      >
    >>
  >,
  op STRING,
  `source` ROW<connector STRING, ts_ns BIGINT, tie_breaker INT, mutation_type STRING>,
  ts_ms BIGINT
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.app-profile-id' = 'single-cluster-profile',
  'scan.change-stream.changelog-mode' = 'debezium',
  'scan.change-stream.debezium.input-mode' = 'envelope'
);

-- No message key: a row-key key would let compaction discard earlier mutations.
CREATE TABLE profile_mutation_topic WITH (
  'connector' = 'kafka',
  'topic' = 'profile-mutations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'value.format' = 'json'
) LIKE profile_mutation_records (EXCLUDING ALL);

INSERT INTO profile_mutation_topic SELECT * FROM profile_mutation_records;
-- end::change-stream-debezium-envelope[]

-- tag::change-stream-debezium-selected-cell[]
CREATE TABLE profile_records (
  key_profile_id STRING,
  `before` ROW<profile_id STRING, name STRING, tier STRING>,
  `after` ROW<profile_id STRING, name STRING, tier STRING>,
  op STRING,
  `source` ROW<
    connector STRING,
    ts_ns BIGINT,
    tie_breaker INT,
    mutation_type STRING,
    selected_cell_family STRING
  >,
  ts_ms BIGINT
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.app-profile-id' = 'single-cluster-profile',
  'scan.change-stream.changelog-mode' = 'debezium',
  'scan.change-stream.debezium.input-mode' = 'selected-cell',
  'scan.change-stream.selected-cell.family' = 'state',
  'scan.change-stream.selected-cell.qualifier-base64' = 'Y3VycmVudA==',
  'scan.change-stream.selected-cell.source-cluster-id' = 'cluster-a',
  'value.format' = 'json'
);

CREATE TABLE profile_topic (
  key_profile_id STRING,
  `before` ROW<profile_id STRING, name STRING, tier STRING>,
  `after` ROW<profile_id STRING, name STRING, tier STRING>,
  op STRING,
  `source` ROW<
    connector STRING,
    ts_ns BIGINT,
    tie_breaker INT,
    mutation_type STRING,
    selected_cell_family STRING
  >,
  ts_ms BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'profiles',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'key.fields' = 'key_profile_id',
  'key.fields-prefix' = 'key_',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

INSERT INTO profile_topic SELECT * FROM profile_records;
-- end::change-stream-debezium-selected-cell[]

-- tag::change-stream-debezium-key-prefix[]
CREATE TABLE profile_records (
  pk_profile_id STRING,
  `before` ROW<profile_id STRING, name STRING, tier STRING>,
  `after` ROW<profile_id STRING, name STRING, tier STRING>,
  op STRING,
  `source` ROW<
    connector STRING,
    ts_ns BIGINT,
    tie_breaker INT,
    mutation_type STRING,
    selected_cell_family STRING
  >,
  ts_ms BIGINT
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'scan.mode' = 'change-stream',
  'scan.app-profile-id' = 'single-cluster-profile',
  'scan.change-stream.changelog-mode' = 'debezium',
  'scan.change-stream.debezium.input-mode' = 'selected-cell',
  'scan.change-stream.debezium.key-prefix' = 'pk_',
  'scan.change-stream.selected-cell.family' = 'state',
  'scan.change-stream.selected-cell.qualifier-base64' = 'Y3VycmVudA==',
  'scan.change-stream.selected-cell.source-cluster-id' = 'cluster-a',
  'value.format' = 'json'
);

CREATE TABLE profile_topic (
  pk_profile_id STRING,
  `before` ROW<profile_id STRING, name STRING, tier STRING>,
  `after` ROW<profile_id STRING, name STRING, tier STRING>,
  op STRING,
  `source` ROW<
    connector STRING,
    ts_ns BIGINT,
    tie_breaker INT,
    mutation_type STRING,
    selected_cell_family STRING
  >,
  ts_ms BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'profiles',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'key.fields' = 'pk_profile_id',
  'key.fields-prefix' = 'pk_',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

INSERT INTO profile_topic SELECT * FROM profile_records;
-- end::change-stream-debezium-key-prefix[]

-- tag::application-watermark[]
commit_timestamp TIMESTAMP_LTZ(3) NOT NULL
  METADATA FROM 'commit-timestamp' VIRTUAL,
WATERMARK FOR commit_timestamp AS commit_timestamp - INTERVAL '5' MINUTE
-- end::application-watermark[]

-- tag::lookup-join[]
SELECT e.event_id, p.profile.name
FROM events AS e
LEFT JOIN profiles FOR SYSTEM_TIME AS OF e.proc_time AS p
  ON e.user_id = p.rowkey;
-- end::lookup-join[]

-- tag::lookup-row-equality[]
SELECT e.event_id, p.profile.name
FROM events AS e
LEFT JOIN profiles FOR SYSTEM_TIME AS OF e.proc_time AS p
  ON e.user_id = p.rowkey AND e.expected_profile = p.profile;
-- end::lookup-row-equality[]

-- tag::cell-timestamps[]
CREATE TABLE profiles_with_event_time (
  rowkey STRING,
  profile ROW<name STRING, email STRING>,
  cell_timestamp TIMESTAMP_LTZ(6) METADATA FROM 'timestamp',
  PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'profiles',
  'sink.insert-only-input-mode' = 'insert-only'
);

INSERT INTO profiles_with_event_time
SELECT user_id, ROW(name, email), event_time FROM staged_profiles;
-- end::cell-timestamps[]

-- tag::insert-if-absent[]
CREATE TABLE new_users (
  row_key STRING,
  profile ROW<name STRING, email STRING>
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'users',
  'sink.app-profile-id' = 'single-cluster',
  'sink.write-mode' = 'insert-if-absent'
);

INSERT INTO new_users VALUES ('u1', ROW('Alice', 'alice@example.com'));
-- end::insert-if-absent[]

-- tag::keep-latest-versus-gc[]
CREATE TABLE retained_profiles (
  row_key STRING,
  profile ROW<name STRING, email STRING>,
  PRIMARY KEY (row_key) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'retained-profiles',
  'sink.write-mode' = 'upsert',
  'sink.insert-only-input-mode' = 'insert-only',
  'sink.create-disposition' = 'create-if-needed',
  'sink.table-create.gc-rule.max-versions' = '1'
);

CREATE TABLE latest_profiles (
  row_key STRING,
  profile ROW<name STRING, email STRING>,
  PRIMARY KEY (row_key) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'table' = 'latest-profiles',
  'sink.write-mode' = 'keep-latest',
  'sink.insert-only-input-mode' = 'insert-only',
  'sink.create-disposition' = 'create-if-needed',
  'sink.table-create.gc-rule.max-versions' = '1'
);

INSERT INTO retained_profiles VALUES ('u1', ROW('Alice', 'alice@example.com'));
INSERT INTO latest_profiles VALUES ('u1', ROW('Alice', 'alice@example.com'));
-- end::keep-latest-versus-gc[]

-- tag::append[]
CREATE TABLE account_notes (
    rowkey STRING,
    activity ROW<notes STRING, binary_log BYTES>
) WITH (
    'connector' = 'bigtable',
    'project' = 'my-project',
    'instance' = 'my-instance',
    'table' = 'accounts',
    'sink.app-profile-id' = 'single-cluster',
    'sink.write-mode' = 'append'
);
INSERT INTO account_notes
VALUES ('account-1', ROW(' payment received;', X'0102'));
-- end::append[]

-- tag::increment[]
CREATE TABLE account_counters (
    rowkey STRING,
    counters ROW<balance BIGINT, adjustments BIGINT>
) WITH (
    'connector' = 'bigtable',
    'project' = 'my-project',
    'instance' = 'my-instance',
    'table' = 'accounts',
    'sink.app-profile-id' = 'single-cluster',
    'sink.write-mode' = 'increment'
);
INSERT INTO account_counters
VALUES ('account-1', ROW(CAST(-5 AS BIGINT), CAST(1 AS BIGINT)));
-- end::increment[]

-- tag::catalog[]
CREATE CATALOG bt WITH (
  'type' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'key-type' = 'string'
);

USE CATALOG bt;
-- end::catalog[]

-- tag::catalog-string-keys[]
SELECT address['street'], address['city'] FROM myTable WHERE _key = 'user1';
-- end::catalog-string-keys[]
