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

# Spanner directed reads: probe findings

These are the measurements behind [ADR-0216](../0216-spanner-sources-route-every-read-by-directed-read-options-set-on-their-clients.md), taken for [#2012](https://github.com/flink-gcp/flink-connector-gcp/issues/2012) on 2026-12-11 between 14:09 and 14:27 UTC.
Two instances were created for the probe and deleted after it: `dr-probe-nam3` (`nam3`, `ENTERPRISE_PLUS`, 100 processing units) and `dr-probe-uc1` (`regional-us-central1`, `STANDARD`, 100 processing units).
`nam3` has read-write replicas in `us-east4`, its default leader, and `us-east1`, and a witness in `us-central1`.

## Protocol

Each `nam3` database held one GoogleSQL table of 20 rows and a change stream on it.
A throwaway test drove the production code of this change from a workstation, five repetitions per case:

- **bounded**: `SpannerSource` reading `SELECT id FROM t`, with and without `dataBoostEnabled(true)`;
- **lookup**: a Table API lookup join with `directed-read` set, 20 keys per repetition;
- **change stream**: `SpannerChangeStreamSource` bounded to the 20 commits just written.

The options named one region, `{"includeReplicas":{"replicaSelections":[{"location":R}],"autoFailoverDisabled":true}}`, with R `us-east1` in the `*_e1` databases and `us-east4` in the `*_e4` databases.
A `control` database ran the same cases without directed-read options.
Where Spanner served a request was read from Cloud Monitoring's `spanner.googleapis.com/api/read_request_count_by_serving_location` and `api/replica/request_count`, which label each request with `serving_location` and `is_directed_read`.

The same workstation then sent single-use queries through the client library directly, carrying directed-read options that select nothing or select something the configuration does not have.

## Results

Every case returned every row on both instances: 100 rows for each bounded case, 100 lookup hits, and 100 change records.

| Case | `is_directed_read` | `serving_location` |
|---|---|---|
| lookup, `us-east1` | true | `us-east1` (99 requests) |
| lookup, `us-east4` | true | `us-east4` (100) |
| change-stream queries and the coordinator's metadata queries, `us-east1` | true | `us-east1` (40) |
| the same, `us-east4` | true | `us-east4` (41) |
| control: lookup and change stream, no options | false | `us-east4` (140) |
| bounded partition reads, with or without Data Boost, `us-east1` or `us-east4` | true | empty |
| control: bounded partition reads, no options | false | empty |
| `PartitionQuery`, every case | false | empty |

The serving-location metrics leave the location of every partition read empty, control included, so they cannot show where a bounded read was served.
Data Boost's `instance/data_boost/processing_unit_second_count` recorded 300 processing-unit seconds in each of the three windows in which a boosted case ran: `boost_e1` and `boost_e4` with directed-read options, and `control` without them.
Combining the two settings therefore neither failed nor changed what the read cost on Data Boost.

Single-use queries with other option values, on both instances:

| Options | Outcome | `is_directed_read` | Served in |
|---|---|---|---|
| default instance (neither list set) | served | false | `us-east4` |
| `includeReplicas` with an empty selection list | served | false | `us-east4` |
| one selection with neither location nor type | `INVALID_ARGUMENT`: "Invalid request for Directed reads. Must provide either replica location or type." | — | — |
| `us-west1` or `asia-northeast1`, which `nam3` does not have, with `autoFailoverDisabled` | served | true | `us-east4` |
| type `READ_ONLY`, which `nam3` does not have, or the witness location `us-central1`, with `autoFailoverDisabled` | served, also through partition reads with and without Data Boost | true | `us-east1` or `us-east4` |
| `us-east1` on `regional-us-central1` | served, through every case | true | `us-central1` |

## What the probe did not reach

- Where Spanner serves a partition read, with or without Data Boost; the metrics above do not report it.
- A selected replica becoming unavailable with `autoFailoverDisabled`: a value naming a replica the configuration does not have is served elsewhere rather than failing, so it cannot stand in for an outage, and the status such a read fails with is unmeasured.
