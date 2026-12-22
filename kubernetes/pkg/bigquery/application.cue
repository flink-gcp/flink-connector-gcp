// Copyright 2026 The flink-gcp authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bigquery

import (
	"list"

	flink "github.com/flink-gcp/flink-connector-gcp/kubernetes/pkg/flink"
)

// The FILE_LOADS sink inputs at the connector's FileLoadsOptions defaults and ranges, except
// backgroundStagingUploadEnabled below; the connector's builder checks them again when the job
// starts. The application does not expose
// maxPendingFiles, so its default of 10,000 also caps maxOpenDestinations. The connector
// refuses maxInFlightUploadOperations while the background staging uploader is off, so the
// knob exists, and renders, only with the uploader on.
// backgroundStagingUploadEnabled is the one knob whose default is not the connector's: the
// connector turns the uploader on by default, and the package keeps it off so that only the
// -uploader trials run it and fl-10 keeps measuring the task-thread uploads it always has.
#FileLoads: {
	stagingFormat:                        *"AVRO" | "PARQUET"
	maxConcurrentCheckpointFinalizations: *1 | (int & >=1 & <=8)
	maxConcurrentDestinations:            *8 | (int & >=1 & <=64)
	maxStagingFileBytes:                  *16777216 | (int & >0 & <=9223372036854775807)
	maxOpenDestinations:                  *16 | (int & >0 & <=10000)
	backgroundStagingUploadEnabled:       *false | true
	if backgroundStagingUploadEnabled {
		maxInFlightUploadOperations: *2 | (int & >0 & <=2147483647)
	}
}

// Each delivery supplies concrete run inputs and a published BigQuery image digest.
#Application: {
	run: {
		id:           string & =~"^[a-z0-9]([a-z0-9-]{0,38}[a-z0-9])?$"
		image:        string & =~"^us-central1-docker[.]pkg[.]dev/flink-gcp/flink-tier3/bigquery-recovery@sha256:[0-9a-f]{64}$"
		phase:        *"initial" | "upgrade"
		mode:         "ALO" | "EO" | "FILE_LOADS"
		destinations: 10 | 50
		records:      int & >=(2 * destinations)
		// By default the fault sequence's input that `flink_tier3/bigquery/plan.py` fixes
		// (ADR-0204): six minutes at 1 MiB/s of the mode's rows.
		if mode == "ALO" {records: *5760 | (int & <=32768)}
		if mode == "EO" {records: *368640 | (int & <=2097152)}
		if mode == "FILE_LOADS" {
			records:   *368640 | (int & <=2097152)
			fileLoads: #FileLoads
		}

		// The writers' parallelism and the TaskManager count of this phase; the fault sequence
		// patches its rescales on the running application. Every delivery names it: a default of
		// two here would conflict with the Flink package's default job parallelism of one.
		parallelism: 1 | 2
	}
	let storage = "gs://flink-gcp-tier3-bigquery/runs/\(run.id)"

	// FILE_LOADS refuses an interval below its two-minute minCheckpointInterval; the application
	// enables the same per-mode interval, which takes precedence over this configuration.
	let interval = {ALO: "30 s", EO: "30 s", FILE_LOADS: "120 s"}[run.mode]

	// Only what reaches the rendered resource is checked, so every refusal lives in the arguments.
	// The knobs are unified with #FileLoads again here: read through run alone, a fileLoads struct
	// a delivery passed by reference rendered an out-of-range value (measured on cue v0.17.1).
	let flags = {
		stagingFormat:                        "--staging-format"
		maxConcurrentCheckpointFinalizations: "--max-concurrent-checkpoint-finalizations"
		maxConcurrentDestinations:            "--max-concurrent-destinations"
		maxStagingFileBytes:                  "--max-staging-file-bytes"
		maxOpenDestinations:                  "--max-open-destinations"
		backgroundStagingUploadEnabled:       "--background-staging-upload-enabled"
		maxInFlightUploadOperations:          "--max-in-flight-upload-operations"
	}
	let fileLoadsArgs = list.FlattenN([
		if run.mode == "FILE_LOADS"
		let knobs = run.fileLoads & #FileLoads
		for name, flag in flags
		if name != "maxInFlightUploadOperations" || knobs.backgroundStagingUploadEnabled {
			[flag, "\(knobs[name])"]
		},
		// A knob the application does not take would otherwise be dropped without a word.
		if run.mode == "FILE_LOADS"
		for name, _ in run.fileLoads
		if flags[name] == _|_ {_|_},
		// A Storage Write mode takes no FILE_LOADS knob.
		if run.mode != "FILE_LOADS" && run.fileLoads != _|_ {_|_},
	], 1)
	resource: flink.#Application & {
		metadata: {name: run.id, namespace: "tier3-bigquery"}
		spec: {
			image:          run.image
			flinkVersion:   "v2_3"
			serviceAccount: "bigquery"
			mode:           "native"
			flinkConfiguration: {
				"kubernetes.operator.job.upgrade.last-state-fallback.enabled": "false"
				"kubernetes.operator.snapshot.resource.enabled":               "false"
				"job.autoscaler.enabled":                                      "false"
				"taskmanager.numberOfTaskSlots":                               "1"
				"state.backend.type":                                          "hashmap"
				"execution.checkpointing.storage":                             "filesystem"
				"execution.checkpointing.interval":                            interval
				"execution.checkpointing.timeout":                             "120 s"
				"execution.checkpointing.max-concurrent-checkpoints":          "1"
				"execution.checkpointing.num-retained":                        "2"
				"execution.checkpointing.tolerable-failed-checkpoints":        "2"
				"execution.checkpointing.dir":                                 "\(storage)/checkpoints"
				"execution.checkpointing.savepoint-dir":                       "\(storage)/savepoints"
				"high-availability.type":                                      "kubernetes"
				"high-availability.storageDir":                                "\(storage)/ha"
				"restart-strategy.type":                                       "fixed-delay"
				// Unbounded: a run waits out any number of restarts (ADR-0204).
				"restart-strategy.fixed-delay.attempts": "2147483647"
				"restart-strategy.fixed-delay.delay":    "10 s"
			}
			jobManager: {
				replicas: 1
				resource: {cpu: 1, memory: "2Gi"}
				podTemplate: spec: containers: [{
					name: "flink-main-container"
					resources: {
						requests: {cpu: "1", memory: "2Gi", "ephemeral-storage": "1Gi"}
						limits:   {cpu: "1", memory: "2Gi", "ephemeral-storage": "1Gi"}
					}
				}]
			}
			taskManager: {
				replicas: run.parallelism
				resource: {cpu: 1, memory: "2Gi"}
				podTemplate: spec: containers: [{
					name: "flink-main-container"
					resources: {
						requests: {cpu: "1", memory: "2Gi", "ephemeral-storage": "1Gi"}
						limits:   {cpu: "1", memory: "2Gi", "ephemeral-storage": "1Gi"}
					}
				}]
			}
			job: {
				jarURI:      "local:///opt/flink/usrlib/bigquery-recovery.jar"
				entryClass:  "io.github.flink.gcp.connector.tier3.bigquery.BigQueryRecoveryJob"
				parallelism: run.parallelism
				upgradeMode: "savepoint"
				args: list.Concat([["--run-id", run.id, "--phase", run.phase,
					"--mode", run.mode, "--destinations", "\(run.destinations)",
					"--records", "\(run.records)", "--bytes-per-second", "1048576",
					"--parallelism", "\(run.parallelism)",
					"--require-restored", "\(run.phase == "upgrade")"], fileLoadsArgs])
			}
		}
	}
}
