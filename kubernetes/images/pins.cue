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

package images

// The linux/amd64 manifest of the official flink:2.3.1-java17 image, mirrored to GAR by
// https://github.com/flink-gcp/flink-connector-gcp/actions/runs/51785445313.
// Recheck availability: every GAR version becomes deletion-eligible after seven days.
flink: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/flink@sha256:06883f6efb19bfc4190e22f6836905e3277f631ff4b36e5da91324ce5c26077d"

// Flink 2.3.1 publication: https://github.com/flink-gcp/flink-connector-gcp/actions/runs/51785445313.
lifecycleTools: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/lifecycle-tools@sha256:67706c2bce8a5853e2e9f3a80fbb9818de109855a91ad9d4f32142e7d7ec0e88"

// Flink 2.3.1 publication: https://github.com/flink-gcp/flink-connector-gcp/actions/runs/51785445313.
smoke: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/smoke@sha256:02a610cabed511dbec837b6bf22751a32f46e1a2c682bbac0c76a1004ff631a9"
