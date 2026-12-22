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

// The linux/amd64 manifest of the official flink:2.3.1-java17 image. It is published to GAR after
// https://github.com/flink-gcp/flink-connector-gcp/issues/2534 merges; the smoke pin below is built on 2.2.1
// until that publication replaces it.
// Recheck availability: every GAR version becomes deletion-eligible after seven days.
flink: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/flink@sha256:06883f6efb19bfc4190e22f6836905e3277f631ff4b36e5da91324ce5c26077d"

// Spanner fault sequence publication: https://github.com/flink-gcp/flink-connector-gcp/actions/runs/43908302149.
lifecycleTools: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/lifecycle-tools@sha256:0b0bd1495af3b2e9e5000cd09e068215b829cb2e36e78f3db6d714b3a85b1a38"

// Firestore recovery publication: https://github.com/flink-gcp/flink-connector-gcp/actions/runs/42484046881.
smoke: "us-central1-docker.pkg.dev/flink-gcp/flink-tier3/smoke@sha256:f8292e22306331c4c0ac38f44886c8d40690521729a09f2d217d57f853c73ed3"
