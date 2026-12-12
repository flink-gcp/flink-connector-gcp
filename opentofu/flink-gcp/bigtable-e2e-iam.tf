# Copyright 2026 The flink-gcp authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# IAM the Bigtable real-GCP suite needs beyond the E2E account's
# roles/bigtable.admin.

# An identity that holds nothing on its own, so the suite can show the
# connector reading and writing through an authorized view (#1997) with
# permissions on the view alone, and failing to reach the parent table. The
# E2E account, which holds roles/bigtable.admin, cannot show that: it reaches
# the table either way.
#
# Deliberately granted no project role, and no Bigtable grant here either.
# The view exists only inside the ephemeral instance each gated class creates
# (ADR-0044), so the test grants this account a role on that view at run time
# through the view's IAM policy (bigtable.authorizedViews.setIamPolicy, which
# roles/bigtable.admin carries), and the grant goes with the instance. This is
# where the account differs from e2e-no-pubsub, which needs no grant at all.
resource "google_service_account" "e2e_bigtable_view_only" {
  account_id   = "e2e-bigtable-view-only"
  display_name = "Real-GCP E2E Bigtable authorized-view principal"
  description  = "Holds no role; tests grant it on an ephemeral authorized view and impersonate it"
}

# No key and no WIF binding: the gated suite reaches it only by impersonation
# from the E2E account. No grant for a local human here — the repository owner
# self-grants ad hoc when a local run needs it, which keeps personal
# identifiers out of source (the same call as e2e-no-pubsub).
resource "google_service_account_iam_member" "e2e_bigtable_view_only_impersonator" {
  service_account_id = google_service_account.e2e_bigtable_view_only.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = google_service_account.github_actions_e2e.member
}
