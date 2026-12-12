# OpenTofu persistent layer

The GCP resources behind the real-GCP integration tests
([#5](https://github.com/flink-gcp/flink-connector-gcp/issues/5)): the
`flink-gcp` project's service accounts, Workload Identity Federation, buckets
and the BigQuery dataset, plus the on-demand Tier-3 rig's standing cluster.
*Persistent* means resources applied once and kept; the fine-grained resources (tables, topics, subscriptions,
queues) are created and deleted by the tests themselves.

## Layout

| Path | Contents |
|---|---|
| `flink-gcp/` | GCP root module — one GCP project and state |
| `tier3-bootstrap/` | CI-managed Kubernetes foundation and separate state; [runbook](tier3-bootstrap/README.md) |
| `tier3-operator/` | Idle Operator Helm release and separate state; [runbook](tier3-operator/README.md) |
| `flink-gcp/versions.tf` | tofu pin (mirrors `mise.toml`) and provider constraint |
| `flink-gcp/backend.tf` | GCS state backend (`flink-gcp-opentofu`, native locking) |
| `flink-gcp/main.tf` | Provider and the pinned GitHub identifiers |
| `flink-gcp/services.tf` | Enabled APIs |
| `flink-gcp/state-bucket.tf` | The state bucket itself |
| `flink-gcp/wif.tf` | WIF pool/provider and the repository-pinning condition |
| `flink-gcp/opentofu-sa.tf` | Plan (read-only) and apply service accounts |
| `flink-gcp/e2e-sa.tf` | The E2E test service account and its scoped grants |
| `flink-gcp/it-resources.tf` | Pre-existing bucket/dataset, adopted via import blocks |
| `flink-gcp/bigquery-cmek.tf` | Cloud KMS key ring and key for the BigQuery connector's customer-managed encryption tests, and BigQuery's grant on the key |
| `flink-gcp/bigquery-iceberg.tf` | Cloud resource connection and data bucket for the BigQuery sink's Iceberg managed tables, and their grants |
| `flink-gcp/appengine-e2e.tf` | The stopped App Engine Standard fixture used by Cloud Tasks acceptance |
| `flink-gcp/tier3.tf` | Shared Autopilot cluster, private network, node identity and image repository |
| `flink-gcp/tier3-cloudtasks.tf` | Cloud Tasks recovery workload identity, one-day state bucket, queue roles and lifecycle state access |
| `flink-gcp/tier3-smoke.tf` | Generic smoke workload identity and one-day checkpoint/savepoint/HA bucket |
| `flink-gcp/tier3-bigquery.tf` | Isolated dataset, workload identity, state bucket and lifecycle grants for BigQuery trials |
| `flink-gcp/tier3-bigtable.tf` | Bigtable recovery workload identity, one-day state bucket, instance roles and lifecycle state access |
| `flink-gcp/tier3-spanner.tf` | Spanner recovery workload identity, one-day state bucket, instance roles and lifecycle state access |
| `flink-gcp/tier3-firestore.tf` | Firestore recovery workload identity, one-day state bucket, database roles and lifecycle state access |
| `flink-gcp/tier3-pubsub.tf` | Pub/Sub recovery workload identity, one-day state bucket and lifecycle state access |
| `flink-gcp/tier3-lifecycle.tf` | Lifecycle identities, immutable run evidence and mutable coordination records |
| `flink-gcp/pubsub-lifecycle.tf` | Project-wide Pub/Sub lifecycle control and an unbound resource consumer role |
| `flink-gcp/pubsub-e2e-iam.tf` | Service-agent and E2E-account IAM the Pub/Sub source real-GCP suite needs beyond `roles/pubsub.editor` |
| `flink-gcp/bigtable-e2e-iam.tf` | The role-less `e2e-bigtable-view-only` account, provisioned for the Bigtable real-GCP suite to impersonate when it reads and writes through an authorized view |
| `flink-gcp/tfaction.yaml` | Marks the directory as a tfaction root module |
| `flink-gcp/.terraform.lock.hcl` | Committed provider release pin |
| `/tfaction-root.yaml` | Global tfaction configuration (repository root) |

CI: a pull request touching `opentofu/**` gets a plan comment from
`.github/workflows/tofu-plan.yaml`, which runs as a job of `ci.yaml` — so the
run that carries the plan file is `ci.yaml`'s; the merge to `main` applies that
reviewed plan file and comments the result (`tofu-apply.yaml`).
For direct local commands, see [Local use](#local-use). OpenTofu validation,
formatting and TFLint run for each selected root in the plan job.

The bootstrap root also has a tfaction marker: its runbook covers the initial manual
permission grants, PR plans and saved-plan apply after merge.
The [Operator root](tier3-operator/README.md) independently manages the idle Helm release through the same workflows.

## tfaction configuration decisions

[tfaction](https://suzuki-shunsuke.github.io/tfaction/) v2 drives the CI;
`/tfaction-root.yaml` holds the configuration. What is on, what is off, and
why:

| Setting | State | Why |
|---|---|---|
| `terraform_command: tofu` | on | This is an OpenTofu repository |
| Plan/apply as separate WIF service accounts | on | A pull request's plan job never holds write credentials |
| Plan file via GitHub Artifacts | on (built in) | The apply runs exactly the plan the PR reviewed; no extra storage |
| `plan_workflow_name` | `ci.yaml` | It names the workflow whose *run* owns the plan artifact, not the file the plan steps live in: the plan runs as a `workflow_call` child, whose artifacts belong to the caller's run. `ci.yaml` must therefore stay `pull_request`-only — the lookup takes the newest run on the head branch with no event filter ([#444](https://github.com/flink-gcp/flink-connector-gcp/issues/444)) |
| `dismiss_approval_before_plan` | on (default) | A re-plan dismisses stale approvals, so an approval always refers to the plan that will apply |
| `hide-comment` job in the plan workflow | on | Outdated plan comments are hidden; the visible comment is the one that would apply |
| GitHub App | on | The org-owned `flink-gcp-bot` ([#177](https://github.com/flink-gcp/flink-connector-gcp/issues/177); ADR-0121). Each step that pushes mints its own token from `BOT_APP_ID` / `BOT_APP_PRIVATE_KEY`, downscoped below the App's contents/pull-requests/workflows ceiling. Plan, apply, comments and labels stay on plain `GITHUB_TOKEN`, which suffices for them |
| `test` action (`fmt`, `validate`, check-providers, tflint) | on | Runs in the plan job, after init, under the App token — which is what makes it usable: a fix commit pushed with `GITHUB_TOKEN` would not retrigger CI, so the branch would sit behind checks that ran before the fix. A fixable finding is pushed and the step then fails the run; the push starts the next one. Two rounds when tflint and `fmt` both have work, because tflint throws before `fmt` runs. When the App token is unavailable, the plan job runs checking-only validate, fmt and TFLint commands instead; authentication and init must still succeed |
| `trivy` inside the `test` action | off | The original bucket-only scan reported five findings. A Trivy 0.74.0 scan on 2026-09-11 with the Tier-3 foundation reports eleven: CMEK on three buckets (LOW), access logging on three (MEDIUM), versioning on two temporary buckets (MEDIUM), two subnet flow-logging checks (LOW/MEDIUM), and master authorized networks on GKE (HIGH). Bucket and flow-log dispositions retain the existing cost policy: no extra key management, log storage or retained temporary-data versions. The GKE finding checks IP authorized networks, while this cluster disables IP endpoints and uses its IAM-authenticated DNS endpoint; adding an IP allowlist would not control that endpoint. tfaction fails on any finding, so the scan remains non-gating. These are configuration findings, not a runtime reachability measurement |
| `tflint` inside the `test` action | on | Clean against this configuration today, and `fix: true` lets it push the correction rather than only report it. It applies the bundled `terraform` ruleset to the selected root's `.tf` files; no plugins are configured. It also puts a PR-controlled plugin loader in a step holding a write token (ADR-0121 records why that is acceptable). Pinned in `mise.toml`, run in the plan job by tfaction or its checking-only fallback as a plain PATH command |
| `drift_detection` | off (default) | Declined 2026-08-16, not for want of a token: it wants three more workflows and apply-job changes, and this configuration changes rarely enough that the detection interval would not repay that surface |

## Security model

- **No service account keys, ever.** Every workflow credential is a
  short-lived token minted through WIF; local runs use your own ADC.
- The WIF provider condition pins the immutable repository and owner IDs, so
  a renamed or look-alike repository can never authenticate.
- Per-account bindings narrow further: the plan account is reachable from any
  event of this repository (and is read-only plus state-lock writes); the
  apply account only from a `push` to `main`; the E2E account from
  `push` / `schedule` / `workflow_dispatch` on `main`; the
  [image publisher](../kubernetes/images/README.md) only from `workflow_dispatch`
  on `main` through `tier3-images.yaml`, with Writer access to the Tier-3 GAR repository only.
  Fork pull requests are
  excluded outright — GitHub does not grant `id-token: write` to runs
  triggered from forks.

## Local use

Two variables in the repository-root `.env` (uncommitted, loaded by mise)
point everything at the dedicated gcloud configuration — two because they
have different readers. `CLOUDSDK_CONFIG` steers the `gcloud` CLI, but the
google provider's Go auth library does not read it (measured: with only
`CLOUDSDK_CONFIG` set, tofu silently fell back to the default
`~/.config/gcloud` ADC of a different account); the provider needs
`GOOGLE_APPLICATION_CREDENTIALS` naming the credentials file directly:

```text
CLOUDSDK_CONFIG=/Users/<you>/.config/flink-gcp
GOOGLE_APPLICATION_CREDENTIALS=/Users/<you>/.config/flink-gcp/application_default_credentials.json
```

From the repository root, select the GCP root module explicitly:

```sh
mise x opentofu -- tofu -chdir=opentofu/flink-gcp plan
mise x opentofu -- tofu -chdir=opentofu/flink-gcp validate
mise x opentofu -- tofu -chdir=opentofu/flink-gcp state list
```

The Cloud Tasks fixture is the exception whose runtime state is managed
outside OpenTofu. Its App Engine application is permanently located in
`us-central` (the App Engine name corresponding to Cloud Tasks `us-central1`),
and Google does not support deleting the application or changing that location.
The checked-in version uses one manually scaled instance only while acceptance
runs. `scripts/appengine-e2e-fixture.sh start` waits for `SERVING` with exactly
one instance and prints its id; `stop` waits for `STOPPED` with zero instances.
OpenTofu ignores only `manual_scaling.instances`, so those lifecycle changes do
not create drift while every other version setting remains managed. Both
commands require `CLOUDTASKS_IT_PROJECT` and authenticated `gcloud` access.

The fixture's deployment source is `cloudtasks-appengine-e2e/main.py` in the dedicated `flink-gcp-appengine-e2e-source` bucket in `us-central1`.
The bucket has no lifecycle deletion rule: this is a persistent input, while App Engine's code bucket deletes staged objects after 15 days and the shared IT bucket deletes temporary objects after one day ([#1604](https://github.com/flink-gcp/flink-connector-gcp/issues/1604)).
Only the current source is retained; object versioning is not enabled and soft delete is explicitly disabled.
The runtime identity has bucket-scoped `roles/storage.objectViewer` access.
The OpenTofu deployer holds `roles/iam.serviceAccountUser` separately on the runtime identity and on the project default App Engine identity (`PROJECT_ID@appspot.gserviceaccount.com`) required by the deployment build.
Both grants are scoped to their service accounts, and version deployment waits for them.
The bucket has no monthly base fee; charges follow stored bytes and operations, with free-tier eligibility depending on other usage ([Cloud Storage pricing](https://cloud.google.com/storage/pricing)).

The migration changes the deployment's `source_url` and can incur one-time App Engine deployment and Cloud Build costs; a recovery redeployment can incur them too.
Review the plan for an in-place update of the existing version, with the new source object and reading grant available before deployment.
Apply through the normal merge workflow.
When the reviewed plan updates the version in place, it starts the fixture before the apply with `scripts/appengine-e2e-fixture.sh start-for-plan`, and it stops the fixture afterwards even after a partially successful apply.
App Engine cannot complete an update of the stopped version, so a manual redeployment must also start the fixture first ([ADR-0063](../docs/adr/0063-persistent-gcp-infrastructure-is-one-tofu-root-module-applied-by-tfaction-over-wif.md#deployment-into-the-serving-version)).
Manual-scaling instance hours continue to accrue for 15 minutes after shutdown ([App Engine pricing](https://cloud.google.com/appengine/pricing)).
After a successful apply, verify that the source object exists in the bucket, the bucket has no deletion rule, the fixture is `STOPPED` with zero instances, and a refreshed `tofu plan -detailed-exitcode` exits with code 0.
A plan alone does not verify the running source revision; the failed-deployment readback procedure is recorded in `flink-gcp/appengine-e2e.tf`.
After a failed deployment, compare the Admin API's `deployment.files.main.py.sourceUrl` and `sha1Sum` with the configured URL and the source file's SHA-1, even if the follow-up plan proposes no version update.
Google provider 7.42.0 does not refresh these fields from the API; a failed apply can retain the attempted deployment in state while App Engine still reports the old one.
The recovery for [PR #1654](https://github.com/flink-gcp/flink-connector-gcp/pull/1654) adds the missing default-identity grant and changes the handler's docstring to produce a new hash, scheduling an in-place redeployment without changing request handling.
Check the API readback again after the recovery apply, as well as fixture shutdown and the exit-0 refreshed plan.
Also require the deployment operation to finish without an error: the [PR #1658 apply](https://github.com/flink-gcp/flink-connector-gcp/actions/runs/37192557175) had matching API source fields but its operation later failed and requested redeployment.
If the start step could not read the plan, or its best-effort start failed, an update of the stopped version fails at the provider's 20-minute client timeout, and App Engine's operation still ends later with code 13; read the deployment back as above and recover through the follow-up pull request.
A failed start before an update fails the step instead, and nothing is applied; re-running the job retries it.

## Tier-3 Kubernetes environment

[Issue #38](https://github.com/flink-gcp/flink-connector-gcp/issues/38) owns the shared GKE Autopilot rig.
[Issue #1246](https://github.com/flink-gcp/flink-connector-gcp/issues/1246) supplies its first Cloud Tasks performance scenario.
[Issue #1361](https://github.com/flink-gcp/flink-connector-gcp/issues/1361) adds the [Pub/Sub recovery preparation](#pubsub-tier-3-preparation).
Issues [#1316](https://github.com/flink-gcp/flink-connector-gcp/issues/1316) and [#1317](https://github.com/flink-gcp/flink-connector-gcp/issues/1317) add the [Bigtable recovery preparation](#bigtable-tier-3-preparation).
Issues [#1360](https://github.com/flink-gcp/flink-connector-gcp/issues/1360) and [#1872](https://github.com/flink-gcp/flink-connector-gcp/issues/1872) add the [Spanner recovery preparation](#spanner-tier-3-preparation).
Issue [#1879](https://github.com/flink-gcp/flink-connector-gcp/issues/1879) adds the [Firestore recovery preparation](#firestore-tier-3-preparation).
Routine E2E remains on MiniCluster; this rig is on demand and does not gate a release.

### Persistent foundation

The root creates the regional `flink-tier3` Autopilot cluster in `us-central1`, its private subnet, a dedicated node identity and the `flink-tier3` Artifact Registry Docker repository.
Nodes have private addresses, and operator access uses the IAM-authenticated DNS endpoint with IP endpoints disabled.
There is no Cloud NAT, bastion or IAP SSH firewall.
Mirror the pinned Operator and Flink images into `us-central1-docker.pkg.dev/flink-gcp/flink-tier3` before starting Pods; public registries are outside this network path.
The [image publication runbook](../kubernetes/images/README.md) describes the dedicated WIF publisher, digest-pinned mirrors, BuildKit build and seven-day deletion.
The node identity has telemetry permissions and read access to that repository.
It has no connector data permissions.
Autopilot's required managed Prometheus collection stays enabled, with automatic workload monitoring disabled.
Optional application scraping and its ingestion cost belong to each run's CUE definition and budget.
System and workload logging also remain enabled; a run must bound application log volume and include its ingestion cost.

The separate `tier3-cloudtasks` runtime account has the queue role described under [Cloud Tasks cluster resources](#cloud-tasks-cluster-resources) and object read/write/delete access only to `flink-gcp-tier3-cloudtasks`.
The Kubernetes identity `tier3-cloudtasks/cloudtasks` may impersonate it through Workload Identity Federation for GKE; the workload ServiceAccount must carry the corresponding GCP account annotation.
Neither the node account nor the runtime account receives IAM administration permissions.
The cluster foundation grants the apply identity `compute.networkAdmin`, `container.clusterAdmin`, `artifactregistry.admin` and permission to attach the dedicated node account.
The service lifecycle controls below also grant it project-wide custom-role administration, which their custom roles depend on.

A merge applies this foundation and creates a cluster; it therefore requires resource and cost approval before merge.
The [GKE price list](https://cloud.google.com/kubernetes-engine/pricing) checked on 2026-09-11 charges $0.10 per cluster-hour.
The $74.40 monthly free-tier credit is shared by a billing account, and its availability for this project has not been verified.
Without that credit, a 744-hour month costs $74.40 in cluster management fees even with no workload Pods.
Image/object storage, application Pods and other metered services are additional.
No claim of zero idle cost follows from this configuration.
Cluster deletion protection prevents accidental removal; deliberate decommissioning requires a reviewed change disabling it before deletion.

### Cloud Tasks cluster resources

The cluster recovery trial of [#1362](https://github.com/flink-gcp/flink-connector-gcp/issues/1362) runs its job as the `cloudtasks` KSA in `tier3-cloudtasks`, which impersonates the `tier3-cloudtasks` GSA, with checkpoint storage in the `flink-gcp-tier3-cloudtasks` bucket.
Its [GCP grants](flink-gcp/tier3-cloudtasks.tf) are three project-wide custom roles, each holding only what its identity calls:

| Identity | Role | Permissions |
| --- | --- | --- |
| `tier3-cloudtasks` | `tier3CloudTasksRecoveryWorkload` | `cloudtasks.queues.get`, `cloudtasks.tasks.create` |
| `tier3-runner` | `tier3CloudTasksRecoveryRunner` | `cloudtasks.queues.create`, `cloudtasks.queues.get`, `cloudtasks.queues.pause` |
| `tier3-supervisor` | `tier3CloudTasksRecoverySupervisor` | `cloudtasks.queues.delete`, `cloudtasks.queues.get`, `cloudtasks.tasks.fullView`, `cloudtasks.tasks.list` |

The runner and supervisor also hold Object Viewer on the state bucket and Object User on its `runs/` and `.inprogress/flink-gcp-tier3-cloudtasks/runs/` prefixes, as for the BigQuery state bucket.
The bindings are project-wide, and the lifecycle acts only on the queue its run's intent names; [ADR-0165](../docs/adr/0165-opentofu-owns-kubernetes-foundation-and-cue-owns-applications.md#cloud-tasks-recovery-foundation) records why no predefined role or narrower binding is used.

The cluster measurement session's queue-control roles and benchmark-bucket bindings went with that session in [#1723](https://github.com/flink-gcp/flink-connector-gcp/issues/1723).
A deleted custom role's ID stays unavailable until its permanent deletion, which IAM completes within 44 days of the request, so the recovery roles carry new IDs.

The workload identity and bucket that #1723 kept for the recovery trial, `cloudtasks-benchmark` and `flink-gcp-cloudtasks-benchmark`, took the `tier3-<app>` names of the other workloads in [#1857](https://github.com/flink-gcp/flink-connector-gcp/issues/1857).

### BigQuery trial foundation

[Issue #1312](https://github.com/flink-gcp/flink-connector-gcp/issues/1312) uses the existing Flink 2.2.1 and Operator 1.15.0 baseline.
Its [GCP foundation](flink-gcp/tier3-bigquery.tf) creates the persistent `flink_gcp_tier3_bigquery` dataset and `flink-gcp-tier3-bigquery` state bucket in `us-central1`, plus the `tier3-bigquery` workload account.
The dataset is empty between trials and has a 24-hour default table expiration.
The supervisor's cleanup deletes each trial's tables and verifies their absence.
A hand repair that must delete a trial's tables uses credentials that hold `bigquery.tables.delete`, such as an owner's; impersonating the runner cannot do so directly, although the runner, as a trusted Operator administrator, can still reach the supervisor's identity through a `tier3-system` Job.
Dataset destruction is protected and does not delete contents automatically.
The state bucket uses Standard storage, uniform access, public-access prevention, no object versioning or soft delete, and a one-day lifecycle for `runs/` objects.
The Kubernetes identity `tier3-bigquery/bigquery` may impersonate the workload account.

Dataset-scoped custom roles separate the three actors:

| Actor | Dataset permissions |
| --- | --- |
| Workload | `bigquery.tables.get/updateData`: read table metadata and append to pre-created tables |
| Runner | `bigquery.datasets.get`, `bigquery.tables.create/get/getData/list`: check the dataset, admit and validate tables |
| Supervisor | `bigquery.datasets.get`, `bigquery.tables.get/getData/list/delete`: check the dataset, validate tables and delete them in cleanup |

The workload receives no table-creation, table-deletion or IAM-administration grant, and no grant to read table data.
The runtime must use `CREATE_NEVER` with an explicit location and pre-created matching schemas.
[Issue #1550](https://github.com/flink-gcp/flink-connector-gcp/issues/1550) adds one project-wide grant for the [FILE_LOADS mode](../kubernetes/apps/bigquery/README.md#trial-inputs): a custom role holding `bigquery.jobs.create` alone, so the workload can submit its load jobs.
The application behaviour this section cites is that of the application's FILE_LOADS mode, added under [#1549](https://github.com/flink-gcp/flink-connector-gcp/issues/1549).
The same permission lets it submit any job type, queries included; without `bigquery.tables.getData` they cannot read the Tier-3 tables, but they run and bill in this project.
As their creator it can read and cancel those jobs without `bigquery.jobs.get` or `bigquery.jobs.update`, which BigQuery requires only for other principals' jobs.
It holds no `bigquery.datasets.get`, so a FILE_LOADS runtime must set the sink's location, as the application's FILE_LOADS mode ([#1549](https://github.com/flink-gcp/flink-connector-gcp/issues/1549)) does; without one, the committer looks up each destination dataset's location and fails.
Temporary tables and copy jobs, which would need table creation and deletion, arise only when one destination's commit exceeds 10,000 files or 11 TiB, or under a truncating write disposition.
The application's FILE_LOADS mode appends, and each of its two writers fails rather than hold more than `maxPendingFiles` files, which it leaves at 10,000; spread evenly over at least 10 destinations, that is at most about 2,000 files for one destination in one commit, whatever the staging file size.
`roles/bigquery.jobUser` would add Dataform repository creation and project listing to the same `bigquery.jobs.create`.
A load job keeps writing server-side after the workload's Pods are gone, so the quiescence barrier's Pod listing does not cover it.
The supervisor therefore also receives project-wide `bigquery.jobs.list` and `bigquery.jobs.listAll` through its own custom role ([#1551](https://github.com/flink-gcp/flink-connector-gcp/issues/1551)): without `bigquery.jobs.list` a caller lists only the jobs it created, and the load jobs belong to the workload and have ids that hash their staged files, so they can be found only by listing.
Without `listAll` the listing replaces every other principal's job id with `<REDACTED>` ([#1552](https://github.com/flink-gcp/flink-connector-gcp/issues/1552) measured it), the workload's included; the supervisor reads each candidate whole through the `bigquery.jobs.get` below, and the runner lists no job.
With both the supervisor refuses the oracle read while one of the run's jobs is still running and waits for each before cleanup deletes a table, as the [application README](../kubernetes/apps/bigquery/README.md#connector-issued-jobs) describes.
The dataset bindings cover every table in this dedicated dataset, not one run prefix.
The runner and supervisor also receive project-wide `bigquery.jobs.create/get/update` so either actor can inspect and cancel an outstanding validation query after the other fails.
These job permissions can inspect and cancel other principals' jobs in the project; they are not scoped to the dataset or an approved run.
The runtime reserves each query slot's deterministic job ID before submission, holds the approved slot and byte budget, and cleanup cancels only those IDs, as the [resource adapter](../kubernetes/apps/bigquery/README.md#resource-adapter) describes.
The existing project-wide Role Admin grant lets the apply identity manage these six custom roles.

All three actors can list and read the dedicated state bucket and use Object User under `runs/` and `.inprogress/flink-gcp-tier3-bigquery/runs/`, where the Flink GCS filesystem's recoverable writer stages each upload before composing it into place; the bucket's one-day expiry covers both prefixes.
That grant covers all runs in the bucket; run ownership must be checked by the lifecycle code before deletion.
The workload receives no access to the evidence bucket or environment lock.
The runtime must keep checkpoint, savepoint and HA paths under `runs/`.
FILE_LOADS stages under `runs/<run-id>/staging/`, inside the conditioned Object User grant and the one-day lifecycle rule.
Its connector writes and deletes those objects directly, not through the recoverable writer, so they never appear under `.inprogress/`.
Load jobs read the staged files as the workload through the bucket-wide Object Viewer grant; no `storage.buckets.get` is needed, as the E2E identity's Object Admin-only loads show.
These static grants alone did not establish filesystem compatibility: pilot `bq1312-alo-10-a5`'s first checkpoint was refused under `.inprogress/`, and once [#1498](https://github.com/flink-gcp/flink-connector-gcp/issues/1498) granted that prefix, the deployed trials wrote and restored checkpoints and savepoints with the pinned Flink GCS filesystem.

The GCP plan should add 19 resources without changing existing resources.
The [BigQuery namespace prerequisites](tier3-bootstrap/README.md#administrator-prerequisites-for-bigquery) precede the bootstrap plan, which imports six objects and adds five job/lifecycle objects.
The administrator extends the two existing ClusterRoles before that plan; after refresh their rules should already match, with only possible metadata reconciliation.
Review the actual plans before merge and verify successful applies, idle inventory and empty refreshed plans afterward.
The [foundation apply](https://github.com/flink-gcp/flink-connector-gcp/actions/runs/35482844068) completed with empty refreshed bootstrap and GCP plans; runner-impersonated reads verified the new namespace's zero quota and empty workload inventory.
That acceptance added BigQuery as the fourth namespace inspected by the helper and the third watched application namespace; Pub/Sub acceptance below extended that scope, the [Bigtable](#bigtable-tier-3-preparation) and [Spanner](#spanner-tier-3-preparation) preparations extended it again, and the [Firestore preparation](#firestore-tier-3-preparation) extends it to the current one.
Application publication and runtime admission are separate from this foundation, and each paid trial dispatch needs its own execution approval.

### Pub/Sub Tier-3 preparation

[Issue #1361](https://github.com/flink-gcp/flink-connector-gcp/issues/1361) separates deployed Pub/Sub recovery from routine MiniCluster E2E.
The first preparation stage defines the `tier3-pubsub` GSA and `flink-gcp-tier3-pubsub` STANDARD bucket in `us-central1`.
The workload has `roles/storage.objectUser` over the entire bucket, including every run's state.
The planned checkpoint, savepoint and HA layout is beneath `runs/<run-id>/`; this path convention is not an IAM restriction.
Uniform bucket access and public access prevention are enabled; versioning and soft delete are disabled, and objects become deletion-eligible after one day.
Export final evidence through the existing Tier-3 evidence facility before temporary state expires.
An object lifecycle rule cannot stop a running job.

The GSA trusts only `tier3-pubsub/pubsub` through GKE Workload Identity.
The existing runner and supervisor receive bucket-wide object reads/listing plus `roles/storage.objectUser` restricted to the `runs/` object prefix for cleanup.
These permissions allow the lifecycle implementation to inspect and remove state without borrowing the workload identity or receiving bucket administration.
Run ownership checks still belong to that implementation; a prefix grant does not identify which run the caller may clean.

This stage changes only the GCP root and defines eight resource instances: one GSA, one bucket, the workload bucket grant, the KSA impersonation grant, and two state-access grants for each lifecycle identity.
Review the PR's saved plan for exactly these additions and no unrelated changes before merging; merge triggers the ordinary CI apply.
After apply, inspect the bucket policy and IAM, confirm the apply result and an empty refreshed GCP plan, and retain that evidence in the issue before advancing.
If the apply fails, review the fresh plan in the recovery draft PR opened by tfaction rather than replaying the stale saved plan.

The [Pub/Sub bootstrap stage](tier3-bootstrap/README.md#pubsub-recovery-foundation) adds the namespace/KSA, installer and job RBAC, lifecycle access and zero idle quotas after the GCP foundation is verified.
The [bootstrap apply](https://github.com/flink-gcp/flink-connector-gcp/actions/runs/35485438834) succeeded with an empty refreshed plan; separate reads verified the Pub/Sub identity, observed zero quotas, empty inventory and runner access.
The common helper then inspected all five namespaces, and the [idle Operator configuration](tier3-operator/README.md) added `tier3-pubsub` to its watch set.
The initial foundation deferred Pub/Sub topic/subscription grants; the lifecycle authority below follows the concrete application and owned resource design.
The initial eight-resource stage introduced no Pub/Sub data or resource-administration permissions.
Application image publication, ownership-aware service cleanup and run admission have since landed, as the [Pub/Sub runbook](../kubernetes/apps/pubsub/README.md) describes.
Dispatch runs one of the four reviewed Pub/Sub trials, as the [Pub/Sub runbook](../kubernetes/apps/pubsub/README.md#approval-dispatch) describes.
This configuration does not create topics/subscriptions or start Kubernetes workloads, and it does not establish live Pub/Sub recovery.

### Pub/Sub lifecycle authority

The [IAM preparation](https://github.com/flink-gcp/flink-connector-gcp/issues/1391) adds five GCP resource instances: two lifecycle custom roles and their project bindings, plus one unbound consumer role.
The runner role contains topic/subscription creation, metadata reads, policy reads/writes, deletion and topic attachment.
The supervisor role contains topic/subscription metadata reads, policy reads and deletion, with no creation or policy writes.
Neither role directly includes publishing or consumption, but the runner's policy authority allows it to grant those permissions on any project topic or subscription, to itself or other principals.
These are trusted project-wide control identities: the grants do not enforce the `t3-` prefix, nonce labels or run ownership.
The [resource helper](../kubernetes/apps/pubsub/README.md#permissions-and-remaining-integration) must enforce those boundaries under the shared environment lock.

The third role, `tier3PubSubConsumer`, contains subscription metadata reads and consumption and has no project binding.
At runtime the runner installs fixed policies on owned resources: input publication for itself, input consumption and output publication for the workload, and output consumption for the supervisor.
No workload Pub/Sub project grant, service-account key, live topic or subscription is created by this configuration.
The runner needs no project IAM write permission to install these resource policies; its custom role explicitly grants the Pub/Sub resource policy operations.

Review the saved GCP plan for these five additions and no unrelated changes before merge.
After the merge-triggered apply, verify the role permissions and bindings and an empty refreshed GCP plan before integrating runtime admission.
Per-resource grants and identity-specific effective-access checks remain inside the future approved lifecycle; an empty infrastructure plan alone cannot validate them.
This preparation starts no Kubernetes workload or Pub/Sub data operation.

### Bigtable Tier-3 preparation

The Bigtable recovery trials of [#1316](https://github.com/flink-gcp/flink-connector-gcp/issues/1316) and [#1317](https://github.com/flink-gcp/flink-connector-gcp/issues/1317) run their job as the `tier3-bigtable` GSA against an instance the lifecycle creates for each run, named `bt1316-<run-id>`.
The GSA trusts only `tier3-bigtable/bigtable` through GKE Workload Identity and has `roles/storage.objectUser` over the `flink-gcp-tier3-bigtable` STANDARD bucket in `us-central1`, which has the Pub/Sub state bucket's settings: uniform access, public access prevention, no versioning or soft delete, and deletion one day after creation.
The runner and supervisor hold Object Viewer on that bucket and Object User on its `runs/` and `.inprogress/flink-gcp-tier3-bigtable/runs/` prefixes, as for the BigQuery and Cloud Tasks state buckets.

The [instance grants](flink-gcp/tier3-bigtable.tf) are five custom roles, each holding only what its identity calls:

| Identity | Role | Permissions | Condition |
| --- | --- | --- | --- |
| `tier3-bigtable` | `tier3BigtableRecoveryWorkload` | `bigtable.appProfiles.get`, `bigtable.instances.ping`, `bigtable.tables.get`, `bigtable.tables.mutateRows`, `bigtable.tables.readRows` | `bt1316-` instances |
| `tier3-bigtable` | `tier3BigtableRecoveryClientMetrics` | `monitoring.timeSeries.create` | none |
| `tier3-runner` | `tier3BigtableRecoveryRunner` | `bigtable.appProfiles.create`, `bigtable.appProfiles.get`, `bigtable.instances.get`, `bigtable.tables.create`, `bigtable.tables.get` | `bt1316-` instances |
| `tier3-runner` | `tier3BigtableRecoveryInstanceCreator` | `bigtable.clusters.create`, `bigtable.instances.create` | none |
| `tier3-supervisor` | `tier3BigtableRecoverySupervisor` | `bigtable.instances.delete`, `bigtable.instances.get`, `bigtable.tables.get`, `bigtable.tables.readRows`, `bigtable.tables.update` | `bt1316-` instances |

The condition is `resource.name.startsWith('projects/flink-gcp/instances/bt1316-')`, which Bigtable evaluates for instances, clusters, tables and app profiles.
A create request names the project as the instance's parent, which no instance condition matches, so the creator role is unconditional, as is the client-metrics role, whose time series are written to the project; [ADR-0165](../docs/adr/0165-opentofu-owns-kubernetes-foundation-and-cue-owns-applications.md#bigtable-recovery-foundation) records why each permission is there and what is measured before the first trial, and the [Bigtable recovery trial findings](../docs/adr/evidence/0165-bigtable-recovery-findings-1855.md) what the pilot measured.
Merging applies 18 additions: the GSA, the bucket, its workload grant, the KSA trust, five roles, five project bindings and four lifecycle bucket grants.
IAM roles and bindings are free, and the bucket holds only one run's state at a time.
The `tier3-bigtable` namespace, its `bigtable` KSA and RBAC are in the [bootstrap root](tier3-bootstrap/README.md#bigtable-recovery-foundation), and the common helper inspects the namespace and the [idle Operator configuration](tier3-operator/README.md) watches it ([#1864](https://github.com/flink-gcp/flink-connector-gcp/issues/1864)).

### Spanner Tier-3 preparation

The Spanner recovery trials of [#1360](https://github.com/flink-gcp/flink-connector-gcp/issues/1360) and [#1872](https://github.com/flink-gcp/flink-connector-gcp/issues/1872) run their job as the `tier3-spanner` GSA against an instance the lifecycle creates for each run, named `sp1360-<run-id>`.
The GSA trusts only `tier3-spanner/spanner` through GKE Workload Identity and has `roles/storage.objectUser` over the `flink-gcp-tier3-spanner` STANDARD bucket in `us-central1`, which has the Pub/Sub state bucket's settings: uniform access, public access prevention, no versioning or soft delete, and deletion one day after creation.
The runner and supervisor hold Object Viewer on that bucket and Object User on its `runs/` and `.inprogress/flink-gcp-tier3-spanner/runs/` prefixes, as for the BigQuery, Cloud Tasks and Bigtable state buckets.

The [instance grants](flink-gcp/tier3-spanner.tf) are five custom roles, each holding only what its identity calls:

| Identity | Role | Permissions | Condition |
| --- | --- | --- | --- |
| `tier3-spanner` | `tier3SpannerRecoveryWorkload` | `spanner.databases.beginReadOnlyTransaction`, `spanner.databases.partitionRead`, `spanner.databases.read`, `spanner.databases.select`, `spanner.databases.write`, `spanner.sessions.create` | `sp1360-` instances |
| `tier3-spanner` | `tier3SpannerRecoveryClientMetrics` | `monitoring.timeSeries.create` | none |
| `tier3-runner` | `tier3SpannerRecoveryRunner` | `spanner.databases.addSplitPoints`, `spanner.databases.create`, `spanner.databases.get`, `spanner.databases.getDdl`, `spanner.databases.write`, `spanner.instances.get`, `spanner.sessions.create` | `sp1360-` instances |
| `tier3-runner` | `tier3SpannerRecoveryInstanceCreator` | `spanner.instances.create` | none |
| `tier3-supervisor` | `tier3SpannerRecoverySupervisor` | `spanner.databases.select`, `spanner.databases.write`, `spanner.instances.delete`, `spanner.instances.get`, `spanner.sessions.create` | `sp1360-` instances |

The condition is `resource.name.startsWith('projects/flink-gcp/instances/sp1360-')`, which Spanner evaluates for instances and databases.
The condition reaches every instance whose ID starts with `sp1360-`, not only the current run's.
A create request names the project as the instance's parent, which no instance condition matches, so the creator role is unconditional and lets the runner create any instance; only the runner's code bounds what it creates.
The client-metrics role is unconditional too, because its time series are written to the project.
The workload, runner and supervisor roles hold `spanner.sessions.create` and no other session permission: the workload's pinned client never deletes or gets its multiplexed sessions, and the contract below keeps the runner and the supervisor to the same.
The runner and the supervisor, in `tools/tier3`'s `spanner` package ([#1877](https://github.com/flink-gcp/flink-connector-gcp/issues/1877)), keep their roles as a contract: one multiplexed session, writes through `Commit` in a single-use read-write transaction or `BatchWrite`, oracle reads through single-use queries, and waits that read the instance and the database back rather than poll their long-running operations.
That the condition applies to data calls, which IAM checks on session names, is not documented, and the reference requires only `spanner.databases.create` for the database create, whose DDL runs with it.
If either does not hold, the pilot trial's first data call or the runner's database create fails with `PERMISSION_DENIED` before any input runs, and the preregistration ([#1878](https://github.com/flink-gcp/flink-connector-gcp/issues/1878)) records which; [ADR-0165](../docs/adr/0165-opentofu-owns-kubernetes-foundation-and-cue-owns-applications.md#spanner-recovery-foundation) records why each permission is there and which premises those are.
Both held: no attempt's exported evidence holds a `PERMISSION_DENIED`, as the [Spanner recovery trial findings](../docs/adr/evidence/0165-spanner-recovery-findings-1878.md) record.
Merging applies 18 additions: the GSA, the bucket, its workload grant, the KSA trust, five roles, five project bindings and four lifecycle bucket grants.
IAM roles and bindings are free, and the bucket holds only one run's state at a time.
The `tier3-spanner` namespace, its `spanner` KSA and RBAC are in the [bootstrap root](tier3-bootstrap/README.md#spanner-recovery-foundation) ([#1875](https://github.com/flink-gcp/flink-connector-gcp/issues/1875)), and the common helper inspects the namespace and the [idle Operator configuration](tier3-operator/README.md) watches it ([#1876](https://github.com/flink-gcp/flink-connector-gcp/issues/1876)).

### Firestore Tier-3 preparation

The Firestore recovery trials of [#1879](https://github.com/flink-gcp/flink-connector-gcp/issues/1879) run their job as the `tier3-firestore` GSA against two databases the lifecycle creates for each run, one in Native mode and one in Datastore mode, each named `fs1879-` followed by a label.
The GSA trusts only `tier3-firestore/firestore` through GKE Workload Identity and has `roles/storage.objectUser` over the `flink-gcp-tier3-firestore` STANDARD bucket in `us-central1`, which has the Spanner state bucket's settings.
The runner and supervisor hold Object Viewer on that bucket and Object User on its `runs/` and `.inprogress/flink-gcp-tier3-firestore/runs/` prefixes, as for the other recovery state buckets.

The [database grants](flink-gcp/tier3-firestore.tf) are one predefined role and two custom roles:

| Identity | Role | Permissions | Condition |
| --- | --- | --- | --- |
| `tier3-firestore`, `tier3-runner`, `tier3-supervisor` | `roles/datastore.user` | the predefined role's: entity reads and writes, database reads, and namespace and statistics reads | `fs1879-` databases |
| `tier3-runner` | `tier3FirestoreRecoveryDatabaseCreator` | `datastore.databases.create` | none |
| `tier3-supervisor` | `tier3FirestoreRecoveryDatabaseDeleter` | `datastore.databases.delete` | `fs1879-` databases |

The condition is `resource.name.startsWith('projects/flink-gcp/databases/fs1879-')`, which Firestore evaluates against the database's name, and reaches every database whose ID starts with `fs1879-`, not only the current run's.
The data access is the predefined user role rather than a custom role listing each call's permission, by the owner's decision on [#2083](https://github.com/flink-gcp/flink-connector-gcp/issues/2083): the condition confines it to the run's databases, and a permission a custom role missed would surface only as `PERMISSION_DENIED` in a paid trial.
Of the Datastore and Firestore roles only `roles/datastore.admin` and `roles/datastore.owner` carry the delete, and the clone and restore admin roles that carry the create carry more besides, as [the E2E account's grant](flink-gcp/e2e-sa.tf) records, so each lifecycle identity takes a custom role holding the one it calls.
A create names the project as the database's parent, which no database condition matches, so the creator role is unconditional and lets the runner create any database; only the runner's code bounds what it creates.
The runner and the supervisor wait for a database by reading it back rather than polling its long-running operation, so neither holds a `datastore.operations` permission.
That the create is checked on the project alone, and that a Datastore-mode database's data calls test the same name, are premises rather than documented facts: if either fails, the runner's create or the pilot trial's first data call fails with `PERMISSION_DENIED` before any input runs, and the preregistration ([#2085](https://github.com/flink-gcp/flink-connector-gcp/issues/2085)) records which.
Merging applies 15 additions: the GSA, the bucket, its workload grant, the KSA trust, two custom roles, five project bindings and four lifecycle bucket grants.
IAM roles and bindings are free, and the bucket holds only one run's state at a time.
[ADR-0165](../docs/adr/0165-opentofu-owns-kubernetes-foundation-and-cue-owns-applications.md#firestore-recovery-foundation) records the grants' reasons and premises.
The `tier3-firestore` namespace, its `firestore` KSA and RBAC are in the [bootstrap root](tier3-bootstrap/README.md#firestore-recovery-foundation) ([#2109](https://github.com/flink-gcp/flink-connector-gcp/issues/2109)), and the common helper inspects the namespace and the [idle Operator configuration](tier3-operator/README.md) watches it ([#2083](https://github.com/flink-gcp/flink-connector-gcp/issues/2083)).

### Operator installation follows the cluster

First verify the foundation's apply succeeded and the root has an empty plan.
Then install the Flink Kubernetes Operator through the [separate Helm root](tier3-operator/README.md).
Keeping that release out of the cluster-creation plan avoids asking its provider to connect to an endpoint that does not yet exist.
The Operator's tracked value is `replicas: 0`, with `webhook.create: false`; cert-manager is unnecessary.
The [bootstrap root](tier3-bootstrap/README.md) owns namespaces, CRDs, persistent workload ServiceAccounts/RBAC and idle quotas.
It adopts the initial access resources through import blocks and has separate state, PR plans and merge-triggered CI application.
The [CUE manifest module](../kubernetes/README.md) provides application definitions, static validation and delivery rendering.
The [ownership decision](../docs/adr/0165-opentofu-owns-kubernetes-foundation-and-cue-owns-applications.md) separates these responsibilities.
The Helm root installs only the idle release and selects a published GAR digest.
Application execution remains a separate stage.

### Lifecycle foundation

The [lifecycle foundation runbook](tier3-bootstrap/README.md#lifecycle-foundation) describes the identities, permissions and storage prepared for [issue #1310](https://github.com/flink-gcp/flink-connector-gcp/issues/1310).
The GCP root adds `tier3-runner` and `tier3-supervisor` service accounts and the regional STANDARD bucket `flink-gcp-tier3-evidence`.
Run evidence under `runs/` becomes deletion-eligible after 30 days, with soft delete and versioning disabled.
Runtime identities can create and read that evidence but cannot overwrite or delete it.
Mutable coordination records live under `_control/` and are excluded from automatic expiry.
Authorized control writers, the runtime identities, can still update or delete those records.
Admission must check durable run records and live inventory even when the lock is absent.
The lifecycle implementation must explicitly remove completed control records.
These resources carry no workload admission or execution by themselves.

### Run and cleanup contract

A separately approved run fixes image digests, Flink/Operator/GKE versions, namespace and queue names, workload identities, Pod requests/limits, Spot policy, input rate, repetitions, object prefixes, operation limits and expiry.
Use a quota and an independent expiry supervisor, and record the effective Pod resources after Autopilot admission.
Record eviction, rescheduling, CPU throttling and resource mutations alongside Flink checkpoint, GC and task observations.
An interrupted steady-state cell cannot provide a completed performance comparison.

Scale the Operator up only for a session.
At the end, keep it running until FlinkDeployment deletion and owned workload cleanup complete, then scale it back to zero.
Verify absence of owned deployments, Pods, PVCs, load balancers, queues and object prefixes, and verify the Operator has zero Pods.
Scaling the Operator down alone does not stop an existing Flink job.
The ClusterIP-only workload design requires no external load balancer.
Durable measurement evidence must be exported before cleanup; the temporary bucket's one-day lifecycle and disabled soft delete do not preserve published results.
Lifecycle expiry is an object fallback, not a workload or queue cleanup mechanism.

## Bootstrap (already done — recorded for reproducibility)

The backend bucket is managed by this configuration, which is circular on a
clean project. The order that resolves it, runnable by an owner with ADC and
no service account at all. Run these commands from the repository root:

1. Override the backend locally (uncommitted; `.gitignore` covers it):

   ```console
   $ cat > opentofu/flink-gcp/backend_override.tf <<'EOF'
   terraform {
     backend "local" {}
   }
   EOF
   $ mise x opentofu -- tofu -chdir=opentofu/flink-gcp init
   ```

2. `mise x opentofu -- tofu -chdir=opentofu/flink-gcp apply` — enables the APIs, creates the state bucket, the
   service accounts, WIF and all bindings, and adopts the pre-existing
   `flink-gcp` bucket and `flink_gcp_it` dataset via import blocks (removed
   from `it-resources.tf` once the state held them).

3. Move the state into the bucket that now exists:

   ```sh
   rm opentofu/flink-gcp/backend_override.tf
   mise x opentofu -- tofu -chdir=opentofu/flink-gcp init -migrate-state
   rm opentofu/flink-gcp/terraform.tfstate opentofu/flink-gcp/terraform.tfstate.backup
   ```

4. `mise x opentofu -- tofu -chdir=opentofu/flink-gcp plan` must report no changes. Commit `opentofu/flink-gcp/.terraform.lock.hcl`.

5. The first pull request's plan job is the live check that the read-only
   account's permissions suffice (impersonating it locally would need a
   `roles/iam.serviceAccountTokenCreator` grant, declined to keep personal
   identifiers out of this configuration). If a permission is missing, the
   plan job fails naming it; add it in `opentofu-sa.tf` and apply locally —
   pull-request CI can only plan, so fixing plan permissions never needs CI.

## Service agents (one-off, per service)

Enabling a service's API does **not** create its service agent
(`service-<project-number>@gcp-sa-<service>.iam.gserviceaccount.com`); agents
are provisioned lazily on first use, and granting a role to one that does not
exist yet is documented to fail. Before the first apply that grants to a new
service's agent, provision it once as the owner:

```sh
gcloud beta services identity create --service=<service>.googleapis.com --project=flink-gcp
```

Done for `pubsub.googleapis.com` on 2026-08-01 (the Pub/Sub agent performs
dead-letter forwarding,
[PR #170](https://github.com/flink-gcp/flink-connector-gcp/pull/170)).
The agent is permanent once created. For the record: the 403s that same PR's
applies actually hit were the apply workflow
authenticating as the read-only plan account (`TFACTION_IS_APPLY` was unset —
see the comment in `tofu-apply.yaml`), diagnosed only after the missing agent
had been blamed; check the authenticated principal in the workflow log before
theorising about the resource.

A state-changing operation after CI creates a pull request's saved plan leaves
that plan **stale**. A failed apply can bump the state serial, and an intentional
local apply can update the same state before the pull request merges. Do not
pre-apply a reviewed pull request locally; let the merge workflow apply its
saved plan. The recovery is a follow-up pull request whose fresh plan picks up
the current state; rerunning the old job can never succeed.
tfaction opens that follow-up pull request itself as a draft for the affected root module.
Its branch is `follow-up-<pr>-<target>-<timestamp>`, with `/` in the target replaced by `__`.
It is assigned to the merged pull request's author and to whoever merged it when those differ.
Review its plan alongside the apply error, complete it if the recovery needs more than the remainder, and merge it; a follow-up whose plan reports no change can simply be closed.
The generated commit touches `<root>/.tfaction/failed-prs` inside the affected root module, so the follow-up pull request selects that target and gets its own plan comment.

| Root module | Target in the branch name | Recovery record |
|---|---|---|
| `opentofu/flink-gcp` | `opentofu__flink-gcp` | `opentofu/flink-gcp/.tfaction/failed-prs` |
| `opentofu/tier3-bootstrap` | `opentofu__tier3-bootstrap` | `opentofu/tier3-bootstrap/.tfaction/failed-prs` |
| `opentofu/tier3-operator` | `opentofu__tier3-operator` | `opentofu/tier3-operator/.tfaction/failed-prs` |

The generated record can be removed when other changes in the recovery pull request still select the affected root.

Before writing a recovery for a service-side error, establish its cause rather than its symptom:

1. Read the failed operation's full error, not only the message OpenTofu prints. For App Engine that is `gcloud app operations list --format=json` and its `error.details[].detail`; the #1658 apply printed a 20-minute client timeout and the #1661 apply only "an internal error has occurred", while the operation's detail said the version was created and asked for a redeployment.
2. Read the resource's history in the Admin Activity audit log (`gcloud logging read` with `operation.last=true` for the operation's method). If the same failure has happened before, the recovery must explain what differs this time.
3. If the recovery retries the failed operation, state in the pull request which condition of the failed attempt it changes. When the retry can be tried cheaply and outside state, for example by sending the same request by hand, try it before merging; [#1661](https://github.com/flink-gcp/flink-connector-gcp/pull/1661) changed only the source hash and the client wait, neither of which was the cause, and failed the same way.
4. A second follow-up for the same resource means the first recovery did not address the cause. Stop retrying and go back to step 1.

The follow-up pull request was written by hand until
[#177](https://github.com/flink-gcp/flink-connector-gcp/issues/177) (ADR-0121),
and the reason is narrower than "tfaction could not do it": a `GITHUB_TOKEN`
granted `contents: write` could create the branch and the pull request, but a
push authenticated with it starts no workflow run, so the follow-up would arrive
with no plan on it — which is the whole point of opening one. A dispatch-triggered fresh-apply workflow was
built as an alternative on
[PR #176](https://github.com/flink-gcp/flink-connector-gcp/pull/176)
and withdrawn in the App's favour. If the credentials are ever absent the step
skips, and the hand-written recovery above is the fallback. The step is keyed on
the apply step itself failing rather than on the job failing, so a WIF or
state-lock flake before the apply does not open a follow-up for an apply that
never ran.
