---
title: Contributing
type: docs
weight: 20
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

# Contributing

Contributions are welcome, and they start with an issue rather than a pull request — the same
consensus-first shape as [Apache Flink's contribution
process](https://flink.apache.org/how-to-contribute/contribute-code/). Agreeing on the problem
and the approach before code exists is what keeps a pull request reviewable and keeps effort
from being spent on a change that would not be accepted.

## Before writing code

Open an issue describing the problem or the proposal, or comment on an existing one, and reach
agreement on the approach there. For a typo-level fix a pull request alone is fine; for
anything that changes behavior, a public API, or a settled design, the discussion comes first.

## Pull requests

- Open the pull request **as a draft**, with the repository's pull-request template filled in —
  the `WHAT` and `WHY` sections are what the review rounds below audit against.
- Carry a closing reference — `Closes #N` — for the issue the pull request resolves. An
  ordinary mention ("related to #N") leaves the issue open after the merge, silently. A trivial
  fix that needed no issue has nothing to close.
- Build and test locally as [Development]({{< relref "docs/development" >}}) and
  [Testing]({{< relref "docs/development/testing" >}}) describe, and run `just format` before
  committing.
- Write commit messages, pull-request text and code comments in English.
- A behavior or public-API change carries its documentation update in the same pull request.

## AI-assisted contributions

AI-assisted contributions are welcome — most of this repository is developed that way. What
does not shrink with the authorship is the review work. Before a pull request is called ready
it goes through two self-review rounds — the first asks whether the code does what the
description says, the second whether the description is true
([ADR-0060]({{< param BookRepo >}}/blob/main/docs/adr/0060-self-review-is-two-rounds-and-round-two-audits-the-descriptions-claims.md)) —
and then an independent review by a model that did not write the change
([ADR-0130]({{< param BookRepo >}}/blob/main/docs/adr/0130-an-independent-review-follows-the-two-self-review-rounds.md));
when no second model is available, that round is recorded as skipped with the reason rather
than omitted in silence.
Findings and the reasons for any deferral are recorded on the pull request, so the review
history is readable by the next contributor. The licensing rules below also bind AI-assisted
work with particular force: a model can reproduce or closely follow code it has seen, and the
disclosure obligation does not shrink because the borrowing was the model's.

The repository ships its agent tooling rather than assuming it: `AGENTS.md` holds the
development rules an agent loads, the skills under
[`.agents/skills/`]({{< param BookRepo >}}/tree/main/.agents/skills) encode the workflows
([Checks]({{< relref "docs/development/checks" >}}) describes them), and `.mcp.json` configures
two MCP servers — [Serena](https://github.com/oraios/serena) for Java symbol discovery,
reference graphs and symbol-aware refactoring (run in its no-memories mode, so the tracked
guidance, docs and ADRs remain the only source of truth), and
[Context7](https://github.com/upstash/context7) for current third-party library documentation,
asked version-specific questions resolved from this repository's POM and BOM.

### Naming the model

Using an AI model is optional, and a commit written without one needs no marker.
A commit that a model wrote or helped write names that model and its version in a trailer, and any of three common forms is accepted:

```text
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Generated-by: Claude Opus 5.5
Assisted-by: GPT-5.4
```

`Co-Authored-By` lists the model as a co-author on GitHub; a contributor who does not want that writes `Generated-by` or `Assisted-by` instead.
A bare `AI` or a tool name alone does not say which model produced the change, so it does not count as disclosure.
Squashing a branch rewrites its commit message, so copy these trailers into the squashed commit's message.

Maintainers may close without review a pull request that, in their judgement, appears to be AI-generated and carries no such trailer.
No check enforces the trailer; review is where an undisclosed contribution shows.
Disclosure does not oblige a maintainer's review either: a pull request whose author cannot explain the change or answer review comments in their own words may be closed too.
The reasoning is recorded in
[ADR-0219]({{< param BookRepo >}}/blob/main/docs/adr/0219-a-commit-an-ai-model-helped-write-names-the-model-in-a-trailer.md).

## Shared development assets

The four push/review skills and the Central Portal tool `scripts/central-portal.py` are maintained in [flink-gcp-dev-tools](https://github.com/flink-gcp/flink-gcp-dev-tools).
This repository tracks their copies under `.agents/skills/` and `scripts/`; the other skills and scripts remain local.
The shared skills retain the original detailed procedures, decision conditions, examples and exceptions.
Connector verification commands and compatibility requirements live in
[`.agents/references/repository-guide.md`]({{< param BookRepo >}}/blob/main/.agents/references/repository-guide.md).
Ordinary builds and agent sessions use the committed copies without downloading them.

Each flink-gcp-dev-tools release opens or updates a Draft PR from `flink-gcp-bot` on the
`dev-tools/update` branch that performs the steps below for that release; the review it needs is in [`AGENTS.md`]({{< param BookRepo >}}/blob/main/AGENTS.md).
Follow the steps by hand to select another reviewed commit or to roll back.

To update them, choose a reviewed commit from dev-tools main, set its full SHA as
`dev_tools_revision` in `justfile`, and run `just dev-tools-sync` from the repository root.
The installer requires Bash, Git, `gh`, tar and just.
It preserves unrelated skills and scripts and refuses to replace differing uncommitted content at a managed path.
A committed local edit is not protected: the next sync replaces it, so send a behavior change to `central-portal.py` upstream.
This repository keeps the tool's credentials, the release workflow that calls it, and `scripts/tests/test_release_workflow.py`; the tool's own behavior tests live upstream.
Review and commit the pin and the installed changes together; use an earlier pin to roll back.
Keep `dev-tools.just` aligned with `examples/dev-tools.just` at that commit when the upstream recipe changes.
Project-specific policy belongs outside the managed paths.
The WHAT/WHY PR template remains a deliberate copy, updated separately when needed.

The site's design is the shared repository's Hugo module, pinned in `docs/go.mod` and `docs/go.sum`.
Update it from the `docs/` directory with
`hugo mod get github.com/flink-gcp/flink-gcp-dev-tools/hugo@<full commit SHA>`, using the same commit as `dev_tools_revision`, and review both files.
Keep `markup.highlight.noClasses = false` in this site's configuration.
Palette and theme-control changes belong in dev-tools, including its `just docs-chroma` recipe.
The shared repository also maintains the search readiness guard and its regression test; typed input is searched once the index finishes loading.
This repository owns its content, source-snippet mounts and shortcodes, Javadoc, version assembly and Pages workflow.
Validate a module update with `just docs` and compare the affected pages in both color schemes.
Local assets or partials override module files, so avoid reintroducing copies of the shared theme files.
The module owns the Hugo Book import: it publishes from Hugo Book's `static/` directory only the two favicons and the Fuse.js module, and it excludes the KaTeX, Mermaid and asciinema-player features, so their shortcodes fail the build.
`docs/hugo.toml` imports the module without `ignoreImports` and does not import Hugo Book itself, because the first import of a module decides its mounts.
The hidden [site licenses]({{< relref "docs/licenses" >}}) page states the license of the site's own sources and renders the module's notices with `{{%/* theme-notices */%}}`; `just docs` fails when the site resolves another Hugo Book version, imports it before the module, or replaces it.
The notice policy and the Hugo Book update procedure are [flink-gcp-dev-tools ADR-0002](https://github.com/flink-gcp/flink-gcp-dev-tools/blob/40a3a0e54466d290422d5aeeac346dfad5091de4/docs/adr/0002-the-design-module-owns-the-theme-files-and-their-notices.md).
Moving Hugo Book, or adding a third-party file to the design module, is a flink-gcp-dev-tools change that updates the module's notices by that procedure; this site then moves the module pin.

## Licensing and attribution

Write code from scratch wherever possible. When a contribution adapts or closely follows code
from another project, that fact must be disclosed in the pull request — the source project, its
license, and what was taken — and recorded durably in both the module README's provenance section
and the repository-level `NOTICE` file. Adapted code keeps
or follows the original copyright notice; original contributions carry this repository's
`The flink-gcp authors` header. This is practiced, not theoretical — the Pub/Sub
module began as an adaptation of
[GoogleCloudPlatform/pubsub](https://github.com/GoogleCloudPlatform/pubsub) and nine of its
files still carry the upstream `Google LLC` header; the module README's provenance section and
[ADR-0123]({{< param BookRepo >}}/blob/main/docs/adr/0123-a-pubsub-file-keeps-its-upstream-notice-while-it-still-carries-upstream-expression.md)
record how such a determination is made. An undisclosed adaptation is a licensing defect the
reviewers cannot catch, which is why the disclosure is the contributor's obligation.

## Google Cloud library updates

The connectors take every Google Cloud client library version from `com.google.cloud:libraries-bom`, and the BOM is adopted on `main` as it ships.
The `Renovate` workflow's `libraries_bom` job checks Maven Central every Monday at 04:43 UTC and proposes a newer BOM as a draft pull request on the `renovate-bom/libraries-bom` branch.
After Renovate pushes that branch, the workflow regenerates the shaded modules' `NOTICE` files and licence texts on it with `just update-notices`, so the pull request's CI checks the bundles the new BOM produces.
Dependabot does not propose the BOM.

The regeneration is the mechanical part of a BOM update; the rest needs a reviewer, and the pull request body lists it.
Push those changes to the same branch, and run `just update-notices` again after any change that moves a bundle or a licence pin.
If the regeneration itself fails, for example because a licence text changed under its pin, the run pushes nothing, and the branch keeps whatever NOTICE files it last had until a reviewer resolves the cause.
Once a person has pushed to the branch, Renovate treats it as edited and stops updating it, so a BOM published meanwhile waits until the pull request is merged or closed.
A minor release confirms that `main` carries the newest BOM before its release candidate is built.
To check for a new BOM outside the weekly schedule, dispatch the job on `main`:

```sh
gh workflow run renovate.yaml --repo flink-gcp/flink-connector-gcp --ref main -f update=libraries-bom
```

The decision and the alternatives it declined are recorded in [ADR-0191]({{< param BookRepo >}}/blob/main/docs/adr/0191-libraries-bom-updates-are-proposed-weekly-by-renovate.md).

## Design decisions

Decisions with lasting consequences are recorded as architecture decision records under
[docs/adr]({{< param BookRepo >}}/blob/main/docs/adr/README.md), whose README describes when a
record is written and how. Before proposing a change to a settled design, read the record that
settled it: a refinement updates the existing record, and a reversal adds a superseding one. A
pull request that changes a recorded design without touching its record is incomplete.

## Publishing documentation versions

The [documentation version policy]({{< relref "docs/versions" >}}) describes what readers can select.
The Docs workflow builds all retained release tags and Development, then deploys one Pages artifact.
To retry a failed publication, run `gh workflow run docs.yaml --ref main`; this rebuilds the retained set from the current release list.
The workflow publishes only after every selected source passes the documentation checks.
The `plan` step's log lists the selected versions and source commits, and the uploaded `docs-plan` artifact records them for inspection.

For a local reproduction, run `just docs-site plan /tmp/docs-plan.json` from a checkout with fetched release tags and authenticated `gh`.
For each entry, create a disposable checkout at its recorded SHA and run `just docs-site build /tmp/docs-plan.json <id> <source-checkout> /tmp/docs-lines` from the controller checkout.
The build requires Docker and that source's mise tools, including the JDK it pins; it modifies release metadata in the disposable checkout.
Finally run `just docs-site assemble /tmp/docs-plan.json /tmp/docs-lines /tmp/docs-site` with a destination that does not exist.
Each command is the same helper CI runs, and a failed build must be retried in a fresh source checkout.
