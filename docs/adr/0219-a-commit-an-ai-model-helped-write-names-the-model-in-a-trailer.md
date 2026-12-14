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

# ADR-0219: A commit an AI model helped write names the model in a trailer

- Status: Accepted
- Date: 2026-12-14
- Issues: [#2536](https://github.com/flink-gcp/flink-connector-gcp/issues/2536)
- Modules: all (workflow)
- Current behavior: `docs/content/docs/development/contributing.md` § Naming the model, the root
  `CONTRIBUTING.md`, and root `AGENTS.md` § GitHub workflow; the shared `push-pr-branch` skill
  (the squash, ADR-0069; its ownership, ADR-0164) gains the matching step from
  [flink-gcp-dev-tools#24](https://github.com/flink-gcp/flink-gcp-dev-tools/pull/24) when that
  release is synced; until then, of the agent instructions, only `AGENTS.md` states the squash step

## Context

The contributing guide welcomed AI-assisted contributions and asked them for the same review
rounds and licensing disclosure as any other change, but not for the name of the model.
It neither required that disclosure nor said what happens to a contribution that hides it.
Undisclosed, low-effort AI-generated pull requests had started to reach other repositories, and
nothing written here let a maintainer close one without an argument about whether a model was
involved.

## Decision

- **Using an AI model stays optional.** A commit written without one needs no marker.
- **A commit a model wrote or helped write names the model and its version in a trailer.**
  `Co-Authored-By`, `Generated-by` and `Assisted-by` are all accepted. `Co-Authored-By` makes
  GitHub list the model as a co-author, which some contributors object to; the other two
  disclose the same fact without that. A bare `AI` or a tool name does not identify the model and
  is not disclosure. A squash copies those trailers from the commits it folds into its message,
  because the squash writes the message from a file and would otherwise drop them.
- **Maintainers may close without review a pull request that appears AI-generated and carries no
  such trailer.** The judgement is the maintainers', made from the pull request as submitted.
- **Disclosure does not oblige a maintainer's review.** A pull request whose author cannot
  explain the change or answer review comments in their own words may be closed too.

## Evidence

The repository's own history already disclosed. Measured on 2026-12-14 at `37ea429ab`: of the 400
most recent non-merge commits (2026-10-10 to 2026-12-13), 15 are bot commits, and 384 of the
remaining 385 carry a `Co-Authored-By` trailer naming a Claude model and version. Older history
is not covered: commits before 2026-10-10 often carry no trailer or a bare
`Claude <noreply@anthropic.com>` without a version.

## Alternatives declined

- **Keep AI tools out of commit trailers.** Some projects forbid a model in the trailers. That
  hides which model produced a change, which is the fact a reviewer weighing it and a later reader
  of the history most need; the trailer costs one line.
- **Require a trailer on every commit, including hand-written ones.** A declaration of "no AI"
  burdens every contributor to catch the few who would lie in it anyway.
- **Enforce the trailer in CI.** Because AI use is optional, a commit without a trailer cannot be
  told apart from a hand-written one, so a check could only test the trailer's spelling. Review is
  where an undisclosed contribution shows, and the decision to close rests there.
