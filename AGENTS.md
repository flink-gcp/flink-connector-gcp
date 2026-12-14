# Development Guide for AI Coding Agents

## Project

This repository contains independent Google Cloud connectors for Apache Flink: BigQuery,
Cloud Pub/Sub, Cloud Tasks, Bigtable, Spanner, and Firestore. It is not affiliated with the Apache Software
Foundation or Google. The Maven reactor is based on `flink-connector-parent`; Google Cloud
versions come from `libraries-bom`.

Before changing behavior, public API, build policy, CI, packaging, licensing, or a connector's
design, read the matching section of `.agents/references/repository-guide.md`. Before changing a
connector module, also read its `.agents/references/modules/<module>.md` file and the ADRs it
names. Those references preserve the detailed constraints formerly loaded into every Claude Code
session; this file intentionally stays small enough for Codex's project-guidance budget.

Before planning non-trivial repository work, use `$project-memory` to consult the private local
agent memories when they exist: the Claude Code project memory and the Codex memory store. Read
only task-relevant entries, verify their claims against current sources, and never copy local
memory into tracked files without an explicit privacy and staleness review. The skill resolves
both stores from a worktree and scopes the Codex store to this repository.

## Commands

The `justfile` is the command index and CI calls the same recipes. Run `just --list` when unsure.
In a shell without mise activated, use `mise x -- just <recipe>`.

- `just format`: format code; run before committing.
- `just verify`: full Maven verification with formatting, checkstyle, unit tests, integration
  tests, packaging, and apache-rat. It requires JDK 21 or 17 and Docker but no GCP
  credentials.
- `just verify-module <module>`: verify a module and its reactor dependencies; keep its `-am`.
- Scope local test runs to what changed: targeted `-Dtest=...` while iterating, one module's
  tests before committing. Run the full `just verify` locally only when the change touches what
  every module builds against — `flink-connector-gcp-base`, `flink-connector-gcp-test-utils`, the
  root POM, `mise.toml`, or a `justfile`/CI recipe; a `scripts/**/*.py` change wants `just
  test-scripts` and the affected checker, not a Maven build. For a single-module change, push and
  let the per-connector CI lane carry the full verification — it is faster than a local full build
  and starts clean. Two exceptions stay local: per-PR CI builds one Flink version, so a
  compatibility-sensitive change (cross-version shims, renames the 1.x source root sees) still
  runs `just verify-flink 1.20.6` before push; and self-review's requirement to rerun affected
  checks means the scoped suite above, not an unconditional full verify.
- `just verify-flink <version>`: verify another supported Flink version; clean when moving between
  Flink 1.x and 2.x.
- `just check-readme-examples`: check module README Java examples against compiled source.
- `just check-doc-snippets`: build the production Hugo site, check and compile source-backed Java
  examples rendered in the docs, module READMEs, and public Javadoc, and plan source-backed Flink
  SQL examples.
- `just check-doc-sql-snippets`: run `just check-doc-snippets`, then execute source-backed GoogleSQL
  examples against the Spanner emulator.
- `just test-java-snippet-shortcode`: test the Hugo shortcode against synthetic fixtures.
- `just test-sql-snippet-shortcode`: test the SQL Hugo shortcode against synthetic fixtures.
- `just lint`: lint scripts, workflows and rendered Markdown. OpenTofu checks run before plan.
- `just test-scripts`: run the Python checker test suite.
- `just check-skill-frontmatter`: validate all repository skills and the Claude compatibility
  symlink.
- `just check-option-docs`, `just check-metric-docs`, `just check-javadoc-links`,
  `just check-flink-api-tiers`, and `just check-declared-api-tiers`: run the
  repository-specific source/documentation audits.
- `just e2e`: run credential-gated real-GCP suites. A fresh worktree first needs
  `just worktree-env` to link the main checkout's uncommitted `.env`.

Read `.agents/references/repository-guide.md` before changing a recipe, CI workflow, supported
Flink version, shaded artifact, NOTICE/licence source, documentation architecture, or OpenTofu.
Local `target/` content and project SNAPSHOTs in `~/.m2` can make a broken reactor change look
green; use the clean-state procedures in that guide for such changes.

## Documentation and design

- Current behavior and user-facing rationale belong in `docs/content/`.
- Before adding or changing Java examples in docs or a module README, or when
  `just check-readme-examples` or `just check-doc-snippets` fails, use
  `$maintain-doc-java-snippets`. New or materially changed runnable API guidance is source-backed;
  intentionally partial or pseudocode examples remain ordinary fenced blocks and must be
  described as abbreviated. Existing ordinary docs fences remain unvalidated until migrated;
  every module README Java fence is classified. When the shortcode itself changes, run its
  synthetic fixture suite.
- Before adding or changing a public Javadoc code block, or for a Javadoc-specific
  `just check-doc-snippets` failure, use `$maintain-javadoc-examples`. Runnable blocks map to exact
  compiled backing regions; abbreviated blocks are visibly classified and explain their omission.
- Before adding or changing an SQL block in an examples, quickstart, or Table connector reference
  page, changing the `sql-snippet` shortcode or a tagged SQL source, or responding to an SQL
  snippet validation failure, use `$maintain-doc-sql-snippets`.
- A Javadoc reference to a method carries its parameter list: `{@link Type#member(ParamType)}`.
  Without one it binds a same-named field first and renders no anchor, which the javadoc build does
  not report. Only a public or protected field is linkable at all; where the sentence means
  internal state, write `{@code member}` rather than a link. `just check-javadoc-links` holds both,
  and its message carries the repair.
- Every public or protected member of a `@Public`/`@PublicEvolving`/`@Experimental` type carries
  Javadoc (make an implicit default or canonical constructor explicit; `@Override` inherits;
  ADR-0143), and a `ConfigOption` constant's Javadoc equals its `withDescription` text. The same
  checker holds both, with no allowlist — the failure carries the repair.
- Option and metric inventories belong only in their reference/DataStream tables; use the matching
  `curate-*` skill when a checker fails.
- Module `README.md` files are overviews: status table, minimal sample, docs link, and provenance.
- Settled decision evidence, declined alternatives, and supersession history belong in
  `docs/adr/`. Update an ADR for a refinement; add a superseding ADR for a reversal.
- Agent guidance contains imperative development rules and routes to the durable records. Never
  leave repository-relevant facts only in private agent memory.
- Behavior or public API changes require the corresponding docs update in the same change.

## Code and tests

- Production packages use `io.github.flink.gcp.connector.<product>`; each top-level main-tree type
  carries the appropriate Flink API annotation, held by `just check-declared-api-tiers` (a nested
  type inherits its enclosing tier). A `@Public` or `@PublicEvolving` type may change
  incompatibly at a minor release, never at a patch, and every such change gets a release-notes
  entry (ADR-0199). Change a `@Public` type only when a dependency or service forces it or it no
  longer does what it says; `@PublicEvolving` is the tier for API still expected to move. Remove API that does nothing or can no longer be supported instead of keeping
  a `@Deprecated` shim. A new type's tier follows ADR-0141's clauses and the signature closure.
- Do not introduce Guava, Mockito, PowerMock, Lombok, or AutoValue. Use Flink preconditions,
  `javax.annotation`, and hand-written `Fake*` test doubles.
- A **sink** serialization schema returning `null` means skip, not failure; a wrapped Flink
  serializer returning `null` is a serialization failure. Read ADR-0001 before touching this
  contract. **Source** deserialization is `Collector`-based and returns nothing: a skip is
  collecting nothing for the message, and the deserialization failure policy governs *thrown*
  failures — neither is expressed by a `null` return.
- Forge options objects from `builder().build()`, never the process-wide `defaults()` singleton.
- Bound `Duration` values that will become nanoseconds at `Duration.ofNanos(Long.MAX_VALUE)`,
  through `OptionChecks.checkExpressibleInNanos` (ADR-0068). Whether the bound is re-checked where
  a deserialized options instance is relied on is a per-connector decision that ADR-0068 records —
  Pub/Sub re-checks, Bigtable documents why it does not — so read it before assuming either.
- A configured name is checked only for what this project will do with it: a resource-path component
  rejects `/`, a whole `.` or `..`, and edge whitespace through `ResourceNames.checkComponent`, a
  value the connector parses is checked against that grammar, and a value whose service-side
  failure would be silent or per-record is checked too. Everything else gets presence and
  blankness, and its validity is the service's (ADR-0127). A new character check names which of
  those three it is; "the service might reject it" is not one of them. Where the check runs
  decides what it can name, so a value a `WITH` clause supplies is checked again in the table layer
  under the option key, held by a test rather than a checker — use `$add-a-connector-option` when
  adding or changing an option.
- Tests that call a production `createWriter` path must configure an emulator endpoint.
- `*Test` is a unit test; `*ITCase` runs in the integration-test execution. Credential-gated
  real-GCP tests also carry `@Tag("gated")` and are run only by `just e2e`.
- A test whose *duration is the instrument* — an elapsed-time observation that cannot be tuned
  down — carries `@Tag("slow")`, is excluded from ordinary builds, and runs in `weekly.yaml`'s
  lane. Ordinary `just verify` does not run it; `-Dtest.excluded.groups=gated` does.
- New `scripts/*.py` checkers require synthetic tests under `scripts/tests/`; do not make checker
  tests assert against the live repository tree.

## GitHub workflow

- The four push/review skills and `scripts/central-portal.py` are tracked copies from
  `flink-gcp/flink-gcp-dev-tools` at the `dev_tools_revision` pin in `justfile`; `just
  dev-tools-sync` updates only those paths. Change `central-portal.py` upstream: the next sync
  replaces a committed local edit.
  The skills retain the original detailed procedures, examples and exceptions.
  Read `.agents/references/repository-guide.md` for this repository's verification commands and
  compatibility requirements; keep those bindings outside the managed skill directories.
- Use one dedicated worktree per PR under `/tmp/worktrees/flink-connector-gcp/`; never switch the
  main checkout. All PRs are drafts and use `.github/PULL_REQUEST_TEMPLATE.md` with filled `WHAT`
  and `WHY` sections.
- Use `gh` for GitHub operations. Do not push directly to `main` or create an issue without the
  user's routing decision.
- Before every PR-branch push, use `$push-pr-branch`: fetch, rebase onto `origin/main`, squash only
  after rebasing, and inspect `git diff --diff-filter=D --name-only origin/main`. A PR closes its
  issue with an unformatted `Closes #N`, checked with `closingIssuesReferences`, never by eye.
- A branch refresh whose only purpose is to absorb a moved `main` uses the conflict-only fast path
  in `$push-pr-branch`. Do not turn it into a full local build or restart every review round. Prove
  that the old head was pushed and reviewed, inspect whether the upstream delta affects the PR's
  claims, prove whether the PR-owned patch changed, and inspect every resolved hunk. Run only the
  checks the resolved paths owe; current PR merge-ref CI validates build integration with the new
  base. The compatibility-sensitive `just verify-flink 1.20.6` exception still applies.
- After creating the draft PR, run `$self-review`, apply verified findings, push fixes, and then run
  `$self-review-round-two` when its trigger applies. Record findings and reasoned deferrals as
  inline review comments with an empty review body. Each round's first full review freezes its
  changed surfaces and invariants and records which it covered. Only after that round has completed
  its full pass may a narrow fix-up review
  `git range-diff previous-base..previous-reviewed-SHA current-base..HEAD` and the affected
  invariants; a tree diff between rebased head SHAs is not the repair delta. Restart the full pass
  when the fix expands scope or changes a contract beyond the finding. Record full base and head
  SHAs and verify that both previous objects remain available before bounded review; the independent
  round retains its previous detached review worktree until Ready.
- Then run `$independent-review` before calling the PR ready. A second model — not the one that
  wrote the change — reviews the initial full diff, and a narrow repair through the same
  `range-diff`. Give it no pull-request number, tell it to write nothing, and tell it
  not to read the PR or the agent memories
  (ADR-0130). Its findings are hypotheses, a defect it finds that predates the change is routed by
  the user, and a round that could not run is recorded rather than skipped in silence.
- A dev-tools update PR that `flink-gcp-bot` opened from `dev-tools/update` and that holds only the
  bot's commit needs `$self-review-round-two` and current aggregate `CI passed` before Ready: its
  shared diff already passed every review round in flink-gcp-dev-tools, so round one and the
  independent review are not repeated. Round two checks what the update changes here and whether
  the description holds here. A maintainer commit on that branch, such as a migration, returns the
  PR to the full flow above (ADR-0164).
- Pin GitHub Actions with `just pin-actions` when adding a workflow or changing an action version.
- Write commit messages, PR text, issues, code comments, and javadoc in English.
- A commit an agent wrote or helped write names the model and its version in a `Co-Authored-By`,
  `Generated-by` or `Assisted-by` trailer, never a bare `AI` or a tool name; a squash copies those
  trailers from the commits it folds into its message (ADR-0219).

## Tool routing

- Use Context7 for current third-party library/API documentation. Resolve the dependency version
  from this repository's POM/BOM first, ask a version-specific question, and treat community
  documentation as supporting evidence rather than a replacement for upstream behavior tests.
- Use Serena for Java symbol discovery, reference graphs, and symbol-aware refactoring. Activate
  the current worktree if it is not already active. Repository MCP configuration uses Serena's
  `no-memories` mode: `AGENTS.md`, references, docs, and ADRs remain the shared source of truth.
- Use `rg` and ordinary file tools for Markdown, YAML, configuration, and simple text searches.
- Do not use Serena's overlapping shell or memory features. Do not store credentials or private
  environment data in tracked MCP, agent, or Serena files.
