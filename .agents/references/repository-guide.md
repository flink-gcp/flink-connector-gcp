# Detailed repository guide

On-demand guidance for Codex and Claude Code when working in this repository. The concise,
automatically loaded rules live in `AGENTS.md`; read the relevant sections here before changing
the build, CI, compatibility policy, packaging, documentation architecture, or infrastructure.

## Project overview

GCP connectors for Apache Flink: BigQuery, Cloud Pub/Sub, Cloud Tasks, Bigtable, Spanner and Firestore.
Independent OSS project — not affiliated with the Apache Software Foundation or Google.
Maven multi-module build based on `org.apache.flink:flink-connector-parent`, with Google Cloud
dependencies managed through `com.google.cloud:libraries-bom`.

## Build

Commands live in the `justfile` and **CI calls the same recipes**, so what runs locally is what
runs in the workflows (#111). `just --list` is the index; run `mise x -- just <recipe>` in a shell
without mise activated. Add a command here rather than to a workflow `run:` block.

- `just verify` — full build (`./mvnw -ntp verify`): spotless/checkstyle (validate), unit tests,
  integration tests, apache-rat license-header check. Requires JDK 21 or 17 (the build compiles
  with `maven.compiler.release` 17); `mise.toml` pins java (Temurin 21)/maven
- `just format` — run before committing; CI fails on unformatted code
- `just verify-flink 2.4.0` / `just verify-module flink-connector-gcp-bigquery` — one Flink
  version, one module. A 1.x version also selects the `flink1` compat source root (see the
  version policy), which is why the recipe exists rather than passing `-Dflink.version` by hand. `just verify <maven args>` is the passthrough the weekly matrix uses, and
  passing nothing means the version pinned in the pom. **`verify-module` carries `-am`**, and it is
  load-bearing rather than tidiness: `-pl` alone resolves the `io.github.flink-gcp` siblings from
  `~/.m2`, so the recipe reports on whichever jar is installed there rather than on the working
  tree — which fails in *both* directions, a stale jar failing a green tree (`NoClassDefFoundError`
  on a test-utils class added by #323, met on #324) and a newer one passing a broken reactor
  change. Nothing in CI is affected either way, since CI builds the reactor. That is a different
  problem from the one `binary-compat` and `e2e` solve by installing first: theirs is that a
  goal-only or repeated-`-pl` invocation cannot span one reactor at all. **`binary-compat` derives
  which modules that requires** (`scripts/ci-maven-args.py --install-modules`: every module another
  module depends on), because the enumeration it used to carry went stale under a fifth uber-jar and
  took the weekly job down (#932). `e2e` still names its two explicitly, and can: its own `-pl`
  builds already name every connector, so it needs only the base and test-utils modules installed
- **Scope local runs to the change, and let the CI lanes carry the rest.** A full
  `verify-module` with its emulator ITs runs ~8-10 minutes locally, while a per-connector CI lane
  verifies the same module in ~4 minutes from a clean state — so for a single-module change the
  fast path is: targeted `-Dtest=...` while iterating, the module's unit tests
  (`./mvnw -pl <module> test`) before committing, then push and read the lane. Run the full
  `just verify` locally only when the change touches what every lane shares —
  `flink-connector-gcp-base`, `flink-connector-gcp-test-utils`, the root POM, `scripts/`, the
  `justfile` or a workflow — because those fan out to every module and a lane-per-connector run
  will not localise the breakage. Never run two Maven builds concurrently in different worktrees:
  observed once on a development laptop, 2026-08-16, during the #755 series: the emulator ITs
  contended and one build stalled without failing or progressing. The ~8-10 minute local figure is
  from the same machine and session; ADR-0058 carries the CI lane's measured 4:09.
- **Read a published container port at `127.0.0.1`, not at `localhost`.** Containers publish on the
  IPv4 loopback address rather than the wildcard one (ADR-0132, `LoopbackPortPublisher` in
  `flink-connector-gcp-test-utils`). `curl http://localhost:<port>` does still work — measured
  2026-08-22: curl tries `::1`, is refused *instantly*, falls back and connects, so #1021's
  predicted ergonomic cost is not real. Prefer the explicit address anyway, because that fallback
  rests on the refusal being instant and because an `::1` squatter would be reached by `curl` and
  not by the JVM — #1003 inverted, and it would mislead the diagnosis below. `docker ps` is the
  ground truth: it shows `<loopback-address>:<port>->` for every container, Ryuk included, and that
  address is whatever the Docker host resolved to — `127.0.0.1` on the usual setup, but the whole
  `127.0.0.0/8` block is loopback and `TESTCONTAINERS_HOST_OVERRIDE` is honoured, so read the
  address rather than assuming it. A `0.0.0.0:` there means the modifier stood down — a remote
  daemon, a JVM resolving the Docker host to `::1`, or the explicit opt-out
  (`-Dflink.gcp.tests.loopback-publish=false`, also honoured from `MAVEN_OPTS` or
  `.mvn/maven.config`), which logs nothing — so rule out a stale flag in either of those before
  diagnosing the daemon.
- **A published container port is not proof the container owns it — where that modifier stands
  down.** Docker's wildcard publish coexists with a process already bound to `127.0.0.1:<port>` —
  and that process keeps the more specific bind, so anything resolving `localhost` to the IPv4
  loopback reaches it rather than the container. The JVM does exactly that by default (`127.0.0.1`
  ahead of `::1`), while `curl` reaches `::1` and so reaches the container. **On a default
  macOS/Docker Desktop setup the tell is therefore that `curl` says the endpoint is fine and the test
  says it is not** — reproduced 2026-08-22 with a holder on `127.0.0.1:<port>` and the container
  published on `0.0.0.0`: 200 to `curl`, `401` to a Java client on the same URL. Every leg of that is
  configurable (Docker's default bind, `java.net.preferIPv6Addresses`, whether `curl` has IPv6), so
  confirm the split rather than assuming it. #1003 was that, an unrelated desktop application's loopback API answering
  `401 Unauthorized` to a `tables.insert` the emulator has no code path to produce. `lsof -nP
  -iTCP:<port> -sTCP:LISTEN` names the occupant. A local `just verify` failing in a module the diff
  never touched is worth checking against `lsof` before it is believed — the second 2026-08-22
  sighting was `Could not connect to Ryuk at localhost:49751`, which names no connector at all.
  ADR-0132 removes this on a local Docker daemon; it still applies wherever the loopback publish
  stands down — a remote daemon, an IPv6-resolving JVM, or the explicit opt-out above. The BigQuery harness also
  makes its emulator identify itself before any test runs
  (`BigQueryEmulatorContainers.newContainer`), which catches a merely unhealthy container too.
- **Bind an in-process test server to the loopback address its clients dial, never the wildcard.**
  `ServerBuilder.forPort(0)` listens on `[::]` with `SO_REUSEADDR`, and on macOS a container another
  build publishes on `127.0.0.1` can then share its port number and take every `127.0.0.1`
  connection (ADR-0132's 2026-10-03 refinement, #1585; a Linux kernel refuses that bind). Use
  `NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))` and dial
  `127.0.0.1:<port>`; the race then fails the other build's container start instead. The tell is
  a reply the fake cannot send: #1585's was a bare `UNIMPLEMENTED` to a Bigtable admin call, the
  Spanner emulator's reply, where a grpc-java server names the missing method.
- **A local build is only as honest as the local state**: a primed `~/.m2` (this project's own
  SNAPSHOTs from any `install`) and a stale `target/` make reactor, packaging and
  plugin-execution changes look green locally while CI — which starts clean — fails. Verify
  such changes against a cleared state first (`mv ~/.m2/repository/io/github/flink-gcp` aside,
  `clean` on the module), and after a rebase that pulls in a sibling module's change, reinstall
  the dependency modules before believing a `verify-module` result — the tell is failures
  concentrated in files the diff never touched. `just verify-flink 1.20.x` after a 2.x build
  needs a `clean` for the same reason: `target/classes` still holds the flink2
  `CrossVersionSink`, and the compile error reads exactly like a real 1.x incompatibility
- `just binary-compat 2.4.0` — the floor-build/install/fingerprint/ceiling-rerun/diff sequence
  behind the one-artifact claim (ADR-0053 records why its order and its install step are
  load-bearing, and that the install set is derived from the poms rather than named in the recipe).
  Reproducing a red weekly `binary_compat` is what it is for, and run by hand it
  primes `~/.m2` with `io.github.flink-gcp` SNAPSHOTs (the recipe comment has the cleanup line)
- `just e2e` — the ITCases gated on the `BQ_IT_*` / `PUBSUB_IT_PROJECT` / `BIGTABLE_IT_PROJECT` /
  `SPANNER_IT_PROJECT` / `FIRESTORE_IT_PROJECT` / `CLOUDTASKS_IT_PROJECT`
  variables, **and the only thing that runs them** (#245; ADR-0065 records the per-shell
  incident and the marker mechanics): each gated class also carries `@Tag("gated")`, which the
  root pom excludes from every surefire execution, and this recipe is the opt-in that clears
  it. Its pre-flight makes a missing variable an error. The runner clears selected reports before
  execution and validates complete, fresh, passing XML on every normal or trapped exit. It runs
  the gates one after another, each independently; a failed gate does not hide later results,
  and no gate waits on the App Engine fixture's stop, which fails only the Cloud Tasks gate.
  `just e2e-gate <GATE>` runs one gate with only its variables and modules; the weekly E2E
  workflow (`e2e.yaml`) runs it via WIF as one job per gate in parallel (#1639), and its last
  job's `scripts/e2e-gated-its.sh --aggregate` fails when any gate's evidence is missing or not
  passing, and that job also requires every gate job's success, so a cancelled, skipped or
  late-failing job cannot read as green. A new gate is named after its project variable and
  needs: `E2E_GATES` in `check-gated-tags.py`, `known_gate` in the script, `gate_variables` and
  an `e2e.yaml` env line only for a companion variable, a `run_gate` branch only for a fixture
  around its suite, the synthetic copies of the gate list in `scripts/tests/test_e2e_*.py`, the
  E2E service account's grants in `opentofu/flink-gcp/e2e-sa.tf`, a `sweep-e2e` path if it
  creates billed resources, and the prose that names the gates. The job matrix and the project
  variable follow from the name. Local runs stay sequential on purpose: two `-Xmx2048m`
  integration-test forks per module. The workflow retains the selected metadata under
  `target/e2e/evidence/`, never raw reports or test output. Its
  `-pl`-scoped builds install the base and test-utils modules first, for the same
  reactor-resolution reason `binary-compat` installs (#27, #61). Locally the variables come
  from the uncommitted `.env`, which a fresh worktree does not have — run `just worktree-env` once there to symlink the main checkout's
  copy (#156; the same link also carries credentials for local OpenTofu commands)
- `just sweep-e2e [--dry-run]` — returns its three billed E2E fixture types to their idle state
  after a hard cancellation: stale Bigtable and Spanner instances are deleted, and the fixed Cloud
  Tasks App Engine version is stopped. It reads the owned identifiers and thresholds from source,
  treats an unreadable source or listing as an error, attempts every service independently and
  reports the worst status. The schedule and how its interval is priced, source-derived values,
  shell failure boundaries and billing-account boundary are recorded in ADR-0119, which also owns
  the `it.fork.timeout.seconds` ceiling on an integration-test fork: it is coupled to the sweep's
  staleness threshold, and the two manual BigQuery schema-propagation probes are the only things
  that need it raised
- `just check-notice <module>` / `just update-notice <module>` — a shaded module's
  `META-INF/NOTICE` is generated (prose from the module's `NOTICE.template`, artifact lists from
  what Maven resolves) and its `META-INF/licenses/` texts come from sha256-pinned sources in
  `scripts/config/licence-sources.toml`. A url source is either version-templated — `{version}` filled
  from the resolved bundle, so a dependency bump re-fetches the matching tag with no edit to the
  entry — or declared `version_independent = true` (#343); the toml header carries the scheme.
  `update-notice` regenerates after a dependency change, and `just update-notices` does it for
  every shaded module in one reactor build; `check-notice` verifies offline in CI.
  Because the offline check never consults the recorded sources, `just check-notice-sources` —
  `update-notices` with real fetches, then require no drift — runs from verify.yaml
  when the change touches a licence-source input (a pom, the pin file, a NOTICE; derived in
  `ci-maven-args.py`) and weekly otherwise, which is what catches an upstream moving under an
  unchanged repository. `check-notice` and `update-notice` take the module as an argument, which is what lets
  the two SQL uber-jars share them and what a third would reuse unchanged; verify.yaml runs
  `check-notice` over the shaded modules *in the built set* (ADR-0058). **Invoke the licence goal
  through a phase, never as a bare `license:add-third-party`**: a CLI goal invocation selects
  reactor modules without building them, so the module cannot resolve the connector it bundles —
  `-am` does not change that, and it only appears to work against a local repository some earlier
  `install` primed
- `just check-flink-api-tiers` — classifies every `org.apache.flink` type the main sources import
  (`java_ast.API_TIER_SOURCE_PATTERNS`, the Tier-3 job modules under `kubernetes/apps/` included)
  by its class-level stability annotation, read from the `-sources.jar`s at the pom-pinned
  `flink.version` (never class files: their constant pool lists method-level annotations too,
  the #103 miscount). Each import is classified at the floor `flink.version` and at
  `weekly.yaml`'s `FLINK_LTS` wherever its source root is compiled at them, and the weakest tier
  governs (#1714); `source_versions()` holds the per-root map, and reads a Tier-3 job module at
  `flink.version` alone, since nothing builds one at the LTS. The weekly ceiling and
  snapshot builds are not classified. A Tier-3 module pinning another `flink.version` stops it
  with exit 2, since its imports would be classified at the wrong version. `@Internal`, `@Experimental` and
  unannotated types each need a reasoned allowlist entry in `scripts/config/flink-api-tiers.toml`;
  a new one — or a stale entry — fails.
  Runs as its own `verify.yaml` job, not in `lint.yaml` and not inside `just lint` (ADR-0058),
  and it downloads the sources jars (into `target/flink-api-tiers/`) while `just lint` stays
  offline — the rule that also put `check-skill-frontmatter` in `verify.yaml`
- `just check-declared-api-tiers` — the other direction of the tier rule (#1567): every top-level
  class, interface, enum, record and annotation type in the same source roots carries `@Public`,
  `@PublicEvolving`, `@Experimental` or `@Internal` from `org.apache.flink.annotation`.
  `check-flink-api-tiers` never reads this repository's own declarations, and a sweep found
  unannotated types that had passed two self-review rounds and an independent review. A nested
  type inherits its enclosing tier and is not checked. What counts as a tier is
  `java_ast.flink_tier`, shared with `check-javadoc-links`, whose Javadoc-presence rule skips a
  type with no tier in its enclosing chain: an unannotated top-level type would escape that rule
  as well, so an exemption here would weaken both. It needs no Maven Central and runs as the last
  step of the `api_tiers` job under `!cancelled()`, so a failure of either audit does not hide the
  other. **A checker with no `curate-*` skill**, for the reason the
  `check-gated-tags` entry gives
- `just check-option-docs` — holds the hand-written option reference to public builder setters and
  Table API keys in both directions. A first-column `Option` header opts a table in; module mappings
  catch new option classes, a `heading` lets a second class own one section of a shared page (the
  catalog options beside their connector's, #1213), explicit `sources` reach exceptional builder names, `[exempt]` and
  `[extra]` point in opposite directions, and an entry that never fires fails. It compares names,
  not defaults or meanings, so those still move with the source change. Its own `verify.yaml` job
  is recorded in ADR-0058; the checker design is ADR-0116, and every failure routes through
  `.agents/skills/curate-option-docs/` — and, because adding an option always fails this check,
  onward to `.agents/skills/add-a-connector-option/`, which carries the obligations no checker
  holds. ADR-0127 records why the largest of those is held by a test rather than by a sixth
  checker, with the measurement — one was built for it on #1028 and withdrawn
- `just check-metric-docs` — holds DataStream `Metric` tables to each connector's inventory in both
  directions, including registration kind, source-derived subgroup templates, guarded
  `(Flink standard)` rows and the mechanical `num`-prefix rule. It does not check Meaning cells,
  prose or the event/state naming judgment, so a rename still sweeps those by hand. Its own
  `verify.yaml` job is recorded in ADR-0058; the checker design is ADR-0117, and every failure
  routes through `.agents/skills/curate-metric-docs/`
- `just check-javadoc-links` — holds every `{@link}`, `{@linkplain}` and `@see` member reference in
  the main sources to a member Javadoc can actually reach (#897, #930, #931). Three shapes fail:
  one bound by a field that shadows the method it names, which renders no anchor at all; one naming
  an overloaded method, which renders an anchor on an overload the reader cannot predict; and one
  naming a field the API reference does not document — private or package-private, with no method
  of the name — which renders no anchor either. All three were measured on the generated reference,
  and none reaches the build: `failOnWarnings` does not cover this shape, so `just docs-javadoc` is
  green either way, which is how the defect outlived three pull requests that each repaired a site
  of it by hand (#840, #890, #891). It judges only types this repository declares, and only members
  those types declare themselves, so an inherited or vendor member is left alone; a reference that
  already carries a parameter list is not matched against the declared signature; and it says
  nothing about whether a resolvable reference names the *right* member. Its own `verify.yaml` job,
  for `check-option-docs`'s reason: its inputs are every Java main source. **The second checker
  with no `curate-*` skill**, on the argument the next entry makes: no allowlist to judge, and the
  failure message carries the whole repair — the parameter list where there is a method to name,
  `{@code member}` where the sentence means the state itself. Java syntax comes from the shared
  Tree-sitter parser in `scripts/lib/java_ast.py`, installed from the root `uv.lock`; an `ERROR` or
  `MISSING` node is an infrastructure failure rather than a partial inventory
- `just check-gated-tags` — the two markers a gated real-GCP ITCase carries have to stay together
  (#245; ADR-0065 records both failure directions): the `@EnabledIfEnvironmentVariable` the E2E
  suite is *discovered* by, and the `@Tag("gated")` that keeps the class out of every ordinary
  build. `scripts/e2e-gated-its.sh --check-tags`, deliberately **gate-agnostic** so
  `BigQueryDefaultStreamSchemaEvolutionITCase` is covered too. Its own `verify.yaml` job
  (ADR-0058; its inputs are the Java *test* sources), and it needs no JDK or network after uv
  restores the locked Tree-sitter parser. **A checker with no `curate-*` skill**, and the exemption
  is argued rather than an oversight: those skills exist for allowlist judgment — which entry,
  with what reason — and this check has no allowlist and exactly two mechanical fixes, both named
  in the failure message
- `just ci-maven-args` — CI's module-selection decision (#243; ADR-0058 carries the design):
  which Maven modules does a change build? The mapping is derived from the poms, never
  configured — the script's docstring is the specification.
  `just ci-maven-args --diff origin/main` reproduces by hand what a pull request with the
  current branch's committed diff would build
- `just test-scripts` — runs `scripts/tests` through the root non-package uv project and committed
  lockfile. Checker tests build synthetic trees and pin the false-green direction with a case that
  fails when each rule is removed; `test_ci_maven_args.py`'s real-repository CLI layer is the named
  exception whose inputs appear in `lint.yaml`. A new Python checker owes tests here and a
  curate-* skill only when its failures require judgment. ADR-0118 records the project shape,
  fixture boundary and mutation evidence
- **A file name directly under `scripts/` says it is a command.** A Python or shell command there
  has a hyphenated name (`check-notice.py`, `update-notices.sh`) and is run by a recipe, a
  workflow or another script. Code that two commands share is a module under `scripts/lib/` with
  an underscore name, imported as `from lib.<module> import ...`, because Python cannot import a
  hyphenated name. Do not put an importable module directly under `scripts/`, and do not give a
  command an underscore name
- `just check-license-headers` — every Java source starts with a complete copyright-bearing
  or ASF Apache-2.0 header, **and** no file this project owns, of any type, names an unrecorded
  copyright holder. RAT identifies the licence family from a distinctive line and remains
  the whole-tree coverage; this check closes the narrower completeness gap with no allowlist or
  judgment. It runs at the start of `just verify`, and its parser tests use synthetic trees
- `just lint` — shellcheck over `scripts/*.sh`, ruff over `scripts/` (check *and* format), actionlint
  over `.github/workflows/`, rumdl (a single binary pinned in `mise.toml`; the repository needs
  no Node.js) over the **rendered** markdown — `docs/content/`, `docs/adr/`, the READMEs and
  CONTRIBUTING.md, never agent guidance or its detailed references — with the rule set and
  defaults of the markdownlint 0.41.1 it replaced, except MD013 and MD060 (declined) and MD052's
  `shortcut-syntax` (enabled for the ADRs' `[#N]` idiom, opted back out for `docs/content/` in
  `docs/content/.rumdl.toml`, a CommonMark parser being unable to read a Hugo shortcode
  destination), each with its reasons in `.rumdl.toml` (#1035); the nested file must keep its
  `extends` line, without which it replaces the root configuration rather than overriding one
  option. MD051's in-page anchor check is the half Hugo's build does not cover (`relref`
  validates cross-page links only). rumdl also resolves the `#fragment` of a plain relative link
  to another linted file, but a `relref` link carrying a `#fragment` is checked by **neither** —
  it can point at nothing while both stay green, which is why #90 resolved them by hand against
  the built `docs/public` and deferred a checker until the pages actually rot. OpenTofu
  validation, formatting and TFLint run in `tofu-plan` after initialization for the selected
  root, not in general lint. The plan job uses tfaction's test action when an App token is
  available and checking-only commands otherwise.
  Deliberately does **not** run `just --fmt --check` — an unstable feature, excluded from
  just's compatibility guarantee (ADR-0057). actionlint is handed
  `-shellcheck "$(mise which shellcheck)"` rather than letting it find the runner image's own.
  It does **not** run `just check-skill-frontmatter`, which downloads and therefore has its own
  `verify.yaml` job (below) — the recipe body is the list above and nothing else
- `just check-skill-frontmatter` — is every `.agents/skills/*/SKILL.md` frontmatter strict YAML?
  **A house style, not Claude Code's requirement, and the difference is measured**: the unquoted
  `description:` carrying a `: ` that PyYAML rejects outright was loaded by Claude Code with its
  description intact, so its reader is the more tolerant of the two and this check cannot tell you
  what it would refuse (ADR-0069). What it buys is that a file every tool agrees about cannot fail
  silently — the file stays valid markdown, no build step reads it, rumdl's include list leaves
  it out, and a skill that did not load looks like Claude choosing not to use it. Parses with
  **PyYAML** rather than a hand-rolled approximation (a second, diverging parser is the failure
  this repository has paid for elsewhere), declared in the script's own **PEP 723** header, so the
  root project does not take PyYAML as a *runtime* dependency and this one script runs as
  `uv run --no-project scripts/…` (pyyaml is in the dev group all the same, because
  `just test-scripts` loads the script by file path). **Where the block ends is measured too**
  (#388): Claude Code closes the frontmatter at the first `---` *anywhere* after the opening line,
  not at the first `---` line — a `----` rule, a `--- text` line and a `---` inside a
  `description:` all close it, the last of them truncating the description while the skill still
  loads — so the script delimits that way and reports a close that is not alone on its line. Only
  a body rule of exactly `---` still passes for a deleted closing delimiter, and there the loader
  agrees with it. Also checks
  name-matches-directory, a non-empty description, no duplicate key and a skill directory whose
  `SKILL.md` is gone; no allowlist, so no curate-* skill. **Its own `verify.yaml` job, not part of
  `just lint`** — because it downloads, and `just lint` stays offline; that is
  `check-flink-api-tiers`'s rule applied rather than excepted
- `just docs` / `just docs-serve` — build the site as CI does (a deprecation,
  a broken `relref` or a missing shortcode fails the build) and preview it.
  `mise.toml` pins hugo-extended and Go; the shared design module and its Hugo Book dependency
  resolve through `docs/go.mod` and `docs/go.sum`. Regenerate palettes in flink-gcp-dev-tools,
  then update this site's module pin to the same commit as `dev_tools_revision`. The module
  owns the Hugo Book import, the excluded theme features and the theme notices; its
  `theme-notices` shortcode fails `just docs` when the site resolves another Hugo Book version,
  imports Hugo Book before the module, or replaces it (flink-gcp-dev-tools ADR-0002). These build the
  hand-written pages only; the generated half is `just docs-javadoc` (below), which the docs
  workflow runs first
- `just docs-javadoc` — the aggregated JavaDoc that ships as the site's API reference (#88;
  ADR-0056), into `docs/static/api/java`, which Hugo copies verbatim (gitignored, rat-excluded).
  The one correct bare goal in this repository; the exemption from the licence-goal rule above
  is argued, and measured, in the justfile
- `just pin-actions` — pin GitHub Actions to commit SHAs; when to run it is a Workflow rule
  (a workflow added, or an action version changed)
- `mise x opentofu -- tofu -chdir=opentofu/flink-gcp <args>` — OpenTofu in `opentofu/flink-gcp`, the root module holding the project's
  persistent GCP resources (#5). Local escape hatch only: plan/apply normally run in CI (see
  "Infrastructure (OpenTofu and Kubernetes)" below). Credentials come from
  `GOOGLE_APPLICATION_CREDENTIALS` in the uncommitted `.env` — the google provider does not read
  `CLOUDSDK_CONFIG` (only the gcloud CLI does; see `opentofu/README.md`)
- Recipe bodies stay one command per line — no embedded `#!/usr/bin/env bash` blocks. A single
  compound command is fine (`binary-compat`'s final `diff … || { …; exit 1; }`); a multi-line
  script block is not. The boundary is shellcheck coverage: it reads `scripts/`, actionlint reads
  inline `run:` blocks, and ordinary recipe bodies have no ShellCheck coverage
- The imported `dev-tools.just` is the exception: retain the upstream installation recipe
  verbatim and let `just lint` extract its shebang body and pass it to ShellCheck.
  Do not add local logic inside the managed recipe; update it from the selected upstream commit.
- **Inside a recipe, always name the tool: `mise x <tool> -- …`, never bare `mise x -- …`** —
  the bare form activates every tool in `mise.toml` and installs what is missing, silently
  undoing a CI job's `install_args` (the PR #113 incident; ADR-0057). The bare form stays right
  for the *entrypoint* (`mise x -- just <recipe>`), which does want everything
- A top-level justfile variable assigned from a shell command runs on **every** `just` invocation,
  whichever recipe was asked for; a default *parameter* value runs only when its own recipe does.
  That is why `check-flink-release`'s ceiling is a parameter default rather than a variable

## Documentation (`docs/` vs module READMEs)

- Base service-dependent behavior on Google's official specification for the API and configuration
  in use, and link users to that specification for service limits and guarantees (`docs/adr/0154`).
  Verify that the connector implements its documented behavior within that scope, including
  failure and recovery paths. Do not require individual vendor confirmation of published behavior
  or add service guarantees that Google does not publish. Keep unsupported cases explicit.
- `docs/content/docs/connectors/datastream/<connector>.md` is **the design record**: API notes,
  design decisions, delivery guarantees, error handling and the testing strategy. Behavior or
  public API changed → update the docs page, not the README
- `docs/content/docs/reference/<connector>.md` is **the option tables**, and the only place they
  live (#89): the design record states *why* a default is what it is and links here for *what* it
  is, so a knob's name and value appear exactly once. Adding or renaming an option means editing
  this page in the same change — `just check-option-docs` fails otherwise, in both directions.
  `docs/content/docs/{quickstart,examples}/<connector>.md` (#90) are the other two per-connector
  pages: one runnable job each, and the worked cases the design record describes but does not show
- `docs/content/docs/connectors/tracing.md` is the cross-connector map of client tracing: which
  switch each connector has, which calls it traces and in which Flink process, and the requirements
  every connector shares. A change to what a connector traces updates its tables; the spans stay on
  the connector's own page. No checker holds the tables.
- The connector indexes carry navigation-oriented capability maps, not lifecycle status
  inventories. Group comparisons by the connector's service role, and use `Not applicable` when a
  capability does not fit that role; an empty cell must not make a messaging or task-delivery
  connector look like an incomplete datastore. The module README remains the feature-status
  record. Each connector page includes only the capabilities that connector exposes; do not add
  empty unsupported sections to make two pages look alike, because the map makes the omission
  explicit
- Capability maps include the distinctions that guide connector selection rather than stopping at
  API presence. For DataStream that means source split strategy, sink delivery, per-record
  destinations and CDC direction. For Table API that means scan pushdown, sink changelog shape,
  lookup mode and caching, CDC changelog composition, and readable or writable metadata. A
  composable source-to-sink path is not a stronger delivery or ordering guarantee than those two
  endpoints already document. A change that adds, removes or materially changes one of these
  capabilities updates every affected map cell in the same change
- Connector-specific follow-ups migrate pages to the shared orders below; until a page is migrated,
  its current order remains authoritative. Examples use DataStream source, DataStream sink, Table
  source, Table sink, lookup joins, CDC, then operations and local development. Quickstart is the
  canonical basic DataStream job for each supported direction, so Examples links to it instead of
  copying that job
- The target DataStream connector-page order is overview and setup, source, sink, delivery
  guarantees, error handling, metrics and tuning, then testing, scope and provenance. The target
  Table connector-page order is overview and setup, schema and type mapping, catalog, source, sink,
  lookup, CDC, options, then delivery guarantees, design decisions and testing. The catalog section
  follows the type mapping it inverts and carries its own heading-scoped `Option` table (ADR-0168)
- Metadata stays with the direction that produces or consumes it: readable metadata with its
  source, writable metadata with its sink, and Change Streams metadata with CDC. Reordering never
  copies option or metric rows out of the tables and pages governed by their checkers
- The module `README.md` is an **overview only**: title, one-paragraph description, the
  feature-status table (`Implemented (#N)` / `Planned (#N)` / `Declined (#N)` — the third for a
  feature measured and rejected, whose reasoning is the ADR the docs page links), a minimal code sample, a link to the
  docs page, and the **provenance/attribution section** — provenance pairs with `NOTICE` and is a
  licensing obligation, so it stays in the repository
- Implementation status lives in the README table only; the docs page links to it instead of
  repeating it. Keep the two from drifting by adding status nowhere else
- **Issue references in module READMEs and docs pages are explicit links**, never bare `#N`.
  GitHub autolinks `#N` only in issue/PR *comments*, not in repository markdown files, and Hugo
  never does — so a bare `#N` is dead text in both places a reader actually sees. READMEs use the
  full URL; docs pages use `[#N]({{< param BookRepo >}}/issues/N)`. The `#N` link text must match
  the `/issues/N` in the URL it wraps — a copy-paste where they disagree sends the reader to the
  wrong record, and nothing renders differently to reveal it. Cross-repository references
  keep their `owner/repo#N` text and point at *that* repository — `goccy/bigquery-emulator#342`
  is the one in the tree, and a blind `#N` rewrite would have pointed it here. Agent guidance is
  deliberately exempt: it is read by coding agents, not rendered for users
- **A status claim in a rendered file carries the issue link that *is* the status.** Wording
  like "under investigation", "planned" or "not yet supported" rots silently when the tracker
  moves on, so it may appear only beside the issue link whose open/closed state lets a reader
  check it — and prefer recording the decision plus the protocol over the status word ("closed
  wait-and-see; a reproduction gets a new issue referencing #174" outlives "under
  investigation"). Closing or re-scoping an issue includes rewording its rendered mentions in
  the same change — #186, sweeping the mentions after #174 closed, is the precedent
- **Comments and javadoc state what the code cannot show** — a measured fact, a decision with
  its issue number, or the vendor behavior being worked around — never narration of the change
  that introduced them ("now", "new", "previously", "fixed in this PR"), which is stale the
  moment it merges and meaningless to a reader who wasn't in the session that wrote it, and
  never implementation status, whose single home is the README table. Wall-clock or measured
  numbers carry their date and sample size ("measured 2026-07-31, one run") so a later reader
  can weigh them, and a superseding measurement edits the original spot rather than appending a
  correction beside it
- Pages are plain markdown with front matter (`title`, `type: docs`, `weight` — spaced by 10 so a
  new connector slots in without renumbering) and the plain Apache-2.0 header as an HTML comment.
  A product's connector, quickstart, examples or reference page also carries `linkTitle`: `title` is what a
  search result shows, so it names Flink, the product and what the page is, while `linkTitle` is
  the short menu and site-search label. `docs/layouts/_partials/docs/html-head-title.html`
  overrides Hugo Book's partial to make that split; recheck it when the theme moves. The home page
  and each product's connector pages carry a `description`, without which the theme cuts one from
  the opening text.
  **No Flink shortcodes and no vendored Flink layout code** — `artifact`/`tabs`/`hint` do not
  exist here, and staying clear of them is why `NOTICE` needs no entry. Hugo's own built-ins
  (`relref`, `param`) are fine; prefer `{{< param BookRepo >}}` over hardcoding the repository URL
- Syntax highlighting is class-based (`markup.highlight.noClasses = false`) with the palettes
  selected by the shared flink-gcp-dev-tools Hugo module, which Hugo Book bundles into its stylesheet.
  Keep the highlighting setting in this site's configuration; the module's markup settings are
  not inherited under Hugo's default merge rules.
  Regenerate palettes with `just docs-chroma` in flink-gcp-dev-tools and update the reviewed module pin.
  Each palette is imported **twice**:
  once under `prefers-color-scheme` for the reader whose scheme the OS decides, once under
  `[data-theme]` for the reader who used the colour-scheme toggle. Keep the two arms mutually
  exclusive — the media-query arm is scoped with `:root:not([data-theme])` — because the generated
  files are not symmetric, and a selector one palette omits will otherwise keep painting from the
  other
- **New or materially changed runnable Java guidance opts into one compiled source with
  `java-snippet`** (#658; ADR-0115). The source lives under
  `flink-connector-gcp-docs-validation/src/test/java`, the shortcode renders the exact tagged
  region with its common leading indentation removed, and `just check-doc-snippets` compiles it
  against the current reactor. Ordinary fenced Java blocks are deliberately outside that check:
  use them for partial or pseudocode fragments and make that abbreviation clear in the surrounding
  prose. Existing ordinary fences remain unvalidated until they are migrated. A comment inside a
  tagged region is rendered to readers with the code and no checker reads what it asserts, so a
  correction to a page's claims covers the regions that page renders as well as its Markdown. Use
  `.agents/skills/maintain-doc-java-snippets/` when adding, updating or repairing either form.
  `just test-java-snippet-shortcode` mounts the repository shortcode into a synthetic Hugo site
  under `docs/tests/fixtures/` and holds its rendering and error branches to fixture pages and Java
  sources instead of the live examples
- **SQL guidance in examples, quickstarts, and Table connector references renders one tested source
  region** (#1097, #1126; ADR-0144).
  Flink SQL regions live under the docs-validation module and are parsed and planned against the
  current connector factories. GoogleSQL regions live under the Spanner module and execute against
  the pinned emulator. The `sql-snippet` shortcode renders those same tagged regions, so Markdown
  carries no second copy. The 32 Table connector reference regions comprise 27 complete positive
  examples, four partial fragments, and one intentionally invalid example. Complete examples reach
  their documented command, catalog or planner boundary; a parser-only session command also asserts
  the exact command-specific value it publishes. Minimal test-only enclosures validate fragments
  without rendering invented context, and the negative example must fail with its documented
  connector diagnostic after earlier schema checks pass. Use
  `.agents/skills/maintain-doc-sql-snippets/` for either dialect. `just check-doc-sql-snippets`
  validates the executable boundary, while `just test-sql-snippet-shortcode` holds the rendering
  and marker-error contract. Emulator acceptance is syntax and example evidence, never authority
  for behavior of the Spanner service
- **Every module README Java fence is classified and synchronized** (#705; ADR-0120).
  Runnable examples retain ordinary fenced Markdown so GitHub renders them, with a hidden
  `readme-example` marker mapping the displayed copy to one exact tagged region in the
  docs-validation module.
  Intentionally partial examples carry a visible `Abbreviated, not compiled:` explanation and a
  hidden reason instead.
  `just check-readme-examples` checks every `flink-*/README.md` fence and
  `just check-doc-snippets` runs that check before compiling the backing sources; the check does
  not claim that an example is useful or correct at runtime
- **Every public Javadoc `<pre>{@code ...}</pre>` block is classified and synchronized** (#694).
  Runnable examples map to one exact tagged Java region under the docs-validation module;
  intentionally partial examples carry a visible `Abbreviated, not compiled:` label and a concrete
  reason. `just check-doc-snippets` checks the two-way inventory before compiling the backing
  sources against the current reactor. Use `.agents/skills/maintain-javadoc-examples/` when adding,
  updating or repairing either form
- **The site publishes the latest patch of two connector minors plus Development** (ADR-0159).
  `docs/versions.toml` controls the count; use `just docs-site` for planning, per-source building,
  and assembly. Keep the release source, dependency pins, snippets and API reference together.
  The Docs workflow validates and packages all retained lines on PRs, and publishes on main,
  manual dispatch against main, and successful tag-triggered Release completions. Keep its release-event,
  concurrency, publication and skipped-job guards consistent when editing it.
- **The API reference is the site's generated half** (ADR-0159, retaining ADR-0056's API rules).
  `just docs-javadoc` aggregates it into `docs/static/api/java`; `api-docs-url` derives links from
  Hugo's baseURL. It includes all API tiers, keeps doclint off with `failOnWarnings` on, and
  fetches no remote link index. A released line uses the release tag; Development uses main.
- A module `AGENTS.md` plus its `.agents/references/modules/` detail is the third document in this
  split and the only **agent-facing** one — never rendered, never linked from the site, so
  nothing user-facing belongs in it. It carries that module's design decisions and nothing else; behavior and public
  API still go to the docs page, status still goes to the README table. Being unrendered, it keeps
  bare `#N` references under the same exemption the root `AGENTS.md` already has
- **`docs/adr/` is the decision archive**, and `docs/adr/README.md` carries the whole scheme
  (ADR-0000): the three-home boundary, the write trigger, cluster granularity, the two statuses,
  the refinement lifecycle, and the index that allocates the next number. The operative rules:
  **an ADR is owed exactly where a decision record would otherwise be owed to agent guidance,
  README or docs page** — the self-review question to ask of every diff; design discussion stays
  on the issue (`Design (settled YYYY-MM-DD)`, which may just say "Settled — see ADR-NNNN"); the
  implementing PR carries the ADR in its diff; a refinement edits the ADR in place, a reversal
  adds a new ADR and flips the old one's status — "do not silently revisit" means engage the
  record, not keep it forever. And **a repository-relevant decision or measured fact is recorded
  in the repository — an ADR, a docs page, or a rule here — never only in an agent's private
  session memory**: memory keeps user preferences, session workflow and pointers; anything a
  future maintainer or session would need belongs where the repository's readers can reach it

## Workflow rules

- Four workflow skills and `scripts/central-portal.py` are installed by `just dev-tools-sync`
  from the full dev-tools commit pinned in the justfile. The skills contain the full push/review
  procedures and original exceptions. A behavior change to `central-portal.py` goes to
  flink-gcp-dev-tools, because the next sync replaces a committed local edit; this repository
  keeps the release workflow's use of it and `scripts/tests/test_release_workflow.py`.
  This guide supplies connector verification commands and compatibility requirements.
  The other skills remain locally owned.
- **One git worktree per PR** under `/tmp/worktrees/flink-connector-gcp/`; never switch branches
  in the main checkout. Remove the worktree and local branch after merge. If the branch needs the
  real-GCP ITs or local OpenTofu commands, run `just worktree-env` once in the fresh worktree — it symlinks
  the main checkout's uncommitted `.env` (#156)
- All changes go through **draft PRs**; nothing is pushed directly to `main` after the initial
  skeleton
- **A description follows `.github/PULL_REQUEST_TEMPLATE.md`: `## WHAT` and `## WHY`, both
  filled** (#257). WHY is the half that does not survive in git — a diff shows what changed and
  never why it was worth changing — so a description that only restates the diff is incomplete
  even when it is long. The template is a floor, not a cap: everything this project already
  expects of a description goes **under** those headings — the verification list, the mutant
  table a change with new tests carries, the decisions weighed and declined. Squash before merge
  (the review fix-ups are session bookkeeping), so the merged commit message carries the same
  WHAT/WHY and the per-round detail stays in the PR comments
- **Every push of a PR branch goes through `.agents/skills/push-pr-branch/`** — the first one, each
  review round's fix-ups, and the final one. Squashing with `git reset --soft origin/main` on a
  branch that has not been rebased builds a commit whose parent is main's tip and whose tree is the
  branch's older one, silently reverting everything main gained meanwhile. **Rebase first, then
  squash**, and read `git diff --diff-filter=D --name-only origin/main` — a list, not the
  diffstat's number — before every push. Nothing downstream reports this: CI passes on a consistent
  revert, "require branches to be up to date" is satisfied by the reverting commit itself, and
  GitHub's "Update branch" cements the deletions rather than undoing them (`docs/adr/0069`)
- **A conflict-only refresh is not an authored fix-up.** Freeze the old base and head before the
  rebase, prove that head was pushed and named by every completed review, and use the fast path in
  `push-pr-branch` to inspect both the upstream delta and whether the complete PR-owned patch
  changed. An unchanged, unaffected patch keeps its completed reviews and needs no local
  verification rerun. A conflict resolution runs only the checks and recorded focused review its
  resolved paths require. A narrow repair uses the bounded review delta; expanded scope or a
  broader contract change restarts the full review. Current PR merge-ref CI validates build
  integration without duplicating main's build locally. Compatibility-sensitive Flink 1.x work
  retains the root guidance's local `just verify-flink 1.20.6` exception.
- **After creating a draft PR, always self-review it** — applying simplification and efficiency
  findings, not only correctness ones — and push the fixes before asking for review. Record the
  findings *and the deferrals, with their reasons* as inline review comments, using an empty review
  body and a comments array; recording is not routing, which the bullet below governs.
  **How the round is run is `.agents/skills/self-review/`**, and round two is `.agents/skills/self-review-round-two/` — the two skills carry the lenses, the
  verify-before-acting rule and the recording format, so neither round depends on a command Claude
  cannot start:
  - Freeze each round's initial review inventory before its lenses run: changed surfaces and the
    behavior, test, public-contract, and factual-claim invariants they owe. Every round records which
    entries it covered. Only after that round finishes its full pass may a narrow fix-up review the
    `range-diff` between its previous and current base-to-head patch series and affected entries.
    Record both base and head SHAs and verify that both previous objects remain available. The
    independent round retains its detached reviewed worktree through Ready. Restart the full
    inventory when the fix expands scope or changes a contract beyond the finding.
  - **`/code-review` and its alias `/review` are user-invocable only.** Both are marked
    `disable-model-invocation`, which is the documented design and not a local setting: they
    cannot be scheduled either, and a scheduled task naming one reads it as plain text. Ask the
    user to run `/code-review` when the built-in's second opinion is wanted; never wait for it in
    place of the skills. (Before Claude Code v2.1.223 `/review` was a separate command that ran a
    single-pass, read-only review of a GitHub pull request, and this rule described it as one
    Claude could start — hence the correction.)
  - The lenses stay *distinct* — correctness and concurrency, public API and simplification, test
    quality and flakiness — because one pass asked for "a review" returns much less than three
    asked for different things. Run them as parallel subagents where the session permits the Agent
    tool and sequentially where it does not, say which was done, and verify each finding against
    the code before acting on it
- **Then run a second round with different lenses, then a third round in which a
  second model reviews the pushed commit without the description as its frame (`docs/adr/0130`), and
  only then is the PR ready** —
  `.agents/skills/self-review-round-two/`, which is where its procedure lives (ADR-0060 carries
  the measurement that pinned this). The rounds answer different questions:
  round one asks whether the code does what the description says, **round two asks whether the
  description is true**, with lenses pointed outward rather than at the diff — the user meeting
  the error, the operator reading the dashboard, the blast radius of a move, an adversary trying
  to defeat the invariant. Three rules the rounds share: **converging agents are one source**
  (verify against the *pinned* dependency version); **a deferred measurement is a claim** round
  two must pay; and **re-run the mutation batch after acting on a review**, not only before. The
  cost is real, so the full second round is for changes whose description makes claims about
  framework behaviour, deployment, or "this is the only way" — not for a typo fix.
- **`git commit` is the first line of every mutation batch** — before the first mutant, with no
  exceptions for "it's only one command" or "it's only comments": an inline `git checkout --`
  restore has destroyed uncommitted work on seven occasions, and prose-only edits make the loss
  invisible because every test and checker stays green after the revert. And a mutant that fails
  to compile, fails spotless, or runs zero tests is **not** a kill — run batches with the format
  checks skipped, verify each mutation actually landed (a substitution whose pattern missed
  exits 0), and require a *named* failing test in the output before recording a kill.
- **A finding outside the issue being worked is routed by the user, not by the note written
  about it — and `gh issue create` is never how that routing happens** (ADR-0061 carries the
  four constraints with their incidents). Three outcomes, not two: folded into the current
  change, filed as an issue, or **dropped** — and file only what the user has said is not being
  folded in. Verify a finding before routing it, route every finding, never reopen a decision
  the user has already given, never batch-file at the end of a review. A deferral left in a PR
  comment or an agent-guidance "known gap" line is the silent deferral wearing a disguise; a filed
  issue states the **grounded** reason the work is not being done now — never "not planned" or
  "out of scope" — and carries the better approach or a measure-first step where one exists.
- Pin GitHub Actions to commit SHAs with `just pin-actions` whenever a workflow is added or an
  action version changes. `pinact.yaml` is a safety net, not the mechanism: a pull request from
  this repository that leaves a reference unpinned gets a `chore(pinact): pin GitHub Actions`
  commit pushed to its branch by the App (ADR-0121), which then has to be **pulled before the
  next local commit** — `$push-pr-branch`'s force-push discards a branch commit the worktree
  never saw. A fork pull request gets a red check instead, and pins by hand
- Commit messages, PR titles/descriptions, code comments, javadoc and issues are written in
  English
- **An issue normally carries three things: a milestone, a `priority:` label, and a `module:` or
  `area:` label** (ADR-0062 carries the taxonomy). Milestones are releases, `v0.3.0` through
  `v1.0.0` (going public); read each milestone's description for its theme rather than guessing
  from the number. Priority is ordered by *what breaks*, not by urgency — `P0` a shipped path
  breaking silently, down to `P3` future or externally blocked — and is orthogonal to the
  milestone where one applies. Three kinds of issue carry no milestone. An issue
  that cannot be completed until another project changes or publishes a release retains its
  `module:` or `area:` label, carries `priority:P3` and `status:blocked-upstream`, but has no
  milestone; remove the status and assign a release milestone before implementation starts once
  upstream clears. An issue whose remaining work requires a contract, paid environment, or
  representative workload the maintainer cannot access retains its ownership labels, carries
  `priority:P3` and `help wanted`, but has no milestone when an external contributor must supply
  that access or evidence. `help wanted` alone does not qualify: name the unavailable capability
  and what the contributor must provide, then assign a release milestone once the environment
  and contributor support are available. A feature or improvement the owner accepted without
  choosing its release retains its `priority:` and `module:` or `area:` labels and carries
  `status:backlog`; assign a release milestone and remove the status before implementation
  starts. A temporary external service failure or a resource the maintainer can provision does
  not qualify for the two external exceptions, and an issue whose release is chosen takes that
  milestone rather than `status:backlog`.
  GitHub sub-issues only where a parent genuinely decomposes; a *cluster* sharing one root cause
  is recorded as a comment on the one to work instead, so each keeps its own closure record
- PRs close their issue with `Closes #N`, written **unformatted** — a closing keyword inside a
  code span is not parsed, the issue silently survives the merge, and nothing reports it. The
  inverse also bites: GitHub parses a closing keyword out of ordinary prose, so a body sentence
  like "the follow-up PR, which will close #361" closes the issue on merge (PR #389 did exactly
  that). Name an issue a PR must *not* close without a closing verb directly before `#N`. Check
  `closingIssuesReferences` rather than by eye (`gh api graphql -f
  query='{repository(owner:"flink-gcp",name:"flink-connector-gcp"){pullRequest(number:N)
  {closingIssuesReferences(first:5){nodes{number}}}}}'`)

## Infrastructure (OpenTofu and Kubernetes)

Tier-3 Kubernetes manifests live in `kubernetes/`; read its README and ADR-0165 before changing
the CUE hierarchy or the OpenTofu/CUE ownership split, and ADR-0204 before changing how a trial
runs or is judged: every scenario runs its fault sequence, and the analyzer reports an archived
ADR-0165 single-fault run whose trial names a single-fault kind (for BigQuery, a single-fault
fault or none) as `single-fault-trial`, without a verdict, rather than judging it by rules the
rig no longer holds; any other trial, such as the kind-less first Cloud Tasks run's, is
reported as malformed. A connector's Tier-3 files go where the README's
"Layout per connector" section puts them; beyond them a change for one connector edits only its
own entries in the shared files that name every connector, and code two scenarios share goes to
the shared layers rather than into one connector's directory for another to import. Before changing the
smoke application, its image or workload identity, also read `kubernetes/apps/smoke/README.md`.
Use `just tier3-smoke-verify` for its opt-in Maven build and local recovery tests. A Tier-3 job
module's main sources are held by both Flink API tier checkers like a connector's: every
top-level type carries a tier annotation, and an unstable Flink import needs its entry in
`scripts/config/flink-api-tiers.toml`, classified at the root pom's `flink.version`.
`just tier3-check` validates the static layer, and
`just tier3-schemas check` verifies generated CRD packages against the checksum-pinned chart. These commands do not contact a cluster,
but can download the pinned schema module, Python dependencies and chart from public registries.
The parameterized lifecycle delivery uses `flink-tier3 render` to supply package-source JSON;
see `kubernetes/lifecycle/README.md` for the complete offline command. Read a scenario's runbook,
`kubernetes/apps/<connector>/README.md`, before changing its resources, oracles, fault kinds,
sizes or timings; the Firestore seed and pace are sized against the service's
one-hour read-time bound.
`just tier3-analyze <dir>` analyzes a downloaded evidence directory
offline; it never contacts a cluster or a bucket.
The separate `just tier3-auth`, `just tier3-access` and `just tier3-bootstrap` commands send
Kubernetes requests only to the existing Tier-3 DNS endpoint using an explicitly supplied
dedicated kubeconfig; GKE API discovery verifies that endpoint.
Read `opentofu/tier3-bootstrap/README.md` before changing bootstrap: an administrator establishes
initial CI permissions, then its tfaction-marked root imports the prerequisites and follows PR
plan / saved-plan apply after merge. OpenTofu checks run inside the plan job after initialization.
Only the main-push apply identity receives bootstrap writes; paid lifecycle admission remains separate.
Keep them outside the offline `just lint` recipe. The schema generator and bootstrap helper belong to the `flink-tier3` uv workspace member;
its dependencies and the root test environment share `uv.lock`.
The separate `opentofu/tier3-operator` root uses the same authenticated helper with `--root operator`.
Run it through `uv run --locked --package flink-tier3 --no-dev flink-tier3 bootstrap`;
its tests live in `tools/tier3/tests/` and run through `just test-scripts`.
Read its README before changing the idle Helm release: verify and apply bootstrap CRDs before
advancing its independent chart pin, retain zero replicas and quotas, and review the rendered
chart artifact alongside the OpenTofu plan. Its post-apply job verifies the release and an empty
refreshed plan. Image publication and workload admission remain separate.

Migrated to ADR (`docs/adr/0063`, which carries the design, the incidents and the service-agent
facts); the rules a session needs:

- `opentofu/flink-gcp` is the single root module for the project's **persistent** GCP resources
  (#5). Fine-grained test resources are created by the tests themselves and never belong here;
  a new connector's API and E2E grants are added in the PR that first needs them, not in advance.
  An identity a gated test impersonates is the exception: it lands in its own PR first, because
  only the merge applies it, and the dependent gated test runs only after that apply succeeded
- CI is **tfaction v2**: pull requests touching a tfaction-marked root get a plan comment, the merge
  applies that reviewed plan file from GitHub Artifacts. The standing exception to the
  just-recipe rule; direct local commands are documented in `opentofu/README.md`.
  **The apply workflow must set
  `TFACTION_IS_APPLY: "true"`** — without it, setup silently falls back to the read-only plan
  account, so on any tofu-CI 403 **read the auth step's log first**. **A failed apply is
  recovered by a follow-up pull request**, never by re-running the apply job (the failure makes
  the saved plan stale) — and assume nothing from the failed apply exists until measured.
  tfaction now opens that pull request itself as a draft (ADR-0121); review its plan against the
  apply error and merge it, or close it if the plan reports no change. **Before writing a
  recovery for a service-side error, follow the cause-first checklist in `opentofu/README.md`**:
  read the operation's full error detail and the resource's audit-log history, and state which
  condition of the failed attempt a retry changes; a second follow-up for the same resource
  means stop retrying (#1658, #1661)
- **A pull request touching `opentofu/**` may come back with a `tofu fmt` or tflint fix commit**
  from the App and a red plan job — the fix is pushed, the step then fails, and the push starts
  the next run. Pull before committing again, and expect **two** rounds when tflint and `fmt`
  both have work, because tflint throws before `fmt` runs. A tflint finding `--fix` cannot fix is
  the case with no commit to read: red plan job, and because the plan step never runs, **no plan
  comment either** — reproduce it with `mise x tflint -- tflint --chdir <root> --call-module-type=all`.
  trivy is
  off by measurement, not oversight; `opentofu/README.md`'s decisions table carries the current
  findings and their cost
- **No service account keys, ever.** All CI credentials are short-lived WIF tokens, with
  per-account bindings restricting what each workflow identity can do; plan runs read-only.
  Local runs authenticate via `GOOGLE_APPLICATION_CREDENTIALS` from the uncommitted `.env` —
  the google provider does not read `CLOUDSDK_CONFIG` (only the gcloud CLI does)
- The tofu version is pinned twice on purpose: `mise.toml` (what installs) and
  `versions.tf` `required_version` (what refuses to run on a skew) — a bump edits both

## Version policy

- Versions are `MAJOR.MINOR.PATCH`, but an incompatible public API change may ship in a minor
  release under ADR-0199 (below) rather than only in a major one. Early milestones closed
  without artifacts and without tags; the first tag and the first Maven Central version are both
  `1.0.0` (issue #29), and the working
  tree precedes the next release as `<next>-SNAPSHOT`. The published docs name the latest
  *released* version, not the tree's. Cutting a release updates the quickstart coordinates,
  the status blockquotes (README and the site front page), and the `ADD JAR` jar names in the
  three tagged `.sql` sources of the source-backed SQL snippets, together with the two plan
  expectations in `DocumentationSqlPlanTest` that quote those jar names. That class's
  `releaseDocSurfacesNameOneReleasedVersion` holds all of those surfaces to one version, so a
  partial bump fails. A release that first publishes a module also removes that module's
  "not released yet" markers (the README modules table, the site front page's connector table, the
  quickstart index, and the module's quickstart, DataStream and Table API pages) and adds it to the quickstart's list of artifact ids; no test holds those. The
  bump merges before the tag, because the tag freezes those surfaces
  on that release's documentation line (ADR-0159). A follow-up PR then bumps the working tree to the next
  `-SNAPSHOT`
- **Releases publish after both Central Portal deployments validate** (ADR-0147, issues #724, #1185):
  `just stage-release <version>` — which `.github/workflows/release.yaml` runs once per
  version line on a `vX.Y.Z` tag push, with `workflow_dispatch` as the dry run (bare `X.Y.Z`
  input, both lines per dispatch; `mode: validate` uploads, validates and drops) —
  re-versions the reactor with `versions:set` and deploys with `-Drelease`: the
  connector parent's `release` profile (GPG sign, javadoc jar) plus this project's
  `central-release` (sources jar, SQL javadoc stubs, compiler re-pin back to target 17,
  `central-publishing-maven-plugin` with `autoPublish=false`). The upload stops at *validated*;
  the workflow publishes only after both lines validate and both artifact collections succeed,
  and creates a public GitHub Release only after both deployments are PUBLISHED.
  `just central-portal` captures upload IDs immediately and provides status, publish and drop
  operations with the existing token pair. A failed build or validation publishes neither line.
  Staging, publication and the GitHub Release are separate jobs (#1980): after a Publish request
  the recovery is "Re-run failed jobs" on the failed run, never "Re-run all jobs", and ADR-0147
  records why. Each job's `timeout-minutes` covers the waits it runs, as
  `test_release_workflow.py` holds: `stage` two plugin validations, `publish-central`
  `central-portal.py`'s 3-hour `WAIT_TIMEOUT`, `github-release` `release-assets.py`'s
  `FETCH_WAIT`; change a wait and its limit together.
  The two publications and GitHub Release are separate operations, with no rollback; ADR-0147
  records recovery commands. Every release stages two version
  lines: bare `X.Y.Z` built for the 2.x range (ADR-0053's one artifact) and `X.Y.Z-1.20` built
  for the 1.x LTS — the recipe adds `-Dflink.compat=flink1` itself, requires the matching
  `-Dflink.version=1.20.<patch>`, and refuses a mislabelled pairing in either direction. The
  published set per line is 14 artifacts — the parent POM, base, six connectors, six SQL
  uber-jars; `flink-connector-gcp-test-utils`
  skips itself in its own POM (test-scope-only consumption; putting its API under the compatibility promise buys users
  nothing), and the signing key is a dedicated project release key read from
  `MAVEN_GPG_KEY`/`MAVEN_GPG_PASSPHRASE` (the bc signer; the parent's gpg-plugin 1.4 pin is
  overridden to 3.x). The release build passes `-DskipTests`, because
  the staged commit already passed every CI lane
- **The release credentials are secrets of the `release` environment** (ADR-0147, issue #1971):
  `MAVEN_GPG_KEY`, `MAVEN_GPG_PASSPHRASE`, `CENTRAL_TOKEN_USERNAME` and `CENTRAL_TOKEN_PASSWORD`
  exist only there, not as repository secrets, and every `release.yaml` job that reads one names
  the environment (`test_release_workflow.py` holds this). Its deployment policy admits only
  `main` and `v*` tags; do not add required reviewers. A tag ruleset on `refs/tags/v*`
  restricts creation, update and deletion to the repository admin role. Both are repository
  settings, not source: a new release secret goes into the environment
  (`gh secret set <name> --env release`), never the repository store
- **Every tag is preceded by a bundle rehearsal** (issue #1818): dispatch `release.yaml` with the
  bare version and the default `mode: rehearse`, from `main` on the commit to be tagged (the
  environment gate refuses any other branch). It runs
  `just rehearse-release` (`scripts/rehearse-release.py`), which stages both lines with
  `-DskipUpload=true`, so it uploads nothing and costs no Central usage. It then fails the run if a
  bundle directory lacks its `<artifactId>-<version>.pom`, carries a local-repository file
  (#1812), sits at the other line's version, or holds an unsigned file. The run summary reports
  each line's files and uncompressed bytes in decimal MB, as the Portal's Usage Center counts
  them. The numbers are information, not a gate: when the total, plus anything already
  published that calendar month, approaches the namespace's monthly limit, ask Sonatype to
  raise it before the tag. A local rehearsal
  (`just rehearse-release <version> --unsigned -Dmaven.repo.local=<copy>`) checks the
  structure but counts no signatures; the script's docstring lists its other traps
- **Every tag is preceded by E2E on the release candidate** (issue #2415): dispatch `e2e.yaml` on
  `main` once the last change to code has merged; the run bills the real-GCP test projects. It
  builds the 2.x line at the pinned floor only, so the 1.20 line's evidence remains the weekly
  `lts` row. The docs coordinate bump that merges just before the tag changes only documentation
  surfaces and their plan test, which E2E does not run, so a run on the bump's parent covers what
  E2E exercises in the tagged commit. A failed gate holds the tag. It is released by showing the
  failure to be a flake, which a passing re-run does not show: v1.5.0's Spanner gate failed once,
  passed on its second attempt, and was the regression #2404. A regression holds the tag until its
  fix has merged and E2E passes on the new candidate
- **The release notes are the GitHub Release's body** (issue #2415): `release.yaml` publishes the
  Release with generated notes, and the curated notes, drafted and corrected on the release
  tracker, replace that body once it is published. The summary paragraph names the additions and
  what changes for an ordinary job. Every behaviour change and fix names the conditions the
  problem needed on the previous release (a non-default setting, a failure shape, a deployment, a
  source parallelism) before what it did, and a fix that needed such conditions is not headlined
  as a general one
- **The post-publish check reads files, not listings** (issue #2415): repo1's version directory
  listings can answer 404 for a while after Central publishes although every file serves, so the
  check requests each expected file of both lines (the parent pom, and every other published
  module's pom, jar, sources and javadoc jars, each file with its `.asc` and four checksums) and
  compares each line's file count and byte total with the rehearsal's summary. The Central
  artifact pages must link the repository root, and when the docs site keeps the release's minor
  line (ADR-0159), its `versions.json` must name that line's newest published patch, which is
  served at the minor path, such as `1.5/`
- **Public API compatibility follows the Google Cloud libraries** (ADR-0199, issue #2068, which
  superseded ADR-0124's major-only freeze): a `@Public` or `@PublicEvolving` type may change
  incompatibly at a minor release, never at a patch, and the release notes name every such change.
  A `@Public` type changes only when a dependency or service forces it or it no longer does what it
  says; a patch release takes no `libraries-bom` update that changes a public signature.
  No build check holds this, and japicmp is not run for it, not even by hand (issue #2415). The
  release candidate reads what changed since the previous tag with one question: can code, a job,
  a configuration or a dashboard that worked on the previous release stop compiling, restoring,
  planning or reporting? Its starting points are the published modules' main sources
  (`git diff --name-status v<previous>..<candidate> -- 'flink-*/src/main/*.java'
  ':!flink-connector-gcp-test-utils'`), read for every type that is not `@Internal` and, among
  the `@Internal` ones, for supertypes of public types, state serializers, metric registrations
  and option parsers; the POMs, since a `libraries-bom` update or a shade relocation can change
  the types a public signature names (ADR-0199); and the `docs/content` reference tables. They are
  where to look, not a proof that nothing else changed. Between 1.4.0 and 1.5.0, 231 main sources
  changed, 28 of them in types that are not `@Internal`. The release tracker's checklist carries
  the entry, and the notes state the result without naming a tool.
  Remove API that does nothing or can no longer be supported
  rather than deprecating it. The tiers remain user guidance, held present by
  `just check-declared-api-tiers`
- **Which tier a surface gets is a rule, not taste** (ADR-0141, issue #783): a new or
  re-examined surface's tier is decided by ADR-0141's clauses — what can reshape its inputs or
  outputs within 1.x — at introduction time, in the adopting ADR. A vendor
  `@BetaApi`/`@InternalApi` called only internally never sets the tier; it is recorded in
  ADR-0141's inventory and the module reference instead. The current per-surface outcomes and
  the closure stops are ADR-0124's revision
- **`flink-connector-gcp-docs-validation` is never published.** It remains outside the ordinary
  module list behind the `docs-snippets` profile and configures its module-local deploy plugin to
  skip deployment; it is build-time documentation validation, not one of the connector artifacts
  released to Maven Central
- `main` supports **the current and previous Flink minor** — today **2.3 and 2.4**, with
  `flink.version` pinned to the floor (`2.3.1`) — and **one artifact covers the range**, a
  claim the weekly `binary_compat` job measures rather than assumes (ADR-0053, which also
  carries the matrix design and the per-minor-artifact fallback). A new Flink minor moves both
  ends **deliberately**, never via a dependabot minor bump (an `ignore` rule suppresses those;
  patch bumps still arrive): `scripts/check-flink-release.sh` announces the release and prints
  the edit list in its failure output — do not hand-maintain that list anywhere else — and the
  new range is not claimed until `just binary-compat <new ceiling>` has been re-run
- **Flink 1.20 (1.x LTS) is supported from this same source, at source level** (ADR-0054): the
  `flink.compat` property selects the compat source root
  (`src/main/java-flink1`/`java-flink2`), `just verify-flink 1.20.x` selects it locally, the
  weekly `lts` row verifies it, and no cross-major binary claim is made — the one-artifact
  claim spans the 2.x range only. A 1.20 patch bump is a hand edit to `FLINK_LTS` in
  `weekly.yaml` (dependabot does not see workflow env), announced by the weekly
  `scripts/check-flink-release.sh` run, whose failure output is the edit and verification list
  (ADR-0054); `release.yaml` and
  `check-flink-api-tiers` read it from there, so the audit re-tiers the imports at the new
  patch in the same PR. **A cross-major API difference goes in
  the roots** — every connector's `CrossVersionSink`, base's package-private `CrossVersionSink`
  and `CrossVersionSource` for its Table lineage adapters (#1635), and
  BigQuery's `CrossVersionCheckpointId` (#404), which is what keeps a Flink method
  `@Deprecated(forRemoval = true)` on the moving major out of shared source. Two things
  `CrossVersionCheckpointId` shows that `CrossVersionSink` did not: a compat file need not be compile-only, and need
  not sit at a module's `sink` root. Switching `flink.compat` between local runs needs a
  `clean` for each such class, not just for `CrossVersionSink` — an incremental build reuses
  the other major's `.class`, and a *restored* source then reads green over stale bytecode.
  ADR-0160 also places the test-utils lineage listener in `src/main/java-flink2` and its
  consumer graph/planner tests in `src/test/java-flink2`; neither compiles for 1.20
- The version matrix lives in `weekly.yaml`, not `verify.yaml` — per-PR CI stays single-version
  for latency. Rows carry a **role** (`floor` / `ceiling` / `next` / `lts`) resolved from the
  `FLINK_*` envs at the top of the file, and every matrix job checks out `github.sha`; the
  whys, including why the `floor` row passes no `-Dflink.version`, are in ADR-0053
- A weekly row runs its reactor with `-fae` and plans the documentation examples only in a
  separate `!cancelled()` step (`just check-doc-snippets`), so one red module cannot hide the
  modules that do not depend on it, and the docs-validation module, which depends on every
  connector, is still planned (#1502). Keep both when editing the row
- **The test frameworks follow Flink across a major.** The root POM imports `junit-bom` and
  `testcontainers-bom` in `dependencyManagement`, so those imports set the version of artifacts
  **Flink's own test utilities declare** — `flink-test-utils-junit` 2.3.1 declares
  `junit-vintage-engine` 5.11.4 and `testcontainers` 1.21.4 at explicit versions, and
  `dependency:tree` on `flink-connector-gcp-base` resolves the vintage engine at *our* 5.13.3
  rather than Flink's 5.11.4. Running ahead *inside* a major, as that shows, is fine and is what
  happens today; crossing one moves Flink's declared test dependencies to a major Flink does not
  build against. Measured 2026-08-17: `flink-parent` 2.2.1 pins junit5 5.11.4 (1.20.4 pins
  5.10.1) and testcontainers 1.21.4, against this repository's 5.13.3 and 1.21.4. Both majors are
  deferred as `version-update:semver-major` `ignore` rules plus a tracking issue (#906 JUnit,
  #905 testcontainers), **not as a dependabot PR left open** — a deferral has to name the check
  that ends it, here whether `flink-parent` for the floor has moved to the next major, and the
  moment to run that check is when the supported Flink range moves. The rule covers assertj too —
  `flink-test-utils` declares it as well — but only those two carry `ignore` rules, because only
  their next major has a final release: assertj's 4.x is still at `4.0.0-M1` and 4.0.0 itself is
  not on Central
- **The Jackson set is managed by the root POM's `jackson-bom` import, first among the imports**
  so it wins over any BOM that later starts managing Jackson; a module that needs a Jackson
  artifact names it without a version. The version pairs with Avro's pin (next bullet); ADR-0150
  has the history
- **A version pinned to match another project's pin carries an `ignore` rule for every update type**,
  because the only thing that should move it is the pin it follows. Five of them: `zstd-jni` and
  `jackson-bom` follow what `avro-parent ${avro.version}` pins (reason on each property in the
  root POM),
  `commons-collections4` and `hadoop-shaded-guava` follow what `hadoop-project ${hadoop.version}` pins,
  so that BigQuery's hand-assembled Parquet test classpath resolves what a deployment adding
  `hadoop-common` resolves rather than something only this build has tested (#940; the reason sits
  beside the two dependencies), and `opentelemetry-bom` follows the OpenTelemetry the clients of
  `libraries-bom` resolve, because the import forces it onto them (#1946, ADR-0186). `avro.version` and `hadoop.version` themselves stay open — bumping one
  is exactly what should arrive, and #916 records what a `hadoop.version` bump costs
- Google Cloud library versions come only from `libraries-bom`; never pin individual
  google-cloud artifact versions
- **`libraries-bom` is adopted on `main` as it ships** (#1836, ADR-0191; replaces #1555's
  release-candidate bump). `renovate.yaml`'s weekly `libraries-bom` job proposes each new BOM as a
  draft pull request on `renovate-bom/libraries-bom` and regenerates the shaded modules' NOTICE
  files on that branch; Dependabot ignores the BOM. Review and merge that pull request rather than
  bumping the property by hand. A minor release's candidate still starts by **confirming** that
  `main` carries the newest BOM on Maven Central — dispatch the job if one is pending — and the
  release notes name the adopted version. The rest of what a BOM bump owes stays with the
  reviewer, and the update pull request's body is the list: keep it in the `libraries-bom` package
  rule's `prBodyTemplate` in `.github/renovate.json5`, not here. Keep that file's Maven manager
  scoped to `libraries-bom`; each Renovate job sets its own `enabledManagers` and `branchPrefix`
  (ADR-0191 records why the prefixes must not share a start)

## CI architecture

Migrated to ADRs (`docs/adr/0057`–`0059`); the rules a session needs:

- **A multi-step sequence is named once, in the `justfile`, and CI calls that recipe** (#111;
  ADR-0057). CI helpers live in `scripts/` as files — rat-headed, shellchecked, runnable by
  hand, which is the first move on any red CI job that has a recipe — while `tools/` holds
  build tool *configuration* and the Tier-3 package, and nothing lints inside an ordinary recipe
  body
- **Where a tool's version lives decides how CI installs it** (ADR-0057): pin in `mise.toml`
  and install with `jdx/mise-action` + `install_args` naming the job's subset when a version
  skew could fail an unchanged pull request; otherwise `taiki-e/install-action` unversioned —
  that is `just`, whose 1.x guarantee covers **stable features only**, so nothing CI runs may
  depend on an `--unstable` one. `jdx/mise-action` beside `setup-java` needs
  `add_shims_to_path: false` — a default to disarm, not a combination to forbid — and better
  still, arrange not to need it: a tool the Java build depends on comes from Maven where it can
  (protoc does, which is why #132 touched no CI)
- **`verify.yaml` selects what a pull request builds instead of filtering whether it runs**
  (#243; ADR-0058 carries the whole design): a required check that never reports blocks a pull
  request forever, so a `changes` job derives the Maven `-pl` subset via
  `scripts/ci-maven-args.py` instead, a root-only change (`docs/**`, `scripts/**`,
  CONTRIBUTING.md, the root uv
  project — minus the two licence-pin files ADR-0058 deliberately keeps out of the class)
  builds `-pl .` alone, and a real `paths-ignore` survives on the **push** trigger only. `lint.yaml` is where linters Maven does not run live, a workflow of its own purely for
  latency; a push-side paths filter must list **every input to a lint, not just the linted
  files** (`mise.toml` pins the linters, so it is on every such list)
- **`ci.yaml` is the pull-request orchestrator, and branch protection requires exactly its one
  gate, `CI passed`** (#250; ADR-0059): the children run as reusable workflows, the gate
  `needs` them all and derives its verdict through `scripts/ci-gate.py` (children with a
  legitimately skippable job carry an internal verdict job with `SKIPPED_OK`), so a job or
  workflow enrolls in `ci.yaml` or its child alone and touches no repository setting — except a
  rename of `CI passed` itself, which must update branch protection in the same change. Two
  things about `ci.yaml` do reach outside it, both because the tofu plan runs as one of its jobs
  and the plan artifact therefore belongs to *its* run (#444; ADR-0063): its **file name** is
  what `tfaction-root.yaml`'s `plan_workflow_name` must hold, and its **trigger list** must stay
  `pull_request`-only, since tfaction takes the newest run on the head branch with no event
  filter. When a fresh PR shows "no checks reported", run `gh pr view <n> --json mergeable`
  **first**: a `CONFLICTING` pull request triggers zero `pull_request` runs at all
- **CI Maven runs read Google's mirror of Central first** (#1887): `.github/maven/settings.xml`
  adds it as a repository ahead of Central, so an artifact it has not synced still resolves, and
  every Maven workflow but `release.yaml` (whose Central Portal credentials live in the
  `~/.m2/settings.xml` that `scripts/write-central-settings.sh` writes, which `--settings` would
  replace) passes it through `MAVEN_ARGS`, with `MVNW_REPOURL` for the wrapper's own download. A
  new Maven workflow sets both. **A Maven cache restore lists exactly the saved entry's `path:`
  lines, negation included**: the cache's version derives from them, and the Tier-3 lanes missed
  every restore until #1888. The settings file is part of the key, and before a new entry is saved
  the saving lane runs `just ci-maven-cache-warmup`, which packages the whole reactor and every
  `tier3-*` profile without tests, so the entry holds every lane's dependencies
- **`pinact.yaml` is deliberately not enrolled in that gate** (ADR-0121), for the reason
  ADR-0058 already gives: it is paths-filtered, and a required check that never reports blocks a
  pull request forever. It reports as its own non-required check

## Licensing and provenance

- **One copyright holder, `The flink-gcp authors`, written in four independent places.** A change
  to it has to move all four. Source-file headers of every type, pinned by
  `check-license-headers.py` against `PROJECT_HOLDER`. The root POM's `<organization>`, which
  maven-remote-resources
  interpolates into the `META-INF/NOTICE`, the `META-INF/DEPENDENCIES` and the
  `Implementation-Vendor` / `Specification-Vendor` manifest entries of every module jar, and which
  maven-javadoc's default `bottom` renders into the published API reference. The shade transformer's
  `organizationName`, which the six SQL uber-jars aggregate and `AbstractSqlConnectorPackagingITCase`
  pins. And the thirteen NOTICE files, which `check-notice.py` holds only against each other — it
  compares a `NOTICE.template` with its generated `META-INF/NOTICE` and never with the POM. So the
  headers and the uber-jars are guarded while `<organization>` and the NOTICE prose are not: those
  two can drift alone, and only reading a built jar would show it
- **Third-party holders on adapted files may not be rewritten.** Nine Pub/Sub sources keep
  `Copyright 2023 Google LLC`; each is recorded in its module README's provenance section, and
  `PRESERVED_HOLDERS` in the checker is what stops an unattributed third-party header passing as an
  ordinary one. Add to that list only alongside the README record. A notice is *retired* only when
  its file has stopped carrying upstream expression, measured against upstream and never inferred
  from how much has changed, and where the audit leaves room for judgement the notice stays;
  `docs/adr/0123` records that audit, the four files it retired and why
  the rest keep theirs
- **The documentation site carries notices for the theme files it publishes.** The shared design
  module decides which Hugo Book files are published and renders their notices through
  `{{% theme-notices %}}` on `docs/content/docs/licenses.md`; enabling an excluded Hugo Book
  feature or moving Hugo Book is a flink-gcp-dev-tools change under its ADR-0002, followed by a
  module pin update here. A change that publishes another third-party file from this site's own
  sources adds its notice to that page; ADR-0164 records the notice scope
- Files written for this project carry the plain Apache-2.0 header. Files copied from Apache
  projects keep their ASF header.
  Apache RAT enforces the approved licence families over the whole tree (configuration overridden
  in the root POM; new unheaderable file types need a RAT exclude there), but its matcher identifies
  a family from one distinctive line and therefore cannot prove that the surrounding notice is
  complete. `just check-license-headers` closes that gap for Java by requiring the full
  copyright-bearing or ASF form before Maven runs, and closes it for every other file type more
  narrowly, by requiring the copyright *holder* to be a recorded one. Still not checked for
  non-Java files: the rest of the notice, and which of the two headers a given file carries. A
  third header would need a deliberate checker and RAT change
- When adapting Apache-2.0 code from other projects (Beam, Dataproc connector,
  google/flink-connector-gcp, java-bigquerystorage, apache/flink-connector-gcp-pubsub):
  record the provenance in the module README and the repository `NOTICE`, and keep original
  headers where applicable. Keep each module README's "no code copied" claim accurate
- **This project is Apache-2.0 with no usage restrictions, and its dependencies must be too.**
  A library under a restrictive licence — the GPL family, or the newer source-available and
  non-commercial ones (SSPL, BUSL, Commons Clause, …) — is normally rejected outright rather than
  recorded in a NOTICE; adoption of one would be a project discussion, not a licensing entry.
  `scripts/check-notice.py` enforces this for the shaded modules (decided with the user on #138),
  with **no exemption list** — a dual licence offering a permissive arm is not an exception, since
  taking that arm elects it on this project's behalf and has to be stated in the NOTICE. The one
  such artifact the bundles carried, `javax.annotation-api`, was measured to be referenced by
  nothing and excluded rather than elected (#352; ADR-0015). Note what the gate does and does not
  catch: it matches the *resolved licence name*, so the same artifact arriving under a plain
  `CDDL 1.0` spelling would pass it and be caught only structurally, by having no template
  paragraph
- Never open or reference the private in-house implementation this project supersedes; design
  references must be public OSS or official documentation only

## Package layout convention (all connector modules)

Under `io.github.flink.gcp.connector.<product>` — migrated to ADR (`docs/adr/0055`, partially
superseded by `docs/adr/0140`; the unchanged package decisions remain in force). The rules:

- Public API lives at a package's root, implementation in subpackages beneath it; test sources
  mirror the main-tree packages — the one exception being a helper that must declare a vendor's
  package to reach it (`docs/adr/0067`, and read it before adding another). The `sink`
  root holds public sink API plus the `@Internal`
  types shared by every write method, and a new top-level class there needs a reason to be
  public API. The standing exceptions beside the facade: a single-family module's `@Internal`
  `Sink` class, and the `CrossVersionSink` seam in the per-major source roots (ADR-0054)
- `sink.<writepath>` is one subpackage per write-path **family** (internal stages as `.writer`,
  `.committer`, … per the FileSink precedent), and **one family, with no second one in
  prospect, means no layer** (#119) — the module goes straight to `sink` + `sink.writer`. The
  rule is a test, not a count. When a second family arrives, both runtimes take a family layer;
  the existing runtime's move may land separately to avoid racing functional changes.
  Bigtable's writer stages now live in `sink.mutaterows.writer` and `sink.singlerow.writer`;
  that move preserves the existing entry-point layout (ADR-0148)
- A family layer is spelled the way Google spells it in code, with no `api` suffix (#121), and
  an SPI's real implementation is named after **the SDK resource its `close()` releases**
- Serializer input formats are subpackages of the SPI (`sink.serializer.<format>`, #125) and
  must not import each other — cross-format javadoc references are fully-qualified `{@link}`s
- A connector's failure type sits at the `sink` root — a one-class `sink.failure` fails the
  layer test (BigQuery's `sink.failure` is the grandfathered exception, kept for churn cost)
- The **module root** holds what belongs to the connector as a whole rather than to one
  direction: the `@Internal` `<Product>MetricNames` inventory every connector carries (#280),
  Pub/Sub's `@Internal` `PubSubShutdownResidue`, and Bigtable's `@Public`
  `TableDestination`

## Emulators are conveniences, not authorities

Emulator image updates are proposed monthly by `.github/workflows/renovate.yaml` using
`.github/renovate.json5` (ADR-0151). Keep its regex manager scoped to the test-utils image
declarations; its Maven manager proposes only `libraries-bom` (Version policy), and Dependabot owns
the other dependency managers. An image update still owes the deviation measurements named in its
pull request, followed by human review and merge.

An emulator is a convenience for fast feedback, never evidence about the service's behaviour.
Where the two disagree, the real service decides, and the emulator gets a documented workaround
naming the deviation. A mapping or behaviour decision may not be settled on emulator evidence
alone (#156). The record behind the rule: the goccy/bigquery-emulator divergence table — including
the one that nearly cost a correct mapping — is on #156, and the Pub/Sub emulator's blind spots
(ordered dispatch, ordered seek, dead-letter forwarding, IAM, and every create-option knob it
stores but ignores) are why the #82 real-GCP gated suite is the only coverage of those behaviours.

## Design decisions (do not silently revisit)

Per-connector design decisions live in module-scoped `AGENTS.md` files and their detailed
references, which load or are routed when an agent touches that module. **Read both before changing a module's behavior or
public API — and before answering a design question about it**, which is the case the on-demand
load does not cover: a session that never opens a file in the module never sees its decisions, and
reasoning about a module without them is how a settled decision gets re-argued. The topics below
are the trigger; they are not a summary, and none of them is safe to answer from:

- `.agents/references/modules/flink-connector-gcp-bigquery.md` — facade and serializer SPI, error handling (#13),
  FILE_LOADS (#14), its streaming form (#69) and its live-table reconciliation (#142),
  STORAGE_API_EXACTLY_ONCE (#30), per-write-method
  option scoping, the opt-in commit order per table (#1621), JSON columns (#49/#50), geography
  columns (#126), Avro and JSON serializers (#66),
  column modes (#124/#145), protobuf well-known types (#147), default-stream tuning knobs
  and the connection-pool guard (#54), Table API/SQL (#57, split into #287–#290) and its shaded
  uber-jar (#290), deferred `location()` (#10). Migrated to ADRs (`docs/adr/0016`–`0035`, `0192`)
- `.agents/references/modules/flink-connector-gcp-pubsub.md` — vendoring provenance (#17/#31), sink (#18), topic
  auto-creation (#19), tuning (#20) and in-flight bounds (#85), ordering×repair (#78), emulator
  (#21), source (#79/#80), Table API/SQL (#47, split into #135–#138) and the shaded uber-jar
  (#138). Migrated to ADRs (`docs/adr/0004`–`0015`); the **general** shading decisions every
  later `flink-sql-connector-gcp-*` inherits are `docs/adr/0015` — read it before adding a
  third; what is specific to a tree (an artifact kept out of the bundle, a relocation only it
  needs) belongs beside that connector, as #290's does
- `.agents/references/modules/flink-connector-gcp-cloudtasks.md` — sink design (#23) and implementation (#24).
  Migrated to ADRs (`docs/adr/0048`–`0049`)
- `.agents/references/modules/flink-connector-gcp-bigtable.md` — sink design and implementation (#33): implement rather
  than adopt or vendor, the four SDK facts the writer rests on (including the client's own blocking
  flow controller and two Google-internal annotations accepted deliberately), the row-level vs fatal
  boundary — `INVALID_ARGUMENT` alone, settled on gRPC's definition plus AIP-194 rather than left
  unmeasured — one fixed table per sink, and why the send metrics landed here rather than with #37.
  Also table and column-family auto-creation (#233): the parked-`NOT_FOUND` repair, its two-queue
  ordering rules, the schema-not-flag opt-in and the add-only ensure. Also the E2E enablement
  (#218): the ephemeral per-class instance and its sweep, what real Bigtable
  answers each rejection with, and the emulator deviation table those measurements produced.
  Also the opt-in per-row order in both write families (#1620).
  Migrated to ADRs (`docs/adr/0041`–`0047`, `0073`, `0093`, `0190`)
- `.agents/references/modules/flink-connector-gcp-spanner.md` — the Mutation-based at-least-once sink (#220): why
  `batchWriteAtLeastOnce` rather than a commit, the retry loop the connector owns because the
  client library retries this RPC not at all, index-aware mutation-cell weights read from
  `INFORMATION_SCHEMA`, which statuses are routed and which are retried, and both dialects. Also
  the bounded batch source (#221): one server-planned partition per split, a partition as the unit
  of progress, and the two option families assembled separately. Also the gated real-GCP suite
  (#224): the ephemeral 100-processing-unit `STANDARD` instance per gated class and why that
  edition, what the service turned out to answer where only the emulator had been asked, and the
  measured 100 MiB batch-write request ceiling (#441). Also the opt-in per-row order (#1619): a
  flush before a repeated row, with the primary keys read at open.
  Recorded in ADRs (`docs/adr/0075`–`0077`, `0085`, `0088`, `0189`)
- `.agents/references/modules/flink-connector-gcp-firestore.md` — one module with two package roots
  for Firestore Native and Datastore modes (#355), and the Native-mode sink (#1540): the
  `BulkWriter` write path, the client-library defects it works around, solo confirmation of
  `INVALID_ARGUMENT`, the routed set and `preconditionFailurePolicy`. Also the Native-mode bounded
  source (#1541): splits as a query's wire form plus one read time, the service-picked snapshot,
  cursor resume, and the client library's mid-stream retry the reader and planner guard against.
  Also the Datastore-mode sink (#1542): non-transactional commits the writer encodes itself and
  sends through the client's RPC object (#1729), the flush before a repeated key, the sink-owned retry loop, solo confirmation with a lookup
  before `NOT_FOUND` is routed, and ramp-up throttling. Also the Native-mode Table API sink and
  the SQL uber-jar (#1607): one collection keyed by document id, the type mapping and its two
  markers, the cross-checks restated in option keys, and the opt-in same-document order.
  Recorded in ADRs (`docs/adr/0170`, `0171`, `0173`, `0175`, `0179`, `0187`)
- `.agents/references/modules/flink-connector-gcp-test-utils.md` — the shared test-utils module (#27): test-support
  code only (main-code sharing belongs in `flink-connector-gcp-base`), all-provided dependencies,
  no forced unification of emulator container fixtures, and the justfile install-list coupling its
  reactor-sibling consumers create. Migrated to ADRs (`docs/adr/0050`–`0051`)
- `.agents/references/modules/flink-connector-gcp-base.md` — the shared main-code module (#61, joined by #37's
  DLQ/metrics as `base.failure`/`base.metrics`, by `base.lifecycle`/`base.rpc`, and by #452's
  `base.source`): the failure SPI and metric-name conventions (#280), retry loops and
  retryability classification stay per-connector (the evaluated-and-declined `Retries.run`
  executor is recorded there), the pull-assignment split enumerator every bounded source extends —
  including why its counters are registered by the connector rather than named to it
  (`docs/adr/0083`) — compile-scope consumers, and the shading/install-list consequences
  that scope carries, and the per-key write sequencer two connectors' sinks share (`base.sink`, #1620).
  Migrated to ADRs (`docs/adr/0036`–`0040`, `0083`, `0190`)

Decisions that span connectors stay here as rules — the package layout convention, the version
policy, the CI architecture, the workflow and the infrastructure — with their records in
`docs/adr/` (`0053`–`0065`); the licensing rules stay here in full, un-migrated. A new
connector gets its own module file rather than a section here.

## Cross-connector contracts (rules here; full records in `docs/adr/`)

- **A name meaning the same thing in another connector is spelled the way that connector spells
  it, and a divergence must name a real difference** — the vendor's word at an SDK-owned seam, a
  unit the connector actually counts, a genuinely different concept (#1043; `docs/adr/0137`).
  The rules — SDK-seam vocabulary, sink-implementation, options-object and metric vocabulary —
  are in the ADR; the divergence-by-divergence review table is the #1043 artifact posted on
  #782, and a divergence covered by neither is judged fresh against the ADR's rules.

- **A connector serialization SPI is named `*SerializationSchema` or `*DeserializationSchema`**
  rather than `*Serializer` or `*Deserializer` (#1048; `docs/adr/0140`). Concrete format facades
  carry the same suffix, while action methods and internal implementations keep the ordinary verb
  or role name.

- **A class that exists in one connector with no counterpart in the others names a structural
  difference, or it is routed** (#1044; `docs/adr/0138`): Spanner's missing destination-routing,
  admin and writable-metadata surfaces are recorded structural, the change-stream
  same-simple-name pairs stay per-module types, and a gap with no reason goes to a module audit
  rather than being copied for symmetry. The gap-by-gap review table is the #1044 artifact
  posted on #782.

- **An option description never restates a default** (#1045; `docs/adr/0139`): a mapped
  `ConfigOption` carries no `defaultValue()` (each module's `*ConnectorOptionsTest` records its
  exceptions), and no description states a declared default, a derived one, or the value absence
  selects — the reference and table docs pages carry those. Every module's `noDescriptionRestatesADefault`
  calls `testutils.OptionDescriptionAssertions`, whose one phrase list holds every guard
  (#1073); when it fires, the description is what changes, and a new observed restatement form
  extends that shared list. The three prose classes outside the rule (absence-imposed constraint,
  per-row-overridable role naming, default provenance) and the declined unobserved near-miss forms
  are in the ADR.

- **A seam the enumerator closes is minted per enumerator; a seam with no teardown may stay on the
  configuration** (#990; `docs/adr/0128`): under the default scheduler the JobManager holds one
  `Source` object across every coordinator reset (the adaptive scheduler deserializes a new one per
  restart, `docs/adr/0188`) — `RecreateOnResetOperatorCoordinator` rebuilds the coordinator from
  the same `Provider`, and `SourceCoordinatorProvider` holds one `Source` — so a closeable seam on
  the source configuration is shared by every enumerator a global restore builds, and the first
  teardown refuses every later one. The configuration carries a serializable factory with a no-arg
  `create()` (an argument may only be runtime state the caller hands over, such as client
  metrics), the source mints in both `createEnumerator` and `restoreEnumerator` and closes what
  it could not hand over, and the seam interface is **not** `Serializable`, so a field of that type
  on a configuration fails to serialize the job graph rather than merely being absent — which is
  why each connector's tripwire asserts the property of the *interface*, the type the field would
  have to be declared as, rather than of a concrete seam that could opt back in. A seam that is not `AutoCloseable`
  (BigQuery's `QueryRunner`) stays on the configuration and says in its javadoc why it has no
  teardown. Which failures rebuild an enumerator at all — under the default scheduler not a task
  failure, under `region` or `full` alike — is measured by `BigQueryQueryJobIdentityITCase`; the
  adaptive scheduler rebuilds it on a task failure too (`docs/adr/0188`). The declined repairs and
  the 60-second window that rules out clearing the flag are in the ADR.
- **A serializer returning `null` skips the record** (#230; `docs/adr/0001`): every connector
  serialization SPI is `@Nullable` on `serialize`, and a `null` means filter, only filter — the
  record is written nowhere, is not a failure, never reaches the `FailureHandler`, and
  `recordsSkipped` is the only thing that reports it. The writer's check sits immediately after
  the serializer's `catch`, ahead of any per-destination state; a combinator over one of our own
  SPIs propagates the `null` unchanged; a `null` from a wrapped Flink `SerializationSchema` is a
  serialization *failure*, never a skip. Precedents, the rejected alternative and the combinator
  bug are in the ADR.
- **A test forges an options object on `builder().build()`, never on `defaults()`** (#316;
  `docs/adr/0002`): `defaults()` hands out a JVM-wide singleton, and a reflective forge on it
  poisons every later test in the surefire fork. The forging test also asserts the singleton
  survived, placed in the class that would do the writing. The incident, the fork mechanics and
  the deterministic reproduction recipe are in the ADR.
- **A vendor client's teardown may re-report a failure the connector already consumed** (#325;
  `docs/adr/0003`): the Bigtable batcher and the Pub/Sub subscriber do, by unrelated mechanisms.
  Their wrappers absorb the re-report, each SPI's `close()` javadoc binds a third implementation
  to the same contract, and the absorb stays per-connector because the mechanisms share no type
  to catch. A client that cannot be subclassed holds its operations as functional values, or
  behind a connector-owned interface as the Pub/Sub subscriber does (`SubscriberClient`, #2263),
  or the absorb has no test. The nine-SPI survey, the asymmetric consequences and the #351 refinement
  (what else a wide absorb catches) are in the ADR.
- **A `Duration` knob a connector will convert to nanoseconds is bounded at the setter that
  accepts it** (#334; `docs/adr/0068`), at `Duration.ofNanos(Long.MAX_VALUE)` — past that
  `toNanos()` throws on a TaskManager, out of a teardown or a constructor, and never where the
  value was typed. The rule covers the knob documented as taking a long `Duration` to mean
  "unbounded" even where its own conversion would not throw, so one knob name has one answer;
  `BoundedShutdown` checks it again in its constructor, being shared and reachable without a
  setter. A `nanoTime` deadline stamped at that ceiling **overflows and is still correct** — the
  read subtracts and wraps back — so never "harden" one with `Math.addExact` or a clamp, which is
  what would break it. Which sites convert how, and that measurement, are in the ADR.
- **A configured name is checked for what this project will do with it, not for what the service
  might refuse** (#984; `docs/adr/0127`): a component the connector concatenates into a resource
  path rejects `/`, a whole `.` or `..` (#1948), and edge whitespace via
  `ResourceNames.checkComponent`, because a `/` inside one silently addresses a *different* resource and the service then answers accurately about a name
  the user never typed; a value the connector parses is checked against the grammar that will read
  it; and a value whose service-side failure would be **silent**, per-record, or would not name the
  option is checked even though it is only forwarded — which is what the Cloud Tasks URL and
  reserved-header checks are, rather than exceptions. Everything else takes
  `ResourceNames.checkNotBlank` and no more. Two values sit outside the path rule by their nature
  and not by oversight: `kmsKeyName` *is* a path, and `prefix("")` means the whole table. A new
  character check states which of the three shapes it is. The gax measurement that settled #984,
  the four setters this brought into line, and why restoring `trim().isEmpty()` would be a new
  check rather than a fix, are in the ADR.
- **A test driving a sink's production `createWriter(WriterInitContext)` sets an emulator
  endpoint** (`docs/adr/0064`): the production path builds the connector's real client, and an
  eagerly constructed one demands ADC — green on any machine with credentials, red only in CI.
  Build the sink with `emulatorEndpoint("localhost:1")`, and say in a comment why the endpoint
  is not optional so a simplification pass does not remove it.
- **A value object a vendor SDK will not let anyone construct is minted from a test helper
  declared in the vendor's package** (#337; `docs/adr/0067`) — not by abstracting the value away
  in production code, and never by adding a mocking framework. Both halves of the bar are
  required: the type has no public constructor, factory or reachable super-constructor, *and* the
  behaviour under test genuinely reads it. `flink-connector-gcp-bigquery`'s
  `src/test/java/com/google/cloud/bigquery/TestJobs.java` was the first test helper declared in a
  vendor's package; Spanner's `TestPartitions` and BigQuery's `TestSplitsChanges` (in Flink's
  package) followed, and each further one is a decision to take on its own evidence, not a
  precedent to follow. The helper reaches as few package-private members as it can
  (a redundant overload is one more thing an SDK release can move), and its javadoc names them,
  why no other reach exists, and the SDK version the reach was verified against — a bump that
  moves a reached member then fails a test at compile time, which is the whole safety argument.
