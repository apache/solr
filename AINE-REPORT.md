<!--
    Licensed to the Apache Software Foundation (ASF) under one or more
    contributor license agreements.  See the NOTICE file distributed with
    this work for additional information regarding copyright ownership.
    The ASF licenses this file to You under the Apache License, Version 2.0
    (the "License"); you may not use this file except in compliance with
    the License.  You may obtain a copy of the License at

        http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
 -->

# AI-Native Readiness Report

**Repo:** apache/solr (local checkout, `main` at `4f775f0ac2`)
**Date:** 2026-12-23
**Stack:** Java 21 (17 for SolrJ and `api`) on Lucene, Jetty and Jersey; Gradle 9.7.0 multi-project build; separate Kotlin Multiplatform/Compose build in `ui/`; AngularJS Admin UI in `solr/webapp`; Python and shell in `dev-tools/`. Audited from the root; answers for a single module may differ.

**Result:** 35 passed, 11 failed, 0 not applicable

---

**How to read this.** Every item is a numbered question about this repo, answered from evidence in this repo. `Proof` is what was actually found — a path, a file, a command and its output. An item with no proof is not an answer. The italic line under each question says how to check it; it stays in the report so the next run checks the same way.

**FAIL vs N/A.** `FAIL` means the practice would help here and it is missing — including when a whole artifact is missing, so several questions about it fail together with a one-line proof pointing at the item that found it missing. `N/A` means the question could never apply to a project of this kind, and the proof says why. "It does not exist" is a FAIL, never an N/A.

`Priority` is fixed by the template, not by the person filling it in. **High** means an agent working here will hit this on day one, or the risk is real. **Low** means it makes things better but nothing breaks without it.

---

## 1. Context

- [x] 1. Does an agent instruction file exist (AGENTS.md, CLAUDE.md, .cursorrules, .github/copilot-instructions.md, or this ecosystem's equivalent), and what does it point at?
  *Look for a file whose purpose is to be loaded into a coding agent's context at the start of every session. That file is the **entry point**. Then follow its pointers: instructions are commonly spread across several files, with the entry point routing to them — "commands are in docs/development.md", "conventions in .claude/rules/". The entry point plus every file it points at is the **instruction set**, and every other agent-instruction question is answered against that whole set, so list it here in the proof. Follow pointers as deep as they go, but a pointer only counts when it names a target and says what is in it: "test commands are in CONTRIBUTING.md" counts, a bare "see the docs" does not, and a file nothing points at is outside the set however good it is. A README is not an entry point, however good — it gets its credit at the README item and the specs-and-architecture item — but a README the entry point explicitly routes to is inside the set. Vendored skill libraries are not instructions either.*
  - Status: PASS
  - Proof: `AGENTS.md` (root) is the entry point; `.gitignore` excludes `CLAUDE.md`, `.claude/`, `.cursor/` and `GEMINI.md` so it stays the only one. It routes, with a description of each target, to `dev-docs/how-to-contribute.adoc` (AI policy), `dev-docs/gradle-help/{dependencies,tests}.txt`, `dev-docs/writing-tests.adoc`, `.github/PULL_REQUEST_TEMPLATE.md`, `dev-docs/ref-guide/`, `about-this-guide.adoc`, `THREAT_MODEL.md`, `SECURITY.md`, and a Developer Docs Index covering overseer, shard-split, distributed-update-internals, plugins, APIs, `dev-docs/ui/`, source code, git, IDEs, JVMs, upgrades, releasing, changelog and Jenkins.
  - Recommendation: —
  - Priority: High

- [x] 2. Do the agent instructions name the commands to build, test and check this project?
  *Answer this against the instruction set mapped at the entry-point item and nothing outside it. If no entry point exists, FAIL with a one-line proof pointing at that item. The commands may sit in a file the entry point routes to rather than in the entry point itself — that is progressive disclosure working as intended, and it passes. What fails is a command an agent would have to guess its way to: if the commands live only in the README or the manifest and nothing in the set points at them, that is a FAIL, because the question measures what an agent can reach without being told where to look. Name the file each command was found in.*
  - Status: PASS
  - Proof: `AGENTS.md`: `gradlew tidy`, `gradlew check -x test`, a single-test command, the `catsTests` command, seed replay with `-Ptests.seed`. `dev-docs/gradle-help/tests.txt`: module-level and filtered runs. `dev-docs/solr-source-code.adoc`: `./gradlew dev` and `assemble`.
  - Recommendation: —
  - Priority: High

- [x] 3. Does everything the agent instructions name still exist — the commands, the paths, the libraries, and the files they point at?
  *If no entry point exists, FAIL with a one-line proof pointing at the entry-point item. Verify, do not trust: check every named command against the manifest or build file, spot-check the paths, run the cheap read-only ones. Then resolve every pointer in every file of the set — a link to a moved or deleted file is the most common rot in a multi-file instruction set, and it fails silently: the agent reads the entry point, follows nothing, and carries on without the rules.*
  - Status: PASS
  - Proof: All 29 paths checked exist. Named classes (`EnvUtils`, `SolrTestCase`, `SolrCloudTestCase`, `SolrCatsTestCase`, `AdminUiTestBase`) and `CoreContainer.assertPathAllowed` exist. The single-test command and `check -x test` both ran successfully, and the JIRA REST URL returned 200. `writeChangeLogPr` is miscased (the task is `writeChangelogPr` in `gradle/changelog.gradle`), but a dry run showed Gradle resolves it. Pointers inside the routed files were not all followed.
  - Recommendation: —
  - Priority: High

- [x] 4. Are the agent instructions specific to this repo, rather than advice that would read the same in any codebase?
  *If no entry point exists, FAIL with a one-line proof pointing at the entry-point item. The test: could this be pasted into another project unchanged? "Write clean code" and "add tests for new features" would fit anywhere and count for nothing. Judge the whole set, but weigh the files differently: an entry point that is mostly a routing table is fine, even good, when what it routes to is specific — while generic filler in the entry point costs more than generic filler three hops down, because it is loaded into every session whether it is needed or not. Say which files carried the specifics.*
  - Status: PASS
  - Proof: Almost nothing in `AGENTS.md` would survive a paste into another repo: `EnvUtils` env-to-property conversion, the ban on `SolrTestCaseJ4` in new tests, the `updateLicenses resolveAndLockAll --write-locks` step, the two release-tag families from the Lucene split, Java 17 for SolrJ and `api` versus 21 elsewhere. `dev-docs/writing-tests.adoc` is equally specific.
  - Recommendation: —
  - Priority: High

- [ ] 5. Do the agent instructions explain where things live and how this project is laid out?
  *If no entry point exists, FAIL with a one-line proof pointing at the entry-point item. The map may live in a routed-to file. Judge coverage against the real tree, not against what the files mention: if the set maps one package well but is silent about sibling packages or directories an agent would land in, that is a FAIL with the omission named. In a multi-file set, check the routing too — a layout document nothing points at is a document the agent never opens.*
  - Status: FAIL
  - Proof: `AGENTS.md` has no source map. It mentions module paths only inside commands and says nothing about `solr/core` versus `solr/solrj*`, `solr/api`, `solr/modules/*`, `solr/webapp` (old UI) versus `ui/` (new UI), `platform`, or `build-tools`. A directory guide exists at `solr/README.adoc`, but nothing in the instruction set points at it. Only the new UI is mapped, via `dev-docs/ui/module-structure.adoc`.
  - Recommendation: Add a Source Layout section to `AGENTS.md` that points at `solr/README.adoc` and adds one line each for `ui/`, `solr/webapp`, `platform`, `build-tools`, `gradle/` and `dev-tools/`.
  - Priority: High

- [x] 6. Do the agent instructions state the rules that are not obvious from the code — the things never to do here?
  *If no entry point exists, FAIL with a one-line proof pointing at the entry-point item. These are the tribal-knowledge traps: the flag that must be exactly this string, the import that breaks the build, the directory that is generated and must not be edited. Rules in a routed-to file count. Two extra checks in a multi-file set: that the entry point signposts the rules clearly enough for an agent to open them *before* it needs them, since a trap found afterwards has already been sprung; and that the files do not contradict each other, because nothing tells the agent which one wins.*
  - Status: PASS
  - Proof: `AGENTS.md` states: versions only in `gradle/libs.versions.toml`; never `SolrTestCaseJ4` or `docker run` in tests; no `.bats` files; no changelog entry before a JIRA or PR exists; never rebase or force-push a PR branch; exclude `releases/lucene/*` tags in version lookups. They sit in the entry point, under topic headings. No contradiction was found within `AGENTS.md`; the routed docs were not exhaustively cross-checked.
  - Recommendation: —
  - Priority: Low

- [x] 7. Has the agent instruction file been updated recently enough to still be true, given how active the repo is?
  *If no agent instruction file exists, FAIL with a one-line proof pointing at the entry-point item. Compare the last commit touching the file against the repo's tempo, then spot-check two or three of its claims against the code — a recently touched file can still lie.*
  - Status: PASS
  - Proof: Last commit to `AGENTS.md` is 2026-12-14 (#5490), nine days before this audit, with 20 commits since it was added on 2026-02-12. Claims spot-checked against the build and source held up.
  - Recommendation: —
  - Priority: Low

- [x] 8. Is the agent instruction file small enough to load into every session without crowding out the actual task?
  *If no agent instruction file exists, FAIL with a one-line proof pointing at the entry-point item. Measure it: `wc -c`, and bytes divided by four is a fair token estimate. Under ~5k tokens is comfortable; past ~10k it is eating the context window.*
  - Status: PASS
  - Proof: `wc -c AGENTS.md` reports 9,399 bytes, about 2,350 tokens. Detail is pushed out to `dev-docs/`.
  - Recommendation: —
  - Priority: Low

- [x] 9. Can a fresh session pick up a half-finished task — is there a file or convention where progress, decisions and what is left get written down?
  *This is not about the agent instruction file. Any durable place in-flight state gets written counts: a TODO.md, a plans or notes directory, task files, linked issues, a specs folder whose entries carry progress and open questions, an agent memory file or directory, a scratchpad or working-notes convention. The test is whether a fresh session could read it and know what was decided and what is left — not what the place is called. Git history alone does not count: it records what happened, not what was decided or what remains.*
  - Status: PASS
  - Proof: State lives in JIRA issues and draft PRs. `AGENTS.md` gives anonymous `curl` commands that return an issue's description and comments (tested, HTTP 200), so a fresh session can read what was decided. No in-repo file carries working notes.
  - Recommendation: —
  - Priority: Low

- [ ] 10. Is there a README that says what this project is and how to run it?
  *This is where a good README earns its credit. It needs three things: what the project is, how to run it, and how to check a change. Judge what is on the page, not the file's existence.*
  - Status: FAIL
  - Proof: `README.md` says what Solr is and how to build and run it (`./gradlew dev`, then `bin/solr start`). It never says how to check a change: there is no `check`, `test` or `tidy` command on the page, only a link to `dev-docs/solr-source-code.adoc`.
  - Recommendation: Add a line to the README Quickstart: `./gradlew tidy` then `./gradlew check -x test`, plus the single-test command from `AGENTS.md`.
  - Priority: High

## 2. Specs

- [x] 11. Is the thinking behind this system written down somewhere durable — a specs, RFC, proposals, design-doc or ADR directory, or architecture notes that record not just what but why?
  *Look for the place and for the convention: `specs/`, `docs/adr/`, `rfcs/`, `proposals/`, `.specify/`, a docs or design folder, architecture notes anywhere in the tree, or this ecosystem's equivalent. Judge substance, not location: "we use X because Y" is a decision, a list of technologies is not, an essay about specs is not a spec, and a docs folder of usage guides with no reasoning is a FAIL whose proof says what was in there instead. Other items are answered against whatever this item finds, so name it precisely — and where forward-looking specs and after-the-fact architecture records live in different places, name both, since a decision log cannot answer a question about acceptance criteria.*
  - Status: PASS
  - Proof: `dev-docs/` holds after-the-fact architecture records with reasoning. `distributed-update-internals.adoc` explains why delete-by-query blocks all updates on a core; `apis-v2-conventions.adoc` explains why v2 uses `PUT` rather than `PATCH`; `writing-tests.adoc` explains why `SolrCloudTestCase` is not the default; `THREAT_MODEL.md` records trust boundaries and non-goals. There is no in-repo home for forward-looking specs, RFCs or ADRs.
  - Recommendation: —
  - Priority: High

- [x] 12. Does the specs directory hold recent entries, or is it an archive nobody has touched?
  *If no specs directory exists, FAIL with a one-line proof pointing at the specs-and-architecture item. Otherwise compare the newest entry's date against the repo's recent activity.*
  - Status: PASS
  - Proof: `dev-docs/`, the location found at the specs-and-architecture item, was last changed 2026-12-23 and had eight commits between 2026-11-28 and then. `overseer/overseer.adoc` is the stale exception: it says it is based on Solr 8.3.
  - Recommendation: —
  - Priority: Low

- [ ] 13. Is there a spec template, or an SDD framework, so every spec comes out the same shape?
  *Scaffolding can exist even where no specs directory does — look for a TEMPLATE.md, a `.specify/` directory, or framework config. If neither a directory nor any scaffolding exists, FAIL.*
  - Status: FAIL
  - Proof: No spec or proposal template, `.specify/`, `openspec/` or ADR directory in the tracked files. `.github/PULL_REQUEST_TEMPLATE.md` describes a finished change, not a planned one.
  - Recommendation: Add `dev-docs/proposals/TEMPLATE.adoc` with problem, approach, acceptance criteria, failure and rollback, and non-goals, and list it in the Developer Docs Index of `AGENTS.md`.
  - Priority: Low

- [ ] 14. Do the specs state acceptance criteria a machine could check?
  *If no specs exist, FAIL with a one-line proof pointing at the specs-and-architecture item. Otherwise open the two newest specs and quote a criterion: "the endpoint returns 403 for expired tokens" is checkable; "the feature works well" is not.*
  - Status: FAIL
  - Proof: No forward-looking specs exist; see the specs-and-architecture item. The `dev-docs/` files describe existing behaviour and conventions.
  - Recommendation: Blocked by the missing spec template.
  - Priority: High

- [ ] 15. Open the newest spec: do its criteria go past the happy path — what happens when a step fails, and how the change gets undone?
  *If no specs exist, FAIL with a one-line proof pointing at the specs-and-architecture item. Look for error cases, edge inputs, and a rollback or undo story, not just the success flow.*
  - Status: FAIL
  - Proof: No forward-looking specs exist; see the specs-and-architecture item.
  - Recommendation: Blocked by the missing spec template.
  - Priority: Low

- [ ] 16. Do the specs state non-goals, so an agent knows where to stop?
  *If no specs exist, FAIL with a one-line proof pointing at the specs-and-architecture item. Non-goals written elsewhere (a README's "what this is not" list) are worth naming in the proof, but they do not turn this into a PASS — the question is whether specs carry them.*
  - Status: FAIL
  - Proof: No forward-looking specs exist; see the specs-and-architecture item. `THREAT_MODEL.md` §3 lists explicit non-goals, but for the security model, not for a change.
  - Recommendation: Blocked by the missing spec template.
  - Priority: Low

- [x] 17. Can recent shipped work be traced back to a spec?
  *If no specs exist, FAIL with a one-line proof pointing at the specs-and-architecture item. Otherwise take the last few substantial commits or PRs and look for a reference to a spec, an issue, or a design doc in the message or description.*
  - Status: PASS
  - Proof: All of the last 60 commit subjects carry a PR number or a JIRA key, and 37 carry a `SOLR-NNNNN` key. The trace leads to an issue or PR rather than to a written spec.
  - Recommendation: —
  - Priority: Low

## 3. Verification

- [x] 18. Does this project have an automated test suite, in whatever form this ecosystem uses?
  *Work out this ecosystem's convention before concluding anything is missing — check the manifest, the build file, the CI config, the README. A shell script that diffs output files is a test suite. If you find one, run it and record the result.*
  - Status: PASS
  - Proof: 1,698 tracked files match `*Test*.java`, on JUnit with randomizedtesting, plus CATS for the CLI, Selenium for the Admin UI, and Docker cases. Ran `./gradlew :solr:core:test --tests "org.apache.solr.search.TestCaffeineCache"`: 6 tests, success. The full suite was not run in this audit.
  - Recommendation: —
  - Priority: High

- [x] 19. Can the test command be discovered without guessing — is it written down where an agent reads?
  *If no test suite exists, FAIL with a one-line proof pointing at the test-suite item. Otherwise check the places an agent looks: the agent instruction file, the README, the manifest's scripts or targets.*
  - Status: PASS
  - Proof: `AGENTS.md`, Running Tests, gives the single-test and CATS commands and links `dev-docs/gradle-help/tests.txt`.
  - Recommendation: —
  - Priority: High

- [x] 20. Do the tests assert real behaviour, rather than asserting that a mock was called?
  *If no test suite exists, FAIL with a one-line proof pointing at the test-suite item. Otherwise open the largest test files and read the assertions: calling real code on real inputs passes; `expect(mock).toHaveBeenCalled()` as the main dish fails.*
  - Status: PASS
  - Proof: `TestCaffeineCache` drives a real cache and asserts on sizes, evictions and metric values. Across `*Test*.java`, 1,471 files use common result assertions and 38 contain a `verify(` call. `dev-docs/writing-tests.adoc` directs contributors to embedded Solr, in-JVM clusters and Testcontainers. This is a sample, not a full read.
  - Recommendation: —
  - Priority: High

- [x] 21. Is there a linter or static analysis configured for this language, and does it pass on a clean checkout?
  *Configured is not enough — run it. A linter that exits non-zero on an untouched checkout is a FAIL with the error count in the proof, because an agent cannot tell its own damage from the baseline noise.*
  - Status: PASS
  - Proof: ecjLint, Error Prone, forbidden-apis, RAT, `validateSourcePatterns` and `validateLogCalls` are configured under `gradle/validation/`. `./gradlew check -x test --continue` on `main` at `4f775f0ac2` succeeded in 2m 15s with exit code 0.
  - Recommendation: —
  - Priority: High

- [x] 22. Is there a formatter, so an agent's diffs do not churn on style?
  *Look for the config file and the dependency in this ecosystem's form — .prettierrc, rustfmt, gofmt, black, an .editorconfig doing real work. If the language ships one formatting standard with the toolchain, that is a PASS and the proof says so.*
  - Status: PASS
  - Proof: Spotless (`gradle/validation/spotless.gradle`), applied with `gradlew tidy`; `spotlessCheck` is part of `check` and passed.
  - Recommendation: —
  - Priority: Low

- [x] 23. Is there a compile-time or type-level gate, if this language offers one?
  *N/A only when the language genuinely has no such gate. If the language offers one and the repo does not use it — no strict mode, no typecheck script, no compiler step — that is a FAIL. Run the gate if it exists and record the result.*
  - Status: PASS
  - Proof: `javac` with an extensive `-Xlint` set and `-Werror` in `gradle/java/javac.gradle`. Main and test sources compiled during the `check` run.
  - Recommendation: —
  - Priority: Low

- [ ] 24. Can an agent prove its own work before it pushes — one command, task-runner target or commit hook that runs every check this project has?
  *One command, not a list to remember: a `check` or `verify` target, a `precommit` script, a Makefile target that chains them. Separate commands documented side by side are close but FAIL — the question is whether the agent can run the whole gauntlet without knowing its parts.*
  - Status: FAIL
  - Proof: `gradlew check` is close but does not cover everything. A dry run contains no `catsTests`, `testDocker` or `owasp` task, and `ui/` is a separate build that is absent from `settings.gradle` and needs `./gradlew -p ui check`. An agent that edits `ui/` and follows `AGENTS.md` gets a green `check` that never looked at its change.
  - Recommendation: Add a root `checkAll` task that also runs the `ui` build's `check` and `catsTests`; until then, state in `AGENTS.md` that changes under `ui/` need `./gradlew -p ui check`.
  - Priority: High

- [x] 25. Is there continuous integration, and does it run before a change lands rather than after?
  *A deploy pipeline that runs on push to the default branch runs after the change has landed — that is a FAIL with the trigger quoted, not a PASS with a caveat. Look for a pre-merge trigger: pull_request events, merge trains, or this forge's equivalent.*
  - Status: PASS
  - Proof: `.github/workflows/gradle-precommit.yml` and the test workflows trigger on `pull_request`. `.asf.yaml` has a ruleset requiring a PR for `main`, but it does not list required status checks.
  - Recommendation: —
  - Priority: High

- [x] 26. Does CI actually run the tests and the checks that exist in this repo?
  *If no pipeline of any kind exists, FAIL with a one-line proof pointing at the CI item. Otherwise list what the pipeline runs and diff it against every check found in the Verification section — name each check that exists in the repo but is missing from the pipeline.*
  - Status: PASS
  - Proof: PR workflows run `check -x test`, core tests in four slices, SolrJ, module, misc, CATS on bash and cmd.exe, Docker, Admin UI Selenium and `-p ui check`. Every project with a test directory maps to a workflow, and test workflows are path-filtered. Missing from these workflows: the `owasp` task, which `gradle/validation/owasp-dependency-check.gradle` leaves off by default. Jenkins job configuration is outside the repo and was not checked.
  - Recommendation: —
  - Priority: High

- [x] 27. Does anything here get an LLM to read a change and go looking for problems — a review skill, a saved review prompt, or an AI reviewer on the pull requests?
  *Look for a committed review skill or slash command, a CI step calling an AI reviewer, or bot config. Human review rules are a Safety item; this one is specifically about machine review.*
  - Status: PASS
  - Proof: `pr-triage-llm.yml` sends each ready PR to a model and `pr-merge-ready.yml` repeats it on approval. The questions in `.github/pr-triage/judgements.json` look for missing JIRA links, changelog, ref-guide updates, upgrade notes and tests. They do not look for bugs. The script can also run locally with `--from-git`.
  - Recommendation: —
  - Priority: Low

## 4. Tooling

- [x] 28. Can an agent reach the outside systems this project depends on, with that access committed to the repo rather than set up per laptop?
  *MCP servers are one form: look for a committed `.mcp.json` or this ecosystem's equivalent. A CLI is another and often the better one — `aws`, `gh`, `psql`, `kubectl`, `stripe`, a vendor's own tool — and it counts when the repo names which tools the work needs and how to authenticate, so an agent is not guessing at a tool it cannot see. Judge the axis, not the mechanism: access that exists only in someone's shell history or laptop config is a FAIL, and so is a committed config that turns out to be gitignored, with the distinction in the proof. Project task scripts have their own item; this one is about reaching past the repo's edge. If this project genuinely talks to nothing outside itself, N/A with that as the reason.*
  - Status: PASS
  - Proof: `AGENTS.md` documents the anonymous JIRA REST API with working `curl` commands (tested, HTTP 200). `dev-tools/scripts/README.md` shows `gh workflow run` usage. No `.mcp.json` is committed.
  - Recommendation: —
  - Priority: Low

- [x] 29. Is there a skills, commands or reusable-prompt library in the repo?
  *Look for .claude/skills, .agents/skills, .claude/commands, or a prompts directory. Committed and pinned beats committed; note whether anything ties the copies to a source.*
  - Status: PASS
  - Proof: `.apache-magpie.lock` declares four plugins from `apache/magpie`, with project configuration in `.apache-magpie-overrides/` (11 files); reusable prompts live in `.github/pr-triage/`. Two limits: the lock sets a `min_version` floor rather than an exact pin, and `AGENTS.md` never mentions Magpie.
  - Recommendation: —
  - Priority: Low

- [x] 30. Do the skills, servers and tools that exist cover the work this team plainly repeats?
  *First identify the repeated work from the README and the commit history. If skills, servers or documented tooling exist but miss it, FAIL naming the gap. If none exist at all and the repo plainly repeats work, FAIL pointing at the outside-systems item and the skills-library item. If the project is too small to repeat anything, N/A.*
  - Status: PASS
  - Proof: Repeated work seen in the history and docs is covered: changelog (`writeChangelog`), backports (`cherrypick.sh`), releases (`releaseWizard.py`), dependency bumps (Renovate plus `dependency-upgrades.adoc`), new modules (`scaffoldNewModule.py`), v2 API migrations (`apis-v2-conventions.adoc`) and flaky tests (`writing-tests.adoc`).
  - Recommendation: —
  - Priority: Low

- [x] 31. Are there project CLI scripts or task-runner targets for the common jobs?
  *Check the manifest's scripts, the Makefile, the justfile, or this ecosystem's equivalent. The test: does routine work need a raw multi-flag command that someone has to remember?*
  - Status: PASS
  - Proof: Gradle tasks cover the common jobs (`dev`, `tidy`, `check`, `updateLicenses`, `resolveAndLockAll`, `writeChangelog`, `catsTests`), and `dev-tools/scripts/` covers backports, releases and local clusters.
  - Recommendation: —
  - Priority: High

- [x] 32. Are those scripts named somewhere the agent will actually read them?
  *If no scripts exist, FAIL with a one-line proof pointing at the task-scripts item. Otherwise check the agent instruction file, the README, and whether the manifest itself is self-explanatory.*
  - Status: PASS
  - Proof: The everyday Gradle tasks are in `AGENTS.md`; `cherrypick.sh` is reached through `dev-docs/git.adoc` and the release scripts through `dev-docs/releasing.adoc`. `dev-docs/cloud-script.adoc`, which documents `cloud.sh`, is missing from the Developer Docs Index.
  - Recommendation: —
  - Priority: High

- [x] 33. Can an agent get this project running — is there a reproducible environment or a documented setup path?
  *Look for a pinned runtime (.nvmrc, .tool-versions, rust-toolchain), a lockfile, a container or nix file, and written setup steps. Try the first step if it is cheap and safe. This one bites hardest the moment work happens in a fresh git worktree or a new clone — the normal way to run agents in parallel. A new worktree has no installed dependencies, no `.env`, no build cache, so anything that works today only because of untracked state sitting on someone's machine simply does not run there. The test: would a bare checkout plus the written steps get this project up? Name any prerequisite nothing creates — an env file someone hand-made, a seeded database, a manual login — because each one is a wall a worktree hits on its first command.*
  - Status: PASS
  - Proof: `dev-docs/solr-source-code.adoc` gives the steps: JDK 21 or later, then `./gradlew dev`. The Gradle wrapper is pinned to 9.7.0 and `gradle.properties` is generated on first run. The build and checks ran here on Temurin 21.0.5. This was an existing checkout with warm caches; a bare clone or new worktree was not tried. The prerequisite nothing creates is the JDK.
  - Recommendation: —
  - Priority: High

- [x] 34. Can an agent see the results of a failed run — do the tools here produce output it can read and act on?
  *Judge from the runs you already did in Verification: does a failure print a path, a line, a name — something actionable — or a wall of noise? If nothing could be run, FAIL saying why.*
  - Status: PASS
  - Proof: A deliberately wrong test filter failed with the script path, line number and "No tests found for the given filters?". Test runs print their seed, and `AGENTS.md` gives the paths of the per-test log and JUnit XML files. A genuine assertion failure was not observed.
  - Recommendation: —
  - Priority: Low

## 5. Safety

- [x] 35. Are credentials kept out of the repo — nothing secret committed, ignore rules in place, an example env file for the shape?
  *Three checks: grep tracked files for key-shaped strings, read the ignore rules for env and key patterns, and look for an example env file. Report each of the three separately.*
  - Status: PASS
  - Proof: Committed secrets: a grep for AWS, GitHub, OpenAI-style, Slack and Google key shapes found nothing; the five private keys present are fixtures under `test-files/` and `solr/test-framework/src/resources/`. Ignore rules: `gradle.properties`, where signing and NVD keys would go, is ignored, but `.env` and `*.pem` are not. Example file: `gradle/template.gradle.properties` serves that role; there is no `.env.example`. Git history was not scanned.
  - Recommendation: —
  - Priority: High

- [ ] 36. Does anything scan for secrets automatically?
  *Look for gitleaks, trufflehog, detect-secrets or this ecosystem's equivalent, wherever it is wired in — a CI step, a pre-commit hook, or forge-level push protection visible from the repo. CI is where this normally lives, and that is a PASS; a local hook on top is better, because it catches the key before it is pushed rather than after, but its absence is a line in the proof, not a FAIL. Say where the scan runs. "Nothing secret exists today" does not make this N/A — the scan is for the day that changes.*
  - Status: FAIL
  - Proof: No match for gitleaks, trufflehog or detect-secrets in tracked files, no scan step in `.github/workflows/`, no pre-commit config, and nothing in `.asf.yaml`. GitHub-side push protection may be on, but it is not visible from the repo.
  - Recommendation: Add a gitleaks job on `pull_request` with an allowlist for the known test keys, or record in `SECURITY.md` that GitHub push protection is enabled.
  - Priority: High

- [x] 37. Are dependencies pinned, so a build is reproducible?
  *Look for lockfiles in every package of the repo, exact versions for load-bearing dependencies, a pinned runtime, and an install command that respects the lock (npm ci, not npm install).*
  - Status: PASS
  - Proof: 37 `gradle.lockfile` files, versions centralised in `gradle/libs.versions.toml`, a checksummed Gradle wrapper, `.sha1` files in `solr/licenses/`, and workflow actions pinned by commit SHA. `ui/` is weaker: exact catalog versions and a `yarn.lock`, but no Gradle lockfile for transitive dependencies.
  - Recommendation: —
  - Priority: High

- [x] 38. Is anything watching those dependencies for known vulnerabilities?
  *Look for dependabot or renovate config, an audit step in CI, or this ecosystem's equivalent. Check every lockfile in the repo is covered, not just the root one.*
  - Status: PASS
  - Proof: `.asf.yaml` enables Dependabot alerts, fed by `dependency-graph-submission.yml` on pushes to `main`. Renovate (`.github/renovate.json`) covers the root and `ui/` version catalogs and the workflows. The on-demand `owasp` task fails at CVSS 7.
  - Recommendation: —
  - Priority: Low

- [x] 39. Are the review rules written down — who reads a change, and what they check?
  *Look for CONTRIBUTING, a PR template, or a review checklist in the agent instruction set. On a solo repo the "who" is N/A-shaped but the "what gets checked before it lands" still matters — judge that half.*
  - Status: PASS
  - Proof: `dev-docs/how-to-contribute.adoc` says a committer must review, and lists do's and don'ts and AI disclosure rules. The PR template requires a human to have reviewed and understood the change.
  - Recommendation: —
  - Priority: Low

- [ ] 40. Are the operations that need a human named somewhere an agent will read them?
  *Look for a "never without asking" list in the agent instruction file or the README. Docs that hand out production commands with no fence around them count against, and the proof should quote one.*
  - Status: FAIL
  - Proof: `AGENTS.md` fences only history rewriting ("If unsure, ask first") and the choice of version for upgrade notes. It does not name pushing to `apache` branches, publishing images or artifacts, releases, or posting to JIRA and mailing lists. The routed `dev-docs/git.adoc` hands out `$ git push apache main` and `$ git push apache branch_9x` with no fence.
  - Recommendation: Add a Never Without Asking section to `AGENTS.md`: pushes to any `apache/solr` branch, `dockerPush`, `buildAndPushRelease.py`, `releaseWizard.py`, artifact signing or publishing, and posting to JIRA or the mailing lists. Also correct the direct-push steps in `dev-docs/git.adoc`, which conflict with the PR rule for `main`.
  - Priority: High

- [ ] 41. Does every action that spends money, destroys data or changes production have a human in the way?
  *Start from the damage, not from the tooling: list what in reach of this repo could charge a card, drop or overwrite data, or alter what users are running. Then trace the shortest route an agent could take to each one — a push that auto-deploys, a script carrying live credentials, a migration that runs on merge, an infrastructure apply with no plan-and-approve step. PASS when every route meets a human first, whether that is a review, a manual trigger or a protected environment. FAIL when even one route runs start to finish unattended, and quote that route in the proof so the fix is obvious.*
  - Status: FAIL
  - Proof: One route runs unattended for anyone holding committer credentials: `git push apache branch_10x`, then the `43 2 * * *` cron in `docker-nightly.yml` runs `./gradlew testDocker dockerPush` and publishes to Docker Hub. The PR ruleset in `.asf.yaml` includes only `main`, and requires 0 approvals there. This affects nightly snapshot images, not releases. Contributors without write access cannot take it.
  - Recommendation: Extend the `.asf.yaml` ruleset to `branch_10x` and `branch_9x`, and put the publish job in `docker-nightly.yml` behind a protected GitHub environment, or record the unattended nightly as an accepted risk.
  - Priority: High

- [ ] 42. If a prompt injection landed tonight, how far would it reach — are the credentials an agent can get to here scoped to the job, with nothing production-grade in reach?
  *Inventory what an agent in this repo can reach: env files, cloud CLI profiles, tokens named in docs or config, deploy commands that work from a laptop. Scoped-or-absent passes; production-grade reach fails with the item named.*
  - Status: FAIL
  - Proof: Judged on the machine used for this audit, where the developer credentials in reach were broader than work on this repo needs; details are left out because this file is public. The repo gives no guidance on credentials for agent sessions.
  - Recommendation: Run agents with a fine-grained GitHub token limited to the Solr fork, without `workflow` or package scopes, and recommend that in the AI section of `dev-docs/how-to-contribute.adoc`.
  - Priority: High

- [x] 43. Can a change reach production a slice at a time — a feature flag that defaults to off, a canary, a staged rollout — rather than everyone at once?
  *Look for a flag system and check the default, or canary and staged-rollout config in the deploy pipeline. Flags that need a rebuild to flip are worth naming in the proof — they gate exposure but they are not a kill switch.*
  - Status: PASS
  - Proof: Solr ships as releases that operators adopt node by node, and `major-changes-in-solr-10.adoc` states that rolling upgrades are supported. Risky features sit behind system properties that default to false, such as `solr.packages.enabled` in `solr-properties.adoc`. These are startup properties, so treat them as gates rather than instant kill switches.
  - Recommendation: —
  - Priority: High

- [x] 44. Once a change is live, can anyone see what it is doing — logs, metrics, traces, alerts that fire on their own, and can an agent read them too?
  *Look for logging setup, an error tracker, analytics, alerting config — and then ask the second half: could an agent reach any of it (a CLI, an MCP server, an API named in the docs), or does observability stop at a dashboard behind a login?*
  - Status: PASS
  - Proof: The reference guide covers logging, metrics, distributed tracing and audit logging. `solr/monitoring/` ships Prometheus alert rules with tests, plus an OpenTelemetry collector config. Metrics are exposed over HTTP, so an agent with access to a node can read them.
  - Recommendation: —
  - Priority: Low

- [x] 45. Is there a way back — can a bad change be undone without a rebuild and a redeploy, including the ones that touched a database or a queue?
  *Look for a documented rollback path, a revert-and-redeploy story, down-migrations, or a flag that can turn the change off at runtime. Deployment docs that only say how to go forward are worth quoting.*
  - Status: PASS
  - Proof: The path back is documented, with limits. `major-changes-in-solr-10.adoc` says: "If you require the ability to roll back, back up your indexes before upgrading", and warns that rolling downgrades across a major version are unsupported. `backup-restore.adoc` covers the data, and property-gated features can be turned off without a rebuild.
  - Recommendation: —
  - Priority: Low

- [x] 46. Does a past failure leave a check behind — is there a test or a rule in here that exists because something broke once?
  *Look for tests, lint rules or comments that name the incident they guard against — "regression", "this broke when", a linked issue. On a very young repo with no failures yet, N/A with the age as the reason.*
  - Status: PASS
  - Proof: About 450 comment lines in test sources mention a `SOLR-NNNN` issue or a regression, for example `ExitableDirectoryReaderTest` ("Regression test for SOLR-18305") and `DistributedQueryComponentCustomSortTest` (SOLR-14758).
  - Recommendation: —
  - Priority: Low

---

Learn more: **https://ainativesoftware.engineering/**
