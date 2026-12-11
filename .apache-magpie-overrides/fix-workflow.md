<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — remediation PR workflow specifics](#apache-solr--remediation-pr-workflow-specifics)
  - [Upstream repository](#upstream-repository)
  - [Toolchain](#toolchain)
  - [Backport labels](#backport-labels)
  - [Commit trailer](#commit-trailer)
  - [PR title / body scrubbing](#pr-title--body-scrubbing)
  - [PR creation convention](#pr-creation-convention)
  - [Private-PR fallback](#private-pr-fallback)
  - [Subversion projects](#subversion-projects)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — remediation PR workflow specifics

Project-specific mechanics of how the `security-issue-fix` skill
opens a public fix PR on the project's `<upstream>` repository. Only
the bits that are **specific to this project** live here; the
generic flow (clone → branch → commit → push → open the PR, through `vetted-op-git` where the project's vetted-ops policy configures it)
is described in the
[`security-issue-fix`](../../../skills/security-issue-fix/SKILL.md)
skill itself.

## Upstream repository

| Key | Value |
|---|---|
| Upstream repo | `apache/solr` |
| Upstream URL | https://github.com/apache/solr |
| Upstream `AGENTS.md` | https://github.com/apache/solr/blob/main/AGENTS.md |
| Contributing docs root | https://github.com/apache/solr/blob/main/CONTRIBUTING.md |
| Gen-AI disclosure reference | https://github.com/apache/solr/blob/main/dev-docs/how-to-contribute.adoc#use-of-ai-coding-assistants |
| Public security policy | https://github.com/apache/solr/blob/main/SECURITY.md |

The authoritative configuration for the upstream repository is in
[`project.md`](project.md); this file reiterates the same values for
convenience.

## Toolchain

- Java 21 (SolrJ and the `api` module target Java 17), built with the Gradle wrapper `./gradlew`.
- Before pushing: `./gradlew tidy` (formatting), then `./gradlew check -x test`.
- Tests: `./gradlew :solr:<module>:test --tests "<FQCN>"`; see `dev-docs/gradle-help/tests.txt` and
  `dev-docs/writing-tests.adoc`.
- Changelog: a YAML entry in `changelog/unreleased/`, scaffolded with `./gradlew writeChangelog`
  (see `dev-docs/changelog.adoc`). It is a public surface, so it is scrubbed like the PR body.

The `security-issue-fix` skill assumes a clean clone of `<upstream>`
reachable from the agent's working directory (path from
`.apache-magpie-overrides/user.md → environment.upstream_clone`), with a remote named
for the user's GitHub fork. The skill pushes and opens the PR with
`vetted-op-git` (`git-push-branch`, `git-pr-create`) when `[git]` values
are configured for this project, and hands the user the commands otherwise.

## Backport labels

Solr uses GitHub **milestones** on the PR instead of labels. A PR merged to `main` with a
milestone set is backported by a committer to the matching branch, AI-assisted, with
`git cherry-pick -x`:

A milestone means "ship in this line and every later one", so set the oldest line that
should get the fix:

| PR milestone | Backported to |
|---|---|
| `11.x` | nothing; `main` only |
| `10.x` | `branch_10x` |
| `9.x` | `branch_10x` and `branch_9x` |

There are no milestones for the patch branches (`branch_10_1`, `branch_9_11`): when
a fix must ship in a patch release, cherry-pick it there by hand. The same goes for a fix
landed through the private-patch path below, which has no PR to carry a milestone. See
[`release-trains.md`](release-trains.md) for the lines in flight.

## Commit trailer

Which trailer an AI-assisted commit carries is set in
[`commit-attribution.toml`](commit-attribution.toml) — `generated-by`,
`assisted-by`, `co-authored-by`, `none`, `custom`, or `contributor-choice`
— and resolved per
[`docs/setup/commit-attribution.md`](../../../docs/setup/commit-attribution.md).
`setup adopt` asks for it.

Solr adds nothing beyond the convention's default wording.

## PR title / body scrubbing

Every public surface (commit message, branch name, PR title, PR
body, newsfragment) must be grep-checked for leakage of:

- `CVE-` (the CVE ID),
- the private tracker key: the `SOLR-NNNNN` of the private-security-level Jira issue,
- `vulnerability`, `security fix`.

A leaked CVE or tracker-repo reference in a public PR breaks the
disclosure coordination; the skill refuses to push if the scrubbing
grep fails.

## PR creation convention

The human reviews the title, body, and the Gen-AI disclosure before
submission. With `vetted-op-git git-pr-create`, the skill shows them
and the confirmation of that call is the submission; with
`gh pr create --web` (no `[git]` values configured, a draft, or a base
other than the policy's `pr_base`), pre-fill `--title` and
`--body-file` so the reviewer only needs to review in the browser,
not edit.

When a fix is split into several dependent PRs and the contributor
has write access to the upstream repository
(`gh api repos/<upstream> --jq .permissions.push` is `true`), stack
them with GitHub's stacked PRs: suggest the contributor install the
[`github/gh-stack`](https://gh.io/stacks) extension
(`gh extension install github/gh-stack`) if `gh extension list`
does not show it, push every branch of the stack to the upstream
repository — never the fork, since each PR's base is the previous
PR's branch — open each PR with `gh pr create --repo <upstream>
--base <previous branch> --web`, then run `gh stack link <bottom-PR>
… <top-PR>`. Without write access, open the PRs from the fork against
the default branch, each with a "Depends on #N" line. Never let
`gh stack` generate PR titles or bodies.

## Private-PR fallback

The exceptional private-PR path (target branch `main` of the
tracker repo; CI does not run; static checks and tests run manually
by the PR author) is described in Step 9 of
[`../../README.md`](../../../README.md). Solr has no private tracker repository, so the private
path is a patch attached to the private `SOLR` Jira issue and reviewed there; a committer later
pushes it with a neutral commit message.

Solr chooses between that and a public PR with neutral wording **case by case**, per issue. The
skill asks which one before it writes anything public.

## Subversion projects

Not applicable: Solr uses Git (`vcs_backend: git` in [`project.md`](project.md)).
