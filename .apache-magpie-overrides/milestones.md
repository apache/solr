<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — milestone conventions](#apache-solr--milestone-conventions)
  - [Creating a missing milestone](#creating-a-missing-milestone)
  - [Defaults and policy](#defaults-and-policy)
  - [What the milestone unlocks](#what-the-milestone-unlocks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — milestone conventions

Solr's tracker is Jira, so the "milestone" is the Jira **Fix Version/s** field on the
private `SOLR` issue, not a GitHub milestone. Jira versions are created by the release manager
when a release line opens; the security workflow only ever picks an existing one.

Not to be confused with the GitHub milestone (`10.x`, `9.x`) on the public fix PR, which tells
a committer which branches to backport to; see [`fix-workflow.md`](fix-workflow.md#backport-labels).
The two should agree: a PR with milestone `9.x` gets Jira fix versions on both the 10.x and the
9.x line.

| Milestone format | Applies to scope label | Example | Source of the version |
|---|---|---|---|
| `X.Y` for a minor or major release (no trailing `.0`) | `solr` | `10.2`, `9.12` | [`release-trains.md`](release-trains.md) and the SOLR Jira version list |
| `X.Y.Z` for a patch release | `solr` | `9.11.1`, `10.1.1` | same |

The unreleased `main` version is named `main(11.0)` in Jira. Never set it as a fix version on a
security issue; use the release line the fix actually ships in.

Set one fix version per release line the fix is backported to (for example the next `10.x`
minor and the next `9.x` release), matching the branches in
[`release-trains.md`](release-trains.md). List first the version expected to ship first:
the Jira adapter treats only the **first** fix version as the milestone, and that is the
release `security-issue-sync` watches.

## Creating a missing milestone

Not done by the skill. If the needed Jira version does not exist, ask the release manager on
`dev@solr.apache.org` to create it; do not create Jira versions from the security workflow.

## Defaults and policy

- Default: the next unreleased version on `branch_10x` plus, when backported, the next unreleased
  version on `branch_9x`.
- A patch-line version (such as on `branch_10_1`) only when the PMC decides the fix must ship
  before the next minor.
- Retired lines in [`release-trains.md`](release-trains.md) get no new fix versions.

## What the milestone unlocks

Once the milestone is set on a `pr merged` tracker, the
`security-issue-sync` skill watches for the release to ship and
proposes the `pr merged` → `fix released` label swap, which hands
ownership off to the release manager for steps 13–15. See the
repo-level [`../../README.md`](../../../README.md) for the step-by-step
lifecycle.
