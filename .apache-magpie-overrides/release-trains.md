<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — release trains, release managers, security team roster](#apache-solr--release-trains-release-managers-security-team-roster)
  - [Release branches currently in flight](#release-branches-currently-in-flight)
  - [Current release managers](#current-release-managers)
  - [Known release-manager rotations](#known-release-manager-rotations)
  - [Release managers for releases currently relevant to the security tracker](#release-managers-for-releases-currently-relevant-to-the-security-tracker)
  - [Security team roster](#security-team-roster)
  - [What this means for sync and fix skills](#what-this-means-for-sync-and-fix-skills)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — release trains, release managers, security team roster

Fast-moving project state. Update every time a release ships, a new
release branch opens, or a security-team member joins / rotates off.

## Release branches currently in flight

Verified on 2026-12-01 by reading `baseVersion` in
`build.gradle` on each branch.

- **`main`** — `11.0.0-SNAPSHOT`. The next major. Every fix lands here first.
- **`branch_10x`** — `10.2.0-SNAPSHOT`. The current minor line and the **default
  backport target** for a security fix.
- **`branch_10_1`** — `10.1.1-SNAPSHOT`. Patch line for 10.1.x; used when a fix
  must ship without waiting for 10.2.0.
- **`branch_9x`** — `9.12.0-SNAPSHOT`. The previous major, still maintained.
  Security fixes are normally backported here too.
- **`branch_9_11`** — `9.11.1-SNAPSHOT`. Patch line for 9.11.x, active.

Most recent releases per line: `10.1.0`, `10.0.0`, `9.11.0`, `9.10.1`.

The other per-release branches (`branch_9_0` … `branch_9_10`, `branch_10_0`) exist
and are protected, but no further releases are planned from them; treat them as
retired. Check a patch branch's recent commits before calling it retired: the
patch lines change more often than this file.

## Current release managers

Solr has no fixed release-manager rotation; a committer volunteers per cut.
Two authoritative sources, in order:

1. The `[VOTE]` / `[RESULT][VOTE]` thread for that release on
   `dev@solr.apache.org`. **The sender of the `[RESULT][VOTE] …` message is the
   release manager for that cut.** Archive:
   <https://lists.apache.org/list.html?dev@solr.apache.org>
2. The release announcement on `announce@apache.org` / `users@solr.apache.org`.

There is no wiki schedule page that is reliably current; prefer the vote
thread.

## Known release-manager rotations

None. Solr runs no release-manager rotation roster — see above.

## Release managers for releases currently relevant to the security tracker

TODO: for each recently-shipped or upcoming release carrying security
fixes, record:

- the release name + date;
- the release manager (with email + GitHub handle);
- the source of that attribution (archive URL to the `[RESULT][VOTE]`
  thread);
- which CVEs shipped in it.

When this list becomes stale, the sync skill will surface it as a
blocker.

## Security team roster

TODO: the **authoritative** source is the collaborator list of the
tracker repository — anyone listed as a collaborator, regardless of
permission level, is on the security team.

```bash
gh api repos/<tracker>/collaborators --jq '.[].login'
```

Snapshot (update in the same change as member joins / rotates):

> TODO: list of GitHub handles.

## What this means for sync and fix skills

TODO: explicit defaults for the generic skills:

- Default milestone for a new patch-train security issue.
- Which backport labels the fix skill should apply by default.
- Legacy / do-not-use milestones (branches that have been retired).
- Any other sync-surfaced blockers specific to this project.
