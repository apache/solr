<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — CVE title normalisation](#apache-solr--cve-title-normalisation)
  - [Strip cascade](#strip-cascade)
  - [Implementation recipe](#implementation-recipe)
  - [Sanity check](#sanity-check)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — CVE title normalisation

The CVE record's `title` field is scoped to the product by the CNA
container (e.g. `Apache <Project>`, `Apache <Project> <Component>
Provider`), so the title pasted into the CVE-tool allocation form
should be the **bare description** — no project prefix, no
redundant version suffix, no reporter-added tag like
`[ Security Report ]`.

The [`security-cve-allocate`](../../../skills/security-cve-allocate/SKILL.md)
skill reads this file for the exact strip cascade to apply to the
tracker title before pasting it into the allocation form.

**If this project's titles are already normalised** (reporters
don't prepend `<Project>:` or add bracketed tags), you can leave
this file with a note to that effect and the skill will skip the
stripping step. Otherwise, list the regex cascade below.

## Strip cascade

One rule per bullet, applied in order:

1. Leading bracketed `security` / `important` tag —
   `^[ \t]*(?:\[[^\]]*\b(?:Security|Important)\b[^\]]*\]|\([^)]*\b(?:Security|Important)\b[^)]*\))[ \t:|\-–—]*`
   Matches any square- or round-bracketed leading tag whose body
   contains the word *security* or *important* (case-insensitive) —
   e.g. `[Security Report]`, `(Security Issue)`, `[ Security
   Vulnerability ]`, `[IMPORTANT]`, `(Important — please read)`.
   Followed by an optional separator. Apply with `re.IGNORECASE`.
2. Leading plain tags — `^[ \t]*Security (Report|Issue|Vulnerability|Bug)[ \t:|\-–—]+`
3. Leading `Apache Solr` (optional version, optional separator) — e.g. `Apache Solr 9.8: …`
4. Leading bare product name (optional version) — `Solr:` / `Solr 10.1 -`, only before a separator
5. Re-apply 1 and 2 — after stripping a version prefix the title
   often reveals a nested `Security Issue |` tag.
6. Trailing `in Apache Solr` / `in Solr`
7. Trailing bare version parens — e.g. `(Solr 9.10.1)`, `(10.0.0)`
8. GHSA ID paren, **anywhere in the title** —
   `[ \t]*\(GHSA-[\w-]+\)\.?`
9. Known external-tracker IDs (square or round brackets),
   **anywhere in the title** —
   `[ \t]*(?:\[(?:ZDRES|HUNTR|GHSL)-[\w-]+\]|\((?:ZDRES|HUNTR|GHSL)-[\w-]+\))\.?`
   Strips IDs from known external trackers — `(ZDRES-223)`,
   `[HUNTR-456]`, `(GHSL-2024-001)` — in either bracket style. Extend
   the alternation per project when a new reporter brand surfaces
   (e.g. `SNYK-…`, `BDSA-…`, internal bug-bounty platforms).
10. *"split from #NNN"* paren, **anywhere in the title** —
    `[ \t]*\([^)]*split from #\d+[^)]*\)\.?`
10b. Prior-CVE parenthetical, **anywhere in the title** —
    `[ \t]*\([^)]*\bCVE-\d{4}-\d{4,7}\b[^)]*\)\.?`
    Catches `(CVE-…)`, `(possible CVE-… variant)`, `(incomplete fix
    for CVE-…)`, `(fix-bypass of CVE-…)`. The cross-CVE relationship
    belongs in the public summary's cross-CVE clause, never in the
    title.

    **Why items 8–10b are not end-anchored.** Each requires a
    well-formed tracker ID inside the parentheses, so the
    over-stripping risk is low, and the reason the parenthetical does
    not belong in `containers.cna.title` has nothing to do with where
    in the string it sits. An end-anchored cascade reports
    *changed=no* on a title that still carries one mid-string — e.g.
    `Path traversal (incomplete fix for CVE-2026-12345) in the
    parser` — and that title then ships to the CVE record. Contrast
    the reporter *follow-up* paren below, which stays end-anchored on
    purpose: its `<name>` part is loose enough that stripping it
    mid-title could eat a substantive clause.
11. Trailing trivia — strip trailing whitespace, trailing `.`,
    collapse internal whitespace.
12. Capitalise — upper-case the first letter; leave the rest alone
    so acronyms stay intact.

## Implementation recipe

The cascade runs in code
(`security-management cve-allocate title`, `security-cve-allocate`
Step 2). It takes three values
from this file, so record them here once you settle on them:

- `project_names` — the names a separator may follow or not
  (e.g. `Apache Foo`, stripped from `Apache Foo: …`, `Apache Foo 1.2 …`,
  `… in Apache Foo` and `… (Apache Foo 1.2)`).
- `short_names` — the names stripped only before a separator
  (e.g. `Foo:`), so a title that starts with the component name keeps it.
- `tracker_prefixes` — the external tracker IDs a parenthetical may carry
  (default `ZDRES`, `HUNTR`, `GHSL`).

Solr's values:

- `project_names`: `Apache Solr`
- `short_names`: `Solr`
- `tracker_prefixes`: the default (`ZDRES`, `HUNTR`, `GHSL`)

The result is the bare vulnerability description that goes into the
CVE record's `title` field.

## Sanity check

Show the stripped title and the original title side by side in the
security-cve-allocate proposal so the user can spot any over-stripping
before pasting into the CVE tool. If the strip collapses the title
to fewer than 3 words, surface that as a warning and propose a
manual override — over-stripping is worse than leaving one
redundant word in.
