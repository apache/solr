<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — scope labels](#apache-solr--scope-labels)
  - [Scope to CVE product / package-name table](#scope-to-cve-product--package-name-table)
  - [Default `packageName` and vendor](#default-packagename-and-vendor)
  - [Closing dispositions (not scope labels)](#closing-dispositions-not-scope-labels)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — scope labels

Every tracker gets **exactly one** scope label at Step 5 of the
handling process (valid/invalid consensus landed). The scope:

- pins the tracker to one product the CVE will be allocated against;
- drives the release train the fix backports to (see
  [`release-trains.md`](release-trains.md));
- determines the milestone format (see
  [`milestones.md`](milestones.md));
- maps to the `product` / `packageName` of the CVE record (see the
  table below).

Solr's reports land in two distinct products, and the distinction matters
because they are different codebases with different release trains and
different CVE records.

Both label names are hyphenated so they are valid Jira labels (Jira refuses a
label containing whitespace).

If a report affects more than one scope, the `security-issue-sync` skill
surfaces this as a blocker and the triager splits it into per-scope trackers.

**Open question for the PMC:** whether `apache/solr-operator` is covered by
Solr's published security model at all is undecided — see the same open item in
[`security-model.md`](security-model.md). Having a scope label for it does not
settle that; it only lets a report be tagged for the right codebase.

## Scope to CVE product / package-name table

| Tracker scope label | CVE product | CVE container `packageName` | Collection URL |
|---|---|---|---|
| `solr` | `Apache Solr` | `org.apache.solr:solr-core` | `https://repo.maven.apache.org/maven2` |
| `solr-operator` | `Apache Solr Operator` | `github.com/apache/solr-operator` | `https://github.com/apache/solr-operator` |

## Default `packageName` and vendor

- `vendor`: `Apache Software Foundation` (from the `project.md → Identity` block).
- Default `packageName` for untagged / uncertain reports: `org.apache.solr:solr-core`.
  The overwhelming majority of reports concern solr-core; a report that is
  plainly about the operator gets the `solr-operator` label at triage instead.

These defaults are declared in [`project.md`](project.md) under
*Identity* and *CVE tooling*; the CVE-JSON generator reads them from
there.

## Closing dispositions (not scope labels)

`invalid`, `not CVE worthy`, `duplicate`, and `wontfix` are **closing
dispositions**, not scope labels. They are set at Step 5 or Step 6
of the process when the tracker leaves the flow without a CVE. They
do not imply a product and never end up in the CVE-tool product
field. These are part of the generic lifecycle — see
[`../../tools/github/labels.md`](../../../tools/github/labels.md).
