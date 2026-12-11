<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — Security Model reference](#apache-solr--security-model-reference)
  - [Authoritative URL](#authoritative-url)
  - [Known-useful anchors](#known-useful-anchors)
  - [Drafting rule](#drafting-rule)
  - [Public security policy](#public-security-policy)
  - [Severity-rating reference](#severity-rating-reference)
  - [Model preparation, verification, and update](#model-preparation-verification-and-update)
    - [Repositories in scope](#repositories-in-scope)
    - [Model revision date](#model-revision-date)
    - [Scanner threat-model summaries](#scanner-threat-model-summaries)
    - [Rubric](#rubric)
    - [Where substantive conversation goes](#where-substantive-conversation-goes)
    - [PR conventions](#pr-conventions)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — Security Model reference

This file is the project-specific reference to the project's
**Security Model**, which the canned responses and validity
assessments cite as the authoritative answer to *"is this a
vulnerability in `<Project>`?"*.

Project-agnostic drafting rules (tone, brevity, threading) live in
the repo-level [`../../AGENTS.md`](../../../AGENTS.md). The *content*
the responses link to is what lives here.

## Authoritative URL

<https://github.com/apache/solr/blob/main/THREAT_MODEL.md>

Canned responses must link directly to the relevant chapter instead of
paraphrasing it; paraphrases drift over time and create a second
source of truth that has to be maintained.

> The [Apache Solr Threat Model](https://github.com/apache/solr/blob/main/THREAT_MODEL.md)
> is the authoritative source for what is and is not considered a
> security vulnerability in Apache Solr.

**Numbering note — read before citing a section.** Solr's model uses flat
`§1`–`§15` headings, not the Alpha-Omega `§1.x` sub-numbering the
`security-model-*` skills cite. The concepts line up; the coordinates do not.
Translate before quoting a section number at anyone:

| Alpha-Omega (what the skills cite) | Solr's model |
|---|---|
| `§1.3` scope | `§2` Scope and intended use, `§3` Out of scope |
| `§1.7` input assumptions | `§6` Assumptions about inputs |
| `§1.11` properties provided | `§8` Security properties the project provides |
| `§1.12` properties disclaimed | `§9` Security properties the project does *not* provide |
| `§1.15` known non-findings | `§11a` Known non-findings (recurring false positives) |
| `§1.17` dispositions | `§13` Triage dispositions |
| `§1.18` open questions | `§14` Open questions for the maintainers |

## Known-useful anchors

- `#11a-known-non-findings-recurring-false-positives`
- `#13-triage-dispositions`
- `#9-security-properties-the-project-does-not-provide`
- `#8-security-properties-the-project-provides-auth--authz-enabled`
- `#5a-configuration-variants--the-central-knobs`
- `#6-assumptions-about-inputs`
- `#3-out-of-scope-explicit-non-goals`
- `#10-downstream-responsibilities-operator`
- `#14-open-questions-for-the-maintainers`

## Drafting rule

When adding a new canned response, identify the matching chapter in
the Security Model first. If no chapter covers the case, that is a
signal the Security Model should be updated **upstream** (in the
project's source repository) rather than duplicated in
[`canned-responses.md`](canned-responses.md).

## Public security policy

<https://github.com/apache/solr/blob/main/SECURITY.md>, which directs
reporters to `security@solr.apache.org`. The reporting procedure, submission
rules and response timeframes: <https://solr.apache.org/security-reporting.html>.
Published advisories: <https://solr.apache.org/security.html>.

## Severity-rating reference

Solr is an ASF project, so the
[ASF Severity Rating blog post](https://security.apache.org/blog/severityrating)
is the rubric. For other projects, point at whatever rubric the
team uses when scoring severity. Reporter-supplied CVSS scores are
informational only — the ASF-level rule that governs this is in
the repo-level
[`../../AGENTS.md`](../../../AGENTS.md#reporter-supplied-cvss-scores-are-informational-only--never-propagate-them)
(it is not project-specific).

## Model preparation, verification, and update

Read by the three `security-model-*` skills — see
[`docs/security/security-model-preparation.md`](../../../docs/security/security-model-preparation.md)
for what each field is used for. Leave a row `TODO` until the project
actually has that piece; a skill that needs a missing value asks rather
than guessing.

### Repositories in scope

Every repository whose security posture this model covers, with
its shape. `in-repo` means the model file lives in that repository;
`pointer` means the repository wires its discoverability chain to an
umbrella model held elsewhere (the normal shape for build tooling,
language ports, and other satellites).

| Repository | Shape | Model location | Note for `AGENTS.md` |
|---|---|---|---|
| `apache/solr` | `in-repo` | `THREAT_MODEL.md` | Reached via `AGENTS.md` → `SECURITY.md` → `THREAT_MODEL.md`. |

**Open question for the PMC:** whether the PMC's other repositories
(`apache/solr-operator`, `apache/solr-sandbox`, `apache/solr-site`, …) are
covered by this model as `pointer` rows. Naming a repository here asserts the
model covers it, so none is listed until the PMC decides.

Each repository is verified independently — an `AGENTS.md` in one says
nothing about a sibling.

### Model revision date

`2026-07` — the model landed in PR #4522 and has not been revised since.
The update skill therefore defaults its window to everything closed since
2026-07.

### Scanner threat-model summaries

Copies of this model summarised for an automated scanner — written by
[`security-submit-to-oss-scan`](../../magpie-security/skills/submit-to-oss-scan/SKILL.md),
refreshed whenever `security-model-update` lands a model commit the copy
was not derived from. Record the model file's commit, not a date: two
amendments in one month must still be told apart. Leave the table empty when the project is enrolled in no scanner.

| Scanner | Copy location | Derived from model commit |
|---|---|---|
<!-- Empty on purpose: Solr is enrolled in no automated scanner that holds a
     derived copy of this model. `security-submit-to-oss-scan` adds a row when
     that changes. -->

### Rubric

The section numbers the skills cite (§1.15 known non-findings, §1.17
dispositions) are coordinates into the Alpha-Omega threat-model
specification: <https://github.com/alpha-omega-security/threat-model>.
Magpie references it and keeps no local copy. Override this only if the
project measures its model against a different published rubric.

### Where substantive conversation goes

`private@solr.apache.org` — the PMC's private list. Model gaps, missing
sections and broken links go there, never to a public issue tracker.
Reports themselves go to `security@solr.apache.org`.

### PR conventions

Used by the `model_pr.py` helper when it opens a discoverability or
model PR.

| Setting | Value |
|---|---|
| Branch prefix | `security-model` |
| Base branch | `main` |
| License header for created files | `apache-full` — Solr's licence check matches the canonical ASF boilerplate; `THREAT_MODEL.md` and `SECURITY.md` both carry the full header, not an SPDX line |
| Reporting address for a created `SECURITY.md` | `security@solr.apache.org` |
