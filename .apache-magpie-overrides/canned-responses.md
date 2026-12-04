<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`Apache Solr` — canned responses](#apache-solr--canned-responses)
  - [Dashboard decision vs email reply](#dashboard-decision-vs-email-reply)
  - [Minimum viable canned responses](#minimum-viable-canned-responses)
    - [Confirmation of receiving the report](#confirmation-of-receiving-the-report)
    - [Negative assessment — out of scope per the Security Model](#negative-assessment--out-of-scope-per-the-security-model)
    - [Negative assessment — not a vulnerability](#negative-assessment--not-a-vulnerability)
  - [Common "known-invalid" categories](#common-known-invalid-categories)
    - [Automated scanning results](#automated-scanning-results)
    - [Consolidated multi-issue report](#consolidated-multi-issue-report)
    - [Media / research-disclosure request](#media--research-disclosure-request)
    - [Report sent as zip file or external link](#report-sent-as-zip-file-or-external-link)
    - [Publicly-disclosed issue (reported after public disclosure)](#publicly-disclosed-issue-reported-after-public-disclosure)
  - [TODO — status-update templates](#todo--status-update-templates)
    - [CVE allocated (Step 6)](#cve-allocated-step-6)
    - [Fix PR opened (Step 10)](#fix-pr-opened-step-10)
    - [Fix PR merged (Step 11)](#fix-pr-merged-step-11)
    - [Release shipped (Step 12)](#release-shipped-step-12)
    - [Advisory sent (Step 13)](#advisory-sent-step-13)
    - [CVE published on cve.org (post-Step 15)](#cve-published-on-cveorg-post-step-15)
    - [Credit correction (Step 16)](#credit-correction-step-16)
  - [Drafting rules](#drafting-rules)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# `Apache Solr` — canned responses

> **Source of truth:** the PMC's published templates at
> <https://solr.apache.org/security-reporting.html#canned-responses> (Responses A–E).
> The templates here follow them closely, adding specific threat-model links and the
> credit question; when the website changes, update this file to match. Templates
> marked *Not on the website* are drafts the PMC has not reviewed yet.

Reusable reporter-facing reply templates. These are sent **verbatim**
as email replies on the original inbound thread, so tone matters —
follow the *"Tone: polite but firm"* and *"Brevity: emails state
facts, not context"* rules in
[`../../AGENTS.md`](../../../AGENTS.md). Every template links into the
project's Security Model (see
[`security-model.md`](security-model.md)) rather than paraphrasing
it.

The [`security-issue-import`](../../../skills/security-issue-import/SKILL.md)
skill sends the *Confirmation of receiving the report* template
verbatim on every new inbound report — that one is **load-bearing**
and must exist before the skill is useful. The rest can be filled in
gradually as real reports surface categories the team wants to
canonicalise.

## Dashboard decision vs email reply

Reports to Solr usually also have a case on the ASF security dashboard,
<https://dash.security.apache.org/>. Its triage actions (accept, accept as
duplicate, reject) email the reporter the decision, plus the feedback typed into
the form, through the ASF's notification service, and record the decision in
the ASF's records. An email reply records nothing there.

- **ALWAYS** record the accept / duplicate / reject decision on the dashboard
  when the report has a dashboard case. A human clicks the triage button on the
  project page; the skills only propose the dashboard link and never apply it.
- **NEVER** email a decision template for a report that is triaged on the
  dashboard: the reporter would get the decision twice. Paste the template text
  into the dashboard form's feedback field instead.
- **NEVER** mark a case duplicate before the PMC has accepted the primary report
  as a vulnerability. "Duplicate" is an accept, and its email tells the reporter
  a fix is in progress.
- **NEVER** put a `SOLR-NNNNN` key or other private detail in the duplicate
  form's free-text field; it is pasted verbatim into the email. **ALWAYS** use a
  neutral pointer such as the primary report's date and subject.
- **ALWAYS** use an email reply for what the dashboard has no button for: the
  receipt confirmation, conversation before a decision, status updates after
  acceptance, and any report with no dashboard case.

| Template | Route |
|---|---|
| Confirmation of receiving the report | Email |
| Negative assessment — out of scope per the Security Model | Dashboard reject, as feedback text |
| Negative assessment — not a vulnerability | Dashboard reject, as feedback text |
| Automated scanning results | Email (asks for a proper report; no decision yet) |
| Consolidated multi-issue report | Email (asks for separate reports; no decision yet) |
| Report sent as zip file or external link | Email (asks for a plaintext resend; no decision yet) |
| Media / research-disclosure request | Email |
| Publicly-disclosed issue | Email; if the PMC then closes the case, dashboard reject with the same text |
| Status-update templates | Email |

## Minimum viable canned responses

At a minimum, the following templates should exist before a tracker
team goes live.

### Confirmation of receiving the report

<!-- Source: https://solr.apache.org/security-reporting.html#canned-responses
     (Response A: Acknowledgment). Adds the threat-model link and the credit question, and
     leaves out "created a private issue": the PMC may discuss in the thread first and only
     open a private Jira once there is work to do. -->

```text
Thank you for your security report.

We have received your report. The Solr PMC will review it against Solr's threat model
(https://github.com/apache/solr/blob/main/THREAT_MODEL.md) and aim to update
you within 90 days. We will keep you informed through this email thread.

Please do not discuss this report on public channels (mailing lists,
GitHub, social media) until we have coordinated public disclosure with you.

If the report leads to an advisory we will credit you. Please tell us the
name, handle or affiliation you would like used, or whether you prefer not
to be credited.

If you have additional information, please reply to this email.

Apache Solr Security Team
security@solr.apache.org
https://solr.apache.org/security.html
```

### Negative assessment — out of scope per the Security Model

<!-- Source: https://solr.apache.org/security-reporting.html#canned-responses
     (Response E: Reject — no authentication, behavior within expected role, or outside
     the threat model). Names the single reason and the specific threat-model section. -->

```text
Thank you for your security report.

After reviewing your report, we are unable to treat this as a security
vulnerability. <ONE OF THE REASONS BELOW, KEEP ONLY THE ONE THAT APPLIES>

  - The behavior requires Solr to be running without authentication.
    Solr is not designed for unauthenticated operation in any networked
    environment. Running without authentication is a misconfiguration,
    not a Solr vulnerability.

  - The action performed was permitted by the role used in your test.
    A vulnerability requires either that the action exceeded what the
    role should allow, or that it should never be permitted for any role.

  - The behavior is expected or out of scope according to Solr's threat
    model, specifically:

      <SECTION-URL>

If you believe our assessment is incorrect, please reply with details
explaining why the behavior should not be possible under your tested
configuration and role, and which threat model assumption it violates.

Please read https://solr.apache.org/security-reporting.html for the full process.

Apache Solr Security Team
```

Keep exactly one reason. Pick `<SECTION-URL>` from the model rather than
paraphrasing it. The sections used most often:

- Out of scope: https://github.com/apache/solr/blob/main/THREAT_MODEL.md#3-out-of-scope-explicit-non-goals
- Properties Solr does not provide: https://github.com/apache/solr/blob/main/THREAT_MODEL.md#9-security-properties-the-project-does-not-provide
- Configuration variants: https://github.com/apache/solr/blob/main/THREAT_MODEL.md#5a-configuration-variants--the-central-knobs
- Operator responsibilities: https://github.com/apache/solr/blob/main/THREAT_MODEL.md#10-downstream-responsibilities-operator
- Known non-findings: https://github.com/apache/solr/blob/main/THREAT_MODEL.md#11a-known-non-findings-recurring-false-positives

### Negative assessment — not a vulnerability

<!-- Not on the website. For a report that is in scope but describes an ordinary bug or
     design question rather than a vulnerability. Draft, pending PMC review. -->

```text
Thank you for your security report.

After reviewing your report, the Solr PMC does not consider the behavior
you describe a security vulnerability. <ONE SENTENCE SAYING WHY, IN THE
TEAM'S OWN WORDS.>

If you would like this tracked as an ordinary bug or improvement, please
file it publicly at https://issues.apache.org/jira/browse/SOLR. If you think
any part of it is still sensitive, ask us before including exploitation
detail in a public issue.

Please read https://solr.apache.org/security-reporting.html for the full process.

Apache Solr Security Team
```

The one-sentence reason is not optional and must not be replaced with a generic
phrase. If the team cannot state it in a sentence, the assessment is not finished.

## Common "known-invalid" categories

Each template is addressed to a specific reporter shape. Add new ones
as the team encounters repeat categories.

### Automated scanning results

<!-- Source: https://solr.apache.org/security-reporting.html#canned-responses
     (Response B: Reject — scanner output without reproduction steps). -->

```text
Thank you for contacting the Solr security team.

We are unable to process reports that consist solely of scanner tool output
or an LLM-generated report without a demonstrated reproduction of the
vulnerability in Apache Solr.

Scanner reports list dependency CVEs that are often not applicable to how
Solr uses those libraries. Before filing a security report, please:

1. Check https://solr.apache.org/security-dependency-cves.html — we publish
   a VEX file listing CVEs already assessed as not exploitable in Solr.
2. Verify the issue is actually exploitable in a properly configured Solr
   instance (with authentication and authorization enabled).
3. Read Solr's threat model and confirm the issue crosses a trust boundary:
   https://github.com/apache/solr/blob/main/THREAT_MODEL.md
4. Write step-by-step reproduction steps that demonstrate the impact on
   Solr specifically, and send one finding per email.

For dependency upgrade discussions, the public Solr users list is the
right venue: users@solr.apache.org

Please read https://solr.apache.org/security-reporting.html for the full process.

Apache Solr Security Team
```

### Consolidated multi-issue report

<!-- Source: https://solr.apache.org/security-reporting.html#canned-responses
     (Response C: Reject — multiple distinct vulnerabilities in one email). -->

```text
Thank you for your security report.

Your email appears to describe several separate potential vulnerabilities.
To allow each issue to be tracked, fixed, and disclosed independently,
please re-submit each as a separate email to security@solr.apache.org.
You will be credited on each one individually.

Each email should cover exactly one vulnerability with:
  - A clear description of the issue
  - Step-by-step reproduction instructions
  - The Solr version tested
  - The impact and attack scenario

We will begin reviewing each issue once we receive the separate reports.

Please read https://solr.apache.org/security-reporting.html for the full process.

Apache Solr Security Team
```

### Report sent as zip file or external link

<!-- Source: https://solr.apache.org/security-reporting.html#canned-responses
     (Response D: Reject — report sent as zip file or external link). -->

```text
Thank you for your security report.

For security reasons, the Solr PMC does not open zip file attachments
or follow external links (Google Docs, Dropbox, etc.) in security reports.

Please re-send your report as plaintext in the body of an email to
security@solr.apache.org, including:

  - Description of the vulnerability
  - Step-by-step reproduction instructions
  - Solr version and configuration tested
  - Expected vs. actual behavior
  - Any relevant log output, pasted directly into the email

We look forward to reviewing your report once re-submitted in plaintext.

Please read https://solr.apache.org/security-reporting.html for the full process.

Apache Solr Security Team
```

### Media / research-disclosure request

<!-- Not on the website. Draft, pending PMC review. -->

```text
Thank you for letting us know about your planned publication.

The Solr PMC coordinates disclosure so that users have a fixed release
available before details become public. If the issue you intend to write
about is still unfixed, we ask you to hold publication until the fix
ships; we will tell you as soon as it does.

If it is already fixed and the advisory has been published, the details
are public and you are free to write about it. Our advisories are listed
at https://solr.apache.org/security.html

We are happy to review a draft for technical accuracy, but we do not
approve or endorse third-party publications.

Apache Solr Security Team
```

### Publicly-disclosed issue (reported after public disclosure)

<!-- Not on the website. Draft, pending PMC review. -->

```text
Thank you for your security report.

The behavior you describe is already public: <REFERENCE: CVE id, advisory
URL or public issue>. There is no embargo to maintain, so this can be
discussed openly.

If you believe your finding goes beyond what was disclosed there, please
reply with the specific difference and we will assess it as a new report.

Apache Solr Security Team
```

## TODO — status-update templates

Every lifecycle transition that the team commits to notifying the
reporter about (per
[`../../docs/security/roles.md#keeping-the-reporter-informed`](../../../docs/security/roles.md#keeping-the-reporter-informed))
needs a short template. Skills draft from these verbatim and send
on the original inbound thread.

The **Brevity** shape from [`../../AGENTS.md`](../../../AGENTS.md)
applies to every one of these: three paragraphs at most —
*what changed / what comes next / artifact URL*.

Minimum set (one per lifecycle transition):

| Template | Process step | Sent by |
|---|---|---|
| CVE allocated | Step 6 | `security-cve-allocate` skill |
| Fix PR opened | Step 10 | `security-issue-fix` / `security-issue-sync` skill |
| Fix PR merged | Step 11 | `security-issue-sync` skill |
| Release shipped (fix released) | Step 12 | `security-issue-sync` skill |
| Advisory sent | Step 13 | Release manager + `security-issue-sync` follow-up |
| CVE published on cve.org | post-Step 15 | `security-issue-sync` skill (recently-closed scan) |
| Credit correction | Step 16 | Release manager |

Each row above corresponds to a section below; flesh out the
template body with project-specific wording.

### CVE allocated (Step 6)

TODO: one paragraph stating the CVE has been allocated, naming the bare
CVE ID, and one stating the advisory will be sent when the fix ships.
Never the CVE-tool record URL: the reporter cannot open it.

### Fix PR opened (Step 10)

TODO: one paragraph stating the fix PR is now public (with the note
that its description is scrubbed of security-nature signals), one
stating the advisory follows on release, one line with the fix-PR
URL.

### Fix PR merged (Step 11)

TODO: one paragraph stating the fix has merged + the target release
it will ship in, one stating the advisory will go to the project's
users and announce lists when that release ships, one line with the
merged PR URL.

### Release shipped (Step 12)

TODO: one paragraph stating the release has shipped, one stating
the release manager will send the advisory next + we will follow
up when archived, one line with the release-tag URL.

### Advisory sent (Step 13)

TODO: one paragraph stating the advisory has been sent + release
is live, one stating a final note will follow once the CVE
propagates to cve.org, one line with the advisory-archive URL.

### CVE published on cve.org (post-Step 15)

TODO: one paragraph stating the CVE is now live on cve.org and the
disclosure process is complete, one "thank you for the responsible
disclosure" line, one line with the `https://www.cve.org/CVERecord?id=<CVE-ID>`
URL.

### Credit correction (Step 16)

TODO: one paragraph stating the credits have been corrected, one
stating the update has been pushed to cve.org, one line with the
updated record URL.

## Drafting rules

- **Do not paraphrase the Security Model.** Link to the chapter.
- **Do not echo reporter-supplied CVSS scores.** See the rule in
  [`../../AGENTS.md`](../../../AGENTS.md#reporter-supplied-cvss-scores-are-informational-only--never-propagate-them).
- **Tracker URLs are public-safe identifiers** per the
  [Confidentiality of `<tracker>`](../../../AGENTS.md#confidentiality-of-the-tracker-repository)
  rule and *may* appear in these templates (typically as a
  `Tracker reference: TRACKER_URL (private; identifier only — page
  will 404 for you)` line on status updates). Tracker *contents*
  (comment quotes, label transitions, body excerpts) and the
  ASF-OAuth-gated CVE-tool URL (`cveprocess.apache.org/cve5/...`)
  must not appear in templates that go out as email — they remain
  internal-only.
- **Every transition that warrants a reply is listed in
  [`../../docs/security/roles.md`](../../../docs/security/roles.md#keeping-the-reporter-informed)** —
  treat that list as authoritative.
