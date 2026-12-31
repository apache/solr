#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Proposes the squash-merge commit message for a pull request. An LLM writes the title and
body following .github/pr-triage/merge-message.md; code adds the " (#N)" title suffix and the
footers: one Generated-by line merging the AI disclosures of every commit, and a
Co-authored-by line per human co-author, including commit authors other than the PR author,
which a squash would drop.

Run by .github/workflows/pr-merge-ready.yml, or stand-alone (needs `gh` authenticated, and
LLM_API_KEY or ASF_LLM_API_KEY plus LLM_MODEL in the environment):
  pr-merge-msg.py --number 1234 [--repo apache/solr]
Instead of --number, give --pr pr.json --files files.json --commits commits.json (the
responses of GET /pulls/N, /pulls/N/files and /pulls/N/commits).

The message goes to stdout. --out writes a markdown section (the message in a fenced block)
for a PR comment; nothing is written when the model gives no usable answer.
  ... --dry-run   print the prompt, don't call the model
  ... --reply F   use the model's reply from file F instead of calling the model

Environment: LLM_BASE_URL (default https://llm.apache.org/v1), LLM_API_KEY or ASF_LLM_API_KEY,
LLM_MODEL.
Tests: python3 -m unittest discover -s dev-tools/scripts/tests -p test_pr_*.py
"""

import argparse
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pr_llm_common import NoAnswer, build_diff, call_model, matches_any  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DEFAULT_CONFIG = os.path.join(ROOT, ".github/pr-triage/judgements.json")
DEFAULT_PROMPT = os.path.join(ROOT, ".github/pr-triage/merge-message.md")
MARKER = "<!-- pr-merge-ready -->"

TRAILER_KEYS = {"co-authored-by", "generated-by", "assisted-by"}
AI_CO_AUTHOR_RE = re.compile(r"noreply@(anthropic|openai)\.com|cursoragent@|\bcopilot\b", re.I)
# "(1M context)", or a version number such as the " 5.5" of "Claude Opus 5.5" or the "-5" of "GPT-5"
AI_VERSION_RE = re.compile(r"\s*\([^()]*context\)|[\s-]v?\d+(\.\d+)*(?![\w.])", re.I)
JIRA_RE = re.compile(r"\b([A-Z][A-Z0-9]+-\d+)\b")
NOT_JIRA_PREFIXES = {"UTF", "ISO", "SHA", "HTTP", "PR", "CVE", "GHSA", "RFC"}
CHANGELOG_GLOBS = ["changelog/unreleased/**"]


def run(cmd, input_text=None):
    r = subprocess.run(cmd, input=input_text, capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"{' '.join(cmd)} failed: {r.stderr.strip()}")
    return r.stdout


def gh_api(path):
    """All items of a paginated list endpoint, or the object of a single-resource one."""
    pages = json.loads(run(["gh", "api", "--paginate", "--slurp", path]))
    if pages and isinstance(pages[0], list):
        return [item for page in pages for item in page]
    return pages[0] if pages else None


def fetch(repo, number):
    base = f"repos/{repo}/pulls/{number}"
    return gh_api(base), gh_api(base + "/files"), gh_api(base + "/commits")


def parse_trailers(message):
    out = run(["git", "interpret-trailers", "--parse"], input_text=message)
    result = []
    for line in out.splitlines():
        key, sep, value = line.partition(":")
        key = key.strip().lower()
        if sep and key in TRAILER_KEYS:
            result.append((key, value.strip()))
    return result


def is_bot(name, email, login):
    return any(s in f"{name} {email} {login}".lower() for s in ("[bot]", "github-actions", "dependabot"))


def compute_footers(pr, commits):
    tools, people = {}, {}  # both keyed by lowercase, to deduplicate

    def add(key, value):
        if key == "co-authored-by" and not AI_CO_AUTHOR_RE.search(value):
            people.setdefault(value.lower(), value)
        else:
            tool = AI_VERSION_RE.sub("", re.sub(r"<[^>]*>", "", value)).strip()
            tools.setdefault(tool.lower(), tool)

    primary = ((pr.get("user") or {}).get("login") or "").lower()
    for c in commits:
        for key, value in parse_trailers(c["commit"]["message"]):
            add(key, value)
    for c in commits:
        author = c["commit"].get("author") or {}
        name, email = author.get("name", ""), author.get("email", "")
        login = ((c.get("author") or {}).get("login")) or ""
        if not email or is_bot(name, email, login) or (primary and primary in (login.lower(), email.lower())):
            continue
        add("co-authored-by", f"{name} <{email}>")
    # A name contained in another, like "Claude Opus" in "Claude Code (Claude Opus)", adds nothing
    merged = [tool for k, tool in tools.items() if k and not any(k != other and k in other for other in tools)]
    footers = [f"Generated-by: {', '.join(merged)}"] if merged else []
    return footers + [f"Co-authored-by: {person}" for person in people.values()]


def changelog_text(files):
    """Added lines of the PR's changelog entries."""
    return "\n".join(
        line[1:] for f in files if f["status"] != "removed" and matches_any(f["filename"], CHANGELOG_GLOBS)
        for line in (f.get("patch") or "").splitlines() if line.startswith("+"))


def jira_candidates(pr, files):
    """JIRA keys from the links of the PR's changelog entry, else from the PR title."""
    def keys(text):
        found = []
        for key in JIRA_RE.findall(text):
            if key.split("-")[0] not in NOT_JIRA_PREFIXES and key not in found:
                found.append(key)
        return found

    links = "\n".join(line for line in changelog_text(files).splitlines()
                      if re.match(r"\s*(-\s*)?(name|url):", line))
    return keys(links) or keys(pr.get("title", ""))


def build_messages(pr, files, commits, cfg, prompt):
    jira = jira_candidates(pr, files)
    file_list = "\n".join(
        f"{f['status']:9} +{f.get('additions', 0)}/-{f.get('deletions', 0)}  {f['filename']}" for f in files)
    diff, omitted = build_diff(files, cfg)
    changelog = changelog_text(files).strip()
    user = (
        f"JIRA key candidates: {', '.join(jira) or '(none; omit the key)'}\n\n"
        f"Pull request title: {pr.get('title', '')}\n\n"
        f"Description:\n<<<\n{(pr.get('body') or '').strip()[:8000]}\n>>>\n\n"
        "Commit headlines (often noise):\n"
        + "".join(f"- {c['commit']['message'].splitlines()[0]}\n" for c in commits if c["commit"]["message"])
        + (f"\nChangelog entry added by the PR:\n<<<\n{changelog}\n>>>\n" if changelog else "")
        + f"\nChanged files ({len(files)}):\n{file_list}\n\nDiff:\n<<<\n{diff}>>>\n"
    )
    if omitted:
        user += f"\n(Patches not shown for {len(omitted)} file(s): too large, binary, or excluded.)\n"
    return [{"role": "system", "content": prompt}, {"role": "user", "content": user}]


def assemble(reply, number, footers):
    """The model's title and body, with " (#N)" appended to the title and the footers added."""
    text = reply.strip()
    fence = re.fullmatch(r"(`{3,})[a-z]*\n(.*)\n\1", text, re.S)
    if fence:
        text = fence.group(2).strip()
    if not text:
        raise NoAnswer("empty reply")
    title, _, rest = text.partition("\n")
    title = re.sub(r"\s*\(#\d+\)\s*$", "", title.strip()) + f" (#{number})"
    message = title + ("\n" + rest.rstrip() if rest.strip() else "")
    return message + ("\n\n" + "\n".join(footers) if footers else "") + "\n"


def comment_section(message):
    """A PR-comment section with the message in a fenced block (mentions inside it don't notify)."""
    longest = max((len(m) for m in re.findall(r"`+", message)), default=0)
    fence = "`" * max(3, longest + 1)
    return (f"{MARKER}\n**Proposed squash-merge message** (LLM-generated; review before use):\n\n"
            f"{fence}text\n{message.rstrip()}\n{fence}\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--number", type=int, help="PR number, fetched with gh")
    ap.add_argument("--repo", help="OWNER/NAME for --number (default: the current repository)")
    ap.add_argument("--pr")
    ap.add_argument("--files")
    ap.add_argument("--commits")
    ap.add_argument("--config", default=DEFAULT_CONFIG)
    ap.add_argument("--prompt", default=DEFAULT_PROMPT)
    ap.add_argument("--reply", help="file with the model's reply, used instead of calling the model")
    ap.add_argument("--out", help="write the markdown comment section here")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    if args.number:
        repo = args.repo or run(["gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"]).strip()
        pr, files, commits = fetch(repo, args.number)
    elif args.pr and args.files and args.commits:
        pr, files, commits = (json.load(open(p, encoding="utf-8")) for p in (args.pr, args.files, args.commits))
    else:
        ap.error("give --number, or all of --pr, --files and --commits")

    with open(args.config, encoding="utf-8") as fh:
        cfg = json.load(fh)
    with open(args.prompt, encoding="utf-8") as fh:
        prompt = fh.read()
    messages = build_messages(pr, files, commits, cfg, prompt)
    if args.dry_run:
        for m in messages:
            print(f"===== {m['role']} =====\n{m['content']}")
        return
    try:
        if args.reply:
            with open(args.reply, encoding="utf-8") as fh:
                reply = fh.read()
        else:
            reply, _ = call_model(messages, cfg, json_mode=False)
        message = assemble(reply, pr["number"], compute_footers(pr, commits))
    except NoAnswer as e:
        print(f"::warning::Merge message skipped: {e}")
        return
    print(message, end="")
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(comment_section(message))


if __name__ == "__main__":
    main()
