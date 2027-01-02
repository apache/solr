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

"""Offline tests for pr-merge-msg.py. No API calls, credentials or GitHub access."""

import contextlib
import importlib.util
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("pr_merge_msg", ROOT / "dev-tools/scripts/pr-merge-msg.py")
MERGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MERGE)


def commit(message, name="Dev", email="dev@example.com", login="dev"):
    return {"commit": {"message": message, "author": {"name": name, "email": email}}, "author": {"login": login}}


PR = {"number": 42, "title": "Fix the thing", "body": "Details. See SOLR-123.", "user": {"login": "pr-author"},
      "head": {"ref": "SOLR-123-fix"}}
FILES = [
    {"filename": "solr/core/Foo.java", "status": "modified", "additions": 1, "deletions": 1,
     "patch": "@@ -1 +1 @@\n-old\n+new"},
    {"filename": "changelog/unreleased/SOLR-123-fix.yml", "status": "added", "additions": 2, "deletions": 0,
     "patch": "@@ -0,0 +1,5 @@\n+title: Fixed the thing\n+type: fixed\n+links:\n+  - name: SOLR-123\n+    url: https://issues.apache.org/jira/browse/SOLR-123"},
]


class MergeMsgTest(unittest.TestCase):
    def test_footers_from_trailers_and_other_authors(self):
        commits = [
            commit("Fix\n\nCo-authored-by: Claude <noreply@anthropic.com>", "PR Author", "pa@example.com", "pr-author"),
            commit("More", "Eric", "eric@example.com", "epugh"),
            commit("Bot", "github-actions[bot]", "bot@example.com", "github-actions[bot]"),
            commit("Dup\n\nCo-authored-by: Claude <noreply@anthropic.com>", "Eric", "eric@example.com", "epugh"),
        ]
        self.assertEqual(
            ["Generated-by: Claude", "Co-authored-by: Eric <eric@example.com>"],
            MERGE.compute_footers(PR, commits))

    def test_footers_merge_ai_disclosures_without_versions(self):
        commits = [commit(
            "Fix\n\nGenerated-by: Claude Code (Claude Opus 5.5)\nGenerated-by: Claude Code (Claude Opus 5.6)\n"
            "Co-authored-by: Claude Opus 5.5 <noreply@anthropic.com>\n"
            "Co-authored-by: Claude Opus 5.6 (1M context) <noreply@anthropic.com>\n"
            "Assisted-by: GPT-5", login="pr-author")]
        self.assertEqual(["Generated-by: Claude Code (Claude Opus), GPT"], MERGE.compute_footers(PR, commits))

    def test_jira_from_changelog_link_else_title(self):
        no_changelog = FILES[:1]
        pr = {**PR, "title": "SOLR-7: UTF-8 and CVE-2026-1 handling", "body": "See SOLR-9"}
        self.assertEqual(
            (["SOLR-123"], ["SOLR-7"], []),
            (MERGE.jira_candidates(pr, FILES), MERGE.jira_candidates(pr, no_changelog),
             MERGE.jira_candidates({**pr, "title": "No key"}, no_changelog)))

    def test_assemble_replaces_suffix_strips_fence_and_adds_footers(self):
        self.assertEqual(
            "SOLR-1: Fixed it (#42)\n\nBody.\n\n- bullet\n\nCo-authored-by: A <a@b.c>\n",
            MERGE.assemble("```\nSOLR-1: Fixed it (#7)\n\nBody.\n\n- bullet\n```", 42, ["Co-authored-by: A <a@b.c>"]))

    def test_assemble_title_only(self):
        self.assertEqual("Build: Did it (#42)\n", MERGE.assemble("Build: Did it\n", 42, []))

    def test_assemble_empty_reply(self):
        with self.assertRaises(MERGE.NoAnswer):
            MERGE.assemble("  \n", 42, [])

    def test_comment_section_fence_outgrows_backticks_in_message(self):
        section = MERGE.comment_section("Title (#1)\n\nUses ``` in text\n")
        self.assertTrue(section.endswith("````text\nTitle (#1)\n\nUses ``` in text\n````\n"))

    def test_prompt_includes_jira_changelog_and_diff(self):
        user = MERGE.build_messages(PR, FILES, [commit("Fix it")], {}, "SYSTEM")[1]["content"]
        for expected in ("JIRA key candidates: SOLR-123", "title: Fixed the thing", "--- solr/core/Foo.java"):
            self.assertIn(expected, user)

    def test_main_with_reply_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            for name, data in (("pr", PR), ("files", FILES), ("commits", [commit("Fix it", "PA", "pa@example.com", "pr-author")])):
                (tmp / f"{name}.json").write_text(json.dumps(data), encoding="utf-8")
            (tmp / "reply.txt").write_text("SOLR-123: Fixed the thing\n\nIt works now.", encoding="utf-8")
            args = ["pr-merge-msg.py", "--pr", str(tmp / "pr.json"), "--files", str(tmp / "files.json"),
                    "--commits", str(tmp / "commits.json"), "--reply", str(tmp / "reply.txt"),
                    "--out", str(tmp / "out.md")]
            output = io.StringIO()
            with mock.patch("sys.argv", args), contextlib.redirect_stdout(output):
                MERGE.main()
            self.assertEqual("SOLR-123: Fixed the thing (#42)\n\nIt works now.\n", output.getvalue())
            self.assertIn("```text\nSOLR-123: Fixed the thing (#42)", (tmp / "out.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
