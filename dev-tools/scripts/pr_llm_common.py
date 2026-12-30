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

"""Helpers shared by the LLM-powered PR scripts (pr-triage-llm.py, pr-merge-msg.py)."""

import fnmatch
import json
import os
import urllib.error
import urllib.request

DEFAULT_BASE_URL = "https://llm.apache.org/v1"


class NoAnswer(Exception):
    """The model gave no usable answer; the caller decides what to do."""


def matches_any(path, globs):
    # fnmatch's '*' crosses '/', which is what we want for '**' style globs here.
    return any(fnmatch.fnmatchcase(path, g) for g in globs or [])


def build_diff(files, cfg):
    budget = int(cfg.get("max_diff_chars", 60000))
    excluded = cfg.get("exclude_patches", [])
    parts, used, omitted = [], 0, []
    # Java first; truncation hits the tail.
    for f in sorted(files, key=lambda f: not f["filename"].endswith(".java")):
        name, patch = f["filename"], f.get("patch")
        if patch is None or matches_any(name, excluded):
            omitted.append(name)
            continue
        chunk = f"--- {name} ({f['status']})\n{patch}\n"
        if used + len(chunk) > budget:
            omitted.append(name)
            continue
        parts.append(chunk)
        used += len(chunk)
    return "".join(parts), omitted


def call_model(messages, cfg, json_mode=True):
    base = os.environ.get("LLM_BASE_URL", DEFAULT_BASE_URL).rstrip("/")
    key = os.environ.get("LLM_API_KEY") or os.environ["ASF_LLM_API_KEY"]
    body = {
        "model": os.environ["LLM_MODEL"],
        "messages": messages,
        "temperature": cfg.get("model_defaults", {}).get("temperature", 0),
        "max_tokens": cfg.get("model_defaults", {}).get("max_tokens", 2000),
    }
    if json_mode:
        body["response_format"] = {"type": "json_object"}
    body.update(cfg.get("model_defaults", {}).get("extra_body", {}))
    req = urllib.request.Request(
        base + "/chat/completions",
        data=json.dumps(body).encode(),
        headers={
            "Authorization": "Bearer " + key,
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=300) as resp:
            data = json.load(resp)
    except urllib.error.HTTPError as e:
        raise NoAnswer(f"HTTP {e.code}: {e.read()[:2000].decode(errors='replace')}")
    except (OSError, ValueError) as e:  # URLError, timeout, invalid JSON
        raise NoAnswer(f"request failed: {e!r}")
    try:
        choice = data["choices"][0]
        content = choice["message"].get("content") or ""
    except (KeyError, IndexError, TypeError, AttributeError):
        raise NoAnswer(f"unexpected response: {str(data)[:500]}")
    if choice.get("finish_reason") == "length" or not content.strip():
        raise NoAnswer(f"truncated or empty reply (finish_reason={choice.get('finish_reason')})")
    return content, data.get("usage", {})
