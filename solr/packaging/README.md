<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# solr/packaging

Assembles the Solr binary distribution, with the command line client of `cli/` as `bin/solr`, `bin\solr.bat` and `lib/cli/`.

No Java of its own. `README.txt` in this directory ships *inside* the distribution and is not developer documentation.

## Building a distribution

| Task | Output |
| --- | --- |
| `installFullDist` / `installSlimDist` | `build/solr-<version>` / `build/solr-<version>-slim` |
| `fullDistTar` / `slimDistTar` | `build/distributions/solr-<version>[-slim].tgz` |
| `devFull` / `devSlim` / `dev` | a copy at `build/dev` / `build/dev-slim`, for working by hand |

Full adds the examples, modules and cross-dc-manager that slim leaves out. Zip variants are disabled. The test tasks use `build/solr-<version>`, so a `dev` directory you are poking at is never disturbed by a test run.

```bash
./gradlew -p solr/packaging devSlim
cd solr/packaging/build/dev-slim && bin/solr start -f
```

## Tests

The tests that need an unpacked distribution are the command line client's end-to-end tests in `cli/src/e2eTest/`. `integrationTests` builds `build/solr-<version>` and runs them against it; `./gradlew -p cli e2eTest` runs them against `build/dev`. They are not in `check`, as they start real nodes.

CI runs them on Linux and Windows for pull requests touching `cli/`, this module or `solr/server` (`.github/workflows/cli-test.yml`).

## See also

- [`dev-docs/writing-tests.adoc`](../../dev-docs/writing-tests.adoc) — which kind of test to write, how to run each, what to read when one fails.
- [`cli/README.md`](../../cli/README.md) — the command line client and its tests.
