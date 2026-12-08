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

# Solr Test Framework

Base classes and utilities for JUnit tests of Solr, published as `solr-test-framework` for plugin and client authors.

Built on `lucene-test-framework`: `SolrTestCase` extends `LuceneTestCase`, so tests inherit randomizedtesting's `RandomizedRunner` — seeded randomness, thread-leak detection, test groups, the `-Ptests.*` options. Solr is on **JUnit 4** (the build calls `useJUnit()`, not `useJUnitPlatform()`); there is no Jupiter support.

## Which base class

| Class | Use it when |
| --- | --- |
| `SolrTestCase` | Default. Anything needing no Solr core. |
| `cloud.SolrCloudTestCase` | You need a real cluster: in-JVM `MiniSolrCloudCluster` with embedded ZooKeeper. |
| `BaseDistributedSearchTestCase` | Distributed-search comparisons against a control core. |
| `SolrTestCaseJ4` | Legacy. Don't extend it in new tests. |

`util.SolrClientTestRule` (with `EmbeddedSolrServerTestRule` / `SolrJettyTestRule`) hands a test a running Solr plus client as a rule instead of a superclass. It composes better than inheritance and is the recommended route for external projects.

## SolrTestCase

Deliberately thin — its javadoc asks you to keep it that way. It contributes the rules every Solr test needs: thread-leak filters (`SolrIgnoredThreadsFilter`), `SystemPropertiesRestoreRule`, `ObjectReleaseTracker` verification after a passing class, `@LogLevel` support, and the test-class naming check. `@ThreadLeakFilters` is not additive: a subclass adding a filter must restate the inherited ones. [`dev-docs/writing-tests.adoc`](../../dev-docs/writing-tests.adoc) has the full list and the lifecycle conventions.

## SolrCloudTestCase

`configureCluster(n).addConfig("conf", ExternalPaths.DEFAULT_CONFIGSET).configure()` in `@BeforeClass`; the cluster is the static `cluster` field and is shut down for you. Neighbours: `MultiSolrCloudTestCase`, `SolrCloudAuthTestCase`, `ChaosMonkey` and `SocketProxy` for fault injection.

## SolrTestCaseJ4

The old harness: `initCore`, `assertQ`, `assertU`, `req(..)` and a large pile of statics. Much of the existing suite still extends it, `SolrCloudTestCase` included. Don't extend it in new tests — use `SolrTestCase` and plain SolrJ types. Members are being removed as replacements land (`ignoreException` → `ErrorLogMuter`).

## Utilities

The ones you actually reach for:

- **Running Solr** — `embedded.JettySolrRunner` (+ `JettyConfig`), `cloud.MiniSolrCloudCluster`, `cloud.ZkTestServer`.
- **Randomization** — `util.RandomizeSSL` / `@SuppressSSL` and `util.SSLTestConfig`; `util.ExternalPaths` for paths outside the classpath.
- **Logging** — `@LogLevel`, `util.LogListener` to assert a message was or wasn't logged, `util.ErrorLogMuter` to silence expected ERRORs.
- **Assertions** — `JSONTestUtil`, `util.QueryMatchers` (Hamcrest matchers for parsed `Query` trees), `util.SolrMatchers`.
- **Inspection** — `TrackingShardHandlerFactory`, `TrackingUpdateProcessorFactory`, `RecordingUpdateProcessorFactory`, `TrackingBackupRepository`.
- **Narrower bases** — `AbstractBadConfigTestBase`, `util.RestTestBase`, `UpdateProcessorTestBase`; `util.SecurityJson` for `security.json` constants.

## Running tests

`./gradlew helpTests` covers seeds, filtering and the rest. The tests of `bin/solr` are not here: they are in `cli/`, the command line client's own build (see [`cli/README.md`](../../cli/README.md)).

## See also

- [`solr/packaging/README.md`](../packaging/README.md) — the distribution.
- [`dev-docs/writing-tests.adoc`](../../dev-docs/writing-tests.adoc) — which kind of test to write.
- [`dev-docs/admin-ui-tests.md`](../../dev-docs/admin-ui-tests.md) — the Selenium browser tests.
