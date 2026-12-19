<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# SOLR-18773 Kotlin Client Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use rubypowers:subagent-driven-development or rubypowers:executing-plans to implement this plan task-by-task. Steps use checkbox syntax for tracking.

**Goal:** Generate every Solr v2 operation and model described by OpenAPI and use the client for the UI's five existing operations on JVM and wasmJs.

**Architecture:** A root API generation task consumes the complete specification without filtering operations or models. A Compose-independent UI client module compiles the generated common Kotlin code against the existing Ktor/serialization dependencies. UI repositories retain their interfaces and map generated models into their existing domain objects.

**Tech Stack:** Gradle, OpenAPI Generator 7.28.0, Kotlin Multiplatform, Ktor 3.6.0, kotlinx.serialization, Ktor MockEngine.

## Task 1: Generated client and build integration

Files: `solr/api/build.gradle`, `solr/api/kotlin-client.gradle`, `solr/api/src/kotlin-client/templates/`, `ui/client/build.gradle.kts`, `ui/settings.gradle.kts`, `ui/shared/build.gradle.kts`, `gradle/solr/solr-ui.gradle`, and `ui/client/src/commonTest/kotlin/org/apache/solr/client/ClientContractTest.kt`.

- [x] Add wire-contract tests first for the generated APIs. The five methods are `SystemApi.getNodeSystemInfo`, `NodeApi.getNodeProperties`, and `ConfigsetsApi.listConfigSet/cloneExistingConfigSet/uploadConfigSet`. Inject `HttpClient(MockEngine)` and assert request paths/methods, response JSON, and response status/headers. Run the test task and record the missing-client failure before implementation.

```kotlin
val engine = MockEngine { request ->
    assertEquals("/api/node/system", request.url.encodedPath)
    respond("{}", HttpStatusCode.Unauthorized, headersOf("WWW-Authenticate", "Basic realm=Solr"))
}
val response = SystemApi("http://localhost:8983/api", HttpClient(engine)).getNodeSystemInfo()
assertEquals(HttpStatusCode.Unauthorized, response.response.status)
assertEquals("Basic realm=Solr", response.response.headers["WWW-Authenticate"])
```

- [x] Remove the operation allowlist and referenced-schema pruning. Preserve every operation and model while adapting Kotlin-specific media metadata where necessary. Verify generated operation coverage against the complete specification and add representative contracts outside the UI's five operations.
- [x] Register `:solr:api:buildKotlinClient`, depending on `resolve` and `validateOpenApiSpec`. Generate Kotlin multiplatform sources under `solr/api/build/generated/kotlin`; disable generated tests, docs, timestamps, and build scaffolding. Map free-form object values to kotlinx.serialization `JsonElement`, and binary bodies to ByteArray. Use minimal template overrides where stock templates fail the tested contract. Retain an inspectable response and caller-owned HttpClient.

```groovy
generatorName.set('kotlin')
library.set('multiplatform')
packageName.set('org.apache.solr.client.kotlin')
```

- [x] Add `ui/client`, JVM/wasmJs targets, common generated source directory, Ktor/serialization dependencies, MockEngine tests, and a clear missing-generation prerequisite. Declare all dependency versions in catalogs. Reuse BOM versions where available.
- [x] Wire root `buildUiFromSource` to generate before launching the UI build and track the client sources/build files/templates as task inputs. Add `implementation(project(":client"))` to shared UI dependencies.
- [x] Generate and run `./gradlew -p ui :client:jvmTest :client:compileKotlinWasmJs`. Add assertions for encoded path names, JSON bodies, binary ZIP bytes, optional/dynamic fields, large numbers, and caller-owned client reuse. Repeat until passing.

## Task 2: UI repository migration

Files: existing `HttpEnvironmentRepository.kt`, `HttpConfigsetsRepository.kt`, `HttpStartRepository.kt`, `HttpBasicAuthRepository.kt`, both platform `PlatformOAuthRepository.kt` files, environment mapping/data files, and repository tests under `ui/shared/src/commonTest/`.

- [x] Extend existing repository/connection tests before changing behavior. Exercise a configured host, Basic and Bearer headers, 401 challenge discovery, environment/model conversion, list/create/import success, and failure Results. Observe intended failures where generated model conversion differs from handwritten models.
- [x] Replace every direct Solr HTTP invocation in these repositories with generated API calls. Preserve the five-second connection timeout and per-request authentication for probes using configured derived clients if needed. Keep identity-provider requests unchanged.
- [x] Decode generated responses and map them to current domain/UI types, using generated serializers for wire models. Preserve optional defaults, unknown-field tolerance, special floating-point values, and existing errors. Remove unused handwritten wire DTOs.
- [x] Run `./gradlew -p ui :shared:jvmTest :shared:compileKotlinWasmJs :desktopApp:compileKotlin :webApp:compileKotlinWasmJs`, adjusting platform task names from the actual task listing if necessary. Check that direct request searches show no remaining handwritten Solr calls.

## Task 3: Documentation, dependency metadata, and verification

Files: `dev-docs/ui/testing-and-deployment.adoc`, `ui/README.md`, a SOLR-18773 entry under `changelog/unreleased/`, and generated dependency/license metadata as needed.

- [x] Document root generation, standalone UI prerequisites, supported targets, generated output locations, and complete OpenAPI generation coverage. Scaffold the JIRA changelog entry with `./gradlew writeChangelog` and complete its fields.
- [x] Run `./gradlew updateLicenses resolveAndLockAll --write-locks` for changed dependencies, plus standalone UI dependency/JS-lock tasks where available. Inspect metadata changes for unrelated churn.
- [x] Run `./gradlew tidy` if Java sources changed. Run `./gradlew check -x test`, the client/common UI unit tests, and JVM/Wasm compilation. Compare generated-source hashes across forced regeneration.
- [x] Obtain separate spec-compliance and code-quality reviews; fix findings and re-run affected checks. Record exact remaining environmental blockers instead of claiming success for checks that did not run.
- [x] Commit coherent changes with `Generated-by: Codex` trailers, preserve unrelated files under `docs/handoffs/`, and leave the requested feature branch available for review.

## Verification record

- Root `./gradlew check -x test`: passed, 550 tasks.
- Root `./gradlew updateLicenses resolveAndLockAll --write-locks`: passed; no metadata changes.
- UI `kotlinWasmUpgradeYarnLock`: passed; no lockfile changes.
- Client tests: 5 JVM and 5 Chrome/Wasm passes.
- Shared UI JVM tests: 54 passes, 2 pre-existing ignored UI tests.
- Shared repository Chrome/Wasm tests: 9 passes.
- Client common metadata, JVM/Wasm main and test compilation, desktop compilation,
  and browser application compilation: passed.
- Regeneration was byte-identical and the complete specification remained unchanged.
- Independent specification and code-quality reviews approved both implementation tasks.
- Root `:solr:webapp:buildUiFromSource -Psolr.ui.buildFromSource=true`: passed, including production Wasm packaging.

## Full-specification refinement

User requested: "yeah, lets simplify by not filtering."

- [x] Generate every operation and model from the complete specification.
- [x] Verify additional typed JSON, raw/binary, dynamic response, and inherited model behavior.
- [x] Compile all generated sources for JVM and wasmJs and rerun the existing UI contracts.
- [x] Update coverage documentation and the existing PR with the final scope and validation.

Full-specification validation: all 134 paths, 174 operations, and 208 schema keys
are retained. The client exposes 174 methods across 33 API classes; open-ended
schema payloads use native JsonObject values. Eleven client contracts pass on
both JVM and Chrome/Wasm, and the shared JVM suite has 54 passes and two existing
ignored tests. Full client compilation, desktop/browser compilation, repository
checks, and production UI source packaging pass. Fresh specification preparation
reproduced 242 generated Kotlin files byte-for-byte without modifying the shared
OpenAPI artifact. Separate specification and code-quality reviews approved the
refinement, including the nested/empty ZooKeeper path regression.
