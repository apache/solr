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

# SOLR-18773: Generated Kotlin Multiplatform client

🤖 Written with Codex. Approved by the user before implementation on 2026-12-19.

Issue: https://issues.apache.org/jira/browse/SOLR-18773

## Goal and scope

Generate a reusable Kotlin client from Solr's complete existing v2 OpenAPI
specification and use it for the five operations currently called by the new Admin UI.
Support the UI's JVM and browser wasmJs targets. Kotlin/Native targets,
publication to a package repository, and UI integration of other endpoints are
follow-up work. Generation includes all described endpoints and models.

| HTTP operation | OpenAPI operationId | Consumers |
| --- | --- | --- |
| GET /api/node/system | getNodeSystemInfo | Connection, Basic/Bearer authentication, environment |
| GET /api/node/properties | getNodeProperties | Environment |
| GET /api/configsets | listConfigSet | Configset lists and selectors |
| POST /api/configsets | cloneExistingConfigSet | Create configset |
| PUT /api/configsets/{configSetName} | uploadConfigSet | Import configset ZIP |

## Approach

Use the existing OpenAPI Generator version with its Kotlin multiplatform
templates, Ktor transport, and kotlinx.serialization models. Add a small set of
template overrides or generator configuration only where Solr's wire contract
requires them. Generated sources remain build outputs, never hand-edited files.

Use the complete specification without an operation allowlist or schema pruning.
Any Kotlin-specific media/schema normalization retains all paths and components
and leaves the specification consumed by Java, JavaScript, and Python unchanged.
Test the UI's five operations and representative additional JSON, binary, and
dynamic-response operations. Compile every generated API and model for both targets.

## Build and module boundaries

Add a Kotlin-client generation task in `solr/api`, following the existing
JavaScript and Python generation tasks. It depends on specification generation
and validation, takes the specification and templates as inputs, and produces
Kotlin API, model, and transport sources. Document its exact invocation.

Add a Compose-independent `ui/client` multiplatform module with JVM and wasmJs
targets. Its common source set consumes the generated Kotlin sources and uses
the existing Ktor, serialization, and coroutine dependencies. Versions come
from version catalogs; generated build scripts must not introduce a second set
of dependency versions. `ui/shared` depends on this module.

The root Solr build and standalone UI build are separate Gradle builds. The
root `buildUiFromSource` task must generate the client before invoking the UI
build, and include client sources and build configuration in its inputs.
Standalone UI builds include the Solr build and attach its generation task to
the generated source directory. Gradle tracks specification and template changes.
When the root build launches the UI, it sets `solr.ui.apiClientGenerated=true`
to avoid including the already-running Solr build and waiting on its locks.

## Transport, models, and UI integration

Generated API classes accept a caller-owned Ktor `HttpClient`. The caller owns
its lifecycle, engine, authentication, timeout, and JSON configuration. Default
API paths include `/api` exactly once. Verify custom host/port configuration
and path-parameter encoding.

Preserve access to the raw response status and headers before decoding the
body. Connection and authentication checks inspect the status without requiring
a successful response body. A 401 must remain available for the existing
`WWW-Authenticate` and `X-Solr-Authdata` discovery logic. Basic and OAuth probes
must retain their per-request credentials and five-second connection timeout.
OAuth authorization redirects and token exchange remain with the identity
provider and outside the generated Solr client.

Generate Kotlin models, including mappings for dotted and underscored JSON
field names. Decode arbitrary JSON values as `JsonElement`/`JsonObject`, support
optional fields, and retain the UI's unknown-field tolerance and special
floating-point handling. Preserve numeric values without coercing them to
strings. Map generated response models into the existing UI state/domain types
where their shapes differ; delete redundant handwritten wire models when they
are no longer used.

Configset import sends the original ZIP bytes as `application/zip`, without
JSON or multipart wrapping. The current upload schema uses a generic object
and `x-genericEntity`. Add precise binary metadata to the shared API definition
where compatible, or a narrowly scoped Kotlin-generation adaptation, preserving
the existing JavaScript, Python, and SolrJ contracts.

Keep the existing UI repository interfaces and `Result` behavior. Replace the
handwritten Solr request construction in the environment, configsets, start,
Basic-auth, and both platform-specific OAuth repositories with generated API
calls. Map failures through the existing error handling.

## Verification

Use common Kotlin tests with Ktor's MockEngine, following the UI's existing
test conventions. Assert observable wire behavior: methods and paths, encoded
configset names, JSON request fields, raw ZIP bytes and content type, Basic and
Bearer headers, and inspectable 401 challenge headers. Test realistic environment
and property responses with absent fields, dynamic JSON, and unusual numbers.
Retain the existing connection/state-holder tests as integration coverage.

Compile the client and UI for JVM and wasmJs; run the relevant client and UI
unit tests. Check deterministic regeneration from identical inputs. If API
annotations change, run the relevant existing configset API tests and verify
that the existing generated clients still compile.

Run `./gradlew tidy` after Java changes, and `./gradlew check -x test` before
declaring the feature complete. Run `./gradlew updateLicenses
resolveAndLockAll --write-locks` for dependency changes and the appropriate
standalone UI dependency/JS-lock tasks. Document automatic generation in
existing developer/UI documentation and a SOLR-18773 changelog entry.

## Decisions

- User: "make a branch called SOLR-18773 and do the work". Develop on that
  branch against the scope accepted in the JIRA issue.
- User requested creation of "Generate Kotlin Multiplatform client from
  OpenAPI spec" after reviewing the proposed five-operation approach. Use the
  existing specification and target the current UI consumers first.
- Initial targets are JVM and wasmJs, matching the issue's accepted scope and
  current UI build. Native binaries and public package distribution are separate.
- Preserve existing repository interfaces and UI flows so the change replaces
  API access without redesigning screens or authentication.
- User: "looks great." Approved the written design before implementation.
- User: "yeah, lets simplify by not filtering." Generate the complete specification
  rather than maintaining an operation allowlist and referenced-schema projection.
