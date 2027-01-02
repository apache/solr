/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.ui.components

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.respond
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.HttpTimeoutCapability
import io.ktor.client.plugins.auth.providers.BearerTokens
import io.ktor.client.plugins.defaultRequest
import io.ktor.http.HttpStatusCode
import io.ktor.http.Url
import io.ktor.http.headersOf
import kotlin.io.encoding.Base64
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import org.apache.solr.ui.components.auth.data.HttpBasicAuthRepository
import org.apache.solr.ui.components.auth.data.verifySolrAccessToken
import org.apache.solr.ui.components.configsets.data.HttpConfigsetsRepository
import org.apache.solr.ui.components.environment.data.HttpEnvironmentRepository
import org.apache.solr.ui.components.environment.data.SystemMode
import org.apache.solr.ui.components.start.data.HttpStartRepository
import org.apache.solr.ui.createMockEngine
import org.apache.solr.ui.domain.AuthMethod
import org.apache.solr.ui.domain.Configset
import org.apache.solr.ui.domain.PickedFile
import org.apache.solr.ui.errors.UnauthorizedException
import org.apache.solr.ui.errors.UnknownResponseException
import org.apache.solr.ui.testHttpClient

/** Exercises the repositories through their configured HTTP transport. */
class HttpRepositoriesTest {
    @Test
    fun `system data maps generated fields and defaults missing optional values`() = runTest {
        val engine = createMockEngine({
            respond(
                """{
                  "mode":"solrcloud","zkHost":"zk:2181","solr_home":"/solr","core_root":"/cores","node":"node1",
                  "lucene":{"solr-spec-version":"11","lucene-impl-version":"10"},
                  "jvm":{"version":"21","processors":8,"spec":{"vendor":"ASF"},
                    "jre":{"name":"runtime"},"vm":{"version":"21.1"},
                    "jmx":{"startTime":"2026-12-21T02:26:33.110Z","upTimeMS":86400000,"commandLineArgs":["-Xmx8g"]},
                    "memory":{"used":"4 GB","raw":{"free":4294967296,"used":4294967296,"used%":50.0}}},
                  "security":{"tls":true},
                  "system":{"name":"Linux","totalMemorySize":17179869184,"systemLoadAverage":NaN,"future":{"nested":true}},
                  "future":true
                }""",
                headers = headersOf("Content-Type", "application/json"),
            )
        })
        testHttpClient(engine).use {
            val data = HttpEnvironmentRepository(it).getSystemData().getOrThrow()
            assertEquals(SystemMode.SolrCloud, data.mode)
            assertEquals("zk:2181", data.zkHost)
            assertEquals("/solr", data.solrHome)
            assertEquals("/cores", data.coreRoot)
            assertEquals("node1", data.node)
            assertEquals("11", data.lucene.solrSpecVersion)
            assertEquals("10", data.lucene.luceneImplVersion)
            assertEquals("", data.lucene.solrImplVersion)
            assertEquals("ASF", data.jvm.spec.vendor)
            assertEquals("runtime", data.jvm.jre.name)
            assertEquals("21.1", data.jvm.vm.version)
            assertEquals(8, data.jvm.processors)
            assertEquals(4294967296L, data.jvm.memory.raw.free)
            assertEquals(4294967296L, data.jvm.memory.raw.used)
            assertEquals(50.0, data.jvm.memory.raw.usedPercentage)
            assertEquals("2026-12-21T02:26:33.110Z", data.jvm.jmx.startTime)
            assertEquals(86400000L, data.jvm.jmx.upTimeMS)
            assertEquals(listOf("-Xmx8g"), data.jvm.jmx.commandLineArgs)
            assertEquals("Linux", data.system.name)
            assertEquals(17179869184L, data.system.totalMemorySize)
            assertTrue(data.system.systemLoadAverage.isNaN())
            assertTrue(data.security.tls)
        }
    }

    @Test
    fun `Java properties map to UI key value pairs`() = runTest {
        val engine = createMockEngine({
            respond("""{"system.properties":{"java.version":"21","solr.home":"/solr"},"future":true}""", headers = headersOf("Content-Type", "application/json"))
        })
        testHttpClient(engine).use {
            val properties = HttpEnvironmentRepository(it).getJavaProperties().getOrThrow()
            assertEquals(listOf("java.version" to "21", "solr.home" to "/solr"), properties)
        }
    }

    @Test
    fun `environment failures remain failed results`() = runTest {
        val engine = createMockEngine({ respond("not JSON", HttpStatusCode.ServiceUnavailable) })
        testHttpClient(engine).use {
            val repository = HttpEnvironmentRepository(it)
            assertTrue(repository.getSystemData().isFailure)
            assertTrue(repository.getJavaProperties().isFailure)
        }
    }

    @Test
    fun `connection uses supplied origin and accepts undecodable successful body`() = runTest {
        val engine = createMockEngine({ request ->
            assertEquals("https://other.example:8443/api/node/system", request.url.toString())
            assertEquals(5000L, request.getCapabilityOrNull(HttpTimeoutCapability)?.connectTimeoutMillis)
            respond("not JSON")
        })
        HttpClient(engine) { install(HttpTimeout); defaultRequest { url("https://solr.example:9443/") } }.use {
            assertTrue(HttpStartRepository(it).connect(Url("https://other.example:8443/solr/ui")).isSuccess)
        }
    }

    @Test
    fun `connection preserves challenge headers and unknown response errors`() = runTest {
        val authData = Base64.encode(
            """{"client_id":"solr-ui","tokenEndpoint":"https://id.example/token","authorization_flow":"code_pkce","scope":"openid","redirect_uris":["https://solr.example/callback"],"authorizationEndpoint":"https://id.example/authorize"}""".encodeToByteArray(),
        )
        val engine = createMockEngine(
            { respond("not JSON", HttpStatusCode.Unauthorized, headersOf("WWW-Authenticate", "Basic realm=\"Solr\"")) },
            {
                respond(
                    "not JSON",
                    HttpStatusCode.Unauthorized,
                    headersOf("WWW-Authenticate" to listOf("Bearer realm=\"OIDC\""), "X-Solr-Authdata" to listOf(authData)),
                )
            },
            { respond("not JSON", HttpStatusCode.BadGateway) },
        )
        HttpClient(engine) { install(HttpTimeout) }.use {
            val repository = HttpStartRepository(it)
            val error = assertIs<UnauthorizedException>(repository.connect(Url("https://solr.example:9443/")).exceptionOrNull())
            assertEquals(listOf(AuthMethod.BasicAuthMethod(realm = "Solr")), error.methods)
            assertEquals(Url("https://solr.example:9443/api/node/system"), error.url)
            val oauthError = assertIs<UnauthorizedException>(repository.connect(Url("https://solr.example:9443/")).exceptionOrNull())
            val oauth = assertIs<AuthMethod.OAuthMethod>(oauthError.methods.single())
            assertEquals("OIDC", oauth.realm)
            assertEquals("solr-ui", oauth.data.clientId)
            assertEquals(Url("https://id.example/token"), oauth.data.tokenEndpoint)
            assertIs<UnknownResponseException>(repository.connect(Url("https://solr.example:9443/")).exceptionOrNull())
        }
    }

    @Test
    fun `basic authentication converts response statuses to UI results`() = runTest {
        val engine = createMockEngine(
            { respond("not JSON") },
            { respond("not JSON", HttpStatusCode.Unauthorized) },
            { respond("not JSON", HttpStatusCode.BadGateway) },
        )
        HttpClient(engine) { install(HttpTimeout); defaultRequest { url("https://solr.example:9443/") } }.use {
            val repository = HttpBasicAuthRepository(it)
            assertTrue(repository.authenticate("user", "pass").isSuccess)
            assertIs<UnauthorizedException>(repository.authenticate("user", "wrong").exceptionOrNull())
            assertIs<UnknownResponseException>(repository.authenticate("user", "pass").exceptionOrNull())
        }
    }

    @Test
    fun `Solr bearer verification sends token per request and retains status errors`() = runTest {
        val engine = createMockEngine(
            { request ->
                assertEquals("https://solr.example:9443/solr-proxy/api/node/system", request.url.toString())
                assertEquals("Bearer first", request.headers["Authorization"])
                assertEquals(5000L, request.getCapabilityOrNull(HttpTimeoutCapability)?.connectTimeoutMillis)
                respond("not JSON")
            },
            { request ->
                assertEquals("Bearer second", request.headers["Authorization"])
                respond("not JSON", HttpStatusCode.Unauthorized)
            },
            { respond("not JSON", HttpStatusCode.BadGateway) },
        )
        HttpClient(engine) { install(HttpTimeout); defaultRequest { url("https://solr.example:9443/solr-proxy/") } }.use {
            val tokens = BearerTokens("first", "refresh")
            assertEquals(tokens, verifySolrAccessToken(it, tokens).getOrThrow())
            assertIs<UnauthorizedException>(verifySolrAccessToken(it, BearerTokens("second", null)).exceptionOrNull())
            assertIs<UnknownResponseException>(verifySolrAccessToken(it, tokens).exceptionOrNull())
        }
    }

    @Test
    fun `configset operations return UI domain objects`() = runTest {
        val engine = createMockEngine(
            { respond("""{"configSets":["_default","example"]}""", headers = headersOf("Content-Type", "application/json")) },
            { respond("not JSON") },
            { respond("not JSON") },
        )
        testHttpClient(engine).use {
            val repository = HttpConfigsetsRepository(it)
            assertEquals(listOf(Configset("_default"), Configset("example")), repository.loadConfigsets().getOrThrow())
            assertEquals(Configset("new"), repository.createConfigset("new", "_default").getOrThrow())
            assertEquals(Configset("imported"), repository.importConfigset("imported", PickedFile("file.zip", byteArrayOf(80, 75, 3, 4))).getOrThrow())
        }
    }

    @Test
    fun `configset errors remain failed results`() = runTest {
        val engine = createMockEngine({ respond("not JSON", HttpStatusCode.BadRequest) })
        testHttpClient(engine).use {
            val repository = HttpConfigsetsRepository(it)
            assertTrue(repository.loadConfigsets().isFailure)
            assertTrue(repository.createConfigset("new", null).isFailure)
            assertTrue(repository.importConfigset("new", PickedFile("file.zip", byteArrayOf())).isFailure)
        }
    }
}
