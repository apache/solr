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

package org.apache.solr.cli.http

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.respondError
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import kotlinx.serialization.Serializable
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings

/** Stands in for the platform's TLS failure, whose class a common test cannot name. */
private class SSLHandshakeException(message: String) : Exception(message)

private class ConnectException(message: String) : Exception(message)

class SolrHttpClientTest {

    private fun settings(vararg values: Pair<String, String>) = Settings(listOf(MapSource(values.toMap())))

    @Test
    fun normalizeAddsSolrContextAndDropsTrailingSlash() {
        assertEquals("http://h:8983/solr", normalizeSolrUrl("http://h:8983/"))
        assertEquals("http://h:8983/solr", normalizeSolrUrl("http://h:8983/solr/"))
        assertEquals("http://h:8983/solr", normalizeSolrUrl("http://h:8983"))
    }

    @Test
    fun normalizeAssumesHttpForBareHosts() {
        assertEquals("http://h:8983/solr", normalizeSolrUrl("h:8983"))
        assertEquals("https://h/solr", normalizeSolrUrl(" https://h "))
    }

    @Test
    fun normalizeKeepsCustomContextPaths() {
        assertEquals("http://h:8983/search", normalizeSolrUrl("http://h:8983/search/"))
    }

    @Test
    fun getReturnsStatusAndBody() = runTest {
        val engine = MockEngine { respond("""{"ok":true}""", HttpStatusCode.OK) }
        val response = SolrHttpClient(engine, settings()).use { it.get("http://h:8983/solr/admin/info/system") }
        assertEquals(200, response.status)
        assertEquals("""{"ok":true}""", response.body)
    }

    @Test
    fun postSendsTheBodyAsJson() = runTest {
        val engine = MockEngine { request ->
            assertEquals(HttpMethod.Post, request.method)
            assertEquals("application/json", request.body.contentType?.withoutParameters().toString())
            respond("{}", HttpStatusCode.OK)
        }
        SolrHttpClient(engine, settings()).use { it.post("http://h:8983/solr/api/collections", """{"name":"films"}""") }
        assertEquals(1, engine.requestHistory.size)
    }

    @Serializable
    private class Info(val mode: String)

    @Test
    fun getJsonDecodesAndIgnoresUnknownFields() = runTest {
        val engine = MockEngine { respond("""{"mode":"solrcloud","extra":1}""", HttpStatusCode.OK) }
        val info = SolrHttpClient(engine, settings()).use { it.getJson("http://h/solr/x", Info.serializer()) }
        assertEquals("solrcloud", info.mode)
    }

    @Test
    fun requestsAskForJsonAndRawDownloadsForAnything() = runTest {
        val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
        SolrHttpClient(engine, settings()).use {
            it.get("http://h/api/collections")
            it.getRaw("http://h/api/cluster/filestore/files/a.json")
        }
        assertEquals(listOf("application/json", "*/*"), engine.requestHistory.map { it.headers[HttpHeaders.Accept] })
    }

    @Test
    fun credentialsAreSentAsBasicAuth() = runTest {
        val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
        SolrHttpClient(engine, settings("solr.credentials" to "solr:SolrRocks")).use { it.get("http://h/solr/x") }
        // base64("solr:SolrRocks")
        assertEquals("Basic c29scjpTb2xyUm9ja3M=", engine.requestHistory.single().headers[HttpHeaders.Authorization])
    }

    /** The file `solr auth enable` writes and names in solr.auth.options, as the nodes read it. */
    private fun basicAuthConf(user: String, password: String): Path {
        val file = Path(SystemTemporaryDirectory, "basicAuth-${Random.nextLong().toULong()}.conf")
        SystemFileSystem.sink(file).buffered().use { it.writeString("httpBasicAuthUser=$user\nhttpBasicAuthPassword=$password") }
        return file
    }

    @Test
    fun withoutCredentialsTheHttpClientConfigOfTheAuthOptionsIsUsed() = runTest {
        val file = basicAuthConf("solr", "SolrRocks")
        try {
            val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
            SolrHttpClient(engine, settings("solr.auth.options" to "-Dsolr.httpclient.config=$file")).use { it.get("http://h/solr/x") }
            assertEquals("Basic c29scjpTb2xyUm9ja3M=", engine.requestHistory.single().headers[HttpHeaders.Authorization])
        } finally {
            SystemFileSystem.delete(file)
        }
    }

    @Test
    fun withoutCredentialsTheClientConfigIsUsed() = runTest {
        val file = basicAuthConf("solr", "SolrRocks")
        try {
            val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
            SolrHttpClient(engine, settings("solr.auth.client-config" to file.toString())).use { it.get("http://h/solr/x") }
            assertEquals("Basic c29scjpTb2xyUm9ja3M=", engine.requestHistory.single().headers[HttpHeaders.Authorization])
        } finally {
            SystemFileSystem.delete(file)
        }
    }

    @Test
    fun credentialsWinOverTheHttpClientConfig() = runTest {
        val file = basicAuthConf("other", "secret")
        try {
            val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
            val settings = settings("solr.credentials" to "solr:SolrRocks", "solr.auth.options" to "-Dsolr.httpclient.config=$file")
            SolrHttpClient(engine, settings).use { it.get("http://h/solr/x") }
            assertEquals("Basic c29scjpTb2xyUm9ja3M=", engine.requestHistory.single().headers[HttpHeaders.Authorization])
        } finally {
            SystemFileSystem.delete(file)
        }
    }

    @Test
    fun noCredentialsMeansNoAuthorizationHeader() = runTest {
        val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
        SolrHttpClient(engine, settings()).use { it.get("http://h/solr/x") }
        assertNull(engine.requestHistory.single().headers[HttpHeaders.Authorization])
    }

    @Test
    fun malformedCredentialsAreRejectedWithoutEchoingThem() = runTest {
        val engine = MockEngine { respond("{}", HttpStatusCode.OK) }
        val e = assertFailsWith<IllegalArgumentException> {
            SolrHttpClient(engine, settings("solr.credentials" to "nocolonsecret")).use { it.get("http://h/solr/x") }
        }
        assertFalse(e.message.orEmpty().contains("nocolonsecret"))
    }

    @Test
    fun a401IsReportedAsAuthErrorWithHint() = runTest {
        val engine = MockEngine { respondError(HttpStatusCode.Unauthorized) }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings()).use { it.get("http://h:8983/solr/x") }
        }
        assertIs<SolrApiError.Unauthorized>(e.error)
        assertTrue("--credentials" in e.message.orEmpty(), e.message)
    }

    @Test
    fun a403NamesTheUser() = runTest {
        val engine = MockEngine { respondError(HttpStatusCode.Forbidden) }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings("solr.credentials" to "bob:hunter2")).use { it.get("http://h/solr/x") }
        }
        assertIs<SolrApiError.Forbidden>(e.error)
        assertTrue("bob" in e.message.orEmpty(), e.message)
        assertFalse("hunter2" in e.message.orEmpty(), e.message)
    }

    @Test
    fun otherStatusCodesCarryCodeAndBody() = runTest {
        val engine = MockEngine {
            respond("no such collection", HttpStatusCode.NotFound, headersOf(HttpHeaders.ContentType, "text/plain"))
        }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings()).use { it.get("http://h/solr/x") }
        }
        val error = assertIs<SolrApiError.Http>(e.error)
        assertEquals(404, error.code)
        assertEquals("no such collection", error.body)
    }

    @Test
    fun redirectsAreNotFollowedSoCredentialsStayWithTheConfiguredHost() = runTest {
        val engine = MockEngine {
            respond("", HttpStatusCode.Found, headersOf(HttpHeaders.Location, "http://evil.example.org/steal"))
        }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings("solr.credentials" to "u:p")).use { it.get("http://h/solr/x") }
        }
        assertEquals(302, assertIs<SolrApiError.Http>(e.error).code)
        assertEquals(1, engine.requestHistory.size)
    }

    @Test
    fun selfSignedCertGivesTlsErrorNotStackTrace() = runTest {
        val engine = MockEngine { throw SSLHandshakeException("PKIX path building failed") }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings()).use { it.get("https://h:8983/solr/x") }
        }
        assertIs<SolrApiError.Tls>(e.error)
        assertTrue("trust" in e.message.orEmpty().lowercase(), e.message)
    }

    @Test
    fun unreachableHostMessageNamesHost() = runTest {
        val engine = MockEngine { throw ConnectException("Connection refused") }
        val e = assertFailsWith<SolrApiException> {
            SolrHttpClient(engine, settings()).use { it.get("http://solr.example.org:8983/solr/x") }
        }
        assertIs<SolrApiError.Unreachable>(e.error)
        assertTrue("solr.example.org:8983" in e.message.orEmpty(), e.message)
    }

    @Test
    fun errorMessagesNeverContainTheSecret() = runTest {
        val secret = "S3cr3t-pass"
        val failures = listOf<suspend () -> Unit>(
            { SolrHttpClient(MockEngine { respondError(HttpStatusCode.Unauthorized) }, settings("solr.credentials" to "u:$secret")).use { it.get("http://h/solr") } },
            { SolrHttpClient(MockEngine { respondError(HttpStatusCode.Forbidden) }, settings("solr.credentials" to "u:$secret")).use { it.get("http://h/solr") } },
            { SolrHttpClient(MockEngine { throw ConnectException("refused") }, settings("solr.credentials" to "u:$secret")).use { it.get("http://h/solr") } },
            { SolrHttpClient(MockEngine { throw SSLHandshakeException("bad") }, settings("solr.credentials" to "u:$secret")).use { it.get("https://h/solr") } },
        )
        for (failure in failures) {
            val e = assertFailsWith<SolrApiException> { failure() }
            assertFalse(secret in e.toString(), e.toString())
            assertFalse("Basic" in e.toString(), e.toString())
        }
    }

    @Test
    fun baseUrlComesFromTheNormalizedSetting() {
        val client = SolrHttpClient(MockEngine { respond("", HttpStatusCode.OK) }, settings("solr.url" to "h:8983"))
        assertEquals("http://h:8983/solr", client.baseUrl)
    }

    @Test
    fun baseUrlWithoutSettingIsAnError() {
        val client = SolrHttpClient(MockEngine { respond("", HttpStatusCode.OK) }, settings())
        assertFailsWith<IllegalStateException> { client.baseUrl }
    }

    @Test
    fun zkAddressSplitsHostsAndChroot() {
        val zk = ZkAddress("a:2181, b:2181/solr/prod")
        assertEquals(listOf("a:2181", "b:2181"), zk.hosts)
        assertEquals("/solr/prod", zk.chroot)
        assertEquals("a:2181,b:2181/solr/prod", zk.connectionString)
    }

    @Test
    fun zkAddressWithoutChroot() {
        val zk = ZkAddress("localhost:9983")
        assertEquals(listOf("localhost:9983"), zk.hosts)
        assertNull(zk.chroot)
        assertEquals("localhost:9983", zk.connectionString)
    }

    @Test
    fun zkAddressRejectsEmptyHosts() {
        assertFailsWith<IllegalArgumentException> { ZkAddress("  ") }
        assertFailsWith<IllegalArgumentException> { ZkAddress("/solr") }
    }
}
