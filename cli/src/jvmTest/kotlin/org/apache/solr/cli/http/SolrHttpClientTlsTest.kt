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

import com.sun.net.httpserver.HttpsConfigurator
import com.sun.net.httpserver.HttpsParameters
import com.sun.net.httpserver.HttpsServer
import io.ktor.client.engine.cio.CIO
import java.io.File
import java.net.InetSocketAddress
import java.nio.file.Files
import java.security.KeyStore
import java.util.concurrent.TimeUnit
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import kotlin.test.AfterTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.platform.JvmPlatformServices
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings

/** The real engine against an HTTPS server with a self-signed certificate. */
class SolrHttpClientTlsTest {

    private lateinit var dir: File
    private lateinit var keystore: File
    private lateinit var server: HttpsServer
    private var clientServer: HttpsServer? = null

    @BeforeTest
    fun startServer() {
        dir = Files.createTempDirectory("tls-test").toFile()
        keystore = File(dir, "server.p12")
        val keytool = File(System.getProperty("java.home"), "bin/keytool").path
        val process = ProcessBuilder(
            keytool, "-genkeypair", "-alias", "server", "-keyalg", "RSA", "-keysize", "2048",
            "-keypass", "secret", "-storepass", "secret", "-validity", "2",
            "-keystore", keystore.path, "-storetype", "PKCS12",
            "-ext", "SAN=DNS:localhost,IP:127.0.0.1", "-dname", "CN=localhost",
        ).redirectErrorStream(true).start()
        val output = process.inputStream.bufferedReader().readText()
        check(process.waitFor(1, TimeUnit.MINUTES) && process.exitValue() == 0) { "keytool failed: $output" }

        val store = KeyStore.getInstance("PKCS12").apply { keystore.inputStream().use { load(it, "secret".toCharArray()) } }
        val keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()).apply { init(store, "secret".toCharArray()) }
        val trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(store) }
        val ssl = SSLContext.getInstance("TLS").apply { init(keys.keyManagers, trust.trustManagers, null) }
        server = https(HttpsConfigurator(ssl))
    }

    private fun https(configurator: HttpsConfigurator) = HttpsServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
        httpsConfigurator = configurator
        createContext("/") { exchange ->
            val body = "{}".toByteArray()
            exchange.sendResponseHeaders(200, body.size.toLong())
            exchange.responseBody.use { it.write(body) }
        }
        start()
    }

    /** A server that serves only clients with a certificate it trusts: the one of [keystore]. */
    private fun needingClientCertificates(): HttpsServer {
        val ssl = server.httpsConfigurator.sslContext
        return https(object : HttpsConfigurator(ssl) {
            override fun configure(params: HttpsParameters) {
                params.setSSLParameters(ssl.defaultSSLParameters.apply { needClientAuth = true })
            }
        }).also { clientServer = it }
    }

    private fun settings(vararg values: Pair<String, String>) =
        Settings(listOf(MapSource(mapOf("solr.http.timeout" to "5000") + values)))

    private fun get(server: HttpsServer, settings: Settings) = runBlocking {
        SolrHttpClient(JvmPlatformServices.httpEngine(settings), settings).use {
            it.get("https://localhost:${server.address.port}/solr/x").status
        }
    }

    @AfterTest
    fun stopServer() {
        server.stop(0)
        clientServer?.stop(0)
        dir.deleteRecursively()
    }

    @Test
    fun anUntrustedCertificateIsATlsError(): Unit = runBlocking {
        val settings = Settings(listOf(MapSource(mapOf("solr.http.timeout" to "5000"))))
        val error = runCatching {
            SolrHttpClient(CIO.create(), settings).use { it.get("https://127.0.0.1:${server.address.port}/solr/x") }
        }.exceptionOrNull()
        assertIs<SolrApiException>(error, "expected a SolrApiException, got $error")
        assertIs<SolrApiError.Tls>(error.error, "expected a TLS error, got ${error.error}")
    }

    @Test
    fun theClientTrustStoreIsTrusted() {
        val settings = settings(
            "solr.ssl.client.trust-store" to keystore.path,
            "solr.ssl.client.trust-store-password" to "secret",
            "solr.ssl.client.trust-store-type" to "PKCS12",
        )
        assertEquals(200, get(server, settings))
    }

    @Test
    fun withoutAClientTrustStoreTheTrustStoreOfTheNodesIsTrusted() {
        val settings = settings("solr.ssl.trust-store" to keystore.path, "solr.ssl.trust-store-password" to "secret")
        assertEquals(200, get(server, settings))
    }

    @Test
    fun aNodeThatNeedsAClientCertificateGetsTheClientKeyStore() {
        val settings = settings(
            "solr.ssl.trust-store" to keystore.path,
            "solr.ssl.trust-store-password" to "secret",
            "solr.ssl.client.key-store" to keystore.path,
            "solr.ssl.client.key-store-password" to "secret",
        )
        assertEquals(200, get(needingClientCertificates(), settings))
    }
}
