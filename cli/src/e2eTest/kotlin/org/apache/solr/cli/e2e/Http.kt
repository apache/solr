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

package org.apache.solr.cli.e2e

import java.io.ByteArrayInputStream
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.security.KeyStore
import java.time.Duration
import java.util.zip.GZIPInputStream
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory

/** An answer of Solr as the tests see it: status, headers and the body, gunzipped if need be. */
class HttpResult(val status: Int, val headers: Map<String, List<String>>, val body: String) {

    /** All values of the header [name], case ignored, joined by `, `. */
    fun header(name: String): String =
        headers.entries.filter { it.key.equals(name, ignoreCase = true) }.flatMap { it.value }.joinToString(", ")

    fun assertStatus(expected: Int): HttpResult {
        check(status == expected) { "Expected HTTP $expected but got $status: $body" }
        return this
    }

    fun assertContains(text: String): HttpResult {
        check(text in body) { "Expected the body to contain '$text' but it was:\n$body" }
        return this
    }

    fun assertHeaderContains(name: String, text: String): HttpResult {
        check(text in header(name)) { "Expected header $name to contain '$text' but it was '${header(name)}'" }
        return this
    }

    override fun toString() = "HTTP $status $headers\n$body"
}

/** Plain JDK HTTP for checks of the tests, independent of the CLI's own client. */
object Http {

    fun request(
        url: String,
        method: String = "GET",
        body: ByteArray? = null,
        contentType: String = "application/json",
        headers: Map<String, String> = emptyMap(),
        trustStore: File? = null,
        password: String = "",
    ): HttpResult {
        val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).apply {
            if (trustStore != null) sslContext(sslContext(trustStore, password))
        }.build()
        val request = HttpRequest.newBuilder(URI(url)).timeout(Duration.ofSeconds(60)).apply {
            headers.forEach { (name, value) -> header(name, value) }
            if (body != null) header("Content-Type", contentType)
            method(method, body?.let { HttpRequest.BodyPublishers.ofByteArray(it) } ?: HttpRequest.BodyPublishers.noBody())
        }.build()
        val response = client.send(request, HttpResponse.BodyHandlers.ofByteArray())
        val gzip = response.headers().allValues("Content-Encoding").any { "gzip" in it }
        val bytes = if (gzip) GZIPInputStream(ByteArrayInputStream(response.body())).readBytes() else response.body()
        return HttpResult(response.statusCode(), response.headers().map(), bytes.decodeToString())
    }

    private fun sslContext(trustStore: File, password: String): SSLContext {
        val store = KeyStore.getInstance("PKCS12").apply { trustStore.inputStream().use { load(it, password.toCharArray()) } }
        val trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(store) }
        return SSLContext.getInstance("TLS").apply { init(null, trust.trustManagers, null) }
    }
}
