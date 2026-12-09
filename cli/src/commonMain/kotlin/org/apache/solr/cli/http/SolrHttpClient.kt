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

import io.ktor.client.HttpClient
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpRequestTimeoutException
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.header
import io.ktor.client.request.request
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.Url
import io.ktor.http.content.ByteArrayContent
import io.ktor.http.content.OutgoingContent
import io.ktor.http.content.TextContent
import kotlin.coroutines.cancellation.CancellationException
import kotlin.io.encoding.Base64
import kotlinx.serialization.KSerializer
import org.apache.solr.cli.auth.clientCredentials
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.utils.SolrJson

/** A successful (2xx) answer from Solr. */
data class HttpResponseData(val status: Int, val body: String)

/**
 * The one way commands talk to Solr over HTTP. Authentication, timeouts and error reporting follow
 * the settings, so commands only deal with answers and [SolrApiException]s.
 *
 * Closing the client closes the [engine]'s resources. An [anonymous] client sends no credentials,
 * for a server not known to be Solr yet.
 */
class SolrHttpClient(
    engine: HttpClientEngine,
    private val settings: Settings,
    anonymous: Boolean = false,
) : AutoCloseable {

    private val credentials: String? = if (anonymous) null else settings.clientCredentials()

    private val authorization: String? = credentials?.let {
        require(':' in it) { "Credentials must have the format username:password" }
        "Basic " + Base64.encode(it.encodeToByteArray())
    }

    private val client = HttpClient(engine) {
        expectSuccess = false
        // A redirect could carry the credentials to another host.
        followRedirects = false
        install(HttpTimeout) {
            val timeout = settings[SettingKeys.HTTP_TIMEOUT_MS].toLong()
            requestTimeoutMillis = timeout
            connectTimeoutMillis = timeout
            socketTimeoutMillis = timeout
        }
    }

    /** Base URL of the Solr in `solr.url`, normalized. */
    val baseUrl: String
        get() = normalizeSolrUrl(
            settings.getOrNull(SettingKeys.URL)
                ?: throw IllegalStateException("No Solr URL: set --solr-url or SOLR_URL"),
        )

    suspend fun get(url: String): HttpResponseData = send(HttpMethod.Get, url, null)

    /**
     * Like [get], for an endpoint that answers raw content, such as a file of the filestore: those
     * refuse an `Accept` of JSON with HTTP 406.
     */
    suspend fun getRaw(url: String): HttpResponseData = send(HttpMethod.Get, url, null, accept = ContentType.Any)

    suspend fun post(url: String, body: String, contentType: ContentType = ContentType.Application.Json): HttpResponseData =
        send(HttpMethod.Post, url, TextContent(body, contentType))

    suspend fun post(url: String, body: OutgoingContent): HttpResponseData = send(HttpMethod.Post, url, body)

    suspend fun put(url: String, body: ByteArray, contentType: ContentType = ContentType.Application.OctetStream): HttpResponseData =
        send(HttpMethod.Put, url, ByteArrayContent(body, contentType))

    suspend fun delete(url: String): HttpResponseData = send(HttpMethod.Delete, url, null)

    suspend fun <T> getJson(url: String, serializer: KSerializer<T>): T =
        SolrJson.decodeFromString(serializer, get(url).body)

    private suspend fun send(
        method: HttpMethod,
        url: String,
        body: OutgoingContent?,
        accept: ContentType = ContentType.Application.Json,
    ): HttpResponseData {
        val response = try {
            client.request(url) {
                this.method = method
                header(HttpHeaders.Accept, accept.toString())
                authorization?.let { header(HttpHeaders.Authorization, it) }
                if (body != null) setBody(body)
            }
        } catch (e: Exception) {
            if (e is HttpRequestTimeoutException) throw SolrApiException(unreachable(url, "timed out"), e)
            if (e is CancellationException) throw e
            throw SolrApiException(classify(url, e), e)
        }
        val text = response.bodyAsText()
        val code = response.status.value
        return when (code) {
            in 200..299 -> HttpResponseData(code, text)
            401 -> throw SolrApiException(SolrApiError.Unauthorized(url))
            403 -> throw SolrApiException(SolrApiError.Forbidden(url, credentials?.substringBefore(':')))
            else -> throw SolrApiException(SolrApiError.Http(url, code, text))
        }
    }

    private fun classify(url: String, e: Exception): SolrApiError {
        val reason = e.message?.lineSequence()?.firstOrNull()
        val names = generateSequence<Throwable>(e) { it.cause }.take(8).map { it::class.simpleName.orEmpty() }
        // SSLException and CertificateException on the JVM, TLSException of Ktor, CertPath errors of the JDK
        val tls = names.any { name -> TLS_ERROR_NAMES.any { name.contains(it, ignoreCase = true) } }
        return if (tls) SolrApiError.Tls(url, hostPort(url), reason) else unreachable(url, reason)
    }

    private fun unreachable(url: String, reason: String?) = SolrApiError.Unreachable(url, hostPort(url), reason)

    private fun hostPort(url: String): String = try {
        Url(url).let { if (it.port == it.protocol.defaultPort || it.specifiedPort == 0) it.host else "${it.host}:${it.port}" }
    } catch (_: Exception) {
        url
    }

    override fun close() = client.close()

    private companion object {
        val TLS_ERROR_NAMES = listOf("ssl", "tls", "cert")
    }
}
