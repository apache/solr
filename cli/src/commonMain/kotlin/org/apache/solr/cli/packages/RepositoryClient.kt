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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError
import io.ktor.client.HttpClient
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsChannel
import io.ktor.http.URLBuilder
import io.ktor.http.Url
import io.ktor.http.isSuccess
import io.ktor.http.takeFrom
import io.ktor.utils.io.readRemaining
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.io.readByteArray

/** The largest file read from a repository; Solr's file store takes no larger ones by default. */
internal const val MAX_REPOSITORY_FILE_BYTES = 100L * 1024 * 1024

/**
 * Reads package repositories over HTTP(S). It sends no credentials: a repository is not the Solr
 * cluster. Redirects are followed, but never from https to http.
 */
internal class RepositoryClient(engine: HttpClientEngine, timeoutMillis: Long) : AutoCloseable {

    private val http = HttpClient(engine) {
        expectSuccess = false
        install(HttpTimeout) {
            requestTimeoutMillis = timeoutMillis
            connectTimeoutMillis = timeoutMillis
            socketTimeoutMillis = timeoutMillis
        }
    }

    /** The file at [url], which must be http or https. */
    suspend fun get(url: String): ByteArray {
        val protocol = Url(url).protocol.name
        if (protocol != "http" && protocol != "https") throw CliktError("URL protocol $protocol not supported: $url")
        val response = try {
            http.get(url)
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            throw CliktError("Could not read $url: ${e.message}", e)
        }
        if (!response.status.isSuccess()) throw CliktError("Could not read $url: HTTP ${response.status.value}")
        val bytes = response.bodyAsChannel().readRemaining(MAX_REPOSITORY_FILE_BYTES + 1).readByteArray()
        if (bytes.size > MAX_REPOSITORY_FILE_BYTES) throw CliktError("$url is larger than $MAX_REPOSITORY_FILE_BYTES bytes")
        return bytes
    }

    override fun close() = http.close()

    companion object {
        /** [path] resolved against the repository at [repositoryUrl], which is a directory. */
        fun resolve(repositoryUrl: String, path: String): String =
            URLBuilder(repositoryUrl.let { if (it.endsWith('/')) it else "$it/" }).takeFrom(path).buildString()
    }
}
