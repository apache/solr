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

package org.apache.solr.cli.utils

import io.ktor.client.HttpClient
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.plugins.defaultRequest
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.serialization.kotlinx.json.json
import org.apache.solr.cli.Constants
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.domain.FileExtensions
import org.apache.solr.cli.domain.FileExtensions.glob
import org.apache.solr.cli.platform.ProcessManager
import java.nio.file.Path
import kotlin.io.path.listDirectoryEntries

object Utils {

    private val httpClient = HttpClient {
        install(ContentNegotiation) {
            json()
        }
        defaultRequest {
            contentType(ContentType.Application.Json)
        }
    }

    /**
     * Searches for a locally running Solr instance and returns the PID if found.
     *
     * @param processes Process manager used to look up the process.
     * @param port The port the Solr instance is running on.
     * @return Process ID (PID) of the running Solr instance, or null if no process is running on
     * the specified [port].
     */
    suspend fun findSolrPIDByPort(processes: ProcessManager, port: Int): Long? =
        // there can be mostly one process running on a specified port
        processes.findByCommandLine("java", "start.jar", "jetty.port=$port").firstOrNull()

    /**
     * Retrieves the Jetty port (jetty.port) from a running Solr instance via process arguments.
     *
     * @param pid The process ID of the Solr instance to get the port for.
     * @return The Jetty port (value of `-Djetty.port`) iff it could be determined by the arguments.
     */
    suspend fun getJettyPort(processes: ProcessManager, pid: Long): Int? {
        val arguments = processes.info(pid)?.arguments ?: return null
        return getPortFromArguments(arguments)
    }

    internal suspend fun getSolrProcessByPid(processes: ProcessManager, pid: Long): SolrProcess? {
        val arguments = processes.info(pid)?.arguments ?: return null

        val port = getPortFromArguments(arguments) ?: Constants.DEFAULT_SOLR_PORT
        val scheme = getSchemeFromArguments(arguments)

        return SolrProcess(pid, port, scheme)
    }

    /**
     * Scans the given [directory] for PID files and returns a [SolrProcess] for each PID file
     * whose process is running.
     */
    internal suspend fun getProcessesByPidFiles(
        processes: ProcessManager,
        directory: Path,
    ): Collection<SolrProcess> =
        directory.listDirectoryEntries(FileExtensions.PID.glob).mapNotNull { pidFile ->
            val pid = pidFile.toFile().readLines().firstOrNull()?.trim()?.toLongOrNull()
                ?: return@mapNotNull null
            getSolrProcessByPid(processes, pid)
        }

    private fun getPortFromArguments(arguments: List<String>): Int? {
        // Get the jetty.port value from the arguments returned
        val portParam = arguments.firstOrNull { it.contains("jetty.port") } ?: return null

        val keyValue = portParam.split("=")

        if (keyValue.size != 2 || keyValue[1].isBlank()) return null
        return keyValue[1].toIntOrNull()
    }

    private fun getSchemeFromArguments(arguments: List<String>): UrlScheme {
        // Get the jetty.port value from the arguments returned
        val portParam = arguments.firstOrNull { it.contains("module=http") }
            ?: return UrlScheme.http

        val keyValue = portParam.split("=")

        if (keyValue.size != 2 || keyValue[1].isBlank()) return UrlScheme.http
        return UrlScheme.valueOf(keyValue[1])
    }

    /**
     * Returns an application-wide client.
     *
     * The caller should not close this client manually, as it is closed at process exit.
     */
    fun getHttpClient(credentials: String?) = httpClient

    /**
     * Creates a new HTTP client that is used and managed by the caller.
     *
     * The caller is responsible for closing the client.
     */
    fun createHttpClient(credentials: String?) = HttpClient {
        install(ContentNegotiation) {
            json()
        }
        defaultRequest {
            contentType(ContentType.Application.Json)
        }
    }
}
