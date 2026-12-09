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

package org.apache.solr.cli.commands

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.ProgramResult
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import io.ktor.http.Url
import kotlin.time.Duration.Companion.seconds
import kotlinx.io.files.Path
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.apache.solr.cli.EchoUtils.err
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.options.OutputFormat
import org.apache.solr.cli.watch.WatchOptions
import org.apache.solr.cli.watch.watchCluster
import org.apache.solr.cli.options.outputFormatOption
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.SolrProbe
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.toPrettyString

/**
 * Shows the Solr nodes running on this machine, one of them by `--port`, or any Solr by
 * `--solr-url`, with the status Solr reports.
 */
internal class StatusCommand : SuspendingCliktCommand(name = "status") {

    override fun help(context: Context) =
        "Show the status of the Solr nodes on this machine, or of the Solr at a URL."

    private val port by option("-p", "--port", metavar = "port")
        .help("Show only the node on this port.")
        .int()

    private val solrUrl by option("-s", "--solr-url", metavar = "url")
        .help("Show the status of the Solr at this URL, which may be remote.")

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user[:password]")
        .help("Credentials as username:password; at a terminal, a username alone asks for the password.")

    private val shortFormat by option("--short").help("Print only the URLs of the nodes.").flag()

    private val output by outputFormatOption()

    private val watchOptions by WatchOptions()

    private val maxWaitSecs by option("--max-wait-secs", metavar = "seconds")
        .help("Wait up to this many seconds for the Solr to come online; a node that asks for credentials counts as online.")
        .int()
        .restrictTo(min = 0)
        .default(0)

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    override suspend fun run() {
        if (port != null && solrUrl != null) throw UsageError("--solr-url and --port are mutually exclusive.")
        val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
        SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
            val probe = SolrProbe(client)
            val url = solrUrl
            if (watchOptions.watch) return watch(client, url)
            when {
                url != null -> statusOfUrl(probe, url)
                port != null -> statusOfPort(probe, port!!)
                else -> statusOfAll(probe)
            }
        }
    }

    /** The live view of the cluster of the Solr at [url], of the node on --port, or of the first local node. */
    private suspend fun watch(client: SolrHttpClient, url: String?) {
        val baseUrl = when {
            url != null -> normalizeSolrUrl(url)
            port != null -> discovery().find(port!!)?.localUrl ?: throw CliktError("Could not find a running Solr on port $port.")
            else -> discovery().findAll().minByOrNull { it.port }?.localUrl
                ?: throw CliktError("No Solr nodes are running; give the Solr to watch with --solr-url.")
        }
        watchCluster(client, baseUrl, watchOptions)
    }

    private suspend fun statusOfUrl(probe: SolrProbe, url: String) {
        if (shortFormat) {
            echo(normalizeSolrUrl(url))
            return
        }
        if (maxWaitSecs > 0) {
            awaitOnline(probe, normalizeSolrUrl(url), url.trimEnd('/'))
            return
        }
        if (!printStatus(probe, normalizeSolrUrl(url), url.trimEnd('/'))) throw ProgramResult(1)
    }

    private suspend fun statusOfPort(probe: SolrProbe, port: Int) {
        val process = discovery().find(port)
        if (process == null) {
            if (json) echo("[]")
            err(message = "Could not find a running Solr on port $port")
            throw ProgramResult(1)
        }
        if (json) return printJson(probe, listOf(process))
        printProcess(probe, process)
    }

    private val json get() = output == OutputFormat.JSON && !shortFormat && maxWaitSecs == 0

    /** The nodes as a JSON array of their pid, port, URL and status; `status` is missing for a node that is not online. */
    private suspend fun printJson(probe: SolrProbe, processes: List<SolrProcess>) {
        val nodes = processes.map { process ->
            buildJsonObject {
                put("pid", process.pid)
                put("port", process.port)
                put("url", process.localUrl)
                statusOrNull(probe, process.localUrl)?.let { put("status", it) }
            }
        }
        echo(JsonArray(nodes).toPrettyString<JsonArray>())
    }

    /** The status of the Solr at [baseUrl], `null` if it is not online; auth and TLS errors end the command. */
    private suspend fun statusOrNull(probe: SolrProbe, baseUrl: String): JsonObject? = try {
        probe.status(baseUrl)
    } catch (e: SolrApiException) {
        if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden || e.error is SolrApiError.Tls) throw e
        null
    }

    private suspend fun statusOfAll(probe: SolrProbe) {
        val processes = discovery().findAll().sortedBy { it.port }
        if (json) return printJson(probe, processes)
        if (processes.isEmpty()) {
            if (!shortFormat) info("No Solr nodes are running.")
            return
        }
        processes.forEach { printProcess(probe, it) }
    }

    private suspend fun printProcess(probe: SolrProbe, process: SolrProcess) {
        if (shortFormat) {
            echo(process.localUrl)
            return
        }
        if (maxWaitSecs > 0) {
            awaitOnline(probe, process.localUrl, process.localUrl)
            echo()
            return
        }
        info("Solr process ${process.pid} running on port ${process.port}")
        printStatus(probe, process.localUrl, process.localUrl)
        echo()
    }

    /**
     * Prints the status JSON, or that the Solr is not online; returns whether it is. A Solr that
     * wants credentials, refuses the user or fails the TLS handshake is online: that error ends the command.
     */
    private suspend fun printStatus(probe: SolrProbe, baseUrl: String, shownUrl: String): Boolean = try {
        echo(probe.status(baseUrl).toPrettyString())
        true
    } catch (e: SolrApiException) {
        if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden || e.error is SolrApiError.Tls) throw e
        err(message = "Solr at $shownUrl not online.")
        false
    }

    /** Waits up to [maxWaitSecs] for the Solr at [baseUrl] to answer, as `bin/solr.cmd` did after starting a node. */
    private suspend fun awaitOnline(probe: SolrProbe, baseUrl: String, shownUrl: String) {
        val port = Url(baseUrl).port
        echo("Waiting up to $maxWaitSecs seconds to see Solr running on port $port")
        if (!probe.awaitState(baseUrl, maxWaitSecs.seconds) { it.isOnline }.isOnline) {
            throw CliktError("Solr at $shownUrl did not come online within $maxWaitSecs seconds!")
        }
        echo("Started Solr server on port $port. Happy searching!")
    }

    private fun discovery(): InstanceDiscovery {
        val pidDir = instance.context().pidDir
        return InstanceDiscovery(platform().processes, pidDir?.let(::PidFiles))
    }
}
