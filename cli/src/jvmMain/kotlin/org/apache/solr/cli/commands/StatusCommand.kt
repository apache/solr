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
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.long
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.err
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.domain.SolrState
import org.apache.solr.cli.options.CommonOptions.credentialsOption
import org.apache.solr.cli.options.CommonOptions.solrUrlOption
import org.apache.solr.cli.options.CommonOptions.verboseOption
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.settings
import kotlinx.io.files.Path
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import org.apache.solr.cli.services.SolrStateAnalyzer

class StatusCommand : SuspendingCliktCommand(name = "status") {

    private val timeoutMs by option(
        "--timeout",
        metavar = "ms",
        hidden = true,
    ).help("Wait up to the specified number of milliseconds to see Solr running.").long()

    private val isCompact by option("--compact").help("Keeps output brief and concise.").flag()

    private val solrUrl by solrUrlOption

    private val credentials by credentialsOption

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
        help = "Options relevant for getting Solr status from local processes.",
    )

    private val verbose by verboseOption

    override suspend fun run() {
        val url = solrUrl
        if (url != null) checkSingleUrl(url)
        else checkLocalProcesses()
    }

    /**
     * @return Value of 1 if a Solr instance is running on the specified [url], 0 if not.
     */
    private suspend fun checkSingleUrl(url: String): Int {
        timeoutMs?.let { timeout ->
            debug(verbose) { "Checking the state of Solr within $timeout milliseconds." }
            val state = SolrStateAnalyzer.getSolrState(url, credentials, timeout.milliseconds)
            when (state) {
                is SolrState.Unknown, SolrState.Offline ->
                    err(message = "Solr at $url did not come online within given timeout.")

                is SolrState.Online -> success(message = "Solr running and accessible at $url.")
                is SolrState.AuthRequired ->
                    err(message = "Solr running but not accessible at $url.")
            }
            return if (state.isOnline) 1 else 0
        } ?: return if (SolrStateAnalyzer.getSolrState(url, credentials).isOnline) 1 else 0
    }

    private suspend fun checkLocalProcesses() = coroutineScope {
        val pidFiles = instance.context().pidDir?.let(::PidFiles)
        val processes = InstanceDiscovery(platform().processes, pidFiles).findAll()
        if (processes.isNotEmpty()) {
            val states = processes.map { process ->
                async { process to SolrStateAnalyzer.getSolrState(process.localUrl, credentials) }
            }.awaitAll()
            states.forEach { (process, state) ->
                val where = "port ${process.port} (pid ${process.pid}) at ${process.localUrl}"
                when (state) {
                    is SolrState.Online -> success("Solr running on $where in ${state.mode} mode.")
                    is SolrState.AuthRequired -> info("Solr running on $where; authentication is required.")
                    else -> warn("Solr process on $where does not respond.")
                }
            }
            val running = states.count { it.second.isOnline }
            info("$running/${processes.size} Solr processes running.")
        } else if (!isCompact) info(message = "No Solr nodes are running.")
    }
}
