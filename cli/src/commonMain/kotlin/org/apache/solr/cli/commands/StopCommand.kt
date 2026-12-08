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
import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import kotlinx.io.files.Path
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.JsonObject
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.err
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.InstanceStopper
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.StopResult
import org.apache.solr.cli.instance.stopSignal
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson

// TODO Consider stop command for remote server as well?
internal class StopCommand : SuspendingCliktCommand(name = "stop") {

    override fun help(context: Context) = "Stop Solr nodes running on this machine."

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val port by settingOption("-p", "--port", key = SettingKeys.PORT, metavar = "port")
        .int()
        .restrictTo(0, UShort.MAX_VALUE.toInt())
        .help("Specify the port the Solr HTTP listener is bound to.")

    private val stopPort by settingOption("--stop-port", key = SettingKeys.STOP_PORT, metavar = "port", hidden = true)
        .int()
        .restrictTo(0, UShort.MAX_VALUE.toInt())
        .help("Jetty stop port; defaults to the Solr port minus 1000.")

    private val stopKey by settingOption("-k", "--key", key = SettingKeys.STOP_KEY, hidden = true)
        .help("Jetty stop key; default is SolrRocks.")

    private val waitSeconds by settingOption("--wait", key = SettingKeys.STOP_WAIT_SECONDS, metavar = "seconds")
        .int()
        .restrictTo(0, Int.MAX_VALUE)
        .help("Seconds to wait for Solr to stop on its own before it is terminated.")

    private val all by option("--all")
        .help("Find and stop all running Solr servers on this host")
        .flag()

    private val force by option("-f", "--force")
        .help("Force option in case Solr is run as root.")
        .flag()

    private val verbose by option("--verbose")
        .help("Enable verbose command output.")
        .flag()

    override suspend fun run() {
        val platform = platform()
        if (!force && platform.privileges.isElevated()) {
            err(message = "Stopping Solr as the root user is a security risk. Use --force if you really want to.")
            currentContext.exitProcess(1)
            return
        }

        val context = instance.context(port?.let { mapOf(SettingKeys.PORT.key to it.toString()) }.orEmpty())
        val pidFiles = context.pidDir?.let(::PidFiles)
        val discovery = InstanceDiscovery(platform.processes, pidFiles)

        discovery.stalePorts().filter { all || it == context.port }.forEach { stale ->
            info("Ignoring stale PID file for port $stale: its process is not a Solr process.")
            pidFiles?.delete(stale)
        }

        val settings = settings()
        val targets = if (all) discovery.findAll() else listOfNotNull(discovery.find(context.port))
        if (targets.isEmpty()) {
            if (all) {
                info("No Solr processes found.")
                currentContext.exitProcess(0)
            } else if (platform.isPortInUse(context.port)) {
                // its process cannot be seen (no PID file, and arguments hidden as on Windows): the stop key authenticates
                stopByPort(context.port, settings)
            } else {
                info("No Solr process for port ${context.port} found.")
                currentContext.exitProcess(1)
            }
            return
        }
        val stopper = InstanceStopper(platform.processes, stopSignal())
        var failed = false
        for (target in targets) {
            debug(verbose) { "Solr process for port ${target.port} found, PID: ${target.pid}" }
            val result = stopper.stop(
                pid = target.pid,
                stopPort = if (all) target.port - 1000 else stopPort ?: (target.port - 1000),
                stopKey = stopKey ?: settings[SettingKeys.STOP_KEY],
                wait = (waitSeconds ?: settings[SettingKeys.STOP_WAIT_SECONDS]).seconds,
            )
            if (!reportStop(target, result)) failed = true
            if (result != StopResult.Failed) pidFiles?.delete(target.port)
        }
        if (failed) currentContext.exitProcess(1)
    }

    /**
     * Asks the Solr that answers on [port] to stop through its stop port, and waits for the port to
     * close, and for the port of an embedded ZooKeeper that was in use, which closes as the JVM ends.
     * The stop key is a secret: a port that does not answer as Solr gets none.
     */
    private suspend fun stopByPort(port: Int, settings: Settings) {
        if (!answersAsSolr(port, settings)) {
            err(message = "Port $port is in use, but not by a Solr that answers there; no stop key was sent.")
            currentContext.exitProcess(1)
            return
        }
        debug(verbose) { "No Solr process for port $port found, but Solr answers on it; sending the stop key." }
        val zkPort = port + EMBEDDED_ZK_OFFSET
        val embeddedZk = platform().isPortInUse(zkPort)
        val sent = stopSignal().send(stopPort ?: (port - 1000), stopKey ?: settings[SettingKeys.STOP_KEY])
        val wait = (waitSeconds ?: settings[SettingKeys.STOP_WAIT_SECONDS]).seconds
        var waited = Duration.ZERO
        while (sent && (platform().isPortInUse(port) || embeddedZk && platform().isPortInUse(zkPort)) && waited < wait) {
            delay(PORT_POLL)
            waited += PORT_POLL
        }
        if (sent && !platform().isPortInUse(port)) {
            success("Solr on port $port stopped.")
        } else {
            err(message = "Port $port is in use, but no Solr process for it was found and it did not stop through its stop port.")
            currentContext.exitProcess(1)
        }
    }

    /**
     * Whether [port] answers the system info request as Solr, or wants credentials for it as a
     * secured Solr does; asked without credentials, since the port is not known to be Solr yet.
     */
    private suspend fun answersAsSolr(port: Int, settings: Settings): Boolean {
        val scheme = if (settings[SettingKeys.SSL_ENABLED]) "https" else "http"
        return try {
            SolrHttpClient(platform().httpEngine(settings), settings, anonymous = true).use { client ->
                val info = SolrJson.parseToJsonElement(client.get("$scheme://127.0.0.1:$port/solr/admin/info/system").body)
                (info as? JsonObject)?.containsKey("lucene") == true
            }
        } catch (e: SolrApiException) {
            e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden
        } catch (_: SerializationException) {
            false
        }
    }

    private companion object {
        val PORT_POLL = 500.milliseconds
        const val EMBEDDED_ZK_OFFSET = 1000
    }

    override fun helpEpilog(context: Context): String =
        "NOTE: To see if any Solr servers are running, do: solr status"
}

/** Tells the user how stopping [target] went; returns whether Solr is gone. */
internal fun BaseCliktCommand<*>.reportStop(target: SolrProcess, result: StopResult): Boolean {
    when (result) {
        StopResult.Graceful -> success("Solr process ${target.pid} on port ${target.port} stopped.")
        StopResult.NotRunning -> info("Solr process ${target.pid} on port ${target.port} was not running.")
        StopResult.Terminated -> warn("Solr process ${target.pid} did not stop on its own and was terminated.")
        StopResult.Killed -> warn("Solr process ${target.pid} ignored the request to terminate and was killed.")
        StopResult.Failed -> err(message = "Failed to stop Solr process ${target.pid} on port ${target.port}.")
    }
    return result != StopResult.Failed
}
