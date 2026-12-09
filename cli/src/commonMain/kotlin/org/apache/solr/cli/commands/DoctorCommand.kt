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
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.auth.clientCredentials
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceContext
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.logs.lastRecords
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.SolrProbe
import org.apache.solr.cli.services.UserLimitsChecker.warnings
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.checkSettings
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.displayValue
import org.apache.solr.cli.settings.readTextFile
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.start.NodeLauncher
import org.apache.solr.cli.start.javaExecutable
import org.apache.solr.cli.tls.certificateExpiryWarnings

/**
 * Checks what a node needs on this machine and what commonly goes wrong, and with `--bundle`
 * collects what a support request needs into a zip file.
 */
internal class DoctorCommand : SuspendingCliktCommand(name = "doctor") {

    override fun help(context: Context) =
        "Check this machine and the settings for what Solr needs: Java, user limits, directories, the port, the node, ZooKeeper and authentication. " +
            "With --bundle, write a zip file with the report, the settings with passwords masked, the end of the logs and, of a running node, " +
            "its system information and a thread dump."

    private val bundle by option("--bundle", metavar = "file").help("Write the support bundle to this zip file.")

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    /** One result of a check. */
    private data class Finding(val level: Level, val check: String, val message: String)

    private enum class Level(val label: String) { OK("[ OK ]"), WARN("[WARN]"), FAIL("[FAIL]") }

    override suspend fun run() {
        val platform = platform()
        val settings = settings()
        val context = instance.context()
        val port = settings[SettingKeys.PORT]
        val findings = mutableListOf<Finding>()
        findings += java(settings, platform)
        findings += settingsFindings()
        findings += userLimits(settings, platform)
        findings += directories(context)
        findings += certificateExpiryWarnings(settings, platform).map { Finding(Level.WARN, "TLS", it) }
        val node = InstanceDiscovery(platform.processes, context.pidDir?.let(::PidFiles)).find(port)
        val extras = mutableListOf<Pair<String, ByteArray>>()
        if (node == null) {
            findings += if (platform.isPortInUse(port)) {
                Finding(Level.FAIL, "Port", "Port $port is in use by a program that is not Solr; a node cannot start on it.")
            } else {
                Finding(Level.OK, "Port", "No node runs on port $port and the port is free.")
            }
        } else {
            findings += Finding(Level.OK, "Port", "Solr runs on port $port as process ${node.pid}.")
            findings += probeNode(settings, platform, node.localUrl, extras)
        }
        zooKeeper(settings, platform)?.let { findings += it }
        authentication(settings)?.let { findings += it }

        val report = buildString {
            findings.forEach { append("${it.level.label} ${it.check}: ${it.message}\n") }
            val failures = findings.count { it.level == Level.FAIL }
            val warnings = findings.count { it.level == Level.WARN }
            append(
                when {
                    failures > 0 -> "\n$failures problem(s) and $warnings warning(s) found.\n"
                    warnings > 0 -> "\nNo problems found, but $warnings warning(s).\n"
                    else -> "\nNo problems found.\n"
                },
            )
        }
        echo(report, trailingNewline = false)
        bundle?.let { writeBundle(it, report, settings, context, extras, platform) }
        if (findings.any { it.level == Level.FAIL }) throw ProgramResult(1)
    }

    private suspend fun java(settings: Settings, platform: PlatformServices): Finding {
        val java = javaExecutable(settings, cliSettings().env, platform)
        val major = platform.javaMajorVersion(java)
            ?: return Finding(Level.FAIL, "Java", "Could not run \"$java\"; set SOLR_JAVA_HOME or JAVA_HOME, or put java on the PATH.")
        return if (major < NodeLauncher.MIN_JAVA_VERSION) {
            Finding(Level.FAIL, "Java", "\"$java\" is Java $major; Solr needs Java ${NodeLauncher.MIN_JAVA_VERSION} or newer.")
        } else {
            Finding(Level.OK, "Java", "Java $major at $java.")
        }
    }

    private fun settingsFindings(): List<Finding> {
        val cli = cliSettings()
        val found = checkSettings(cli.settings, cli.env, cli.ignoredConfigKeys()) { SystemFileSystem.exists(Path(it)) }
        if (found.isEmpty()) return listOf(Finding(Level.OK, "Settings", "The settings are valid."))
        return found.map { Finding(if (it.error) Level.FAIL else Level.WARN, "Settings", it.message) }
    }

    private fun userLimits(settings: Settings, platform: PlatformServices): List<Finding> {
        if (!settings[SettingKeys.ULIMIT_CHECKS_ENABLED]) return emptyList()
        val limits = platform.limits.read() ?: return emptyList()
        val warnings = limits.warnings(
            UserLimits(
                openFiles = settings[SettingKeys.ULIMIT_RECOMMENDED_OPEN_FILES],
                maxProcesses = settings[SettingKeys.ULIMIT_RECOMMENDED_MAX_PROCESSES],
                virtualMemory = settings[SettingKeys.ULIMIT_RECOMMENDED_VIRTUAL_MEMORY],
                maxMemory = settings[SettingKeys.ULIMIT_RECOMMENDED_MAX_MEMORY],
            ),
        )
        if (warnings.isEmpty()) return listOf(Finding(Level.OK, "User limits", "The user limits are high enough."))
        return warnings.map { Finding(Level.WARN, "User limits", it.replace("\n  ", " ")) }
    }

    private fun directories(context: InstanceContext): List<Finding> = buildList {
        val home = context.solrHome
        add(
            when {
                home == null -> Finding(Level.FAIL, "Solr home", "The Solr home is unknown; set solr.home.")
                !SystemFileSystem.exists(home) -> Finding(Level.FAIL, "Solr home", "$home does not exist.")
                else -> Finding(Level.OK, "Solr home", "$home")
            },
        )
        val logs = context.logsDir
        add(
            when {
                logs == null -> Finding(Level.WARN, "Logs directory", "The logs directory is unknown; set solr.logs.dir.")
                SystemFileSystem.exists(logs) -> Finding(Level.OK, "Logs directory", "$logs")
                else -> Finding(Level.OK, "Logs directory", "$logs, which a node creates when it starts.")
            },
        )
    }

    /** Asks the node how it is, and keeps its system information and thread dump for the bundle. */
    private suspend fun probeNode(settings: Settings, platform: PlatformServices, url: String, extras: MutableList<Pair<String, ByteArray>>): Finding =
        SolrHttpClient(platform.httpEngine(settings), settings).use { client ->
            try {
                val status = SolrProbe(client).status(url)
                if (bundle != null) {
                    extras += "system-info.json" to client.get("$url/admin/info/system").body.encodeToByteArray()
                    extras += "threads.json" to client.get("$url/admin/info/threads").body.encodeToByteArray()
                }
                Finding(Level.OK, "Node", "The node at $url answers; it runs Solr ${status["version"]?.toString()?.trim('"') ?: "of an unknown version"}.")
            } catch (e: SolrApiException) {
                when (e.error) {
                    is SolrApiError.Unauthorized, is SolrApiError.Forbidden ->
                        Finding(Level.WARN, "Node", "The node at $url wants other credentials: ${e.message}")
                    else -> Finding(Level.FAIL, "Node", "The node at $url does not answer: ${e.message}")
                }
            }
        }

    private suspend fun zooKeeper(settings: Settings, platform: PlatformServices): Finding? {
        val host = settings.getOrNull(SettingKeys.ZK_HOST) ?: return null
        val timeout = settings[SettingKeys.ZK_CLIENT_TIMEOUT_MS].coerceAtMost(ZK_TIMEOUT_MS)
        return try {
            val children = withTimeoutOrNull(timeout.toLong() + ZK_TIMEOUT_MS) {
                platform.zkClient(host, timeout, credsAndAcls = settings.getOrNull(SettingKeys.ZK_CREDS_AND_ACLS).orEmpty()).use { it.children("/") }
            } ?: return Finding(Level.FAIL, "ZooKeeper", "$host did not answer in time.")
            Finding(Level.OK, "ZooKeeper", "$host answers; its root has ${children.size} node(s).")
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            Finding(Level.FAIL, "ZooKeeper", "Could not reach $host: ${e.message}")
        }
    }

    private fun authentication(settings: Settings): Finding? {
        val type = settings.getOrNull(SettingKeys.AUTH_TYPE) ?: return null
        return if (settings.clientCredentials() == null) {
            Finding(Level.WARN, "Authentication", "solr.auth.type is $type, but bin/solr has no credentials; give them with --credentials or solr.auth.client-config.")
        } else {
            Finding(Level.OK, "Authentication", "solr.auth.type is $type and bin/solr has credentials.")
        }
    }

    private suspend fun writeBundle(
        file: String,
        report: String,
        settings: Settings,
        context: InstanceContext,
        extras: List<Pair<String, ByteArray>>,
        platform: PlatformServices,
    ) {
        if (SystemFileSystem.exists(Path(file))) throw CliktError("$file exists; choose another --bundle or remove it.")
        val settingsText = buildString {
            SettingKeys.all.forEach { key -> settings.valueOf(key)?.let { append("${key.key}=${displayValue(key.key, it.raw)}  (${it.origin})\n") } }
            settings.nodePropertyValues().forEach { (key, value) -> append("$key=${displayValue(key, value.raw)}  (${value.origin})\n") }
        }
        val logs = context.logsDir?.let { dir ->
            SystemFileSystem.list(dir).filter { it.name.endsWith(".log") }.mapNotNull { log ->
                val lines = lastRecords(readTextFile(log.toString()), LOG_RECORDS, null)
                ("logs/${log.name}" to lines.joinToString("\n", postfix = "\n").encodeToByteArray()).takeIf { lines.isNotEmpty() }
            }
        }.orEmpty()
        val entries = listOf("report.txt" to report.encodeToByteArray(), "settings.txt" to settingsText.encodeToByteArray()) + extras + logs
        platform.writeZip(file, entries)
        echo("Wrote $file with ${entries.joinToString { it.first }}. The logs are not masked; look through them before you share the file.")
    }

    private companion object {
        const val ZK_TIMEOUT_MS = 10_000
        const val LOG_RECORDS = 5_000
    }
}
