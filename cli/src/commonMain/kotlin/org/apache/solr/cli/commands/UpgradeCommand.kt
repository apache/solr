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
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.SolrVersion
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.rolling.NodeCommandLine
import org.apache.solr.cli.rolling.localNodes
import org.apache.solr.cli.rolling.rollingRelaunch
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.watch.ClusterWatcher

/**
 * Moves the nodes of this host to another Solr installation: checks first, then restarts them one
 * at a time from the new installation like `restart --all`, and checks the version they report.
 */
internal class UpgradeCommand : SuspendingCliktCommand(name = "upgrade") {

    override fun help(context: Context) = "Upgrade the Solr nodes of this host to another installation, one node at a time."

    override fun helpEpilog(context: Context) =
        "Unpack the new version next to the current one first. The nodes keep their Solr home, data and logs, which must " +
            "therefore lie outside the current installation, and all their other options. For an installation made with " +
            "solr service install, use solr service install --upgrade instead."

    private val instance by InstanceOptions(settings = { settings() }, defaultInstallDir = { platform().defaultInstallDir?.let(::Path) })

    private val to by option("--to", metavar = "dir").help("The directory of the new Solr installation.").required()

    private val dryRun by option("--dry-run").help("Run the checks and show what would be done, without restarting anything.").flag()

    private val force by option("--force")
        .help("Upgrade even if the checks find an unhealthy cluster, a change of the major version or a service installation.")
        .flag()

    private val recoveryWait by option("--recovery-wait", metavar = "seconds")
        .help("How long to wait for the replicas of a restarted node to become active before giving up.")
        .int().restrictTo(min = 1).default(DEFAULT_RECOVERY_WAIT_SECONDS)

    override suspend fun run() {
        val platform = platform()
        val newDir = platform.absolutePath(to).trimEnd('/', '\\')
        if (!SystemFileSystem.exists(Path(newDir, "server", "start.jar"))) {
            throw CliktError("$newDir is not a Solr installation: server/start.jar is missing.")
        }
        val newVersion = SolrVersion.of(Path(newDir)) ?: throw CliktError("Cannot tell the Solr version of $newDir.")
        val settings = instance.effectiveSettings()
        val pidDir = instance.context().pidDir
        val all = localNodes(pidDir)
        val nodes = all.filter { it.installDir?.trimEnd('/', '\\') != newDir }
        if (nodes.isEmpty()) {
            success("All Solr nodes of this host already run from $newDir.")
            return
        }

        val problems = mutableListOf<String>()
        val blockers = mutableListOf<String>()
        for (node in nodes) {
            val oldDir = node.installDir ?: throw CliktError("The Solr node on port ${node.port} does not say which installation it runs from.")
            val oldVersion = SolrVersion.of(Path(oldDir))
            if (oldVersion != null) {
                val (old, new) = majorMinor(oldVersion) to majorMinor(newVersion)
                if (compareValuesBy(new, old, { it.first }, { it.second }) < 0) blockers += "port ${node.port}: $newVersion is older than $oldVersion; downgrades are not supported"
                if (new.first != old.first) problems += "port ${node.port}: $oldVersion to $newVersion changes the major version; read the upgrade notes first"
            }
            listOf("Solr home" to node.solrHome, "data home" to node.dataHome, "logs directory" to node.logsDir).forEach { (what, dir) ->
                if (dir != null && inside(dir, oldDir)) {
                    blockers += "port ${node.port}: the $what $dir lies inside the installation $oldDir and would be left behind"
                }
            }
            val symDir = node.arguments.firstOrNull { it.startsWith("-Dsolr.install.symDir=") }?.substringAfter('=')
            if (symDir != null && symDir.trimEnd('/') != oldDir.trimEnd('/')) {
                problems += "port ${node.port}: it was installed as a service through $symDir; use solr service install --upgrade"
            }
        }
        problems += clusterProblems(settings, nodes.first())

        info("Upgrading ${nodes.size} node(s) to Solr $newVersion in $newDir:")
        nodes.forEach { info("  port ${it.port} (pid ${it.process.pid}) from ${it.installDir} (${it.installDir?.let { d -> SolrVersion.of(Path(d)) } ?: "?"})") }
        blockers.forEach { warn("Cannot upgrade: $it") }
        problems.forEach { warn((if (force) "Ignoring: " else "Check failed: ") + it) }
        if (blockers.isNotEmpty()) throw CliktError("The upgrade cannot be done as things are.")
        if (problems.isNotEmpty() && !force) throw CliktError("The checks failed; fix the problems, or pass --force to upgrade anyway.")
        if (dryRun) {
            success("The checks passed. Run the command without --dry-run to upgrade.")
            return
        }

        rollingRelaunch(nodes, settings, pidDir, recoveryWait) { it.movedTo(requireNotNull(it.installDir), newDir) }
        verifyVersions(settings, nodes, newVersion)
    }

    /** Down nodes or inactive replicas, which a rolling upgrade would make worse. */
    private suspend fun clusterProblems(settings: Settings, node: NodeCommandLine): List<String> =
        SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
            val snapshot = try {
                ClusterWatcher(client).snapshot(node.baseUrl, 0)
            } catch (e: SolrApiException) {
                return@use listOf("the cluster state could not be read: ${e.message}")
            }
            buildList {
                snapshot.nodes.filter { !it.live }.forEach { add("the node ${it.name} is down") }
                snapshot.replicas.filter { it.state != "active" }
                    .forEach { add("the replica ${it.collection}/${it.name} on ${it.node} is ${it.state}") }
            }
        }

    private suspend fun verifyVersions(settings: Settings, nodes: List<NodeCommandLine>, version: String) {
        SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
            for (node in nodes) {
                val reported = try {
                    SolrJson.parseToJsonElement(client.get("${node.baseUrl}/admin/info/system").body).jsonObject["lucene"]
                        ?.jsonObject?.get("solr-spec-version")?.jsonPrimitive?.content
                } catch (e: SolrApiException) {
                    null
                }
                if (reported != null && !version.startsWith(reported.substringBefore(' '))) {
                    warn("Solr on port ${node.port} reports version $reported, not $version.")
                }
            }
        }
        success("All ${nodes.size} node(s) run Solr $version now. Remove the old installation once you no longer need it.")
    }

    private fun inside(path: String, dir: String): Boolean {
        val d = dir.trimEnd('/', '\\')
        return path == d || path.startsWith("$d/") || path.startsWith("$d\\")
    }

    private companion object {
        const val DEFAULT_RECOVERY_WAIT_SECONDS = 300

        /** `10.1.0-SNAPSHOT` as (10, 1). */
        fun majorMinor(version: String): Pair<Int, Int> {
            val parts = version.split('.', '-', ' ')
            return (parts.getOrNull(0)?.toIntOrNull() ?: 0) to (parts.getOrNull(1)?.toIntOrNull() ?: 0)
        }
    }
}
