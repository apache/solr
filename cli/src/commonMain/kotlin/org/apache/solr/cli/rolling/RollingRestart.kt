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

package org.apache.solr.cli.rolling

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import kotlin.time.Duration.Companion.seconds
import kotlinx.io.files.Path
import org.apache.solr.cli.EchoUtils.err
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceStopper
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.stopSignal
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.start.nodeSecretEnvironment

/** The Solr nodes running on this host, lowest port first, with their command lines. */
internal suspend fun SuspendingCliktCommand.localNodes(pidDir: Path?): List<NodeCommandLine> {
    val processes = platform().processes
    val running = InstanceDiscovery(processes, pidDir?.let(::PidFiles)).findAll().sortedBy { it.port }
    if (running.isEmpty()) throw CliktError("No Solr nodes are running on this host.")
    return running.map { process ->
        NodeCommandLine.of(process, processes) ?: throw CliktError(
            "Cannot read the command line of the Solr process ${process.pid} on port ${process.port}, so it cannot be " +
                "started again the same way. Restart it with: solr restart -p ${process.port}",
        )
    }
}

/**
 * Restarts [nodes] one at a time as [target] says, each only once the one before answers and has
 * its replicas active again; stops at the first node that does not come back, and fails then.
 */
internal suspend fun SuspendingCliktCommand.rollingRelaunch(
    nodes: List<NodeCommandLine>,
    settings: Settings,
    pidDir: Path?,
    recoveryWaitSeconds: Int,
    target: (NodeCommandLine) -> NodeCommandLine = { it },
) {
    val platform = platform()
    SolrHttpClient(platform.httpEngine(settings), settings).use { client ->
        val relauncher = NodeRelauncher(
            processes = platform.processes,
            stopper = InstanceStopper(platform.processes, stopSignal()),
            client = client,
            env = cliSettings().env + nodeSecretEnvironment(settings),
            pidDir = pidDir,
            stopWait = settings[SettingKeys.STOP_WAIT_SECONDS].seconds,
            startWaitSeconds = settings[SettingKeys.START_WAIT_SECONDS],
            recoveryWait = recoveryWaitSeconds.seconds,
        )
        nodes.forEachIndexed { i, node ->
            info("[${i + 1}/${nodes.size}] Restarting the Solr node on port ${node.port} (pid ${node.process.pid}) ...")
            when (val result = relauncher.relaunch(node, target(node))) {
                is RelaunchResult.Restarted -> success("Solr on port ${node.port} is back (pid ${result.pid}), with its replicas active.")
                is RelaunchResult.StopFailed -> fail(nodes, i, "Could not stop the Solr process ${node.process.pid} on port ${node.port}.")
                is RelaunchResult.NotReady -> fail(nodes, i, "Solr on port ${node.port} did not come back online. See ${result.logFile} for details.")
                is RelaunchResult.NotRecovered -> fail(
                    nodes,
                    i,
                    "Solr on port ${node.port} is running, but these replicas did not become active within " +
                        "$recoveryWaitSeconds seconds: ${result.replicas.joinToString()}.",
                )
            }
        }
    }
}

private fun SuspendingCliktCommand.fail(nodes: List<NodeCommandLine>, index: Int, message: String): Nothing {
    val untouched = nodes.drop(index + 1).map { it.port }
    if (untouched.isNotEmpty()) err(message = "Stopped before the nodes on port(s) ${untouched.joinToString()}, which were not touched.")
    throw CliktError(message)
}
