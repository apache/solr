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

import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceStopper
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.instance.StopResult
import org.apache.solr.cli.platform.LOOPBACK_IP
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.platform.ProcessManager
import org.apache.solr.cli.start.waitUntilReady
import org.apache.solr.cli.watch.ClusterWatcher

/** A running node as its command line describes it: enough to stop it and start it the same way again. */
internal data class NodeCommandLine(
  val process: SolrProcess,
  val java: String,
  val arguments: List<String>,
) {
  private fun property(name: String) = arguments.firstNotNullOfOrNull { arg -> arg.takeIf { it.startsWith("-D$name=") }?.substringAfter('=') }

  val port: Int get() = process.port
  val serverDir: String? get() = property("jetty.home")
  val installDir: String? get() = property("solr.install.dir")
  val solrHome: String? get() = property("solr.solr.home")
  val dataHome: String? get() = property("solr.data.home")
  val logsDir: String? get() = SolrArguments.logsDir(arguments)
  val stopPort: Int get() = property("STOP.PORT")?.toIntOrNull() ?: (port - 1000)
  val stopKey: String? get() = property("STOP.KEY")
  val baseUrl: String get() = "${process.scheme.name}://$LOOPBACK_IP:$port/solr"

  /**
   * The same command line with [from], the install directory, replaced by [to] wherever an
   * argument is that directory or lies in it.
   */
  fun movedTo(from: String, to: String): NodeCommandLine {
    val old = from.trimEnd('/', '\\')
    val new = to.trimEnd('/', '\\')
    fun move(path: String) = if (path == old || path.startsWith("$old/") || path.startsWith("$old\\")) new + path.removePrefix(old) else path
    return copy(
      arguments = arguments.map { arg ->
        val eq = arg.indexOf('=')
        if (arg.startsWith("-") && eq > 0) arg.substring(0, eq + 1) + move(arg.substring(eq + 1)) else move(arg)
      },
    )
  }

  companion object {
    /**
     * Reads the command line of [process] from the operating system, or where it hides it (Windows)
     * from what [pidFiles] recorded at the start of that very process; `null` if neither has it.
     */
    suspend fun of(process: SolrProcess, processes: ProcessManager, pidFiles: PidFiles? = null): NodeCommandLine? {
      val info = processes.info(process.pid) ?: return null
      val arguments = info.arguments?.takeIf { it.isSolrCommandLine() }
      if (arguments != null) return NodeCommandLine(process, info.command ?: return null, arguments)
      if (pidFiles?.verifiedPid(process.port, processes) != process.pid) return null
      val recorded = pidFiles.readCommandLine(process.port)?.takeIf { it.drop(1).isSolrCommandLine() } ?: return null
      return NodeCommandLine(process, recorded.first(), recorded.drop(1))
    }

    private fun List<String>.isSolrCommandLine() = any { it.startsWith("-Djetty.home=") }
  }
}

/** How a step of a rolling restart went. */
internal sealed interface RelaunchResult {
  data class Restarted(val pid: Long) : RelaunchResult
  data class StopFailed(val result: StopResult) : RelaunchResult
  data class NotReady(val pid: Long, val logFile: String) : RelaunchResult
  data class NotRecovered(val pid: Long, val replicas: List<String>) : RelaunchResult
}

/**
 * Stops a node and starts it again from its own command line, then waits until it answers and
 * its replicas are active again, so that the next node is only touched once this one is back.
 */
internal class NodeRelauncher(
  private val processes: ProcessManager,
  private val stopper: InstanceStopper,
  private val client: SolrHttpClient,
  private val env: Map<String, String>,
  private val pidDir: Path?,
  private val stopWait: Duration,
  private val startWaitSeconds: Int,
  private val recoveryWait: Duration,
  private val pollInterval: Duration = 2.seconds,
) {

  suspend fun relaunch(node: NodeCommandLine, target: NodeCommandLine = node): RelaunchResult {
    val stopped = stopper.stop(node.process.pid, node.stopPort, node.stopKey.orEmpty(), stopWait)
    if (stopped == StopResult.Failed) return RelaunchResult.StopFailed(stopped)
    pidDir?.let { PidFiles(it).delete(node.port) }

    val logsDir = target.logsDir ?: target.serverDir?.let { "$it/logs" } ?: "."
    val logFile = "$logsDir/solr-${node.port}-console.log"
    val pid = processes.launch(
      LaunchSpec(listOf(target.java) + target.arguments, requireNotNull(target.serverDir), env, logFile),
    )
    pidDir?.let {
      SystemFileSystem.createDirectories(it)
      PidFiles(it).write(node.port, pid, processes.info(pid)?.startTimeMillis, listOf(target.java) + target.arguments)
    }
    if (!waitUntilReady(client, node.baseUrl, startWaitSeconds, stillRunning = { processes.isRunning(pid) })) {
      return RelaunchResult.NotReady(pid, logFile)
    }
    val pending = awaitReplicasActive(node)
    return if (pending.isEmpty()) RelaunchResult.Restarted(pid) else RelaunchResult.NotRecovered(pid, pending)
  }

  /** Waits until the replicas of the node on [node]'s port are active; returns those that are not. */
  private suspend fun awaitReplicasActive(node: NodeCommandLine): List<String> {
    var pending = listOf<String>()
    val recovered = withTimeoutOrNull(recoveryWait) {
      do {
        pending = inactiveReplicas(node).orEmpty()
        if (pending.isNotEmpty()) delay(pollInterval)
      } while (pending.isNotEmpty())
    }
    return if (recovered != null) emptyList() else pending
  }

  /** Replicas of [node] that are not active, as `collection/replica (state)`; `null` without SolrCloud. */
  private suspend fun inactiveReplicas(node: NodeCommandLine): List<String>? {
    val snapshot = try {
      ClusterWatcher(client).snapshot(node.baseUrl, 0)
    } catch (e: SolrApiException) {
      return listOf("cluster state unavailable: ${e.message}")
    }
    if (!snapshot.cloud) return null
    val onPort = { name: String -> name.substringBefore('_').endsWith(":${node.port}") }
    if (snapshot.nodes.none { onPort(it.name) && it.live }) return listOf("the node has not joined the cluster yet")
    return snapshot.replicas
      .filter { onPort(it.node) && it.state != "active" }
      .map { "${it.collection}/${it.name} (${it.state})" }
  }
}
