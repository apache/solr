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

package org.apache.solr.cli.testing

import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.platform.ProcessInfo
import org.apache.solr.cli.platform.ProcessManager
import org.apache.solr.cli.platform.isJavaProcessWith

/** In-memory [ProcessManager]: tests put processes in [processes] and decide what ends them. */
class FakeProcessManager : ProcessManager {

    val processes = mutableMapOf<Long, ProcessInfo>()

    /** Every [terminate] call as (pid, force). */
    val terminated = mutableListOf<Pair<Long, Boolean>>()

    /** Decides whether a [terminate] request ends the process. Ends it by default. */
    var terminateEndsProcess: (pid: Long, force: Boolean) -> Boolean = { _, _ -> true }

    fun solr(pid: Long, port: Int, startTimeMillis: Long? = 1_000L, extraArguments: List<String> = emptyList()) {
        processes[pid] = ProcessInfo(
            pid = pid,
            command = "/usr/bin/java",
            arguments = listOf(SolrArguments.portArgument(port)) + extraArguments + listOf("-jar", "start.jar"),
            startTimeMillis = startTimeMillis,
        )
    }

    override suspend fun isRunning(pid: Long): Boolean = pid in processes

    override suspend fun info(pid: Long): ProcessInfo? = processes[pid]

    override suspend fun terminate(pid: Long, force: Boolean): Boolean {
        terminated += pid to force
        if (pid !in processes) return false
        if (terminateEndsProcess(pid, force)) processes.remove(pid)
        return true
    }

    override suspend fun findJavaProcesses(vararg arguments: String): List<Long> =
        processes.values.filter { it.isJavaProcessWith(*arguments) }.map { it.pid }

    /** Every [launch] and [runForeground] call. */
    val launched = mutableListOf<LaunchSpec>()

    /** The exit code of [runForeground]. */
    var foregroundExitCode = 0

    private var nextPid = 4_000L

    /** [launch] starts a Solr process, as the real thing would, unless this is `false`. */
    var launchedProcessKeepsRunning = true

    override suspend fun launch(spec: LaunchSpec): Long {
        launched += spec
        val pid = nextPid++
        if (launchedProcessKeepsRunning) {
            processes[pid] = ProcessInfo(pid, "/usr/bin/java", spec.command.drop(1), startTimeMillis = 1_000L)
        }
        return pid
    }

    override suspend fun runForeground(spec: LaunchSpec): Int {
        launched += spec
        return foregroundExitCode
    }
}
