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
import com.github.ajalt.clikt.parameters.types.choice
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.delay
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.logs.LOG_LEVELS
import org.apache.solr.cli.logs.LogFollower
import org.apache.solr.cli.logs.lastRecords
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.readTextFile
import org.apache.solr.cli.settings.settings

/** Prints the end of `solr.log`, optionally following it, like `tail`. */
internal class LogsCommand : SuspendingCliktCommand(name = "logs") {

    override fun help(context: Context) =
        "Print the last records of solr.log, of the node on a port or of the logs directory, and follow it with --follow."

    private val port by option("-p", "--port", metavar = "port")
        .help("Read the log of the node running on this port; it may log to another directory than the settings say.")
        .int()

    private val lines by option("-n", "--lines", metavar = "count")
        .help("How many records to print; a record with a stack trace counts once.")
        .int()
        .restrictTo(min = 0)
        .default(50)

    private val follow by option("-f", "--follow").help("Keep printing what is logged until interrupted.").flag()

    private val level by option("--level", metavar = "level")
        .help("Print only records at this level or more severe: ${LOG_LEVELS.joinToString(", ")}.")
        .choice(*LOG_LEVELS.toTypedArray(), ignoreCase = true)

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    override suspend fun run() {
        val file = Path(logsDir(), "solr.log")
        val metadata = SystemFileSystem.metadataOrNull(file)
        if (metadata == null && !follow) throw CliktError("There is no log at $file.")
        if (metadata != null) lastRecords(readTextFile(file.toString()), lines, level).forEach { echo(it) }
        if (!follow) return
        val follower = LogFollower(file, level, metadata?.size ?: 0)
        while (true) {
            follower.poll().forEach { echo(it) }
            delay(POLL_INTERVAL)
        }
    }

    /** The node's `-Dsolr.logs.dir` with `--port`, else the logs directory of the settings. */
    private suspend fun logsDir(): String {
        val context = instance.context()
        val port = port ?: return context.logsDir?.toString() ?: throw CliktError("The logs directory is unknown; give it with --logs-dir.")
        val processes = platform().processes
        val process = InstanceDiscovery(processes, context.pidDir?.let(::PidFiles)).find(port)
            ?: throw CliktError("Could not find a running Solr on port $port.")
        return SolrArguments.logsDir(processes.info(process.pid)?.arguments)
            ?: context.logsDir?.toString()
            ?: throw CliktError("The logs directory of the node on port $port is unknown; give it with --logs-dir.")
    }

    private companion object {
        val POLL_INTERVAL = 500.milliseconds
    }
}
