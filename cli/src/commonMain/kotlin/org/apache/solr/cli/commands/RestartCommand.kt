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
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.ProgramResult
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import kotlin.time.Duration.Companion.seconds
import kotlinx.io.files.Path
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.instance.InstanceDiscovery
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.InstanceStopper
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.stopSignal
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.rolling.localNodes
import org.apache.solr.cli.rolling.rollingRelaunch
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.start.NodeLauncher
import org.apache.solr.cli.start.NodeStart
import org.apache.solr.cli.start.StartOptions

/** Stops the Solr node on the port, if one runs, and starts it again with the options of `start`. */
internal class RestartCommand : SuspendingCliktCommand(name = "restart") {

    override fun help(context: Context) = "Stop the Solr node on the port, if any, and start it again."

    override fun helpEpilog(context: Context) =
        "With --all, every node of this host is restarted in turn, with the options it was started with, and the next only once " +
            "the one before answers and its replicas are active again: a rolling restart that keeps the collections available."

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val options by StartOptions()

    private val all by option("--all").help("Restart every Solr node of this host, one after the other, each with the options it was started with; start options are ignored.").flag()

    private val recoveryWait by option("--recovery-wait", metavar = "seconds")
        .help("With --all, how long to wait for the replicas of a restarted node to become active before giving up.")
        .int().restrictTo(min = 1).default(DEFAULT_RECOVERY_WAIT_SECONDS)

    override suspend fun run() {
        val platform = platform()
        val launcher = NodeLauncher(this, platform, cliSettings().env, options.verbose)
        launcher.checkPrivileges(options.force)
        if (all) return restartAll()

        val settings = instance.effectiveSettings(options.overrides())
        val (context, layout) = launcher.resolve(instance.context(options.overrides()))
        val pidFiles = context.pidDir?.let(::PidFiles)
        val running = InstanceDiscovery(platform.processes, pidFiles).find(context.port)
        if (running == null) {
            info("No Solr process for port ${context.port} found, starting it.")
        } else {
            val result = InstanceStopper(platform.processes, stopSignal()).stop(
                pid = running.pid,
                stopPort = settings.getOrNull(SettingKeys.STOP_PORT) ?: (running.port - 1000),
                stopKey = settings[SettingKeys.STOP_KEY],
                wait = settings[SettingKeys.STOP_WAIT_SECONDS].seconds,
            )
            if (!reportStop(running, result)) throw ProgramResult(1)
            pidFiles?.delete(running.port)
        }

        launcher.start(
            NodeStart(
                settings = instance.effectiveSettings(options.overrides() + layout),
                context = context,
                mode = options.mode,
                jvmArguments = options.jvmArguments(),
                jettyArguments = options.jettyArguments(),
                foreground = options.foreground,
            ),
        )
    }

    private suspend fun restartAll() {
        val settings = instance.effectiveSettings()
        val pidDir = instance.context().pidDir
        rollingRelaunch(localNodes(pidDir), settings, pidDir, recoveryWait)
    }

    private companion object {
        const val DEFAULT_RECOVERY_WAIT_SECONDS = 300
    }
}

