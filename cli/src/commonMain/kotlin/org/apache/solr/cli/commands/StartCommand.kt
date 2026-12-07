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
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import kotlinx.io.files.Path
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.start.NodeLauncher
import org.apache.solr.cli.start.NodeStart
import org.apache.solr.cli.start.StartOptions

/** Starts a Solr node of the local installation, in the background unless asked otherwise. */
internal class StartCommand : SuspendingCliktCommand(name = "start") {

    override fun help(context: Context) = "Start a Solr node, or one of the examples."

    override val invokeWithoutSubcommand = true

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val options by StartOptions()

    override suspend fun run() {
        // `start example` starts its own Solr nodes
        if (currentContext.invokedSubcommand != null) return

        val launcher = NodeLauncher(this, platform(), cliSettings().env, options.verbose)
        launcher.checkPrivileges(options.force)
        val (context, layout) = launcher.resolve(instance.context(options.overrides()))
        launcher.start(
            NodeStart(
                settings = instance.effectiveSettings(layout + options.overrides()),
                context = context,
                mode = options.mode,
                jvmArguments = options.jvmArguments(),
                jettyArguments = options.jettyArguments(),
                foreground = options.foreground,
            ),
        )
    }
}
