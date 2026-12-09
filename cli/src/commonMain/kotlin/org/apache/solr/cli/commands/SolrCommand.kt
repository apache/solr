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

import org.apache.solr.cli.EchoUtils.warn
import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.PrintHelpMessage
import com.github.ajalt.clikt.core.PrintMessage
import com.github.ajalt.clikt.parameters.options.eagerOption
import com.github.ajalt.clikt.parameters.options.help
import io.github.oshai.kotlinlogging.KLogger
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.io.files.Path
import org.apache.solr.cli.commands.config.ConfigCommand
import org.apache.solr.cli.instance.InstanceResolver
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settingOption

class SolrCommand: SuspendingCliktCommand(name = "solr") {

    val log: KLogger = KotlinLogging.logger {}

    override val invokeWithoutSubcommand = true

    private val config by settingOption("--config", key = SettingKeys.CONFIG, metavar = "file")
        .help("YAML file with settings; flags and environment variables take precedence.")

    private val profile by settingOption("--profile", key = SettingKeys.PROFILE, metavar = "name")
        .help("Profile of the config file to use, such as the connection and credentials of one cluster.")

    init {
        eagerOption("--version", help = "Print the version of the Solr installation and exit.") {
            val installDir = InstanceResolver(settings(), platform().defaultInstallDir?.let(::Path)).local().installDir
            throw PrintMessage(clientVersionLine(installDir))
        }
    }

    override suspend fun run() {
        // Subcommand options are parsed after this, so they see the config file.
        cliSettings().configPath = config
        // the config file itself may name the profile
        cliSettings().profile = profile ?: settings().getOrNull(SettingKeys.PROFILE)
        // the config group decides, as config show and check report them themselves
        if (currentContext.invokedSubcommand !is ConfigCommand) warnAboutIgnoredConfigKeys()
        if (currentContext.invokedSubcommand == null) {
            throw PrintHelpMessage(currentContext, error = true, statusCode = INCOMPLETE_COMMAND)
        }
    }

    override fun helpEpilog(context: Context): String {
        return "For more help on how to use Solr, head to https://solr.apache.org/"
    }
}

/** Warns about every key of the config file that neither the CLI nor the nodes read. */
internal fun SuspendingCliktCommand.warnAboutIgnoredConfigKeys() {
    val config = cliSettings().configPath
    cliSettings().ignoredConfigKeys().forEach {
        warn("Ignoring '$it' of the config file $config: it is no setting, and only keys starting with 'solr.' reach the node.")
    }
}
