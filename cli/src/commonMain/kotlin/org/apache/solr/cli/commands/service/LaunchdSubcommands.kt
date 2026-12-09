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

package org.apache.solr.cli.commands.service

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.options.check
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.service.LaunchAgent
import org.apache.solr.cli.service.LaunchdHost
import org.apache.solr.cli.service.isSafeAgentPath
import org.apache.solr.cli.service.isSafeServiceName
import org.apache.solr.cli.service.launchAgentInstallDir
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.YamlSource
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settings

/** A `service` subcommand on macOS, which works on the launchd agent `org.apache.solr.<service-name>` of the current user. */
internal abstract class LaunchdSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val serviceName by option("--service-name", metavar = "name")
        .help("Name of the service; solr by default.")
        .default("solr")
        .check("must be letters, digits, '.', '_' or '-', and start with a letter, digit or '_'") { isSafeServiceName(it) }

    protected val label get() = "org.apache.solr.$serviceName"

    protected fun plistOf(host: LaunchdHost) = "${host.homeDir}/Library/LaunchAgents/$label.plist"

    /** The host, once the command was found not to run as root: an agent belongs to a user. */
    protected fun userHost(): LaunchdHost {
        val services = platform()
        if (services.privileges.isElevated()) throw CliktError("Run this command as the user Solr should run as, not as root.")
        return services.launchdHost ?: throw CliktError("This host has no launchd.")
    }
}

/** Sets up a launchd agent that runs an unpacked Solr for the current user, from login on. */
internal class LaunchdInstallCommand : LaunchdSubcommand(name = "install") {

    override fun help(context: Context) =
        "Run Solr as a launchd agent of the current user: started at login and again if it fails. Writes the agent " +
            "~/Library/LaunchAgents/org.apache.solr.<service-name>.plist and the config file solr.yaml in --var-dir, then starts it."

    private val installDir by option("--install-dir", metavar = "dir")
        .help("The unpacked Solr installation to run; the one of this bin/solr by default.")

    private val varDir by option("--var-dir", metavar = "dir")
        .help("Directory for the config file, logs, PID files and index data; ~/Library/Solr/<service-name> by default.")

    private val port by option("-p", "--port").help("Port Solr should bind to; 8983 by default.").int().restrictTo(1..65535).default(8983)

    private val upgrade by option("--upgrade").help("Replace the agent of an earlier installation, such as to run a newer Solr.").flag()

    private val noStart by option("--no-start").help("Do not start the agent now; it starts at the next login.").flag()

    override suspend fun run() {
        val host = userHost()
        val platform = platform()
        val install = (installDir ?: settings().getOrNull(SettingKeys.INSTALL_DIR) ?: platform.defaultInstallDir)
            ?.let { platform.absolutePath(it).trimEnd('/') }
            ?: throw CliktError("Cannot tell which Solr installation to run; give it with --install-dir.")
        val varDir = (varDir?.let(platform::absolutePath) ?: "${host.homeDir}/Library/Solr/$serviceName").trimEnd('/')
        listOf("--install-dir" to install, "--var-dir" to varDir).forEach { (name, path) ->
            if (!isSafeAgentPath(path)) throw CliktError("$name $path must be an absolute path without spaces, quotes, '%' or '\\'.")
        }
        if (!host.exists("$install/bin/solr") || !host.exists("$install/server/start.jar")) {
            throw CliktError("$install is not an unpacked Solr installation.")
        }
        val plist = plistOf(host)
        if (host.exists(plist)) {
            if (!upgrade) throw CliktError("$plist already exists. To run another installation with it, use --upgrade.")
            host.launchctl("bootout", "gui/${host.uid}/$label")
        }

        val configFile = "$varDir/solr.yaml"
        host.createDirectories("$varDir/data")
        host.createDirectories("$varDir/logs")
        if (host.exists(configFile)) {
            echo("$configFile already exists, keeping it.")
        } else {
            host.write(
                configFile,
                """
                # Settings of the Solr service $serviceName, written by 'solr service install'
                ${SettingKeys.PID_DIR.key}: "$varDir"
                ${SettingKeys.HOME.key}: "$varDir/data"
                ${SettingKeys.LOG4J_PROPS.key}: "$varDir/log4j2.xml"
                ${SettingKeys.LOGS_DIR.key}: "$varDir/logs"
                ${SettingKeys.PORT.key}: $port

                """.trimIndent(),
            )
        }
        val log4j = "$varDir/log4j2.xml"
        if (!host.exists(log4j)) host.copy("$install/server/resources/log4j2.xml", log4j)
        if (!host.exists("$varDir/data/solr.xml")) host.copy("$install/server/solr/solr.xml", "$varDir/data/solr.xml")

        host.createDirectories("${host.homeDir}/Library/LaunchAgents")
        host.write(
            plist,
            LaunchAgent(
                label = label,
                installDir = install,
                configFile = configFile,
                workDir = varDir,
                logFile = "$varDir/logs/launchd.log",
                environment = agentEnvironment(),
            ).render(),
        )
        echo("Service $serviceName installed as the launchd agent $plist.")
        echo("Customize Solr startup configuration in $configFile")
        if (noStart) {
            echo("Not starting it now (option --no-start given); it starts at the next login, or with: launchctl bootstrap gui/${host.uid} $plist")
        } else {
            val (started, output) = host.launchctl("bootstrap", "gui/${host.uid}", plist)
            if (!started) throw CliktError("launchctl could not start $label: $output")
            echo("Started Solr; it listens on port $port once it is up. Its output goes to $varDir/logs.")
        }
    }

    /** launchd starts agents with a bare environment; Java has to be found without the user's shell. */
    private fun agentEnvironment(): Map<String, String> = buildMap {
        put("PATH", "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin")
        (settings().getOrNull(SettingKeys.JAVA_HOME) ?: cliSettings().env["JAVA_HOME"]?.takeIf { it.isNotEmpty() })
            ?.let { put("JAVA_HOME", it) }
    }
}

/** Removes the launchd agent that `service install` set up; the installation and the data stay. */
internal class LaunchdUninstallCommand : LaunchdSubcommand(name = "uninstall") {

    override fun help(context: Context) = "Stop the launchd agent and remove it. The installation, the config file and the data stay."

    override suspend fun run() {
        val host = userHost()
        val plist = plistOf(host)
        if (!host.exists(plist)) throw CliktError("$plist not found! Is Solr set up as the service $serviceName for this user?")
        val text = host.read(plist)
        host.launchctl("bootout", "gui/${host.uid}/$label")
        host.delete(plist)
        echo("Service $serviceName uninstalled.")
        val config = Regex("""<key>SOLR_CONFIG</key><string>([^<]+)</string>""").find(text)?.groupValues?.get(1)
        val home = config?.takeIf(host::exists)?.let { YamlSource(host.read(it)).get(SettingKeys.HOME.key) }
        echo(
            "Kept the installation ${launchAgentInstallDir(text) ?: ""}" + (config?.let { ", $it" } ?: "") +
                (home?.let { " and the data in $it" } ?: "") + "; remove them by hand when they are no longer needed.",
        )
    }
}
