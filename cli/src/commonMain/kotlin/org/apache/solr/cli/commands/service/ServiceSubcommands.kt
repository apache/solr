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
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.options.check
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.service.ServiceHost
import org.apache.solr.cli.service.SystemdUnit
import org.apache.solr.cli.service.isSafeServiceName
import org.apache.solr.cli.service.isSafeUnitPath
import org.apache.solr.cli.service.isSafeUserName
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.YamlSource
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settings

private const val DIR_PUBLIC = "rwxr-xr-x"
private const val FILE_PUBLIC = "rw-r--r--"
private const val DIR_GROUP = "rwxr-x---"
private const val FILE_GROUP = "rw-r-----"
private const val SAFE_PATH = "must be an absolute path of letters, digits and . _ / @ + -"

/** A `service` subcommand, which works on the systemd unit `/etc/systemd/system/<service-name>.service`. */
internal abstract class ServiceSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val serviceName by option("--service-name", metavar = "name")
        .help("Name of the service; solr by default.")
        .default("solr")
        .check("must be letters, digits, '.', '_' or '-', and start with a letter, digit or '_'") { isSafeServiceName(it) }

    protected val unitFile get() = "/etc/systemd/system/$serviceName.service"

    protected val configFile get() = "/etc/default/$serviceName.yaml"

    /** The host, once the command was found to run as root. */
    protected fun rootHost(): ServiceHost {
        val services = platform()
        if (!services.privileges.isElevated()) throw CliktError("This command must be run as root.")
        return services.serviceHost ?: throw CliktError("This host has no systemd.")
    }
}

/** Port of `install_solr_service.sh`. */
internal class InstallCommand : ServiceSubcommand(name = "install") {

    override fun help(context: Context) =
        "Install Solr from a distribution archive as a systemd service: extract it, create the user, write the unit and " +
            "the config file /etc/default/<service-name>.yaml, then enable and start the service."

    private val archive by argument("archive").help("The Solr distribution archive, such as solr-10.0.0.tgz.")

    private val varDir by option("--var-dir", metavar = "dir")
        .help("Directory for live / writable Solr files, such as logs, pid files, and index data; /var/<service-name> by default.")

    private val extractDir by option("--extract-dir", metavar = "dir")
        .help("Directory to extract the archive into; it must exist. /opt by default.")
        .default("/opt")

    private val port by option("-p", "--port").help("Port Solr should bind to; 8983 by default.").int().restrictTo(1..65535).default(8983)

    private val user by option("--user", metavar = "name")
        .help("User to own the Solr files and run Solr as, created if it does not exist; solr by default.")
        .default("solr")
        .check("must be a lower-case user name") { isSafeUserName(it) }

    private val upgrade by option("--upgrade").help("Upgrade Solr: replace the unit and the symlink of an earlier installation.").flag()

    private val noStart by option("--no-start").help("Do not start the service after installing it, and do not require Java.").flag()

    override suspend fun run() {
        val host = rootHost()
        val varDir = varDir ?: "/var/$serviceName"
        listOf("--var-dir" to varDir, "--extract-dir" to extractDir).forEach { (name, path) ->
            if (!isSafeUnitPath(path)) throw CliktError("$name $path $SAFE_PATH.")
        }
        if (!host.exists(archive)) throw CliktError("Specified Solr installation archive $archive not found!")
        val archiveName = archive.substringAfterLast('/')
        if (!archiveName.endsWith(".tgz")) throw CliktError("Solr installation archive $archive is invalid, expected a .tgz file!")
        val installDir = "$extractDir/${archiveName.removeSuffix(".tgz")}"
        if (!isSafeUnitPath(installDir)) throw CliktError("The archive name $archiveName $SAFE_PATH.")
        if (!host.isDirectory(extractDir)) {
            throw CliktError("Installation directory $extractDir not found! Please create it before running this command.")
        }
        if (!noStart && !javaAvailable(host)) throw CliktError("Solr requires java, please install or set JAVA_HOME properly")
        if (host.exists("/etc/init.d/$serviceName")) echo("WARNING: Found pre-existing /etc/init.d/$serviceName, please remove!")
        if (host.exists(unitFile)) {
            if (!upgrade) {
                throw CliktError(
                    "$unitFile already exists! Perhaps Solr is already setup as a service on this host? To upgrade Solr use the --upgrade option.",
                )
            }
            echo("\nStopping Solr instance if exists ...\n")
            host.systemctl("stop", "$serviceName.service")
        }

        if (!host.userExists(user)) {
            echo("Creating new user: $user")
            host.createSystemUser(user, varDir)
        }
        extract(host, installDir)
        val link = "$extractDir/$serviceName"
        linkInstallation(host, link, installDir)

        echo("\nInstalling $unitFile ...\n")
        host.write(unitFile, SystemdUnit(user = user, installLink = link, configFile = configFile).render())
        host.chmod(unitFile, DIR_PUBLIC, FILE_PUBLIC)
        host.chown(unitFile, "root", null, recursive = false)
        host.systemctl("daemon-reload")

        writeConfig(host, varDir)
        host.createDirectories("$varDir/data")
        host.createDirectories("$varDir/logs")
        val log4j = "$varDir/log4j2.xml"
        if (host.exists(log4j)) echo("\n$log4j already exists. Skipping install ...\n") else host.copy("$installDir/server/resources/log4j2.xml", log4j)
        host.chown(varDir, user, null, recursive = true)
        host.chmod(varDir, DIR_GROUP, FILE_GROUP)

        host.systemctl("enable", "$serviceName.service")
        echo("Service $serviceName installed.")
        echo("Customize Solr startup configuration in $configFile")
        if (noStart) {
            echo("Not starting Solr service (option --no-start given). Start manually with 'systemctl start $serviceName'")
        } else {
            host.systemctl("start", "$serviceName.service")
        }
    }

    private fun javaAvailable(host: ServiceHost): Boolean {
        val home = settings().getOrNull(SettingKeys.JAVA_HOME) ?: cliSettings().env["JAVA_HOME"]?.takeIf { it.isNotEmpty() }
        return if (home != null) host.exists("$home/bin/java") else platform().executables.find("java") != null
    }

    private fun extract(host: ServiceHost, installDir: String) {
        if (host.isDirectory(installDir)) {
            echo("\nWARNING: $installDir already exists! Skipping extract ...\n")
            return
        }
        echo("\nExtracting $archive to $extractDir\n")
        host.extractTarGz(archive, extractDir)
        if (!host.isDirectory(installDir)) {
            throw CliktError("Expected directory $installDir not found after extracting $archive ... command fails.")
        }
        host.chown(installDir, "root", null, recursive = true)
        host.chmod(installDir, DIR_PUBLIC, FILE_PUBLIC)
        host.chmod("$installDir/bin", DIR_PUBLIC, DIR_PUBLIC)
    }

    private fun linkInstallation(host: ServiceHost, link: String, installDir: String) {
        if (host.isSymlink(link)) {
            echo("\nRemoving old symlink $link ...\n")
            host.delete(link)
        }
        if (host.exists(link)) {
            echo("\nWARNING: $link is not symlink! Skipping symlink update ...\n")
        } else {
            echo("\nInstalling symlink $link -> $installDir ...\n")
            host.createSymlink(link, installDir)
        }
    }

    private fun writeConfig(host: ServiceHost, varDir: String) {
        if (!host.isDirectory("/etc/default")) {
            host.createDirectories("/etc/default")
            host.chown("/etc/default", "root", null, recursive = false)
            host.chmod("/etc/default", DIR_PUBLIC, FILE_PUBLIC)
        }
        if (host.exists(configFile)) {
            echo("\n$configFile already exists. Skipping install ...\n")
        } else {
            echo("\nInstalling $configFile ...\n")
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
        host.chown(configFile, "root", user, recursive = false)
        host.chmod(configFile, DIR_GROUP, FILE_GROUP)
    }
}

/** Removes what `service install` set up for systemd; the installation, its data and its config file stay. */
internal class UninstallCommand : ServiceSubcommand(name = "uninstall") {

    override fun help(context: Context) =
        "Stop and disable the service, and remove its unit and the symlink to the installation. " +
            "The installation, the config file and the data stay."

    override suspend fun run() {
        val host = rootHost()
        if (!host.exists(unitFile)) throw CliktError("$unitFile not found! Is Solr set up as the service $serviceName on this host?")
        val link = Regex("""^ExecStart=(\S+)/bin/solr start$""", RegexOption.MULTILINE).find(host.read(unitFile))?.groupValues?.get(1)
        host.systemctl("stop", "$serviceName.service")
        host.systemctl("disable", "$serviceName.service")
        host.delete(unitFile)
        host.systemctl("daemon-reload")
        if (link != null && host.isSymlink(link)) host.delete(link)
        echo("Service $serviceName uninstalled.")
        val home = if (host.exists(configFile)) YamlSource(host.read(configFile)).get(SettingKeys.HOME.key) else null
        echo(
            "Kept the installation, $configFile" + (home?.let { " and the data in $it" } ?: "") +
                "; remove them by hand when they are no longer needed.",
        )
    }
}
