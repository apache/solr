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
import com.github.ajalt.clikt.core.ProgramResult
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.multiple
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.switch
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceContext
import org.apache.solr.cli.instance.InstanceOptions
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.UserLimitsChecker.checkUserLimits
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.settings.cliSettings
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.start.JavaEnvironment
import org.apache.solr.cli.start.JvmArgsBuilder
import org.apache.solr.cli.start.SolrXmlReader
import org.apache.solr.cli.start.waitUntilReady

/** Starts a Solr node of the local installation, in the background unless asked otherwise. */
internal class StartCommand : SuspendingCliktCommand(name = "start") {

    override val invokeWithoutSubcommand = true

    private val instance by InstanceOptions(
        settings = { settings() },
        defaultInstallDir = { platform().defaultInstallDir?.let(::Path) },
    )

    private val port by settingOption("-p", "--port", key = SettingKeys.PORT, metavar = "port")
        .int()
        .restrictTo(0, MAX_PORT)
        .help("Specify the port to start the Solr HTTP listener on.")

    private val host by settingOption("--host", key = SettingKeys.ADVERTISE_HOST, metavar = "host")
        .help("Specify the hostname for this Solr instance.")

    private val zkHost by settingOption("-z", "--zk-host", key = SettingKeys.ZK_HOST, metavar = "url")
        .help("ZooKeeper connection string; ignored in user-managed mode. Without it, an embedded ZooKeeper starts.")

    private val memory by settingOption("-m", "--memory", key = SettingKeys.HEAP, metavar = "size")
        .help("Sets the min (-Xms) and max (-Xmx) heap size for the JVM, such as: -m 4g. Defaults to 512m.")

    private val mode by option()
        .switch("--cloud" to SolrMode.Cloud, "--user-managed" to SolrMode.UserManaged)
        .default(SolrMode.Cloud)
        .help("Start Solr in SolrCloud mode (default) or in user-managed (standalone) mode.")

    private val jvmOptions by option("--jvm-opts", metavar = "opts")
        .multiple()
        .help("Additional parameters for the JVM, quoted, such as: --jvm-opts \"-Dfoo=bar -Xss512k\".")

    private val jettyConfig by option("-j", "--jetty-config", metavar = "opts")
        .help("Additional parameters for Jetty, quoted.")

    private val foreground by option("-f", "--foreground")
        .flag()
        .help("Start Solr in the foreground; default starts it in the background and writes its output to solr-<port>-console.log.")

    private val startWait by settingOption("--wait", key = SettingKeys.START_WAIT_SECONDS, metavar = "seconds")
        .int()
        .help("Seconds to wait for Solr to answer after it was started.")

    private val force by option("--force")
        .flag()
        .help("Start Solr even if it is run as root.")

    private val verbose by option("--verbose")
        .flag()
        .help("Print what is being done.")

    private val quiet by option("-q", "--quiet")
        .flag()
        .help("Set the default log level of Solr to WARN instead of INFO.")

    override suspend fun run() {
        // `start example` starts its own Solr nodes
        if (currentContext.invokedSubcommand != null) return

        val platform = platform()
        if (!force && platform.privileges.isElevated()) {
            throw CliktError(
                "Starting Solr as the root user is a security risk and not considered best practice. " +
                    "To override this check, start with --force.",
            )
        }

        val settings = effectiveSettings()
        val context = instance.context(overrides()).absolute(platform)
        if (context.installDir == null) {
            throw CliktError("No Solr installation found. Point --install-dir or SOLR_INSTALL_DIR to a Solr distribution.")
        }
        val java = javaExecutable(settings, platform)
        val javaMajor = checkJava(platform, java)
        if (settings[SettingKeys.ULIMIT_CHECKS_ENABLED]) checkUserLimits(recommendedLimits(settings))

        val serverDir = requireNotNull(context.serverDir) { "unreachable" }
        val logsDir = requireNotNull(context.logsDir)
        checkDirectories(context, settings)
        prepareDirectory(logsDir, "Logs")
        settings.getOrNull(SettingKeys.HEAP_DUMP_DIR)?.let { prepareDirectory(Path(platform.absolutePath(it)), "Heap dump") }
        checkPortFree(platform, context.port)

        val plan = try {
            JvmArgsBuilder(settings, context, mode, JavaEnvironment(javaMajor, platform.tempDir)).build(
                extraJvmOpts = jvmOptions.flatMap(::words),
            )
        } catch (e: IllegalArgumentException) {
            throw CliktError(e.message ?: "Invalid configuration")
        }

        val command = buildList {
            add(java)
            addAll(plan.javaArgs)
            if (!foreground) add("-Dsolr.log.muteconsole")
            add("-jar")
            add("start.jar")
            addAll(plan.jettyArgs)
            jettyConfig?.let { addAll(words(it)) }
        }
        debug(verbose) { "Starting Solr with: " + command.joinToString(" ") { redacted(it) } }

        val port = context.port
        if (foreground) {
            val spec = LaunchSpec(command, serverDir.toString(), plan.env, logFile = null, detached = false)
            val exitCode = platform.processes.runForeground(spec)
            if (exitCode != 0) throw ProgramResult(exitCode)
            return
        }

        val logFile = Path(logsDir, "solr-$port-console.log").toString()
        val pid = platform.processes.launch(LaunchSpec(command, serverDir.toString(), plan.env, logFile))
        val pidDir = requireNotNull(context.pidDir)
        SystemFileSystem.createDirectories(pidDir)
        PidFiles(pidDir).write(port, pid, platform.processes.info(pid)?.startTimeMillis)
        awaitStarted(platform, settings, context, pid, logFile)
    }

    /** The settings with the flags of this command applied. */
    private fun effectiveSettings(): Settings = instance.effectiveSettings(overrides())

    private fun overrides(): Map<String, String> = buildMap {
        port?.let { put(SettingKeys.PORT.key, it.toString()) }
        host?.let { put(SettingKeys.ADVERTISE_HOST.key, it) }
        zkHost?.let { put(SettingKeys.ZK_HOST.key, it) }
        memory?.let { put(SettingKeys.HEAP.key, it) }
        startWait?.let { put(SettingKeys.START_WAIT_SECONDS.key, it.toString()) }
        if (quiet) put(SettingKeys.LOG_LEVEL.key, "WARN")
    }

    private fun javaExecutable(settings: Settings, platform: PlatformServices): String {
        val home = settings.getOrNull(SettingKeys.JAVA_HOME) ?: cliSettings().env["JAVA_HOME"]?.takeIf { it.isNotEmpty() }
        if (home != null) return Path(home, "bin", "java").toString()
        return platform.executables.find("java") ?: "java"
    }

    private suspend fun checkJava(platform: PlatformServices, java: String): Int {
        val major = platform.javaMajorVersion(java) ?: throw CliktError(
            "Could not run the java executable \"$java\". Make sure SOLR_JAVA_HOME or JAVA_HOME points to a " +
                "Java installation, or that java is on the PATH.",
        )
        if (major < MIN_JAVA_VERSION) {
            throw CliktError("Solr needs Java $MIN_JAVA_VERSION or newer, but \"$java\" is Java $major.")
        }
        return major
    }

    private fun recommendedLimits(settings: Settings) = UserLimits(
        openFiles = settings[SettingKeys.ULIMIT_RECOMMENDED_OPEN_FILES],
        maxProcesses = settings[SettingKeys.ULIMIT_RECOMMENDED_MAX_PROCESSES],
        virtualMemory = settings[SettingKeys.ULIMIT_RECOMMENDED_VIRTUAL_MEMORY],
        maxMemory = settings[SettingKeys.ULIMIT_RECOMMENDED_MAX_MEMORY],
    )

    private fun checkDirectories(context: InstanceContext, settings: Settings) {
        val serverDir = requireNotNull(context.serverDir) { "unreachable" }
        if (!SystemFileSystem.exists(serverDir)) throw CliktError("Solr server directory $serverDir not found!")
        if (!SystemFileSystem.exists(Path(serverDir, "start.jar"))) {
            throw CliktError("start.jar not found in $serverDir. Check --server-dir.")
        }
        val solrHome = requireNotNull(context.solrHome)
        if (!SystemFileSystem.exists(solrHome)) throw CliktError("Solr home directory $solrHome not found!")
        context.dataHome?.let {
            if (!SystemFileSystem.exists(it)) throw CliktError("Solr data home directory $it not found!")
        }
        if (mode.isUserManaged && settings[SettingKeys.SOLR_XML_REQUIRED_ENABLED] && !SolrXmlReader.read(solrHome).present) {
            throw CliktError("Solr home directory $solrHome must contain a solr.xml file!")
        }
    }

    private fun prepareDirectory(directory: Path, description: String) {
        if (directory.name in RESERVED_DIRECTORIES) {
            throw CliktError("$description directory $directory is invalid, the name is reserved for the system.")
        }
        try {
            SystemFileSystem.createDirectories(directory)
        } catch (e: Exception) {
            throw CliktError("$description directory $directory could not be created: ${e.message}")
        }
    }

    private suspend fun checkPortFree(platform: PlatformServices, port: Int) {
        val pid = platform.processes.findJavaProcesses(SolrArguments.portArgument(port)).firstOrNull() ?: return
        throw CliktError(
            "Port $port is already being used by another Solr process (pid: $pid). Choose a different port with -p.",
        )
    }

    private suspend fun awaitStarted(
        platform: PlatformServices,
        settings: Settings,
        context: InstanceContext,
        pid: Long,
        logFile: String,
    ) {
        val wait = settings[SettingKeys.START_WAIT_SECONDS]
        val port = context.port
        info("Waiting up to $wait seconds to see Solr running on port $port ...")
        val ready = SolrHttpClient(platform.httpEngine(), settings).use { client ->
            waitUntilReady(
                client = client,
                baseUrl = "${context.scheme.name}://127.0.0.1:$port/solr",
                timeoutSeconds = wait,
                stillRunning = { platform.processes.isRunning(pid) },
            )
        }
        if (!ready) {
            val reason = if (platform.processes.isRunning(pid)) "did not come online in time" else "stopped right after it was started"
            throw CliktError("Solr on port $port $reason. See $logFile for details.")
        }
        success("Started Solr server on port $port (pid $pid). Happy searching!")
    }

    private fun InstanceContext.absolute(platform: PlatformServices): InstanceContext {
        fun Path?.abs() = this?.let { Path(platform.absolutePath(it.toString())) }
        return copy(
            installDir = installDir.abs(),
            serverDir = serverDir.abs(),
            solrHome = solrHome.abs(),
            dataHome = dataHome.abs(),
            logsDir = logsDir.abs(),
            pidDir = pidDir.abs(),
        )
    }

    private fun words(text: String): List<String> = text.split(Regex("""\s+""")).filter { it.isNotEmpty() }

    /** Hides the value of arguments that carry secrets, so that they never end up in output. */
    private fun redacted(argument: String): String =
        if (SECRET_ARGUMENT.containsMatchIn(argument)) argument.substringBefore('=') + "=***" else argument

    private companion object {
        const val MAX_PORT = 65_535
        const val MIN_JAVA_VERSION = 21
        val RESERVED_DIRECTORIES = setOf("contexts", "etc", "lib", "modules", "resources", "scripts", "solr", "solr-webapp")
        val SECRET_ARGUMENT = Regex("(?i)(pass(word)?|secret|credentials?|token)[^=]*=")
    }
}
