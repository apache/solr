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

package org.apache.solr.cli.start

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.ProgramResult
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemPathSeparator
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.auth.writeOwnerOnly
import org.apache.solr.cli.domain.SolrMode
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.instance.InstanceContext
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.services.UserLimitsChecker.checkUserLimits
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.tls.certificateExpiryWarnings

/** One Solr node to start: its resolved settings and directories, and the extra arguments. */
internal class NodeStart(
    val settings: Settings,
    val context: InstanceContext,
    val mode: SolrMode,
    val jvmArguments: List<String> = emptyList(),
    val jettyArguments: List<String> = emptyList(),
    val foreground: Boolean = false,
    val checkUserLimits: Boolean = true,
)

/**
 * Starts Solr nodes of the local installation: the checks, the command line from
 * [JvmArgsBuilder], the launch and the wait until the node answers. Messages go to [command].
 * The node gets the environment of the CLI, [cliEnv], plus what the command line needs.
 */
internal class NodeLauncher(
    private val command: BaseCliktCommand<*>,
    private val platform: PlatformServices,
    private val cliEnv: Map<String, String>,
    private val verbose: Boolean = false,
) {

    /** Refuses to go on as root or administrator, unless [force]. */
    fun checkPrivileges(force: Boolean) {
        if (!force && platform.privileges.isElevated()) {
            throw CliktError(
                "Starting Solr as the root user is a security risk and not considered best practice. " +
                    "To override this check, start with --force.",
            )
        }
    }

    /**
     * Makes the directories of [context] absolute. A Solr home inside the `example` directory of
     * the installation logs to `<solr home>/../logs` with the server's log4j2.xml, as `bin/solr`
     * did; the overrides for that are returned with the context.
     */
    fun resolve(context: InstanceContext): Pair<InstanceContext, Map<String, String>> {
        val absolute = context.absolute()
        val installDir = absolute.installDir ?: return absolute to emptyMap()
        val solrHome = absolute.solrHome ?: return absolute to emptyMap()
        val exampleDir = Path(installDir, "example").toString() + SystemPathSeparator
        if (!(solrHome.toString() + SystemPathSeparator).startsWith(exampleDir)) return absolute to emptyMap()
        val logsDir = Path(platform.absolutePath(Path(solrHome, "..", "logs").toString()))
        val log4j = Path(requireNotNull(absolute.serverDir), "resources", "log4j2.xml").toString()
        return absolute.copy(logsDir = logsDir) to mapOf(
            SettingKeys.LOGS_DIR.key to logsDir.toString(),
            SettingKeys.LOG4J_PROPS.key to log4j,
        )
    }

    /** Starts the node; returns its PID, or `null` after a foreground run ended. */
    suspend fun start(node: NodeStart): Long? {
        val settings = node.settings
        val context = node.context
        if (context.installDir == null) {
            throw CliktError("No Solr installation found. Point --install-dir or SOLR_INSTALL_DIR to a Solr distribution.")
        }
        val java = javaExecutable(settings)
        val javaMajor = checkJava(java)
        if (node.checkUserLimits && settings[SettingKeys.ULIMIT_CHECKS_ENABLED]) {
            command.checkUserLimits(recommendedLimits(settings))
        }
        certificateExpiryWarnings(settings, platform).forEach { command.warn(message = it) }

        val serverDir = requireNotNull(context.serverDir) { "unreachable" }
        val logsDir = requireNotNull(context.logsDir)
        checkDirectories(context, settings, node.mode)
        prepareDirectory(logsDir, "Logs")
        settings.getOrNull(SettingKeys.HEAP_DUMP_DIR)?.let { prepareDirectory(Path(platform.absolutePath(it)), "Heap dump") }
        checkPortFree(context.port)

        val plan = try {
            JvmArgsBuilder(settings, context, node.mode, JavaEnvironment(javaMajor, platform.tempDir)).build(
                extraJvmOpts = node.jvmArguments,
            )
        } catch (e: IllegalArgumentException) {
            throw CliktError(e.message ?: "Invalid configuration")
        }
        plan.files.forEach { (path, text) -> writeOwnerOnly(path, text) }

        val commandLine = buildList {
            add(java)
            addAll(plan.javaArgs)
            if (!node.foreground) add("-Dsolr.log.muteconsole")
            add("-jar")
            add("start.jar")
            addAll(plan.jettyArgs)
            addAll(node.jettyArguments)
        }
        command.debug(verbose) { "Starting Solr with: " + commandLine.joinToString(" ") { redacted(it) } }

        val port = context.port
        if (node.foreground) {
            val spec = LaunchSpec(commandLine, serverDir.toString(), cliEnv + plan.env, logFile = null, detached = false)
            val exitCode = platform.processes.runForeground(spec)
            if (exitCode != 0) throw ProgramResult(exitCode)
            return null
        }

        val logFile = Path(logsDir, "solr-$port-console.log").toString()
        val pid = platform.processes.launch(LaunchSpec(commandLine, serverDir.toString(), cliEnv + plan.env, logFile))
        val pidDir = requireNotNull(context.pidDir)
        SystemFileSystem.createDirectories(pidDir)
        PidFiles(pidDir).write(port, pid, platform.processes.info(pid)?.startTimeMillis)
        awaitStarted(settings, context, pid, logFile)
        return pid
    }

    private fun javaExecutable(settings: Settings): String = javaExecutable(settings, cliEnv, platform)

    private suspend fun checkJava(java: String): Int {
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

    private fun checkDirectories(context: InstanceContext, settings: Settings, mode: SolrMode) {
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

    private suspend fun checkPortFree(port: Int) {
        val pid = platform.processes.findJavaProcesses(SolrArguments.portArgument(port)).firstOrNull()
        if (pid != null) {
            throw CliktError(
                "Port $port is already being used by another Solr process (pid: $pid). Choose a different port with -p.",
            )
        }
        // some platforms do not show the arguments of processes
        if (platform.isPortInUse(port)) {
            throw CliktError("Port $port is already being used by another process. Choose a different port with -p.")
        }
    }

    private suspend fun awaitStarted(settings: Settings, context: InstanceContext, pid: Long, logFile: String) {
        val wait = settings[SettingKeys.START_WAIT_SECONDS]
        val port = context.port
        command.info("Waiting up to $wait seconds to see Solr running on port $port ...")
        val ready = SolrHttpClient(platform.httpEngine(settings), settings).use { client ->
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
        command.success("Started Solr server on port $port (pid $pid). Happy searching!")
    }

    private fun InstanceContext.absolute(): InstanceContext {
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

    /** Hides the value of arguments that carry secrets, so that they never end up in output. */
    private fun redacted(argument: String): String =
        if (SECRET_ARGUMENT.containsMatchIn(argument)) argument.substringBefore('=') + "=***" else argument

    internal companion object {
        /** The oldest Java of the nodes; the launcher's `Launcher.MIN_JAVA_VERSION` for the CLI is the same. */
        const val MIN_JAVA_VERSION = 21
        private val RESERVED_DIRECTORIES = setOf("contexts", "etc", "lib", "modules", "resources", "scripts", "solr", "solr-webapp")
        private val SECRET_ARGUMENT = Regex("(?i)(pass(word)?|secret|credentials?|token)[^=]*=")
    }
}

/** The java a node runs on: that of `solr.java.home`, else of `JAVA_HOME`, else the one on the `PATH`. */
internal fun javaExecutable(settings: Settings, env: Map<String, String>, platform: PlatformServices): String {
    val home = settings.getOrNull(SettingKeys.JAVA_HOME) ?: env["JAVA_HOME"]?.takeIf { it.isNotEmpty() }
    if (home != null) return Path(home, "bin", "java").toString()
    return platform.executables.find("java") ?: "java"
}
