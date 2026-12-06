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

package org.apache.solr.cli.platform

import com.sun.security.auth.module.UnixSystem
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.cio.CIO
import java.io.File
import java.lang.ProcessBuilder.Redirect
import java.nio.file.Path
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.apache.solr.cli.domain.UserLimits

actual fun platformServices(): PlatformServices = JvmPlatformServices

object JvmPlatformServices : PlatformServices {
    override val processes: ProcessManager = JvmProcessManager()
    override val limits: UserLimitsReader = JvmUserLimits()
    override val privileges: Privileges = JvmPrivileges()
    override val executables: ExecutableFinder = JvmExecutableFinder()
    override fun httpEngine(): HttpClientEngine = CIO.create()
    override val defaultInstallDir: String? get() =
        System.getProperty("solr.cli.install-dir")?.let { Path.of(it).normalize().toString() }
}

/** [ProcessManager] on top of [ProcessHandle] and [ProcessBuilder]. */
class JvmProcessManager : ProcessManager {

    override suspend fun isRunning(pid: Long): Boolean =
        ProcessHandle.of(pid).map { it.isAlive }.orElse(false)

    override suspend fun info(pid: Long): ProcessInfo? =
        ProcessHandle.of(pid).filter { it.isAlive }.map { it.toInfo() }.orElse(null)

    override suspend fun terminate(pid: Long, force: Boolean): Boolean =
        ProcessHandle.of(pid).map { if (force) it.destroyForcibly() else it.destroy() }.orElse(false)

    override suspend fun findJavaProcesses(vararg arguments: String): List<Long> =
        withContext(Dispatchers.IO) {
            val me = ProcessHandle.current().info().user().orElse(null)
            if (me == null) return@withContext emptyList()
            ProcessHandle.allProcesses()
                .filter { it.isAlive }
                .filter { isOwnedBy(me, it.info().user().orElse(null)) }
                .map { it.toInfo() }
                .filter { it.isJavaProcessWith(*arguments) }
                .map { it.pid }
                .toList()
        }

    override suspend fun launch(spec: LaunchSpec): Long = withContext(Dispatchers.IO) {
        val builder = ProcessBuilder(spec.command).directory(File(spec.workDir))
        builder.environment().putAll(spec.env)
        when {
            spec.logFile != null -> {
                val log = File(spec.logFile)
                log.parentFile?.mkdirs()
                builder.redirectErrorStream(true).redirectOutput(Redirect.appendTo(log))
            }
            spec.detached -> builder.redirectErrorStream(true).redirectOutput(Redirect.DISCARD)
            else -> builder.inheritIO()
        }
        val process = builder.start()
        if (spec.detached) process.outputStream.close()
        process.pid()
    }

    private fun ProcessHandle.toInfo(): ProcessInfo {
        val info = info()
        val arguments = info.arguments().map { it.toList() }.orElse(null)
            ?: info.commandLine().map { line -> line.split(Regex("""\s+""")).filter { it.isNotEmpty() } }.orElse(null)
        return ProcessInfo(
            pid = pid(),
            command = info.command().orElse(null),
            arguments = arguments,
            startTimeMillis = info.startInstant().map { it.toEpochMilli() }.orElse(null),
        )
    }
}

/** Owner checks fail closed: a process whose owner cannot be read is not ours. */
internal fun isOwnedBy(me: String?, owner: String?): Boolean = me != null && owner != null && owner == me

/** Reads limits from `/proc/self/limits`, which only exists on Linux. */
class JvmUserLimits : UserLimitsReader {
    override fun read(): UserLimits? {
        val file = File("/proc/self/limits")
        if (!file.isFile) return null
        return try {
            parseProcLimits(file.readText())
        } catch (_: Exception) {
            null
        }
    }
}

/**
 * Root on Unix. Windows has no counterpart that the JVM can see: the filtered token of an
 * administrator still lists the Administrators group, so group membership says nothing about
 * elevation, and Solr is routinely run by administrators there.
 */
class JvmPrivileges(
    private val windows: Boolean = OperatingSystem.current == OperatingSystem.Windows,
) : Privileges {
    override fun isElevated(): Boolean = !windows && try {
        UnixSystem().uid == 0L
    } catch (_: Exception) {
        false
    } catch (_: LinkageError) {
        false
    }
}

/** Looks through the entries of [path], trying the [pathExt] extensions on Windows. */
class JvmExecutableFinder(
    private val path: String? = System.getenv("PATH"),
    private val pathExt: String? = System.getenv("PATHEXT"),
    private val windows: Boolean = OperatingSystem.current == OperatingSystem.Windows,
) : ExecutableFinder {

    override fun find(name: String): String? {
        require(name.isNotBlank()) { "Command name must not be blank" }
        if (name.contains('/') || name.contains('\\')) {
            val explicit = File(name)
            if (explicit.isFile && explicit.canExecute()) return explicit.path
        }
        val extensions = if (windows) {
            listOf("") + pathExt.orEmpty().split(';').filter { it.isNotBlank() }
        } else {
            listOf("")
        }
        for (dir in path.orEmpty().split(File.pathSeparator).filter { it.isNotBlank() }) {
            for (extension in extensions) {
                val candidate = File(dir, name + extension)
                if (candidate.isFile && candidate.canExecute()) return candidate.path
            }
        }
        return null
    }
}
