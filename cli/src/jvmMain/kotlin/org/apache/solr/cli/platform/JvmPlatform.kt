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

import com.github.ajalt.clikt.core.CliktError
import com.sun.security.auth.module.UnixSystem
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.cio.CIO
import io.ktor.network.tls.addKeyStore
import java.io.File
import java.io.IOException
import java.lang.ProcessBuilder.Redirect
import java.net.InetAddress
import java.net.UnknownHostException
import java.nio.file.Files
import java.nio.file.Path
import java.security.GeneralSecurityException
import java.security.KeyStore
import java.util.concurrent.TimeUnit
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.service.JvmLaunchdHost
import org.apache.solr.cli.service.JvmServiceHost
import org.apache.solr.cli.service.LaunchdHost
import org.apache.solr.cli.service.ServiceHost
import org.apache.solr.cli.settings.SettingKey
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.stream.SolrJStreamEngine
import org.apache.solr.cli.stream.StreamEngine
import org.apache.solr.cli.zk.SolrJZkClient
import org.apache.solr.cli.zk.ZkClient

actual fun platformServices(): PlatformServices = JvmPlatformServices

object JvmPlatformServices : PlatformServices {
  override val processes: ProcessManager = JvmProcessManager()
  override val limits: UserLimitsReader = JvmUserLimits()
  override val privileges: Privileges = JvmPrivileges()
  override val executables: ExecutableFinder = JvmExecutableFinder()
  override val serviceHost: ServiceHost? by lazy {
    // as sd_booted(3) tells
    if (Files.isDirectory(Path.of("/run/systemd/system"))) JvmServiceHost() else null
  }
  override val launchdHost: LaunchdHost? by lazy {
    if (System.getProperty("os.name").startsWith("Mac")) JvmLaunchdHost() else null
  }

  override fun resolveAll(host: String): List<String> = try {
    InetAddress.getAllByName(host).map { it.hostAddress }.distinct()
  } catch (_: UnknownHostException) {
    emptyList()
  }

  override fun httpEngine(): HttpClientEngine = CIO.create()

  override fun httpEngine(settings: Settings): HttpClientEngine {
    val trustStore = settings.store(CLIENT_TRUST_STORE, NODE_TRUST_STORE)
    val keyStore = settings.store(CLIENT_KEY_STORE, NODE_KEY_STORE)
    if (trustStore == null && keyStore == null) return httpEngine()
    return CIO.create {
      https {
        if (trustStore != null) {
          val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
          factory.init(trustStore.first)
          trustManager = factory.trustManagers.first { it is X509TrustManager }
        }
        if (keyStore != null) addKeyStore(keyStore.first, keyStore.second)
      }
    }
  }
  override val tempDir: String get() = Path.of(System.getProperty("java.io.tmpdir")).toRealPath().toString()
  override fun absolutePath(path: String): String = Path.of(path).toAbsolutePath().normalize().toString()

  override fun guessMimeType(file: String): String = FileTypes.guessMimeType(Path.of(file))
  override suspend fun writeZip(file: String, entries: List<Pair<String, ByteArray>>) = runInterruptible(Dispatchers.IO) {
    ZipOutputStream(File(file).outputStream().buffered()).use { zip ->
      entries.forEach { (name, content) ->
        zip.putNextEntry(ZipEntry(name))
        zip.write(content)
        zip.closeEntry()
      }
    }
  }

  override suspend fun readStdin(): ByteArray = runInterruptible(Dispatchers.IO) { System.`in`.readBytes() }

  // From Java 22 on, there is a console even when the streams are redirected, and isTerminal says which
  override val interactive: Boolean
    get() = System.console()?.let { console ->
      runCatching { console.javaClass.getMethod("isTerminal").invoke(console) as Boolean }.getOrDefault(true)
    } ?: false

  override fun readPassword(prompt: String): String? = System.console()?.readPassword("%s", prompt)?.let(::String)

  override fun localStreams(connection: String, credentials: String?): StreamEngine = SolrJStreamEngine(connection, credentials)
  override suspend fun javaMajorVersion(javaExecutable: String): Int? = withContext(Dispatchers.IO) {
    try {
      val process = ProcessBuilder(javaExecutable, "-version").redirectErrorStream(true).start()
      process.outputStream.close()
      val output = process.inputStream.bufferedReader().use { it.readText() }
      process.waitFor()
      parseJavaMajorVersion(output)
    } catch (_: IOException) {
      null
    }
  }
  override val defaultInstallDir: String? get() =
    System.getProperty("solr.cli.install-dir")?.let { Path.of(it).normalize().toString() }
  override suspend fun createSelfSignedStores(dir: String, password: String, hosts: List<String>, validityDays: Int): String = withContext(Dispatchers.IO) { createSelfSignedStores(Path.of(dir), password, hosts, validityDays) }

  override suspend fun certificates(path: String, type: String, password: String?): List<CertificateInfo> = withContext(Dispatchers.IO) { readCertificates(Path.of(path), type, password) }

  override suspend fun importCertificates(path: String, type: String, password: String, pemFile: String, alias: String): List<String> = withContext(Dispatchers.IO) { importCertificates(Path.of(path), type, password, Path.of(pemFile), alias) }

  override suspend fun zkClient(connectionString: String, timeoutMs: Int, compressionMinBytes: Int, credsAndAcls: List<String>): ZkClient = withContext(Dispatchers.IO) { SolrJZkClient.connect(connectionString, timeoutMs, compressionMinBytes, credsAndAcls) }
}

private const val FOREGROUND_GRACE_SECONDS = 30L

/** The settings of a key or trust store. */
private class StoreKeys(val path: SettingKey<String>, val password: SettingKey<String>, val type: SettingKey<String>)

private val CLIENT_TRUST_STORE = StoreKeys(
  SettingKeys.SSL_CLIENT_TRUST_STORE,
  SettingKeys.SSL_CLIENT_TRUST_STORE_PASSWORD,
  SettingKeys.SSL_CLIENT_TRUST_STORE_TYPE,
)
private val NODE_TRUST_STORE = StoreKeys(
  SettingKeys.SSL_TRUST_STORE,
  SettingKeys.SSL_TRUST_STORE_PASSWORD,
  SettingKeys.SSL_TRUST_STORE_TYPE,
)
private val CLIENT_KEY_STORE = StoreKeys(
  SettingKeys.SSL_CLIENT_KEY_STORE,
  SettingKeys.SSL_CLIENT_KEY_STORE_PASSWORD,
  SettingKeys.SSL_CLIENT_KEY_STORE_TYPE,
)
private val NODE_KEY_STORE = StoreKeys(SettingKeys.SSL_KEY_STORE, SettingKeys.SSL_KEY_STORE_PASSWORD, SettingKeys.SSL_KEY_STORE_TYPE)

/**
 * The [client] store with its password, else the [node] store the nodes use, as the CLI of
 * bin/solr did; `null` if neither is set.
 */
private fun Settings.store(client: StoreKeys, node: StoreKeys): Pair<KeyStore, CharArray?>? {
  val keys = if (getOrNull(client.path) != null) client else node
  val path = getOrNull(keys.path) ?: return null
  val password = getOrNull(keys.password)?.toCharArray()
  val type = getOrNull(keys.type) ?: getOrNull(node.type) ?: "PKCS12"
  return try {
    KeyStore.getInstance(type).apply { File(path).inputStream().use { load(it, password) } } to password
  } catch (e: IOException) {
    throw CliktError("Cannot read the store $path of ${keys.path.key}: ${e.message}")
  } catch (e: GeneralSecurityException) {
    throw CliktError("Cannot read the store $path of ${keys.path.key}: ${e.message}")
  }
}

/**
 * The major version in the output of `java -version`, `null` if there is none. The version line is
 * like `openjdk version "21.0.5" 2024-10-15 LTS`; lines before it, such as JVM warnings or
 * `Picked up JAVA_TOOL_OPTIONS: ...`, are skipped.
 */
internal fun parseJavaMajorVersion(output: String?): Int? {
  val line = output.orEmpty().lines().firstOrNull { "_OPTIONS" !in it && " version \"" in it } ?: return null
  val match = Regex(""" version "(\d+)(?:\.(\d+))?""").find(line) ?: return null
  val major = match.groupValues[1].toInt()
  return if (major == 1) match.groupValues[2].toIntOrNull() else major
}

/** [ProcessManager] on top of [ProcessHandle] and [ProcessBuilder]. */
class JvmProcessManager : ProcessManager {

  override suspend fun isRunning(pid: Long): Boolean = ProcessHandle.of(pid).map { it.isAlive }.orElse(false)

  override suspend fun info(pid: Long): ProcessInfo? = ProcessHandle.of(pid).filter { it.isAlive }.map { it.toInfo() }.orElse(null)

  override suspend fun terminate(pid: Long, force: Boolean): Boolean = ProcessHandle.of(pid).map { if (force) it.destroyForcibly() else it.destroy() }.orElse(false)

  override suspend fun findJavaProcesses(vararg arguments: String): List<Long> = withContext(Dispatchers.IO) {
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

  override suspend fun runForeground(spec: LaunchSpec): Int = withContext(Dispatchers.IO) {
    val process = ProcessBuilder(spec.command).directory(File(spec.workDir)).inheritIO().apply {
      environment().putAll(spec.env)
    }.start()
    // A signal to the CLI alone (SIGTERM, a CI timeout, Ctrl+C) ends this JVM through its shutdown hooks.
    val stopOnExit = Thread { stopGracefully(process) }
    Runtime.getRuntime().addShutdownHook(stopOnExit)
    try {
      runInterruptible { process.waitFor() }
    } finally {
      stopGracefully(process)
      try {
        Runtime.getRuntime().removeShutdownHook(stopOnExit)
      } catch (_: IllegalStateException) {
        // the JVM is shutting down, and the hook is running
      }
    }
  }

  private fun stopGracefully(process: Process) {
    if (process.isAlive) {
      process.destroy()
      if (!process.waitFor(FOREGROUND_GRACE_SECONDS, TimeUnit.SECONDS)) process.destroyForcibly()
    }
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
    val arguments = procArguments(pid())
      ?: info.arguments().map { it.toList() }.orElse(null)
      ?: info.commandLine().map { line -> line.split(Regex("""\s+""")).filter { it.isNotEmpty() } }.orElse(null)
    return ProcessInfo(
      pid = pid(),
      command = info.command().orElse(null),
      arguments = arguments,
      startTimeMillis = info.startInstant().map { it.toEpochMilli() }.orElse(null),
    )
  }
}

/**
 * The arguments of process [pid] from `/proc/<pid>/cmdline` on Linux, or null elsewhere and when the
 * process is gone. The JDK reads at most 4096 bytes of it and then reports no arguments at all, which
 * a node's command line can exceed.
 */
internal fun procArguments(pid: Long, proc: File = File("/proc")): List<String>? {
  val cmdline = File(proc, "$pid/cmdline")
  val bytes = try {
    cmdline.readBytes()
  } catch (_: IOException) {
    return null
  }
  return parseCmdline(bytes)
}

/** The arguments in the NUL-separated [cmdline] of a process, without the program itself. */
internal fun parseCmdline(cmdline: ByteArray): List<String>? =
  String(cmdline, Charsets.UTF_8).split('\u0000').dropLastWhile { it.isEmpty() }.takeIf { it.isNotEmpty() }?.drop(1)

/** Owner checks fail closed: a process whose owner cannot be read is not ours. */
internal fun isOwnedBy(me: String?, owner: String?): Boolean = me != null && owner != null && owner == me

/** Reads limits from `/proc/self/limits` on Linux and from the shell's `ulimit` on other Unix systems such as macOS. */
class JvmUserLimits(
  private val windows: Boolean = OperatingSystem.current == OperatingSystem.Windows,
) : UserLimitsReader {
  override fun read(): UserLimits? {
    val file = File("/proc/self/limits")
    return try {
      when {
        file.isFile -> parseProcLimits(file.readText())

        // macOS and other Unix systems without /proc: ask the shell, as bin/solr did
        !windows -> parseUlimitOutput(shellLimits())

        else -> null
      }
    } catch (_: Exception) {
      null
    }
  }

  /** The output of `ulimit` for each [UserLimits.UserLimitType], one per line. */
  private fun shellLimits(): String {
    val script = UserLimits.UserLimitType.entries.joinToString("; ") { "ulimit -${it.flag}" }
    val process = ProcessBuilder("/bin/sh", "-c", script).redirectError(Redirect.DISCARD).start()
    process.outputStream.close()
    val output = process.inputStream.bufferedReader().use { it.readText() }
    if (!process.waitFor(LIMITS_TIMEOUT_SECONDS, TimeUnit.SECONDS) || process.exitValue() != 0) {
      process.destroyForcibly()
      throw IOException("ulimit failed")
    }
    return output
  }

  private companion object {
    const val LIMITS_TIMEOUT_SECONDS = 10L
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

  override fun currentUser(): String? = System.getProperty("user.name")

  override fun ownerOf(path: String): String? = try {
    Files.getOwner(Path.of(path)).name.substringAfterLast('\\') // DOMAIN\user on Windows
  } catch (_: Exception) {
    null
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
