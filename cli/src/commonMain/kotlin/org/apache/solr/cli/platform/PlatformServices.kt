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
import io.ktor.client.engine.HttpClientEngine
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.service.LaunchdHost
import org.apache.solr.cli.service.ServiceHost
import org.apache.solr.cli.settings.Settings
import org.apache.solr.cli.stream.StreamEngine
import org.apache.solr.cli.zk.ZkClient
import org.apache.solr.cli.zk.ZkException
import org.apache.solr.cli.zk.fourLetterWord

/** Reads the resource limits of the current user, where the OS has such a concept. */
interface UserLimitsReader {

  /** Returns `null` if the limits cannot be determined on this OS. */
  fun read(): UserLimits?
}

/** Whether the CLI runs as root / administrator. */
interface Privileges {
  fun isElevated(): Boolean

  /** Name of the user the CLI runs as, if known. */
  fun currentUser(): String? = null

  /** Name of the owner of the file or directory at [path], if known. */
  fun ownerOf(path: String): String? = null
}

/** Locates executables on the `PATH`. */
interface ExecutableFinder {

  /** Returns the full path of the executable [name], or `null`; [name] must not be blank. */
  fun find(name: String): String?
}

/** Everything that differs between operating systems. */
interface PlatformServices {
  val processes: ProcessManager
  val limits: UserLimitsReader
  val privileges: Privileges
  val executables: ExecutableFinder

  /** A new engine for HTTP requests; the client that uses it closes it. */
  fun httpEngine(): HttpClientEngine

  /** Like [httpEngine], for Solr: HTTPS trusts the certificates and presents the one the TLS [settings] name. */
  fun httpEngine(settings: Settings): HttpClientEngine = httpEngine()

  /** The directory for temporary files, resolved to the real path. */
  val tempDir: String

  /** [path] as an absolute, normalized path; relative paths are resolved against the working directory. */
  fun absolutePath(path: String): String

  /** The MIME type of [file] by its first bytes, as Solr guesses it; `application/octet-stream` when unknown. */
  fun guessMimeType(file: String): String

  /**
   * Major version of the Java at [javaExecutable] (`8` for `1.8`), or `null` if it cannot be
   * run or its output cannot be read.
   */
  suspend fun javaMajorVersion(javaExecutable: String): Int?

  /** The addresses [host] resolves to, all of them, such as the pods behind a headless Kubernetes service; [host] itself if unknown. */
  fun resolveAll(host: String): List<String> = listOf(host)

  /** The answer of the ZooKeeper server at [host]:[port] to the four-letter command [word]; `null` if it cannot be reached. */
  suspend fun zkFourLetterWord(host: String, port: Int, word: String): String? = fourLetterWord(host, port, word)

  /** Whether something on this machine accepts connections on [port]. */
  suspend fun isPortInUse(port: Int): Boolean = acceptsConnections(LOOPBACK_IP, port)

  /** Install directory of the distribution the launcher belongs to, if the launcher says so. */
  val defaultInstallDir: String? get() = null

  /**
   * A client of the ZooKeeper at [connectionString], connected within [timeoutMs]; state files
   * above [compressionMinBytes] are compressed, -1 leaves them uncompressed; [credsAndAcls] are
   * the `-D` options of `solr.zk.creds-and-acls`. The caller closes it.
   */
  suspend fun zkClient(
    connectionString: String,
    timeoutMs: Int,
    compressionMinBytes: Int = -1,
    credsAndAcls: List<String> = emptyList(),
  ): ZkClient = throw ZkException("ZooKeeper is not supported on this platform.")

  /**
   * Creates, in the directory [dir], a self-signed certificate for localhost and 127.0.0.1 in the
   * PKCS12 key store `solr-ssl.keystore.p12`, a trust store `solr-ssl.truststore.p12` holding it,
   * and `cert.pem`, all readable by the owner only and protected by [password]. Returns the
   * certificate's subject and validity, for display. The certificate is valid for [hosts], names
   * or IP addresses, for [validityDays].
   */
  suspend fun createSelfSignedStores(
    dir: String,
    password: String,
    hosts: List<String> = listOf("localhost", LOOPBACK_IP),
    validityDays: Int = 365,
  ): String = throw UnsupportedOperationException("Creating certificates is not supported on this platform.")

  /** The certificates of the key or trust store at [path], `null` if it cannot be read. */
  suspend fun certificates(path: String, type: String, password: String?): List<CertificateInfo> = throw UnsupportedOperationException("Reading key stores is not supported on this platform.")

  /** Adds the PEM certificates of [pemFile] to the trust store at [path], creating it; returns their subjects. */
  suspend fun importCertificates(path: String, type: String, password: String, pemFile: String, alias: String): List<String> = throw UnsupportedOperationException("Changing trust stores is not supported on this platform.")

  /** Writes a zip [file] of [entries], name to content; an existing file is replaced. */
  suspend fun writeZip(file: String, entries: List<Pair<String, ByteArray>>): Unit = throw UnsupportedOperationException("Writing zip files is not supported on this platform.")

  /** Everything on standard input, read to its end. */
  suspend fun readStdin(): ByteArray = ByteArray(0)

  /** The host's systemd, for `service`; `null` where there is none. */
  val serviceHost: ServiceHost? get() = null

  /** The macOS host for a launchd agent of the current user; `null` elsewhere. */
  val launchdHost: LaunchdHost? get() = null

  /** Whether a person at a terminal runs the CLI: standard input and output are a terminal. */
  val interactive: Boolean get() = false

  /** The next line the user types, `null` at the end of input. */
  fun readLine(): String? = readlnOrNull()

  /** A password the user types after [prompt], without showing it; `null` without a terminal. */
  fun readPassword(prompt: String): String? = null

  /**
   * An engine that runs streaming expressions in the CLI's own process against [connection], a
   * ZooKeeper connection string or a Solr URL, sending [credentials] to Solr; the caller closes it.
   */
  fun localStreams(connection: String, credentials: String?): StreamEngine = throw CliktError("--execution local is not supported on this platform.")

  companion object {
    /** Key in the Clikt context data. */
    const val CONTEXT_KEY = "solr.cli.platform"
  }
}

/** A certificate of a key or trust store. */
data class CertificateInfo(
  val alias: String,
  val subject: String,
  val issuer: String,
  /** End of the validity, in milliseconds since the epoch. */
  val notAfterMillis: Long,
  /** Whether the entry holds a private key, as the certificate a node presents does. */
  val hasKey: Boolean,
)

/** The services of the operating system the CLI runs on. */
expect fun platformServices(): PlatformServices

/**
 * Parses the output of `ulimit -n; ulimit -u; ulimit -v; ulimit -m`, the order of
 * [UserLimits.UserLimitType]: one value per line, `unlimited` or a number. The memory limits are
 * in kilobytes there and in bytes in [UserLimits], as `/proc/self/limits` has them.
 */
fun parseUlimitOutput(text: String): UserLimits {
  val values = text.lines().map { it.trim() }.filter { it.isNotEmpty() }
  require(values.size == UserLimits.UserLimitType.entries.size) { "Unexpected ulimit output: $text" }
  fun value(type: UserLimits.UserLimitType, scale: Long = 1): Long {
    val raw = values[type.ordinal]
    return if (raw == "unlimited") -1 else requireNotNull(raw.toLongOrNull()) { "Unexpected ulimit value $raw" } * scale
  }
  return UserLimits(
    openFiles = value(UserLimits.UserLimitType.OpenFiles),
    maxProcesses = value(UserLimits.UserLimitType.MaxProcesses),
    virtualMemory = value(UserLimits.UserLimitType.VirtualMemory, scale = 1024),
    maxMemory = value(UserLimits.UserLimitType.MaxMemory, scale = 1024),
  )
}

/**
 * Parses the content of Linux' `/proc/self/limits`. Missing and `unlimited` entries are -1.
 */
fun parseProcLimits(text: String): UserLimits {
  fun soft(label: String): Long {
    val line = text.lineSequence().firstOrNull { it.trimStart().startsWith(label, ignoreCase = true) }
      ?: return -1
    val value = line.trim().substring(label.length).trim().split(Regex("""\s+""")).firstOrNull()
    return value?.toLongOrNull() ?: -1
  }
  return UserLimits(
    openFiles = soft("Max open files"),
    maxProcesses = soft("Max processes"),
    virtualMemory = soft("Max address space"),
    maxMemory = soft("Max resident set"),
  )
}
