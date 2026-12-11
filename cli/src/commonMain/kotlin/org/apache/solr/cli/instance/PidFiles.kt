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

package org.apache.solr.cli.instance

import kotlin.math.abs
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString
import kotlinx.io.writeString
import org.apache.solr.cli.platform.ProcessManager
import org.apache.solr.cli.platform.isJavaProcess
import org.apache.solr.cli.platform.isJavaProcessWith

/** Content of a PID file: the process and, if known, when it started. */
internal data class PidRecord(val pid: Long, val startTimeMillis: Long?)

/**
 * The `solr-<port>.pid` files of the instances started from this install, in [dir].
 *
 * A PID file proves nothing on its own, since the operating system reuses PIDs. Use [verifiedPid]
 * before acting on a process.
 */
internal class PidFiles(private val dir: Path) {

  private val fs = SystemFileSystem

  private fun file(port: Int) = Path(dir, "solr-$port.pid")

  fun read(port: Int): Long? = readRecord(port)?.pid

  fun readRecord(port: Int): PidRecord? = readRecord(file(port))

  private fun commandLineFile(port: Int) = Path(dir, "solr-$port.args")

  /**
   * Records [pid] for [port], and the [commandLine] it was started with, one argument per line, for
   * where the OS hides the arguments of a process (Windows).
   */
  fun write(port: Int, pid: Long, startTimeMillis: Long? = null, commandLine: List<String>? = null) {
    fs.createDirectories(dir)
    fs.sink(file(port)).buffered().use { sink ->
      sink.writeString(if (startTimeMillis == null) "$pid\n" else "$pid\n$startTimeMillis\n")
    }
    if (commandLine == null || commandLine.any { '\n' in it || '\r' in it }) {
      fs.delete(commandLineFile(port), mustExist = false)
    } else {
      fs.sink(commandLineFile(port)).buffered().use { it.writeString(commandLine.joinToString("\n", postfix = "\n")) }
    }
  }

  /** The command line recorded for [port], the executable first; `null` if none was recorded. */
  fun readCommandLine(port: Int): List<String>? {
    val path = commandLineFile(port)
    if (!fs.exists(path)) return null
    val text = try {
      fs.source(path).buffered().use { it.readString() }
    } catch (_: Exception) {
      return null
    }
    return text.removeSuffix("\n").split('\n').takeIf { it.size > 1 }
  }

  fun delete(port: Int) {
    fs.delete(file(port), mustExist = false)
    fs.delete(commandLineFile(port), mustExist = false)
  }

  /** Every readable PID file by port. */
  fun entries(): Map<Int, PidRecord> {
    if (!fs.exists(dir)) return emptyMap()
    val pattern = Regex("""solr-(\d+)\.pid""")
    return fs.list(dir).mapNotNull { path ->
      val port = pattern.matchEntire(path.name)?.groupValues?.get(1)?.toIntOrNull() ?: return@mapNotNull null
      readRecord(path)?.let { port to it }
    }.toMap()
  }

  /**
   * The PID recorded for [port] if, and only if, it belongs to a running Solr started on that
   * port. Where the OS hides the arguments of a process (Windows), the recorded start time has
   * to match instead; a process that cannot be told apart from Solr is not trusted.
   */
  suspend fun verifiedPid(port: Int, processes: ProcessManager): Long? {
    val record = readRecord(port) ?: return null
    val info = processes.info(record.pid) ?: return null
    val started = info.startTimeMillis
    val startMatches = started != null && record.startTimeMillis != null &&
      abs(started - record.startTimeMillis) <= START_TIME_TOLERANCE_MILLIS
    val startConflicts = started != null && record.startTimeMillis != null && !startMatches
    val isSolr = if (info.arguments != null) {
      info.isJavaProcessWith("start.jar", SolrArguments.portArgument(port)) && !startConflicts
    } else {
      info.isJavaProcess() && startMatches
    }
    return if (isSolr) record.pid else null
  }

  private fun readRecord(path: Path): PidRecord? {
    if (!fs.exists(path)) return null
    val lines = try {
      fs.source(path).buffered().use { it.readString() }.lines()
    } catch (_: Exception) {
      return null
    }
    val pid = lines.firstOrNull()?.trim()?.toLongOrNull() ?: return null
    return PidRecord(pid, lines.getOrNull(1)?.trim()?.toLongOrNull())
  }

  private companion object {
    const val START_TIME_TOLERANCE_MILLIS = 2_000L
  }
}
