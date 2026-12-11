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

import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.io.TempDir

/** Child process that sleeps (or prints) so that the process manager has something to manage. */
object ChildMain {
  @JvmStatic
  fun main(args: Array<String>) {
    if (args.firstOrNull() == "echo") {
      println(args.drop(1).joinToString(" "))
      println("env=" + System.getenv("SOLR_TEST_ENV"))
      println("cwd=" + File("").absoluteFile.name)
    } else {
      Thread.sleep(60_000)
    }
  }
}

class JvmProcessManagerTest {

  @TempDir
  lateinit var tmp: File

  private val processes = JvmProcessManager()

  private fun child(vararg args: String) = listOf(
    File(System.getProperty("java.home"), "bin/java").path,
    "-cp",
    System.getProperty("java.class.path"),
    "org.apache.solr.cli.platform.ChildMain",
    *args,
  )

  private suspend fun awaitStopped(pid: Long) = withTimeout(15_000) {
    while (processes.isRunning(pid)) delay(50)
  }

  /** Waits until [pid] shows its own arguments: right after the launch it may still show the launcher's. */
  private suspend fun awaitArguments(pid: Long, argument: String) = withTimeout(15_000) {
    while (processes.info(pid)?.arguments?.contains(argument) == false) delay(50)
  }

  @Test
  fun launchedProcessIsRunningUntilTerminated() = runBlocking {
    val pid = processes.launch(LaunchSpec(child(), tmp.path, emptyMap(), logFile = null))
    try {
      assertTrue(processes.isRunning(pid))
      assertTrue(processes.terminate(pid, force = false))
      awaitStopped(pid)
      assertFalse(processes.isRunning(pid))
    } finally {
      processes.terminate(pid, force = true)
    }
  }

  @Test
  fun launchRedirectsOutputToLogFilePassesEnvironmentAndWorkDir() = runBlocking {
    val log = File(tmp, "child.log")
    val pid = processes.launch(
      LaunchSpec(child("echo", "hello"), tmp.path, mapOf("SOLR_TEST_ENV" to "42"), logFile = log.path),
    )
    awaitStopped(pid)
    val text = log.readText()
    assertContains(text, "hello")
    assertContains(text, "env=42")
    assertContains(text, "cwd=${tmp.name}")
  }

  @Test
  fun unknownPidIsNotRunningAndHasNoInfo() = runBlocking {
    assertFalse(processes.isRunning(Int.MAX_VALUE.toLong() * 4))
    assertNull(processes.info(Int.MAX_VALUE.toLong() * 4))
  }

  @Test
  fun infoReportsCommandAndStartTime() = runBlocking {
    val pid = processes.launch(LaunchSpec(child(), tmp.path, emptyMap(), logFile = null))
    try {
      val info = assertNotNull(processes.info(pid))
      assertTrue(info.command.orEmpty().contains("java"), "command was ${info.command}")
      assertNotNull(info.startTimeMillis)
    } finally {
      processes.terminate(pid, force = true)
    }
  }

  @Test
  fun findJavaProcessesMatchesArgumentsExactly() = runBlocking {
    val pid = processes.launch(LaunchSpec(child("-Dtest.port=89831"), tmp.path, emptyMap(), logFile = null))
    try {
      assumeTrue(processes.info(pid)?.arguments != null, "OS does not expose arguments")
      awaitArguments(pid, "-Dtest.port=89831")
      assertContains(processes.findJavaProcesses("org.apache.solr.cli.platform.ChildMain"), pid)
      assertContains(processes.findJavaProcesses("-Dtest.port=89831"), pid)
      assertFalse(pid in processes.findJavaProcesses("-Dtest.port=8983"))
      assertFalse(pid in processes.findJavaProcesses("ChildMain"))
    } finally {
      processes.terminate(pid, force = true)
      awaitStopped(pid) // the temporary directory cannot be deleted while the child runs in it
    }
  }

  /** A command line longer than the 4096 bytes the JDK reads on Linux is still found. */
  @Test
  fun findJavaProcessesFindsALongCommandLine() = runBlocking {
    val long = "-Dtest.padding=" + "x".repeat(5000)
    val pid = processes.launch(LaunchSpec(child(long, "-Dtest.port=89832"), tmp.path, emptyMap(), logFile = null))
    try {
      assumeTrue(processes.info(pid)?.arguments != null, "OS does not expose arguments")
      awaitArguments(pid, "-Dtest.port=89832")
      assertContains(processes.findJavaProcesses("-Dtest.port=89832"), pid)
    } finally {
      processes.terminate(pid, force = true)
      awaitStopped(pid)
    }
  }
}

class ProcCmdlineTest {
  @Test
  fun argumentsLeaveOutTheProgram() {
    assertEquals(listOf("-Da=1", "Main"), parseCmdline("/usr/bin/java\u0000-Da=1\u0000Main\u0000".toByteArray()))
    assertNull(parseCmdline(ByteArray(0)))
  }

  @Test
  fun aMissingProcessHasNoArguments(@TempDir proc: File) {
    File(proc, "42").mkdirs()
    File(proc, "42/cmdline").writeBytes("java\u0000-Dsolr.port.listen=8983\u0000".toByteArray())
    assertEquals(listOf("-Dsolr.port.listen=8983"), procArguments(42, proc))
    assertNull(procArguments(43, proc))
  }
}

class ProcessOwnershipTest {
  @Test
  fun onlyAKnownIdenticalOwnerCounts() {
    assertTrue(isOwnedBy(me = "alice", owner = "alice"))
    assertFalse(isOwnedBy(me = "alice", owner = "bob"))
  }

  @Test
  fun anUnreadableOwnerOrUnknownCurrentUserNeverCounts() {
    assertFalse(isOwnedBy(me = "alice", owner = null))
    assertFalse(isOwnedBy(me = null, owner = "alice"))
    assertFalse(isOwnedBy(me = null, owner = null))
  }
}

class JvmPrivilegesTest {
  @Test
  fun elevationCheckDoesNotThrow() {
    JvmPrivileges().isElevated()
  }

  @Test
  fun windowsIsNeverElevatedByGroupMembershipAlone() {
    // an administrator's filtered token still lists the Administrators group
    assertFalse(JvmPrivileges(windows = true).isElevated())
  }
}

class ExecutableFinderTest {

  @TempDir
  lateinit var dir: File

  @Test
  fun findsExecutableOnPath() {
    val tool = File(dir, "mytool").apply {
      writeText("x")
      setExecutable(true)
    }
    val finder = JvmExecutableFinder(path = dir.path, pathExt = null, windows = false)
    assertEquals(tool.path, finder.find("mytool"))
  }

  @Test
  fun windowsAppendsPathExtensions() {
    val tool = File(dir, "mytool.CMD").apply {
      writeText("x")
      setExecutable(true)
    }
    val finder = JvmExecutableFinder(path = dir.path, pathExt = ".COM;.EXE;.CMD", windows = true)
    assertEquals(tool.path, finder.find("mytool"))
  }

  @Test
  fun explicitPathToAnExecutableIsReturnedAsIs() {
    val tool = File(dir, "mytool").apply {
      writeText("x")
      setExecutable(true)
    }
    val finder = JvmExecutableFinder(path = "", pathExt = null, windows = false)
    assertEquals(tool.path, finder.find(tool.path))
  }

  @Test
  fun unknownCommandReturnsNull() {
    val finder = JvmExecutableFinder(path = dir.path, pathExt = null, windows = false)
    assertNull(finder.find("no-such-tool"))
  }

  @Test
  fun blankNameIsRejected() {
    val finder = JvmExecutableFinder(path = dir.path, pathExt = null, windows = false)
    assertFailsWith<IllegalArgumentException> { finder.find(" ") }
  }

  @Test
  fun pathWithSpacesAndNonAsciiWorks() {
    val special = File(dir, "Program Files Zoë").apply { mkdirs() }
    val tool = File(special, "mytool").apply {
      writeText("x")
      setExecutable(true)
    }
    val finder = JvmExecutableFinder(path = special.path, pathExt = null, windows = false)
    assertEquals(tool.path, finder.find("mytool"))
  }
}

class JvmUserLimitsTest {
  @Test
  fun limitsAreReadOnEveryUnix() {
    assumeTrue(OperatingSystem.current != OperatingSystem.Windows, "Windows has no user limits")
    val limits = assertNotNull(JvmUserLimits().read())
    assertTrue(limits.isOpenFilesUnlimited || limits.openFiles > 0, limits.toString())
  }

  @Test
  fun windowsHasNone() {
    assumeTrue(!File("/proc/self/limits").isFile)
    assertNull(JvmUserLimits(windows = true).read())
  }
}
