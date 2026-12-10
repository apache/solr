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

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.platform.ProcessInfo
import org.apache.solr.cli.testing.FakeProcessManager

class PidFilesTest {

  private val dir = Path(SystemTemporaryDirectory, "solr-cli-pids-${Random.nextLong().toULong()}")
  private val pidFiles = PidFiles(dir)

  @AfterTest
  fun cleanup() {
    if (SystemFileSystem.exists(dir)) {
      SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
      SystemFileSystem.delete(dir)
    }
  }

  @Test
  fun roundTripsPidAndStartTime() {
    pidFiles.write(8983, 4711, startTimeMillis = 1234)
    assertEquals(4711L, pidFiles.read(8983))
    assertEquals(PidRecord(4711, 1234), pidFiles.readRecord(8983))
    assertTrue(SystemFileSystem.exists(Path(dir, "solr-8983.pid")))
  }

  @Test
  fun startTimeIsOptional() {
    pidFiles.write(8984, 5)
    assertEquals(PidRecord(5, null), pidFiles.readRecord(8984))
  }

  @Test
  fun missingOrGarbledFilesReadAsNull() {
    assertNull(pidFiles.read(8983))
    SystemFileSystem.createDirectories(dir)
    SystemFileSystem.sink(Path(dir, "solr-8985.pid")).buffered().use { it.writeString("not a pid") }
    assertNull(pidFiles.read(8985))
  }

  @Test
  fun deleteRemovesTheFileAndIgnoresMissingOnes() {
    pidFiles.write(8983, 1)
    pidFiles.delete(8983)
    pidFiles.delete(8983)
    assertNull(pidFiles.read(8983))
  }

  @Test
  fun entriesListsEveryPidFileByPort() {
    pidFiles.write(8983, 1)
    pidFiles.write(7574, 2)
    SystemFileSystem.sink(Path(dir, "unrelated.txt")).buffered().use { it.writeString("x") }
    assertEquals(mapOf(8983 to 1L, 7574 to 2L), pidFiles.entries().mapValues { it.value.pid })
  }

  @Test
  fun entriesOfAMissingDirectoryIsEmpty() {
    assertEquals(emptyMap(), pidFiles.entries())
  }

  @Test
  fun verifiedPidAcceptsASolrProcess() = runTest {
    val processes = FakeProcessManager().apply { solr(10, 8983) }
    pidFiles.write(8983, 10, startTimeMillis = 1_000)
    assertEquals(10L, pidFiles.verifiedPid(8983, processes))
  }

  @Test
  fun verifiedPidRejectsAProcessThatIsNotSolr() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "/usr/bin/java", listOf("-jar", "other.jar"), 1_000)
    pidFiles.write(8983, 10, startTimeMillis = 1_000)
    assertNull(pidFiles.verifiedPid(8983, processes))
  }

  @Test
  fun verifiedPidRejectsASolrOnAnotherPort() = runTest {
    val processes = FakeProcessManager().apply { solr(10, 8984) }
    pidFiles.write(8983, 10)
    assertNull(pidFiles.verifiedPid(8983, processes))
  }

  @Test
  fun verifiedPidRejectsAProcessThatIsGone() = runTest {
    pidFiles.write(8983, 10)
    assertNull(pidFiles.verifiedPid(8983, FakeProcessManager()))
  }

  @Test
  fun whereArgumentsAreHiddenTheStartTimeDecides() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "C:\\jdk\\bin\\java.exe", null, 5_000)
    pidFiles.write(8983, 10, startTimeMillis = 5_000)
    assertEquals(10L, pidFiles.verifiedPid(8983, processes))

    pidFiles.write(8983, 10, startTimeMillis = 60_000)
    assertNull(pidFiles.verifiedPid(8983, processes))
  }

  @Test
  fun whereNeitherArgumentsNorStartTimeAreKnownTheProcessIsNotTrusted() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "java", null, null)
    pidFiles.write(8983, 10)
    assertNull(pidFiles.verifiedPid(8983, processes))
  }

  @Test
  fun recordsTheCommandLineNextToThePid() {
    val commandLine = listOf("C:\\jdk\\bin\\java.exe", "-Djetty.home=C:\\solr dir\\server", "", "-jar", "start.jar")
    pidFiles.write(8983, 10, startTimeMillis = 5_000, commandLine = commandLine)
    assertEquals(commandLine, pidFiles.readCommandLine(8983))

    pidFiles.write(8983, 11)
    assertNull(pidFiles.readCommandLine(8983))
  }

  @Test
  fun deleteRemovesTheRecordedCommandLine() {
    pidFiles.write(8983, 10, commandLine = listOf("java", "-jar", "start.jar"))
    pidFiles.delete(8983)
    assertNull(pidFiles.read(8983))
    assertNull(pidFiles.readCommandLine(8983))
  }

  @Test
  fun aCommandLineWithALineBreakIsNotRecorded() {
    pidFiles.write(8983, 10, commandLine = listOf("java", "-Dx=a\nb"))
    assertNull(pidFiles.readCommandLine(8983))
  }
}
