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

package org.apache.solr.cli.rolling

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlinx.coroutines.test.runTest
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.platform.ProcessInfo
import org.apache.solr.cli.testing.FakeProcessManager

class NodeCommandLineTest {

  private val dir = Path(SystemTemporaryDirectory, "solr-cli-nodes-${Random.nextLong().toULong()}")
  private val pidFiles = PidFiles(dir)
  private val process = SolrProcess(10, 8983, UrlScheme.http)
  private val recorded = listOf("C:\\jdk\\bin\\java.exe", "-Djetty.home=C:\\solr\\server", "-jar", "start.jar")

  @AfterTest
  fun cleanup() {
    if (SystemFileSystem.exists(dir)) {
      SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
      SystemFileSystem.delete(dir)
    }
  }

  @Test
  fun takesTheCommandLineTheOperatingSystemShows() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "/usr/bin/java", listOf("-Djetty.home=/opt/solr/server", "-jar", "start.jar"), 5_000)
    val node = NodeCommandLine.of(process, processes, pidFiles)
    assertEquals("/usr/bin/java", node?.java)
    assertEquals("/opt/solr/server", node?.serverDir)
  }

  @Test
  fun whereTheArgumentsAreHiddenTakesTheRecordedCommandLine() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "C:\\jdk\\bin\\java.exe", null, 5_000)
    pidFiles.write(8983, 10, startTimeMillis = 5_000, commandLine = recorded)
    val node = NodeCommandLine.of(process, processes, pidFiles)
    assertEquals("C:\\jdk\\bin\\java.exe", node?.java)
    assertEquals(recorded.drop(1), node?.arguments)
    assertNull(NodeCommandLine.of(process, processes))
  }

  @Test
  fun ignoresACommandLineRecordedForAnotherProcess() = runTest {
    val processes = FakeProcessManager()
    processes.processes[10] = ProcessInfo(10, "C:\\jdk\\bin\\java.exe", null, 5_000)
    pidFiles.write(8983, 10, startTimeMillis = 90_000, commandLine = recorded)
    assertNull(NodeCommandLine.of(process, processes, pidFiles))
  }
}
