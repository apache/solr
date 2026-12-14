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

package org.apache.solr.cli.e2e

import java.io.File
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.junit.jupiter.api.Assumptions.assumeFalse

/** Runs the commands through the generated launcher scripts, as users do, not in-process. */
class LauncherSmokeTest : SolrCliTestBase() {

  @Test
  fun launcherPrintsTheVersion() {
    val result = launcher("--version")
    assertEquals(0, result.exitCode, result.toString())
    assertTrue(Regex("""\d+\.\d+\.\d+(-SNAPSHOT)?""").containsMatchIn(result.output), result.toString())
  }

  /** SOLR-18649: a JVM that cannot start fails the command, here even its help. */
  @Test
  fun theToolOptionsGoToTheJvmOfTheCli() {
    val result = launcherWithEnv(mapOf("SOLR_TOOL_OPTS" to "-XX:SolrInvalidOptionForTest"), "--help")
    assertEquals(1, result.exitCode, result.toString())
    assertContains(result.output, "Unrecognized VM option")
  }

  /** SOLR_OPTS are the node's: a debugger port or a large heap in them must not reach every command. */
  @Test
  fun theNodeOptionsStayAwayFromTheJvmOfTheCli() {
    val result = launcherWithEnv(mapOf("SOLR_OPTS" to "-XX:SolrInvalidOptionForTest"), "--help")
    assertEquals(0, result.exitCode, result.toString())
  }

  @Test
  fun launcherFindsTheDistributionItIsBundledWith() {
    val result = launcherAt(fakeInstall(), setOf("SOLR_INSTALL_DIR"), "--version")

    assertEquals("Client version: 7.8.9", result.output.trim(), result.toString())
  }

  /** A bin/solr linked from elsewhere, as in /usr/local/bin, still finds its distribution. */
  @Test
  fun launcherFollowsASymbolicLink() {
    assumeFalse(windows, "symbolic links of bin/solr are a Unix setup")
    val install = fakeInstall()
    val linkDir = File(testDir, "links/bin").apply { mkdirs() }
    Files.createSymbolicLink(File(linkDir, "solr").toPath(), File(install, "bin/solr").toPath())

    val result = launcherAt(linkDir.parentFile, setOf("SOLR_INSTALL_DIR"), "--version")

    assertEquals("Client version: 7.8.9", result.output.trim(), result.toString())
  }

  /** With CDPATH set, `cd` prints the directory it changed to; the launcher must neither print it nor go astray. */
  @Test
  fun launcherIgnoresCdPath() {
    assumeFalse(windows, "CDPATH is a Unix shell variable")
    val install = fakeInstall()

    val result = launcherAt(install, setOf("SOLR_INSTALL_DIR"), "--version", extra = mapOf("CDPATH" to testDir.path))

    assertEquals("Client version: 7.8.9", result.output.trim(), result.toString())
  }

  /** A copy of the launcher in the distribution's layout, bin/solr, bin/solr.bat and lib/cli, with Solr 7.8.9. */
  private fun fakeInstall(): File {
    val install = File(testDir, "dist")
    Distribution.launcherDir.copyRecursively(install)
    // copying drops the executable bit, which only Windows does without
    check(File(install, "bin/solr").setExecutable(true)) { "Could not make bin/solr executable" }
    val lib = File(install, "server/solr-webapp/webapp/WEB-INF/lib").apply { mkdirs() }
    File(lib, "solr-core-7.8.9.jar").writeText("x")
    return install
  }

  private val windows = System.getProperty("os.name").startsWith("Windows")

  @Test
  fun theDistributionShipsTheLauncherAsBinSolr() {
    val coreJar = File(Distribution.dir, "server/solr-webapp/webapp/WEB-INF/lib").listFiles().orEmpty()
      .single { Regex("""solr-core-\d.*\.jar""").matches(it.name) }
    val version = coreJar.name.removePrefix("solr-core-").removeSuffix(".jar")

    val result = launcherAt(Distribution.dir, setOf("SOLR_INSTALL_DIR"), "--version")

    assertEquals("Client version: $version", result.output.trim(), result.toString())
    assertTrue(File(Distribution.dir, "lib/cli").listFiles().orEmpty().any { it.name.startsWith("solr-cli") }, "the jars are in lib/cli")
  }

  @Test
  fun launcherStartsReportsAndStopsSolr() {
    assertEquals(0, launcher("start").exitCode)
    launcher("status").assertContains("running on port \${SOLR_PORT}")
    launcher("stop").assertContains("stopped")
    launcher("status").assertContains("No Solr nodes are running.")
  }
}
