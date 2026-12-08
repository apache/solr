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

import io.ktor.http.HttpStatusCode
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.readString
import kotlinx.io.writeString
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.instance.PidFiles
import org.apache.solr.cli.instance.SolrArguments
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class StartCommandTest {

    private val install = Path(SystemTemporaryDirectory, "solr-cli-start-${Random.nextLong().toULong()}")
    private val server = Path(install, "server")
    private val platform = FakePlatformServices()
    private val processes = platform.processes

    private class Result(val code: Int, val out: String, val err: String)

    private fun file(path: Path, text: String = "") {
        SystemFileSystem.createDirectories(path.parent!!)
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
    }

    private fun installSolr(solrXml: Boolean = true) {
        file(Path(server, "start.jar"))
        SystemFileSystem.createDirectories(Path(server, "solr"))
        if (solrXml) file(Path(server, "solr", "solr.xml"), "<solr/>")
    }

    @AfterTest
    fun cleanup() {
        fun delete(path: Path) {
            if (!SystemFileSystem.exists(path)) return
            if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::delete)
            SystemFileSystem.delete(path)
        }
        delete(install)
    }

    private suspend fun start(vararg args: String, env: Map<String, String> = emptyMap()): Result {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("start") + args,
            env = mapOf("SOLR_INSTALL_DIR" to install.toString()) + env,
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        return Result(code, out.toString(), err.toString())
    }

    private val launched: LaunchSpec get() = processes.launched.single()

    @Test
    fun startLaunchesJavaOnStartJarInTheServerDirectory() = runBlocking {
        installSolr()
        val result = start("--user-managed")

        assertEquals(0, result.code, result.err)
        assertEquals(server.toString(), launched.workDir)
        val command = launched.command
        assertEquals("/usr/bin/java", command.first())
        assertContains(command, "-Dsolr.port.listen=8983")
        assertContains(command, "-Dsolr.log.muteconsole")
        assertEquals(listOf("-jar", "start.jar"), command.subList(command.indexOf("-jar"), command.indexOf("-jar") + 2))
        assertContains(command, "--module=http")
        assertEquals(Path(server, "logs", "solr-8983-console.log").toString(), launched.logFile)
        assertContains(result.out, "Started Solr server on port 8983")
    }

    @Test
    fun theZooKeeperDigestAccountsReachTheNodeInAFileNotOnItsCommandLine() = runBlocking {
        installSolr()
        val options = "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider " +
            "-DzkDigestUsername=zk-admin -DzkDigestPassword=S3cret"
        val result = start("-z", "zk1:2181", env = mapOf("SOLR_ZK_CREDS_AND_ACLS" to options))

        assertEquals(0, result.code, result.err)
        val file = Path(server, "solr", "zk-digest-credentials.properties")
        assertContains(launched.command, "-DzkDigestCredentialsFile=$file")
        assertFalse(launched.command.any { "S3cret" in it }, launched.command.toString())
        val properties = SystemFileSystem.source(file).buffered().use { it.readString() }.lines()
        assertContains(properties, "zkDigestUsername=zk-admin")
        assertContains(properties, "zkDigestPassword=S3cret")
    }

    @Test
    fun aMissingStartJarLeavesNoLogsDirectory() = runBlocking {
        SystemFileSystem.createDirectories(Path(server, "solr"))
        val result = start("--user-managed")

        assertEquals(1, result.code, result.err)
        assertContains(result.err, "start.jar not found")
        assertFalse(SystemFileSystem.exists(Path(server, "logs")), "logs directory created for a failed start")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun withoutAnInstallationNothingIsWrittenBelowTheWorkingDirectory() = runBlocking {
        val before = SystemFileSystem.exists(Path("server"))
        val err = StringBuilder()
        val code = runCli(args = listOf("start", "--user-managed"), env = emptyMap(), out = {}, err = { err.append(it) }, platform = platform)

        assertEquals(1, code, err.toString())
        assertContains(err.toString(), "No Solr installation found")
        assertEquals(before, SystemFileSystem.exists(Path("server")))
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun startWritesThePidFileOfTheLaunchedProcess() = runBlocking {
        installSolr()
        start("--user-managed", "--port", "8984", env = mapOf("SOLR_PID_DIR" to install.toString()))

        val record = assertNotNull(PidFiles(install).readRecord(8984))
        assertTrue(record.pid in processes.processes)
    }

    @Test
    fun portAndMemoryFlagsReachTheJvm() = runBlocking {
        installSolr()
        start("--user-managed", "-p", "9000", "-m", "2g")
        assertContains(launched.command, "-Dsolr.port.listen=9000")
        assertContains(launched.command, "-Xmx2g")
        assertContains(launched.command, "-DSTOP.PORT=8000")
    }

    @Test
    fun jvmOptsAreSplitIntoArgumentsAndComeLast() = runBlocking {
        installSolr()
        start("--user-managed", "--jvm-opts", "-Dfoo=1 -Dbar=2")
        assertContains(launched.command, "-Dfoo=1")
        val command = launched.command
        assertTrue(command.indexOf("-Dbar=2") > command.indexOf("-Xss256k"))
    }

    @Test
    fun solrHomeWithSpacesStaysOneArgument() = runBlocking {
        installSolr()
        val home = Path(install, "my solr", "héllo")
        SystemFileSystem.createDirectories(home)
        start("--user-managed", "--solr-home", home.toString())
        assertContains(launched.command, "-Dsolr.solr.home=$home")
    }

    @Test
    fun sslPasswordsTravelInTheEnvironmentNotTheCommandLine() = runBlocking {
        installSolr()
        start(
            "--user-managed",
            env = mapOf(
                "SOLR_SSL_ENABLED" to "true",
                "SOLR_SSL_KEY_STORE" to "/k.p12",
                "SOLR_SSL_KEY_STORE_PASSWORD" to "top-secret",
            ),
        )
        assertFalse(launched.command.any { "top-secret" in it })
        assertEquals("top-secret", launched.env["SOLR_SSL_KEY_STORE_PASSWORD"])
        assertContains(launched.command, "--module=https")
    }

    @Test
    fun foregroundRunsWithTheConsoleOfTheCliAndReturnsTheExitCode() = runBlocking {
        installSolr()
        processes.foregroundExitCode = 3
        val result = start("--user-managed", "--foreground")

        assertEquals(3, result.code)
        assertFalse(launched.detached)
        assertFalse("-Dsolr.log.muteconsole" in launched.command)
        assertTrue(processes.processes.isEmpty(), "a foreground Solr is not detached")
    }

    @Test
    fun startFailsFastWhenJavaTooOld() = runBlocking {
        installSolr()
        platform.javaVersion = 17
        val result = start("--user-managed")

        assertEquals(1, result.code)
        assertContains(result.err, "Java 21")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun startFailsWhenJavaCannotBeRun() = runBlocking {
        installSolr()
        platform.javaVersion = null
        val result = start("--user-managed")
        assertEquals(1, result.code)
        assertContains(result.err, "java")
    }

    @Test
    fun startWarnsOnLowUlimit() = runBlocking {
        installSolr()
        platform.userLimits = UserLimits(openFiles = 1024, maxProcesses = 100_000)
        val result = start("--user-managed")

        assertEquals(0, result.code, result.err)
        assertContains(result.out + result.err, "open file limit is currently 1024")
    }

    @Test
    fun ulimitChecksCanBeSwitchedOff() = runBlocking {
        installSolr()
        platform.userLimits = UserLimits(openFiles = 1024)
        val result = start("--user-managed", env = mapOf("SOLR_ULIMIT_CHECKS_ENABLED" to "false"))
        assertFalse("limit" in result.out + result.err)
    }

    @Test
    fun startRefusesToRunAsRootWithoutForce() = runBlocking {
        installSolr()
        platform.elevated = true
        val result = start("--user-managed")
        assertEquals(1, result.code)
        assertContains(result.err, "root")
        assertEquals(emptyList(), processes.launched)

        assertEquals(0, start("--user-managed", "--force").code)
    }

    @Test
    fun startRefusesAPortThatIsInUse() = runBlocking {
        installSolr()
        processes.solr(10, 8983)
        val result = start("--user-managed")
        assertEquals(1, result.code)
        assertContains(result.err, "Port 8983 is already being used")
        assertContains(result.err, "pid: 10")
    }

    @Test
    fun startNeedsAServerDirectoryWithStartJar() = runBlocking {
        SystemFileSystem.createDirectories(Path(server, "solr"))
        val result = start("--user-managed")
        assertEquals(1, result.code)
        assertContains(result.err, "start.jar")
    }

    @Test
    fun startNeedsTheSolrHomeToExist() = runBlocking {
        installSolr()
        val result = start("--user-managed", "--solr-home", Path(install, "missing").toString())
        assertEquals(1, result.code)
        assertContains(result.err, "Solr home directory")
    }

    @Test
    fun userManagedStartCanRequireSolrXml() = runBlocking {
        installSolr(solrXml = false)
        assertEquals(0, start("--user-managed").code)
        processes.launched.clear()
        processes.processes.clear()

        val result = start("--user-managed", env = mapOf("SOLR_SOLR_XML_REQUIRED_ENABLED" to "true"))
        assertEquals(1, result.code)
        assertContains(result.err, "must contain a solr.xml")
    }

    @Test
    fun cloudModeIsTheDefault() = runBlocking {
        installSolr()
        start()
        assertContains(launched.command, "-Dsolr.zookeeper.server.enabled=true")
    }

    @Test
    fun invalidConfigurationIsAnErrorNotAStackTrace() = runBlocking {
        installSolr()
        val result = start("--user-managed", env = mapOf("SOLR_AUTH_TYPE" to "ntlm"))
        assertEquals(1, result.code)
        assertContains(result.err, "ntlm")
    }

    @Test
    fun startReportsASolrThatDoesNotComeOnline() = runBlocking {
        installSolr()
        platform.solrStatus = HttpStatusCode.ServiceUnavailable
        val result = start("--user-managed", "--wait", "3")

        assertEquals(1, result.code)
        assertContains(result.err, "did not come online in time")
        assertContains(result.err, "solr-8983-console.log")
    }

    @Test
    fun startReportsASolrThatDiedRightAway() = runBlocking {
        installSolr()
        processes.launchedProcessKeepsRunning = false
        val result = start("--user-managed", "--wait", "3")
        assertEquals(1, result.code)
        assertContains(result.err, "stopped right after it was started")
    }

    @Test
    fun aSolrThatAsksForCredentialsIsUp() = runBlocking {
        installSolr()
        platform.solrStatus = HttpStatusCode.Unauthorized
        assertEquals(0, start("--user-managed").code)
    }

    @Test
    fun startPollsTheSystemInfoOfTheLocalNode() = runBlocking {
        installSolr()
        start("--user-managed")
        assertEquals("http://127.0.0.1:8983/solr/admin/info/system", platform.requests.first())
    }

    @Test
    fun quietSetsTheLogLevelToWarn() = runBlocking {
        installSolr()
        start("--user-managed", "-q")
        assertContains(launched.command, "-Dsolr.log.level=WARN")
    }

    @Test
    fun startRefusesAPortThatSomethingListensOn() = runBlocking {
        installSolr()
        platform.portsInUse += 8983
        val result = start("--user-managed")

        assertEquals(1, result.code)
        assertContains(result.err, "Port 8983 is already being used")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun theEnvironmentOfTheCliReachesSolr() = runBlocking {
        installSolr()
        start("--user-managed", env = mapOf("SOLR_MODULES" to "sql"))
        assertEquals("sql", launched.env["SOLR_MODULES"])
    }

    @Test
    fun systemPropertiesPassThroughDashD() = runBlocking {
        installSolr()
        start("--user-managed", "-Dsolr.modules=sql", "-Dsolr.ui.headers.csp.connect-src.urls=http://a/b,https://c/d")
        val command = launched.command
        assertContains(command, "-Dsolr.modules=sql")
        assertContains(command, "-Dsolr.ui.headers.csp.connect-src.urls=http://a/b,https://c/d")
        assertTrue(command.indexOf("-Dsolr.modules=sql") > command.indexOf("-Xss256k"))
    }

    @Test
    fun solrHomeInsideTheExampleDirectoryLogsNextToItWithTheServerLog4jConfig() = runBlocking {
        installSolr()
        val home = Path(install, "example", "cloud", "node1", "solr")
        SystemFileSystem.createDirectories(home)
        start("--user-managed", "--solr-home", home.toString(), env = mapOf("SOLR_LOGS_DIR" to "/elsewhere"))

        val logs = Path(install, "example", "cloud", "node1", "solr", "..", "logs").toString()
        assertContains(launched.command, "-Dsolr.logs.dir=$logs")
        assertContains(launched.command, "-Dlog4j.configurationFile=" + Path(server, "resources", "log4j2.xml"))
        assertEquals(Path(logs, "solr-8983-console.log").toString(), launched.logFile)
    }

    @Test
    fun solrHomeOutsideTheExampleDirectoryKeepsTheLogsDir() = runBlocking {
        installSolr()
        val home = Path(install, "examples-not", "solr")
        SystemFileSystem.createDirectories(home)
        start("--user-managed", "--solr-home", home.toString())

        assertContains(launched.command, "-Dsolr.logs.dir=" + Path(server, "logs"))
        assertFalse(launched.command.any { it.startsWith("-Dlog4j.configurationFile=") })
    }

    @Test
    fun startWithoutAnyInstallationSaysSo() = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(listOf("start"), env = emptyMap(), out = { out.append(it) }, err = { err.append(it) }, platform = platform)
        assertEquals(1, code)
        assertEquals(emptyList(), processes.launched)
        assertTrue(err.isNotEmpty())
        assertEquals("", SolrArguments.portArgument(1).take(0))
    }
}
