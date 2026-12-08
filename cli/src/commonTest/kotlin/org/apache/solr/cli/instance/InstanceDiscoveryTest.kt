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
import kotlinx.coroutines.test.runTest
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import org.apache.solr.cli.domain.SolrProcess
import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.platform.ProcessInfo
import org.apache.solr.cli.testing.FakeProcessManager

class InstanceDiscoveryTest {

    private val dir = Path(SystemTemporaryDirectory, "solr-cli-discovery-${Random.nextLong().toULong()}")
    private val pidFiles = PidFiles(dir)
    private val processes = FakeProcessManager()
    private val discovery = InstanceDiscovery(processes, pidFiles)

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(dir)) {
            SystemFileSystem.list(dir).forEach { SystemFileSystem.delete(it) }
            SystemFileSystem.delete(dir)
        }
    }

    @Test
    fun findUsesAVerifiedPidFile() = runTest {
        processes.solr(10, 8983)
        pidFiles.write(8983, 10, startTimeMillis = 1_000)
        assertEquals(SolrProcess(10, 8983, UrlScheme.http), discovery.find(8983))
    }

    @Test
    fun findFallsBackToScanningProcessesWithoutAPidFile() = runTest {
        processes.solr(11, 8984)
        assertEquals(SolrProcess(11, 8984, UrlScheme.http), discovery.find(8984))
    }

    @Test
    fun theStartCommandLineOfSolrNamesThePortWithSolrPortListen() {
        assertEquals("-Dsolr.port.listen=8983", SolrArguments.portArgument(8983))
        assertEquals(8984, SolrArguments.port(listOf("-server", "-Dsolr.port.listen=8984", "-jar", "start.jar")))
        assertEquals(8983, SolrArguments.port(listOf("-Djetty.port=9999")), "the old name is not used by Solr any more")
    }

    @Test
    fun findDoesNotConfuseAPortWithOneThatStartsTheSame() = runTest {
        processes.solr(12, 89831)
        assertNull(discovery.find(8983))
    }

    @Test
    fun aStalePidFileOfAnUnrelatedProcessIsNeverReturned() = runTest {
        processes.processes[99] = ProcessInfo(99, "/usr/bin/java", listOf("-jar", "other.jar"), 1_000)
        pidFiles.write(8983, 99, startTimeMillis = 1_000)
        assertNull(discovery.find(8983))
        assertEquals(emptyList(), discovery.findAll())
        assertEquals(listOf(8983), discovery.stalePorts())
    }

    @Test
    fun findAllMergesPidFilesAndScannedProcessesWithoutDuplicates() = runTest {
        processes.solr(10, 8983)
        processes.solr(11, 7574)
        pidFiles.write(8983, 10, startTimeMillis = 1_000)
        assertEquals(
            setOf(SolrProcess(10, 8983, UrlScheme.http), SolrProcess(11, 7574, UrlScheme.http)),
            discovery.findAll().toSet(),
        )
        assertEquals(emptyList(), discovery.stalePorts())
    }

    @Test
    fun anotherJettyApplicationIsNotTakenForSolr() = runTest {
        processes.processes[20] = ProcessInfo(20, "/usr/bin/java", listOf("-Djetty.home=/opt/app", "-jar", "start.jar"), 1_000)
        assertEquals(emptyList(), discovery.findAll())
        assertNull(discovery.find(8983))
    }

    @Test
    fun theSchemeFollowsTheJettyModule() = runTest {
        processes.processes[10] = ProcessInfo(
            10, "/usr/bin/java", listOf("-Dsolr.port.listen=8983", "-jar", "start.jar", "--module=https"), 1_000,
        )
        assertEquals(UrlScheme.https, discovery.find(8983)?.scheme)
    }

    @Test
    fun withoutPidDirectoryOnlyTheProcessScanIsUsed() = runTest {
        processes.solr(10, 8983)
        assertEquals(listOf(SolrProcess(10, 8983, UrlScheme.http)), InstanceDiscovery(processes, null).findAll())
    }

    @Test
    fun localUrlIsAWellFormedUrlOfTheScheme() {
        assertEquals("http://127.0.0.1:8983/solr", SolrProcess(1, 8983, UrlScheme.http).localUrl)
        assertEquals("https://127.0.0.1:8984/solr", SolrProcess(1, 8984, UrlScheme.https).localUrl)
    }
}
