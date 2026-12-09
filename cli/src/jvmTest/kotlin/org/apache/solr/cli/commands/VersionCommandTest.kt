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

import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlinx.coroutines.test.runTest
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import kotlinx.io.buffered
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class VersionCommandTest {

    private val installDir = Path(SystemTemporaryDirectory, "solr-cli-version-${Random.nextLong().toULong()}")
    private val libDir = Path(installDir, "server", "solr-webapp", "webapp", "WEB-INF", "lib")

    @AfterTest
    fun cleanup() {
        if (SystemFileSystem.exists(installDir)) deleteRecursively(installDir)
    }

    private fun deleteRecursively(path: Path) {
        if (SystemFileSystem.metadataOrNull(path)?.isDirectory == true) {
            SystemFileSystem.list(path).forEach(::deleteRecursively)
        }
        SystemFileSystem.delete(path)
    }

    private fun installWithCore(jar: String) {
        SystemFileSystem.createDirectories(libDir)
        SystemFileSystem.sink(Path(libDir, jar)).buffered().use { it.writeString("x") }
        SystemFileSystem.sink(Path(libDir, "solr-solrj-9.9.9.jar")).buffered().use { it.writeString("x") }
    }

    private val platform = FakePlatformServices().apply {
        answer = { """{"lucene":{"solr-impl-version":"11.0.1"}}""" }
    }

    private suspend fun run(vararg args: String): Triple<Int, String, String> {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = mapOf("SOLR_INSTALL_DIR" to installDir.toString()),
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        return Triple(code, out.toString(), err.toString())
    }

    @Test
    fun versionFlagPrintsTheVersionOfTheSolrCoreJar() = runTest {
        installWithCore("solr-core-11.2.3.jar")
        val (code, out, err) = run("--version")
        assertEquals(0, code, err)
        assertEquals("Client version: 11.2.3", out.trim())
    }

    @Test
    fun snapshotVersionsAreKept() = runTest {
        installWithCore("solr-core-11.0.0-SNAPSHOT.jar")
        assertEquals("Client version: 11.0.0-SNAPSHOT", run("--version").second.trim())
    }

    @Test
    fun versionCommandPrintsTheSameVersion() = runTest {
        installWithCore("solr-core-11.2.3.jar")
        val (code, out, err) = run("version")
        assertEquals(0, code, err)
        assertEquals("Client version: 11.2.3", out.trim())
    }

    @Test
    fun jsonOutputHasBothVersions() = runTest {
        installWithCore("solr-core-11.2.3.jar")
        val (code, out, err) = run("version", "--output", "json", "--solr-url", "http://h:8983")
        assertEquals(0, code, err)
        assertEquals("{\n    \"client\": \"11.2.3\",\n    \"server\": \"11.0.1\"\n}", out.trim())
        assertEquals("{\n    \"client\": \"11.2.3\"\n}", run("version", "--output", "json").second.trim())
    }

    @Test
    fun withASolrUrlTheServerVersionFollows() = runTest {
        installWithCore("solr-core-11.2.3.jar")
        val (code, out, err) = run("version", "--solr-url", "http://h:8983")
        assertEquals(0, code, err)
        assertEquals(listOf("Client version: 11.2.3", "Server version: 11.0.1"), out.trim().lines())
        assertEquals(listOf("http://h:8983/solr/admin/info/system"), platform.requests)
    }

    @Test
    fun withoutAnInstallationTheVersionIsAnError() = runTest {
        val (code, _, err) = run("--version")
        assertEquals(1, code)
        assertContains(err, "No Solr installation")
    }
}
