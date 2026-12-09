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

import kotlinx.serialization.json.Json
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.writeString
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class ZookeeperCommandTest {

    private val install = Path(SystemTemporaryDirectory, "solr-cli-zk-${Random.nextLong().toULong()}")
    private val platform = FakePlatformServices()
    private val zk = platform.zk

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    init {
        platform.answer = { call ->
            when {
                call.url.endsWith("/solr/admin/info/system") -> """{"mode":"solrcloud","zkHost":"zk1:2181/solr"}"""
                else -> null
            }
        }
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

    private fun solr(vararg args: String, env: Map<String, String> = emptyMap()): Result = runBlocking {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = mapOf("SOLR_PORT" to "8999", "SOLR_INSTALL_DIR" to install.toString()) + env,
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        Result(code, out.toString(), err.toString())
    }

    @Test
    fun lsPrintsTheListingOfTheGivenZooKeeper() {
        zk.nodes["/aliases.json"] = "{}"
        val result = solr("zk", "ls", "/", "-z", "h:2181")
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("h:2181"), platform.zkConnections)
        assertEquals(listOf("ls / recursive=false"), zk.operations)
        assertContains(result.out, "aliases.json")
        assertTrue(zk.closed)
    }

    @Test
    fun lsPrintsJsonOnRequest() {
        zk.nodes["/configs/films/solrconfig.xml"] = "<config/>"
        zk.nodes["/aliases.json"] = "{}"
        val flat = solr("zk", "ls", "/", "-z", "h:2181", "--output", "json")
        assertEquals(0, flat.code, flat.all)
        assertEquals(listOf("aliases.json", "configs"), Json.decodeFromString<List<String>>(flat.out))
        val tree = solr("zk", "ls", "/configs", "-r", "-z", "h:2181", "--output", "json")
        assertEquals(listOf("/configs/films", "/configs/films/solrconfig.xml"), Json.decodeFromString<List<String>>(tree.out))
    }

    @Test
    fun theZooKeeperCredentialsAndAclsReachTheConnection() {
        val options = "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider -DzkDigestUsername=zk-admin"
        val result = solr("zk", "ls", "/", "-z", "h:2181", env = mapOf("SOLR_ZK_CREDS_AND_ACLS" to options))
        assertEquals(0, result.code, result.all)
        assertEquals(
            listOf(listOf("-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider", "-DzkDigestUsername=zk-admin")),
            platform.zkCredsAndAcls,
        )
    }

    @Test
    fun theZooKeeperOfAGivenSolrIsUsed() {
        val result = solr("zk", "ls", "/", "--recursive", "-s", "http://h:8983")
        assertEquals(0, result.code, result.all)
        assertEquals("http://h:8983/solr/admin/info/system", platform.calls.single().url)
        assertEquals(listOf("zk1:2181/solr"), platform.zkConnections)
        assertEquals(listOf("ls / recursive=true"), zk.operations)
    }

    @Test
    fun withoutConnectionTheLocalSolrIsAsked() {
        val result = solr("zk", "ls", "/")
        assertEquals(0, result.code, result.all)
        assertContains(result.err, "assuming solr url is http://127.0.0.1:8999.")
        assertEquals("http://127.0.0.1:8999/solr/admin/info/system", platform.calls.single().url)
    }

    @Test
    fun theZkHostSettingIsHonored() {
        val result = solr("zk", "ls", "/", env = mapOf("SOLR_ZK_HOST" to "e:2181"))
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("e:2181"), platform.zkConnections)
        assertEquals(emptyList(), platform.calls)
    }

    @Test
    fun solrConnectionTakesAUrlOrAZooKeeper() {
        solr("zk", "ls", "/", "--solr-connection", "http://h:8983/solr")
        solr("zk", "ls", "/", "--solr-connection", "z:2181")
        assertEquals(listOf("zk1:2181/solr", "z:2181"), platform.zkConnections)
    }

    @Test
    fun connectionOptionsAreMutuallyExclusive() {
        val result = solr("create", "-c", "films", "--solr-url", "http://h:8983", "-z", "h:2181")
        assertEquals(1, result.code)
        assertTrue(Regex("(mutually exclusive|already been selected).*(--solr-url|--zk-host|-z|-s)").containsMatchIn(result.err), result.err)
    }

    @Test
    fun cpSaysWhatItCopies() {
        val result = solr("zk", "cp", "myfile.txt", "zk:/myfile.txt", "-z", "h:2181")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Copying from 'myfile.txt' to 'zk:/myfile.txt'. ZooKeeper at h:2181")
        assertEquals(listOf("cp myfile.txt -> zk:/myfile.txt recursive=false"), zk.operations)
    }

    @Test
    fun cpWithoutAZooKeeperSideIsRefused() {
        val result = solr("zk", "cp", "a.txt", "b.txt", "-z", "h:2181")
        assertEquals(1, result.code)
        assertContains(result.err, "must be prefixed with 'zk:'")
        assertEquals(emptyList(), zk.operations)
    }

    @Test
    fun cpWithSolrHomeSaysSoWhenVerbose() {
        val home = Path(install, "home")
        SystemFileSystem.createDirectories(home)
        SystemFileSystem.sink(Path(home, "solr.xml")).buffered().use { it.writeString("<solr/>") }
        val result = solr("zk", "cp", "a.txt", "zk:/a.txt", "-z", "h:2181", "--verbose", "--solr-home", home.toString())
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Using SolrHome: $home")
    }

    @Test
    fun mvAndRmWorkOnZnodes() {
        solr("zk", "mv", "zk:/a.txt", "/b.txt", "-z", "h:2181")
        solr("zk", "rm", "-r", "zk:/configs/films", "-z", "h:2181").also {
            assertContains(it.out, "Removing ZooKeeper node /configs/films from ZooKeeper at h:2181 recursive: true")
        }
        assertEquals(listOf("mv /a.txt -> /b.txt", "rm /configs/films recursive=true"), zk.operations)
    }

    @Test
    fun mvRefusesLocalFiles() {
        val result = solr("zk", "mv", "file:/a.txt", "/b.txt", "-z", "h:2181")
        assertEquals(1, result.code)
        assertContains(result.err, "operates on znodes and 'file:' has been specified")
    }

    @Test
    fun uploadFindsABundledConfigset() {
        val conf = Path(install, "server", "solr", "configsets", "_default", "conf")
        SystemFileSystem.createDirectories(conf)
        SystemFileSystem.sink(Path(conf, "solrconfig.xml")).buffered().use { it.writeString("<config/>") }
        val result = solr("zk", "upload", "--conf-name", "films", "--conf-dir", "_default", "-z", "h:2181")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Uploading")
        assertEquals(listOf("upload $conf as films"), zk.operations)
    }

    @Test
    fun uploadRefusesAForbiddenFileType() {
        val conf = Path(install, "server", "solr", "configsets", "_default", "conf")
        SystemFileSystem.createDirectories(Path(conf, "lib"))
        SystemFileSystem.sink(Path(conf, "solrconfig.xml")).buffered().use { it.writeString("<config/>") }
        SystemFileSystem.sink(Path(conf, "lib", "evil.jar")).buffered().use { it.writeString("PK") }
        platform.mimeTypes = mapOf("evil.jar" to "application/zip")
        val result = solr("zk", "upload", "--conf-name", "films", "--conf-dir", "_default", "-z", "h:2181")
        assertEquals(1, result.code)
        assertContains(result.err, "Not uploading file ${Path(conf, "lib", "evil.jar")} to configset")
        assertContains(result.err, "forbidden mime type application/zip")
        assertEquals(emptyList(), zk.operations)
    }

    @Test
    fun uploadAllowsTypesTheSettingDoesNotForbid() {
        val conf = Path(install, "server", "solr", "configsets", "_default", "conf")
        SystemFileSystem.createDirectories(conf)
        SystemFileSystem.sink(Path(conf, "solrconfig.xml")).buffered().use { it.writeString("<config/>") }
        SystemFileSystem.sink(Path(conf, "data.zip")).buffered().use { it.writeString("PK") }
        platform.mimeTypes = mapOf("data.zip" to "application/zip")
        val result = solr(
            "zk", "upload", "--conf-name", "films", "--conf-dir", "_default", "-z", "h:2181",
            env = mapOf("SOLR_CONFIGSET_UPLOAD_MIMETYPES_FORBIDDEN" to "text/x-shellscript"),
        )
        assertEquals(0, result.code, result.all)
        assertEquals(listOf("upload $conf as films"), zk.operations)
    }

    @Test
    fun uploadOfAMissingDirectoryIsRefused() {
        val result = solr("zk", "upload", "--conf-name", "films", "--conf-dir", "/asdf", "-z", "h:2181")
        assertEquals(1, result.code)
        assertContains(result.err, "Specified configuration directory /asdf not found!")
    }

    @Test
    fun downloadWritesToTheGivenDirectory() {
        val result = solr("zk", "download", "--conf-name", "_default", "--conf-dir", "down", "-z", "h:2181")
        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Downloading")
        assertEquals(listOf("download _default to down"), zk.operations)
    }

    @Test
    fun mkrootIgnoresAnExistingPathUnlessToldOtherwise() {
        solr("zk", "mkroot", "/solr", "-z", "h:2181")
        solr("zk", "mkroot", "/solr", "--fail-on-exists", "-z", "h:2181")
        assertEquals(listOf("mkroot /solr ignoreExisting=true", "mkroot /solr ignoreExisting=false"), zk.operations)
    }

    @Test
    fun updateAclsTakesAZnode() {
        solr("zk", "updateacls", "/configs", "-z", "h:2181")
        assertEquals(listOf("updateacls /configs"), zk.operations)
    }

    @Test
    fun clusterSetsOrRemovesAProperty() {
        solr("zk", "cluster", "--property", "urlScheme", "--value", "https", "-z", "h:2181")
        solr("zk", "cluster", "--property", "urlScheme", "-z", "h:2181")
        assertEquals(listOf("cluster urlScheme=https", "cluster urlScheme=null"), zk.operations)
    }

    @Test
    fun aZooKeeperFailureEndsWithExitCodeOne() {
        zk.failWith = "ZooKeeper did not respond within the connection timeout."
        val result = solr("zk", "ls", "/", "-z", "127.0.0.1:1")
        assertEquals(1, result.code)
        assertContains(result.err, "ZooKeeper did not respond within the connection timeout")
    }

    @Test
    fun httpCommandsFindASolrThroughZooKeeper() {
        zk.nodes["/live_nodes/n1:8983_solr"] = ""
        zk.nodes["/clusterprops.json"] = """{"urlScheme":"https"}"""
        platform.answer = { call ->
            when {
                call.url.endsWith("/admin/info/system") -> """{"mode":"solrcloud"}"""
                call.url.endsWith("/api/collections/films") -> """{"properties":{"configName":"films"}}"""
                else -> "{}"
            }
        }
        val result = solr("delete", "-c", "films", "-z", "h:2181")
        assertEquals(0, result.code, result.all)
        assertTrue(platform.calls.all { it.url.startsWith("https://n1:8983/") }, platform.calls.joinToString { it.url })
    }

    @Test
    fun atATerminalOnlyARecursiveRemoveAsksFirst() {
        platform.interactive = true
        platform.lines += "no"
        val refused = solr("zk", "rm", "-r", "/configs/films", "-z", "h:2181")
        assertEquals(1, refused.code, refused.all)
        assertContains(refused.out, "Remove /configs/films and everything below it from ZooKeeper? [y/N] ")
        assertEquals(0, solr("zk", "rm", "/a.txt", "-z", "h:2181").code)
        assertEquals(listOf("rm /a.txt recursive=false"), zk.operations)
    }
}
