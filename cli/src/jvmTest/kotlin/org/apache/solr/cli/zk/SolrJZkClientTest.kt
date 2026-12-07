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

package org.apache.solr.cli.zk

import java.io.File
import java.net.ServerSocket
import java.nio.file.Files
import java.net.InetSocketAddress
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.apache.zookeeper.server.NIOServerCnxnFactory
import org.apache.zookeeper.server.ZooKeeperServer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(60)
class SolrJZkClientTest {

    private val base: File = Files.createTempDirectory("solr-cli-zk").toFile()
    private lateinit var server: ZooKeeperServer
    private lateinit var factory: NIOServerCnxnFactory
    private lateinit var zk: ZkClient
    private lateinit var work: File

    @BeforeAll
    fun startZooKeeper() {
        val dataDir = File(base, "zk").apply { mkdirs() }
        server = ZooKeeperServer(dataDir, dataDir, 2000)
        factory = NIOServerCnxnFactory().apply {
            configure(InetSocketAddress("127.0.0.1", 0), 100)
            startup(server)
        }
        zk = SolrJZkClient.connect("127.0.0.1:${factory.localPort}", timeoutMs = 15_000)
    }

    @AfterAll
    fun stopZooKeeper() {
        if (::zk.isInitialized) zk.close()
        if (::factory.isInitialized) factory.shutdown()
        if (::server.isInitialized) server.shutdown()
        base.deleteRecursively()
    }

    @BeforeEach
    fun workDir() {
        work = Files.createTempDirectory(base.toPath(), "work").toFile()
    }

    @AfterEach
    fun cleanZooKeeper() = runBlocking {
        zk.children("/").filterNot { it == "zookeeper" }.forEach { zk.rm("/$it", recursive = true) }
    }

    private fun configset(dir: File): File = dir.apply {
        File(this, "solrconfig.xml").apply { parentFile.mkdirs() }.writeText("<config/>")
        File(this, "lang/stopwords.txt").apply { parentFile.mkdirs() }.writeText("a\nthe\n")
    }

    @Test
    fun aConfigsetRoundTripsThroughZooKeeper(): Unit = runBlocking {
        zk.uploadConfig(configset(File(work, "conf")).path, "films")
        assertEquals(listOf("films"), zk.children("/configs"))
        assertEquals("<config/>", zk.data("/configs/films/solrconfig.xml")!!.decodeToString())

        val down = File(work, "down")
        zk.downloadConfig("films", down.path)
        assertEquals("a\nthe\n", File(down, "conf/lang/stopwords.txt").readText())
    }

    @Test
    fun uploadFromDirectoryWithSpaces(): Unit = runBlocking {
        zk.uploadConfig(configset(File(work, "my conf dir")).path, "spaces")
        assertEquals("<config/>", zk.data("/configs/spaces/solrconfig.xml")!!.decodeToString())
    }

    @Test
    fun filesAreCopiedToZooKeeperAndBack(): Unit = runBlocking {
        val file = File(work, "myfile.txt").apply { writeText("hello") }
        zk.cp(ZkTarget.parse(file.path), ZkTarget.parse("zk:/myfile.txt"), recursive = false)
        assertEquals("hello", zk.data("/myfile.txt")!!.decodeToString())

        val back = File(work, "back/")
        zk.cp(ZkTarget.parse("zk:/"), ZkTarget.parse(back.path + File.separator), recursive = true)
        assertEquals("hello", File(back, "myfile.txt").readText())
    }

    @Test
    fun theRootAndZooKeepersOwnTreeAreNeverRemoved(): Unit = runBlocking {
        listOf("/", "/zookeeper", "/zookeeper/quota").forEach { path ->
            val e = assertFailsWith<ZkException> { zk.rm(path, recursive = true) }
            assertContains(e.message!!, "You may not remove")
        }
        assertTrue("zookeeper" in zk.children("/"))
    }

    @Test
    fun aZnodeWithChildrenIsOnlyRemovedRecursively(): Unit = runBlocking {
        zk.mkroot("/a/b", ignoreExisting = false)
        val e = assertFailsWith<ZkException> { zk.rm("/a", recursive = false) }
        assertContains(e.message!!, "has children and recursive has NOT been specified")
        zk.rm("/a", recursive = true)
        assertNull(zk.data("/a"))
    }

    @Test
    fun mvRenamesAZnode(): Unit = runBlocking {
        zk.cp(ZkTarget.parse(File(work, "f.txt").apply { writeText("x") }.path), ZkTarget.parse("zk:/f.txt"), recursive = false)
        zk.mv("/f.txt", "/g.txt")
        assertNull(zk.data("/f.txt"))
        assertEquals("x", zk.data("/g.txt")!!.decodeToString())
    }

    @Test
    fun mkrootRefusesAnExistingPathUnlessIgnored(): Unit = runBlocking {
        zk.mkroot("/chroot", ignoreExisting = false)
        assertFailsWith<ZkException> { zk.mkroot("/chroot", ignoreExisting = false) }
        zk.mkroot("/chroot", ignoreExisting = true)
        assertEquals(emptyList(), zk.children("/chroot"))
    }

    @Test
    fun lsListsNestedZnodesWhenRecursive(): Unit = runBlocking {
        zk.mkroot("/x/y", ignoreExisting = false)
        assertContains(zk.ls("/", recursive = true), "y")
        assertFalse("y" in zk.ls("/", recursive = false).lines().map { it.trim() })
    }

    @Test
    fun aMissingZnodeHasNoChildrenAndNoData(): Unit = runBlocking {
        assertEquals(emptyList(), zk.children("/missing"))
        assertNull(zk.data("/missing"))
    }

    @Test
    fun clusterPropertiesAreSetAndRemoved(): Unit = runBlocking {
        zk.setClusterProperty("urlScheme", "https")
        assertContains(zk.data("/clusterprops.json")!!.decodeToString(), "\"urlScheme\":\"https\"")
        zk.setClusterProperty("urlScheme", null)
        assertFalse("urlScheme" in zk.data("/clusterprops.json")!!.decodeToString())
    }

    @Test
    fun anUnreachableZooKeeperTimesOut() {
        val port = ServerSocket(0).use { it.localPort }
        val e = assertFailsWith<ZkException> { SolrJZkClient.connect("127.0.0.1:$port", timeoutMs = 1_000) }
        assertContains(e.message!!, "ZooKeeper did not respond within the connection timeout")
    }
}
