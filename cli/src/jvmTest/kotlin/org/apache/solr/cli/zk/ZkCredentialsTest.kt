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
import java.net.InetSocketAddress
import java.nio.file.Files
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlinx.coroutines.runBlocking
import org.apache.zookeeper.server.NIOServerCnxnFactory
import org.apache.zookeeper.server.ZooKeeperServer
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.Timeout

/** `solr.zk.creds-and-acls` against a real ZooKeeper, without touching the JVM's system properties. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Timeout(60)
class ZkCredentialsTest {

    private val base: File = Files.createTempDirectory("solr-cli-zk-acl").toFile()
    private lateinit var server: ZooKeeperServer
    private lateinit var factory: NIOServerCnxnFactory
    private val address get() = "127.0.0.1:${factory.localPort}"

    @BeforeAll
    fun startZooKeeper() {
        val dataDir = File(base, "zk").apply { mkdirs() }
        server = ZooKeeperServer(dataDir, dataDir, 2000)
        factory = NIOServerCnxnFactory().apply {
            configure(InetSocketAddress("127.0.0.1", 0), 100)
            startup(server)
        }
    }

    @AfterAll
    fun stopZooKeeper() {
        factory.shutdown()
        server.shutdown()
        base.deleteRecursively()
    }

    private val digest = listOf(
        "-DzkCredentialsInjector=org.apache.solr.common.cloud.VMParamsZkCredentialsInjector",
        "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider",
        "-DzkACLProvider=org.apache.solr.common.cloud.DigestZkACLProvider",
    )

    private fun connect(credsAndAcls: List<String>) =
        SolrJZkClient.connect(address, timeoutMs = 15_000, credsAndAcls = credsAndAcls)

    @Test
    fun theDigestAccountsOfACredentialsFileGuardWhatTheyCreate() = runBlocking {
        val file = File(base, "zk-credentials.properties").apply {
            writeText("zkDigestUsername=zk-admin\nzkDigestPassword=pw1\nzkDigestReadonlyUsername=zk-readonly\nzkDigestReadonlyPassword=pw2\n")
        }
        connect(digest + "-DzkDigestCredentialsFile=${file.path}").use { it.mkroot("/guarded/child", ignoreExisting = false) }

        connect(digest + "-DzkDigestCredentialsFile=${file.path}").use { assertEquals(listOf("child"), it.children("/guarded")) }
        val anonymous = assertFailsWith<ZkException> { connect(emptyList()).use { it.children("/guarded") } }
        assertContains(anonymous.message.orEmpty(), "NoAuth")

        val readonly = digest + listOf("-DzkDigestUsername=zk-readonly", "-DzkDigestPassword=pw2")
        connect(readonly).use { zk ->
            assertEquals(listOf("child"), zk.children("/guarded"))
            val write = assertFailsWith<ZkException> { zk.mkroot("/guarded/other", ignoreExisting = false) }
            assertContains(write.message.orEmpty(), "NoAuth")
        }
    }

    @Test
    fun withoutOptionsZooKeeperIsOpen() = runBlocking {
        connect(emptyList()).use { it.mkroot("/open", ignoreExisting = true) }
        connect(emptyList()).use { assertEquals(emptyList(), it.children("/open")) }
    }
}
