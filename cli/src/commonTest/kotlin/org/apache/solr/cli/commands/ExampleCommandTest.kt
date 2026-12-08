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
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import kotlin.io.encoding.Base64
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.files.SystemTemporaryDirectory
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.apache.solr.cli.platform.LaunchSpec
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class ExampleCommandTest {

    private val install = Path(SystemTemporaryDirectory, "solr-cli-example-${Random.nextLong().toULong()}")
    private val server = Path(install, "server")
    private val example = Path(install, "example")
    private val platform = FakePlatformServices()
    private val processes = platform.processes

    /** Collections the fake cluster has; creating one adds it. */
    private val collections = mutableListOf<String>()

    /** Cores the fake user-managed node has. */
    private val cores = mutableListOf<String>()

    private class Result(val code: Int, val out: String, val err: String) {
        val all get() = out + err
    }

    private fun file(path: Path, text: String = "") {
        SystemFileSystem.createDirectories(path.parent!!)
        SystemFileSystem.sink(path).buffered().use { it.writeString(text) }
    }

    private fun installSolr() {
        file(Path(server, "start.jar"))
        file(Path(server, "solr", "solr.xml"), "<solr/>")
        file(Path(server, "solr", "zoo.cfg"), "tickTime=2000")
        file(Path(server, "solr", "configsets", "_default", "conf", "solrconfig.xml"), "<config/>")
        file(Path(server, "solr", "configsets", "sample_techproducts_configs", "conf", "solrconfig.xml"), "<config/>")
        file(Path(example, "exampledocs", "ipod.xml"), "<add><doc/></add>")
        file(Path(example, "exampledocs", "mem.xml"), "<add><doc/></add>")
        file(Path(example, "exampledocs", "books.csv"), "id")
        file(Path(example, "films", "films.json"), "[{\"id\":\"1\"}]")
    }

    init {
        platform.answer = { call ->
            val path = call.url.substringAfter("://").substringAfter('/').substringBefore('?')
            when {
                path == "solr/admin/info/system" -> buildJsonObject {
                    put("mode", "solrcloud")
                    put("core_root", Path(server, "solr").toString())
                }.toString()
                path == "api/collections" && call.method == "POST" -> {
                    collections += Regex("\"name\":\"([^\"]+)\"").find(call.body)!!.groupValues[1]
                    "{}"
                }
                path == "api/collections" -> collections.joinToString(",", """{"collections":[""", "]}") { "\"$it\"" }
                path == "api/cluster/nodes" -> {
                    val nodes = processes.processes.size
                    (1..nodes).joinToString(",", """{"nodes":[""", "]}") { "\"n$it\"" }
                }
                path == "api/configsets" && call.method == "GET" -> """{"configSets":["_default"]}"""
                path.startsWith("api/cores/") -> {
                    val name = path.substringAfterLast('/')
                    if (name in cores) """{"status":{"$name":{"name":"$name"}}}""" else """{"status":{"$name":{}}}"""
                }
                path == "api/cores" -> {
                    cores += Regex("\"name\":\"([^\"]+)\"").find(call.body)!!.groupValues[1]
                    "{}"
                }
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

    private suspend fun run(vararg args: String, env: Map<String, String> = emptyMap()): Result {
        val out = StringBuilder()
        val err = StringBuilder()
        val code = runCli(
            args = listOf("start", "example") + args,
            env = mapOf("SOLR_INSTALL_DIR" to install.toString()) + env,
            out = { out.append(it) },
            err = { err.append(it) },
            platform = platform,
        )
        return Result(code, out.toString(), err.toString())
    }

    private fun read(path: Path) = SystemFileSystem.source(path).buffered().use { it.readString() }

    private fun zkNode(path: String) = platform.zk.nodes[path] ?: error("$path was not written")

    private fun LaunchSpec.port() = command.single { it.startsWith("-Dsolr.port.listen=") }.substringAfter('=').toInt()

    private fun LaunchSpec.property(name: String) = command.singleOrNull { it.startsWith("-D$name=") }?.substringAfter('=')

    private fun posts(suffix: String) = platform.calls.filter { it.method == "POST" && it.url.endsWith(suffix) }

    private fun basic(credentials: String) = "Basic " + Base64.encode(credentials.encodeToByteArray())

    @Test
    fun secureStartsTwoHttpsNodesWithAuthenticationAndZooKeeperAcls() = runBlocking {
        installSolr()
        val home = Path(install, "secure home")
        val result = run("secure", "--no-prompt", "--solr-home", home.toString())

        assertEquals(0, result.code, result.all)
        val password = Regex("Generated password: ([A-Za-z0-9]{20})").find(result.out)!!.groupValues[1]
        val tls = Path(home, "tls")
        assertEquals(listOf(tls.toString()), platform.selfSignedStores)
        val (node1, node2) = processes.launched
        assertEquals(listOf(8983, 8984), listOf(node1.port(), node2.port()))
        assertEquals("localhost:9983", node2.property("zkHost"))
        for (node in listOf(node1, node2)) {
            assertEquals(Path(tls, "solr-ssl.keystore.p12").toString(), node.property("solr.jetty.keystore"))
            assertEquals("org.apache.solr.common.cloud.DigestZkACLProvider", node.property("zkACLProvider"))
            assertEquals("127.0.0.1", node.property("solr.host.advertise") ?: node.property("host"))
            assertFalse(node.command.any { password in it }, "the password stays off the command line")
        }
        val security = zkNode("/security.json")
        assertContains(security, "\"blockUnknown\": true")
        assertTrue(platform.zkCredsAndAcls.isNotEmpty())
        assertTrue(platform.zkCredsAndAcls.all { options -> options.any { it.startsWith("-DzkACLProvider=") } })
        // the root znode exists before any node and needs the ACLs as well
        assertContains(platform.zk.operations, "updateacls /")
        // security.json is for the admin account alone: its ACLs are set with no read-only account known
        assertContains(platform.zk.operations, "updateacls /security.json")
        val adminOnly = platform.zkCredsAndAcls.last()
        assertContains(adminOnly, "-DzkDigestUsername=zk-admin")
        assertFalse(adminOnly.any { "Readonly" in it || "zkDigestCredentialsFile" in it }, adminOnly.toString())

        val create = posts("/api/collections").single()
        assertTrue(create.url.startsWith("https://localhost:8983/"), create.url)
        assertEquals(basic("admin:$password"), create.authorization)
        val updates = platform.calls.filter { "/techproducts/update" in it.url }
        assertTrue(updates.isNotEmpty())
        assertTrue(updates.all { it.authorization == basic("index:$password") })

        val config = read(Path(tls, "solr.yaml"))
        assertContains(config, "solr.auth.client-config:")
        assertContains(read(Path(tls, "basicAuth.conf")), "httpBasicAuthUser=admin")
        assertContains(result.out, "Two-node secure example is ready: https://localhost:8983/solr/ and https://localhost:8984/solr/")
        assertContains(result.out, "SOLR_CONFIG=")
    }

    @Test
    fun secureResetsWhatAnEarlierRunLeftInItsHome() = runBlocking {
        installSolr()
        val home = Path(install, "secure home")
        file(Path(home, "node1", "incomplete-file"), "left over")
        file(Path(home, "solr-8983.pid"), "4711")

        val result = run("secure", "--no-prompt", "--solr-home", home.toString())

        assertEquals(0, result.code, result.all)
        assertFalse(SystemFileSystem.exists(Path(home, "node1", "incomplete-file")))
    }

    @Test
    fun secureLeavesADirectoryThatIsNotItsOwnAlone() = runBlocking {
        installSolr()
        val home = Path(install, "my data")
        file(Path(home, "important.txt"), "keep me")

        val result = run("secure", "--no-prompt", "--solr-home", home.toString())

        assertEquals(1, result.code, result.all)
        assertContains(result.err, "important.txt")
        assertEquals("keep me", read(Path(home, "important.txt")))
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun secureNeedsItsOwnEmbeddedZooKeeperAndRefusesOtherHosts() = runBlocking {
        installSolr()
        assertContains(run("secure", "--no-prompt", "--user-managed").err, "requires its own embedded ZooKeeper")
        assertContains(run("secure", "--no-prompt", "-z", "zk1:2181").err, "requires its own embedded ZooKeeper")
        assertContains(run("secure", "--no-prompt", "--host", "other-host").err, "--host")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun cloudWithoutPromptStartsTwoNodesWithTheirOwnSolrHomes() = runBlocking {
        installSolr()
        val result = run("cloud", "--no-prompt")

        assertEquals(0, result.code, result.all)
        assertEquals(listOf(8983, 7574), processes.launched.map { it.port() })
        val node1 = Path(example, "cloud", "node1", "solr")
        val node2 = Path(example, "cloud", "node2", "solr")
        assertEquals(listOf(node1.toString(), node2.toString()), processes.launched.map { it.property("solr.solr.home") })
        assertTrue(SystemFileSystem.exists(Path(node2, "solr.xml")))
        assertTrue(SystemFileSystem.exists(Path(node2, "zoo.cfg")))
        assertEquals(null, processes.launched[0].property("zkHost"))
        assertEquals("localhost:9983", processes.launched[1].property("zkHost"))
        assertContains(result.out, "SolrCloud example running, please visit: http://localhost:8983/solr")
    }

    @Test
    fun cloudNodesOfTheExampleDirectoryLogNextToTheirHome() = runBlocking {
        installSolr()
        run("cloud", "--no-prompt")
        assertEquals(
            Path(example, "cloud", "node1", "solr", "..", "logs").toString(),
            processes.launched[0].property("solr.logs.dir"),
        )
    }

    @Test
    fun cloudNodesLogNextToTheirHomeEvenWithALogsDirSet() = runBlocking {
        installSolr()
        val home = Path(install, "my home")
        SystemFileSystem.createDirectories(home)
        run("cloud", "--no-prompt", "--solr-home", home.toString(), env = mapOf("SOLR_LOGS_DIR" to "/shared/logs"))
        assertEquals(
            listOf(Path(home, "node1", "solr", "..", "logs").toString(), Path(home, "node2", "solr", "..", "logs").toString()),
            processes.launched.map { it.property("solr.logs.dir") },
        )
    }

    @Test
    fun cloudOnAnotherPortUsesTheFollowingPorts() = runBlocking {
        installSolr()
        run("cloud", "--no-prompt", "-p", "9100")
        assertEquals(listOf(9100, 9101), processes.launched.map { it.port() })
        assertEquals("localhost:10100", processes.launched[1].property("zkHost"))
    }

    @Test
    fun cloudCreatesGettingstartedFromTheDefaultConfigset() = runBlocking {
        installSolr()
        val result = run("cloud", "--no-prompt")

        val upload = platform.calls.single { it.method == "PUT" }
        assertEquals("http://localhost:8983/api/configsets/gettingstarted", upload.url)
        val create = posts("/api/collections").single()
        assertContains(create.body, "\"numShards\":2")
        assertContains(create.body, "\"replicationFactor\":2")
        assertContains(create.body, "\"config\":\"gettingstarted\"")
        assertContains(result.out, "Created collection 'gettingstarted' with 2 shard(s), 2 replica(s)")
    }

    @Test
    fun cloudKeepsAnExistingCollection() = runBlocking {
        installSolr()
        collections += "gettingstarted"
        val result = run("cloud", "--no-prompt")

        assertEquals(0, result.code, result.all)
        assertEquals(emptyList(), posts("/api/collections"))
        assertContains(result.out, "Collection 'gettingstarted' already exists! Skipping collection creation step.")
    }

    @Test
    fun scriptInputsAnswerThePrompts() = runBlocking {
        installSolr()
        val result = run("cloud", "--script-inputs", "1,9200,\"films\",1,1,sample_techproducts_configs")

        assertEquals(0, result.code, result.all)
        assertEquals(listOf(9200), processes.launched.map { it.port() })
        val create = posts("/api/collections").single()
        assertContains(create.body, "\"name\":\"films\"")
        assertContains(create.body, "\"numShards\":1")
        assertContains(create.body, "\"replicationFactor\":1")
    }

    @Test
    fun scriptInputsLeftEmptyTakeTheDefaults() = runBlocking {
        installSolr()
        run("cloud", "--script-inputs", ",,,,,,")
        assertEquals(listOf(8983, 7574), processes.launched.map { it.port() })
        assertContains(posts("/api/collections").single().body, "\"name\":\"gettingstarted\"")
    }

    @Test
    fun aNodeCountOutOfRangeIsAskedAgain() = runBlocking {
        installSolr()
        val result = run("cloud", "--script-inputs", "9,1,9300")
        assertContains(result.out, "9 is too large!")
        assertEquals(listOf(9300), processes.launched.map { it.port() })
    }

    @Test
    fun aPortInUseIsAskedAgain() = runBlocking {
        installSolr()
        platform.portsInUse += 9400
        val result = run("cloud", "--script-inputs", "1,9400,9401")
        assertContains(result.out, "port 9400 is already being used")
        assertEquals(listOf(9401), processes.launched.map { it.port() })
    }

    @Test
    fun noPromptAndScriptInputsCannotBeCombined() = runBlocking {
        installSolr()
        val result = run("cloud", "--no-prompt", "--script-inputs", "1")
        assertNotEquals(0, result.code)
        assertContains(result.all, "Cannot use both --no-prompt and --script-inputs")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun jvmOptsReachEveryNode() = runBlocking {
        installSolr()
        run("cloud", "--no-prompt", "--jvm-opts", "-Dcustom.prop=helloworld")
        assertEquals(listOf("helloworld", "helloworld"), processes.launched.map { it.property("custom.prop") })
    }

    @Test
    fun cloudWithAnExternalZooKeeperGivesItToEveryNode() = runBlocking {
        installSolr()
        run("cloud", "--no-prompt", "-z", "zk1:2181/solr")
        assertEquals(listOf("zk1:2181/solr", "zk1:2181/solr"), processes.launched.map { it.property("zkHost") })
    }

    @Test
    fun techproductsStartsOneNodeWithItsModulesAndIndexesTheXmlDocs() = runBlocking {
        installSolr()
        val result = run("techproducts")

        assertEquals(0, result.code, result.all)
        val node = processes.launched.single()
        assertEquals(Path(server, "solr").toString(), node.property("solr.solr.home"))
        assertEquals("clustering,extraction,langid,ltr,scripting,sql", node.property("solr.modules"))
        assertEquals("true", node.property("solr.ltr.enabled"))
        assertEquals("http://localhost:8983/api/configsets/techproducts", platform.calls.single { it.method == "PUT" }.url)
        val updates = posts("/solr/techproducts/update")
        assertEquals(2, updates.size)
        assertTrue(updates.all { it.body == "<add><doc/></add>" })
        assertEquals(1, posts("/solr/techproducts/update?commit=true").size)
        assertContains(result.out, "Indexing tech product example docs from " + Path(example, "exampledocs"))
    }

    @Test
    fun techproductsPostsADocumentInItsOwnEncodingUnchanged() = runBlocking {
        installSolr()
        // 中文 in GB18030, which is no UTF-8
        val gb18030 = """<?xml version="1.0" encoding="GB18030"?><add><doc><field name="name">""".encodeToByteArray() +
            byteArrayOf(0xD6.toByte(), 0xD0.toByte(), 0xCE.toByte(), 0xC4.toByte()) +
            "</field></doc></add>".encodeToByteArray()
        SystemFileSystem.sink(Path(example, "exampledocs", "gb18030-example.xml")).buffered().use { it.write(gb18030) }

        val result = run("techproducts")

        assertEquals(0, result.code, result.all)
        assertTrue(posts("/solr/techproducts/update").any { it.bytes.contentEquals(gb18030) }, "the document's bytes reach Solr as they are")
    }

    @Test
    fun schemalessCreatesGettingstartedWithOneShard() = runBlocking {
        installSolr()
        run("schemaless")
        val create = posts("/api/collections").single()
        assertContains(create.body, "\"name\":\"gettingstarted\"")
        assertContains(create.body, "\"numShards\":1")
        assertContains(create.body, "\"replicationFactor\":1")
    }

    @Test
    fun filmsAddsItsSchemaAndParamsAndIndexesFilmsJson() = runBlocking {
        installSolr()
        val result = run("films")

        assertEquals(0, result.code, result.all)
        val schema = posts("/solr/films/schema")
        assertEquals(2, schema.size)
        assertContains(schema[0].body, "knn_vector_10")
        assertContains(schema[1].body, "film_vector")
        assertContains(posts("/solr/films/config/params").single().body, "algo_b")
        assertEquals("[{\"id\":\"1\"}]", posts("/solr/films/update").single().body)
        assertContains(result.out, "Solr films example launched successfully. Direct your Web browser to http://localhost:8983/solr")
    }

    @Test
    fun anExistingCollectionIsReportedAndLeftAlone() = runBlocking {
        installSolr()
        collections += "techproducts"
        val result = run("techproducts")

        assertEquals(0, result.code, result.all)
        assertContains(result.out, "Collection 'techproducts' already exists")
        assertEquals(emptyList(), posts("/solr/techproducts/update"))
    }

    @Test
    fun userManagedTechproductsCopiesTheConfigIntoTheCoreAndCreatesIt() = runBlocking {
        installSolr()
        val result = run("techproducts", "--user-managed")

        assertEquals(0, result.code, result.all)
        assertFalse("-Dsolr.zookeeper.server.enabled=true" in processes.launched.single().command)
        assertTrue(SystemFileSystem.exists(Path(server, "solr", "techproducts", "conf", "solrconfig.xml")))
        assertEquals("http://localhost:8983/api/cores", posts("/api/cores").single().url)
        assertEquals(2, posts("/solr/techproducts/update").size)
    }

    @Test
    fun aSolrHomeOptionIsTheParentOfTheCloudNodes() = runBlocking {
        installSolr()
        val home = Path(install, "my home")
        SystemFileSystem.createDirectories(home)
        run("cloud", "--no-prompt", "--solr-home", home.toString())
        assertEquals(Path(home, "node1", "solr").toString(), processes.launched[0].property("solr.solr.home"))
    }

    @Test
    fun examplesDoNotWarnAboutUserLimits() = runBlocking {
        installSolr()
        platform.userLimits = org.apache.solr.cli.domain.UserLimits(openFiles = 1, maxProcesses = 1)
        val result = run("schemaless")
        assertFalse("open file limit" in result.all, result.all)
    }

    @Test
    fun aMissingServerDirectoryIsReported() = runBlocking {
        val result = run("films", "--server-dir", Path(install, "missing-server").toString())
        assertNotEquals(0, result.code)
        assertContains(result.all, "not found")
        assertEquals(emptyList(), processes.launched)
    }

    @Test
    fun aMissingExampleDirectoryIsReported() = runBlocking {
        installSolr()
        val result = run("techproducts", "--example-dir", Path(install, "nope").toString())
        assertNotEquals(0, result.code)
        assertContains(result.all, "is not a directory")
    }

    @Test
    fun anUnknownExampleIsRejected() = runBlocking {
        installSolr()
        val result = run("nonsense")
        assertNotEquals(0, result.code)
        assertEquals(emptyList(), processes.launched)
    }
}
