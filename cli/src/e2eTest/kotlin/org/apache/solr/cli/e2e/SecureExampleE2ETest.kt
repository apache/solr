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
import java.io.IOException
import java.util.Base64
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Port of the CATS `SecureExampleTest`: two HTTPS nodes with basic authentication and ZooKeeper
 * digest ACLs. The example sets them up in their final configuration at once, so the tutorial's
 * intermediate HTTP start is not part of its output any more.
 */
class SecureExampleE2ETest : SolrCliTestBase() {

    private var home: File? = null

    private val config get() = File(home, "tls/solr.yaml")

    @AfterTest
    fun stopExample() {
        val home = home ?: return
        // the harness stops nodes over plain HTTP; the example's own settings know their PID files
        if (config.exists()) cli.withEnv("SOLR_CONFIG" to config.path, "SOLR_PID_DIR" to home.path).tryRun("stop --all")
    }

    private fun basic(user: String, password: String) =
        mapOf("Authorization" to "Basic " + Base64.getEncoder().encodeToString("$user:$password".toByteArray()))

    @Test
    fun startsTwoHttpsNodesWithAuthenticationAndZooKeeperAcls() {
        val home = File(testDir, "secure home").also { home = it }
        File(home, "node1").mkdirs()
        File(home, "node1/incomplete-file").writeText("left over\n")

        val example = cli.run(
            listOf("start", "example", "secure", "--no-prompt", "--solr-home", home.path, "-p", port("SOLR_PORT").toString()),
        )
        example
            .assertContains("Two-node secure example is ready: https://localhost:\${SOLR_PORT}/solr/ and https://localhost:\${SOLR_PORT2}/solr/")
            .assertNotContains("forcefully killing it now")
            .assertNotContains("SOLR_ULIMIT_CHECKS")
            .assertContains("Check status: SOLR_CONFIG=")
        val password = assertNotNull(Regex("Generated password: ([A-Za-z0-9]+)").find(example.output)).groupValues[1]

        // the reset recreated the home: nothing of the half-finished run is left
        assertFalse(File(home, "node1/incomplete-file").exists())
        assertFalse(config.readText().contains("solr.credentials"), "the client credentials stay in their own file")

        val trustStore = File(home, "tls/solr-ssl.truststore.p12")
        fun https(port: Int, path: String, user: String? = null, method: String = "GET", body: String? = null, trusted: Boolean = true) =
            Http.request(
                "https://localhost:$port$path",
                method,
                body?.toByteArray(),
                headers = user?.let { basic(it, password) }.orEmpty(),
                trustStore = trustStore.takeIf { trusted },
                password = password,
            )

        val solrPort = port("SOLR_PORT")
        val solrPort2 = port("SOLR_PORT2")
        https(solrPort, "/api/cluster/security/authentication", "admin")
            .assertStatus(200)
            .assertContains("\"admin\"")
            .also { assertFalse("\"solr\"" in it.body, it.body) }

        for (port in listOf(solrPort, solrPort2)) {
            val select = https(port, "/solr/techproducts/select?q=*:*&rows=0&shards.info=true", "search")
                .assertStatus(200)
                .assertContains("\"numFound\":31")
                .assertContains("https://127.0.0.1:$solrPort/")
                .assertContains("https://127.0.0.1:$solrPort2/")
            assertFalse("http://" in select.body, select.body)

            // trusting nothing, the self-signed certificate cannot be verified
            val untrusted = assertFailsWith<IOException> { https(port, "/api/node/health", trusted = false) }
            val reasons = generateSequence<Throwable>(untrusted) { it.cause }.joinToString { it.message.orEmpty() }
            assertContains(reasons, "unable to find valid certification path to requested target")

            // trusted but unauthenticated, and 'solr' is not one of the example's accounts
            https(port, "/api/node/health").assertStatus(401)
            https(port, "/api/node/health", "solr").assertStatus(401)

            // admin administers; querying and indexing are the other two accounts' permissions
            https(port, "/solr/techproducts/select?q=*:*", "admin").assertStatus(403)
            https(port, "/solr/techproducts/update", "admin", "POST", """[{"id":"forbidden-admin"}]""").assertStatus(403)
            https(port, "/solr/techproducts/update", "search", "POST", """[{"id":"forbidden"}]""").assertStatus(403)

            // both nodes serve HTTPS only
            assertFailsWith<IOException> { Http.request("http://localhost:$port/api/node/health") }
        }

        cli.withEnv("SOLR_CONFIG" to config.path).run("zk ls / --zk-host localhost:\${ZK_PORT}").assertContains("collections")
        cli.runFail("zk ls / --zk-host localhost:\${ZK_PORT}").assertContains("NoAuth")

        val readonly = cli.withEnv(
            "SOLR_ZK_CREDS_AND_ACLS" to
                "-DzkCredentialsInjector=org.apache.solr.common.cloud.VMParamsZkCredentialsInjector " +
                "-DzkCredentialsProvider=org.apache.solr.common.cloud.DigestZkCredentialsProvider " +
                "-DzkDigestUsername=zk-readonly -DzkDigestPassword=$password",
        )
        readonly.run("zk ls /collections --zk-host localhost:\${ZK_PORT}").assertContains("techproducts")
        readonly.runFail(listOf("zk", "cp", "zk:/security.json", File(testDir, "security.json").path, "--zk-host", "localhost:${port("ZK_PORT")}"))
            .assertContains("NoAuth")
        readonly.runFail("zk mkroot /forbidden --zk-host localhost:\${ZK_PORT}").assertContains("NoAuth")
        assertTrue(File(home, "tls/cert.pem").readText().startsWith("-----BEGIN CERTIFICATE-----"))
    }

    @Test
    fun rejectsUnsupportedOptions() {
        val home = File(testDir, "refused").path
        cli.runFail(listOf("start", "example", "secure", "--no-prompt", "--solr-home", home, "--host", "other-host"))
            .assertContains("host")
        cli.runFail(listOf("start", "example", "secure", "--no-prompt", "--solr-home", home, "--user-managed"))
            .assertContains("requires its own embedded ZooKeeper")
    }
}
