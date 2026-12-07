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
import java.util.Base64
import kotlin.test.Test
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `StreamTest`, against one node with basic authentication for the class. The
 * authentication is switched on by uploading `security.json`, as `auth` is tested on its own.
 */
class StreamE2ETest : SolrCliTestBase() {

    private val searchMemory = """
        search(techproducts,
        q="name:memory",
        fl="name,price",
        sort="price desc"
        )
    """.trimIndent()

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
        classCli.run("create -c techproducts --conf-dir sample_techproducts_configs")
        classCli.run("post -c techproducts --type application/xml --file-types xml \"\${SOLR_DIST}/example/exampledocs\"")
            .assertContains("files indexed.")
            .assertNotContains("ERROR")
        // solr:SolrRocks, as in the reference guide's basic authentication example
        val security = """
            {"authentication":{"blockUnknown":true,"class":"solr.BasicAuthPlugin",
              "credentials":{"solr":"IV0EHq1OnNrj6gvRCwvFwTrZ1+z1oBbnQdiVC3otuq0= Ndd7LKvVBAaZIF0QAVi1ekCfAJXr1GGfLtRUXhgrF8c="}},
             "authorization":{"class":"solr.RuleBasedAuthorizationPlugin",
              "permissions":[{"name":"all","role":"admin"}],"user-role":{"solr":"admin"}}}
        """.trimIndent()
        val file = File.createTempFile("security", ".json").apply {
            writeText(security)
            deleteOnExit()
        }
        classCli.run(listOf("zk", "cp", file.path, "zk:/security.json", "-z", "localhost:\${ZK_PORT}"))
        awaitTrue("basic authentication is on") { request("/solr/techproducts/select?q=*:*").status == 401 }
        val basic = "Basic " + Base64.getEncoder().encodeToString("solr:SolrRocks".toByteArray())
        awaitTrue("the credentials are accepted") {
            request("/solr/techproducts/select?q=*:*", headers = mapOf("Authorization" to basic)).status == 200
        }
    }

    private fun expression(text: String = searchMemory): String {
        write("search.expr", text)
        return File(testDir, "search.expr").path
    }

    @Test
    fun searchingSolrViaLocallyExecutedStreamingExpression() {
        cli.run(listOf("stream", "--execution", "local", "--header", "--credentials", "solr:SolrRocks", expression()))
            .assertContains("name   price")
            .assertContains("CORSAIR  XMS")
            .assertNotContains("ERROR")
    }

    @Test
    fun searchingSolrViaRemotelyExecutedStreamingExpressionBySolrUrl() {
        cli.run(
            listOf(
                "stream", "--name", "techproducts", "--solr-url", "http://localhost:\${SOLR_PORT}", "--header",
                "--credentials", "solr:SolrRocks", expression(),
            ),
        )
            .assertContains("name   price")
            .assertContains("CORSAIR  XMS")
            .assertNotContains("ERROR")
    }

    @Test
    fun searchingSolrViaRemotelyExecutedStreamingExpressionBySolrConnection() {
        cli.run(
            listOf(
                "stream", "--name", "techproducts", "--solr-connection", "http://localhost:\${SOLR_PORT}/solr", "--header",
                "--credentials", "solr:SolrRocks", expression(),
            ),
        )
            .assertContains("name   price")
            .assertContains("CORSAIR  XMS")
            .assertNotContains("ERROR")
    }

    @Test
    fun variableInterpolation() {
        val file = expression(
            """
            search(techproducts,
            q="name:${'$'}1",
            fl="name,price",
            sort="price ${'$'}2"
            )
            """.trimIndent(),
        )
        cli.run(listOf("stream", "--execution", "local", "--header", "--credentials", "solr:SolrRocks", file, "apple", "asc"))
            .assertContains("name   price")
            .assertContains("Apple 60 GB iPod")
            .assertNotContains("ERROR")
    }

    @Test
    fun searchingSolrWithoutCredentialsFailsWithError() {
        cli.runFail(listOf("stream", "--execution", "local", "--header", expression()).joinToString(" ") { "\"$it\"" })
            .assertContains("401")
    }

    @Test
    fun localCatReadsLocalFiles() {
        write("lines.txt", "first\nsecond\n")
        val path = File(testDir, "lines.txt").path.replace('\\', '/')
        cli.run(listOf("stream", "--execution", "local", "--credentials", "solr:SolrRocks", "--fields", "line", "cat(\"$path\", maxLines=1)"))
            .assertContains("first")
            .assertNotContains("second")
    }
}
