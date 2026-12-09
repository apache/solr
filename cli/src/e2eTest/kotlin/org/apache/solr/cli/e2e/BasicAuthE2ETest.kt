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
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll

/**
 * Port of the CATS `BasicAuthTest`: the commands against one node with basic authentication on.
 * No config file is in use, so `auth enable` stores no credentials and every command supplies them.
 */
class BasicAuthE2ETest : SolrCliTestBase() {

    private val basic = mapOf("Authorization" to "Basic " + Base64.getEncoder().encodeToString("name:password".toByteArray()))

    @BeforeAll
    fun startSolrWithBasicAuth() {
        classCli.run("start -Dsolr.packages.enabled=true")
        classCli.run("auth enable --credentials name:password")
        awaitTrue("unauthenticated requests are refused") { request("/api/collections").status == 401 }
        classCli.run("assert --credentials name:password --cloud http://localhost:\${SOLR_PORT} --timeout 5000")
    }

    @AfterAll
    fun disableBasicAuth() {
        classCli.run("auth disable -z localhost:\${ZK_PORT}")
    }

    private fun exists(listPath: String, name: String) =
        Regex("\"" + Regex.escape(name) + "\"").containsMatchIn(request(listPath, headers = basic).assertStatus(200).body)

    @Test
    fun createConfigApiAndDeleteWithBasicAuth() {
        cli.run("create -u name:password -c COLL_NAME").assertContains("Created collection 'COLL_NAME'")
        cli.run(
            "config collection -u name:password -c COLL_NAME --action set-property --property updateHandler.autoCommit.maxDocs" +
                " --value 100 --solr-url http://localhost:\${SOLR_PORT}/solr",
        ).assertContains("Successfully set-property updateHandler.autoCommit.maxDocs to 100")
        cli.run("api -u name:password --solr-url \"http://localhost:\${SOLR_PORT}/solr/COLL_NAME/select?q=*:*\"")
            .assertContains("\"numFound\"")
        cli.run("delete --credentials name:password -c COLL_NAME -z localhost:\${ZK_PORT} --delete-config --verbose")
            .assertContains("Deleted collection 'COLL_NAME'")
        assertFalse(exists("/solr/admin/collections?action=LIST&wt=json", "COLL_NAME"))
        assertFalse(exists("/api/configsets", "COLL_NAME"))
    }

    @Test
    fun postPostlogsAndExportWithBasicAuth() {
        cli.runFail("create -c COLL_POST")
        cli.run("create -u name:password -c COLL_POST").assertContains("Created collection 'COLL_POST'")
        cli.run(
            "post -u name:password --type application/xml --solr-url http://localhost:\${SOLR_PORT} -c COLL_POST" +
                " \"\${SOLR_DIST}/example/exampledocs/monitor.xml\"",
        ).assertContains("1 files indexed.")
        cli.run(
            listOf("postlogs", "-u", "name:password", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "COLL_POST", "--root-dir", File(logsDir, "solr.log").path),
        ).assertContains("Committed")
        cli.run(
            listOf("export", "-u", "name:password", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "COLL_POST", "--query", "*:*", "--output", File(testDir, "export-output").path),
        ).assertContains("Total Docs exported")
        assertTrue(File(testDir, "export-output.json").exists())
    }

    @Test
    fun packageWithBasicAuth() {
        // reaching the check of the collections means the tool found ZooKeeper through Solr with the credentials
        cli.runFail("package deploy PACKAGE_NAME --credentials name:password --collections foo-1.2")
            .assertContains("Collection(s) doesn't exist: [foo-1.2]")
    }

    @Test
    fun startSucceedsWhenTheNodeRejectsUnauthenticatedRequests() {
        cli.run("stop --port \${SOLR_PORT}")
        cli.run("start -Dsolr.packages.enabled=true").assertContains("Happy searching!")
    }

    @Test
    fun usersAndRolesAreManagedThroughTheSecurityApis() {
        cli.runWithStdin("secret\n", "auth user add bob --password-stdin --role search -u name:password")
            .assertContains("Added the user bob with the roles search.")
        cli.run("auth user list -u name:password").assertContains("bob  (search)")
        val bob = mapOf("Authorization" to "Basic " + Base64.getEncoder().encodeToString("bob:secret".toByteArray()))
        awaitTrue("bob can search") { request("/api/collections", headers = bob).status == 200 }
        cli.run("auth role grant bob index -u name:password").assertContains("bob now has the roles search, index.")
        cli.run("auth user remove bob --yes -u name:password").assertContains("Removed the user bob.")
        awaitTrue("bob is gone") { request("/api/collections", headers = bob).status == 401 }
    }

    @Test
    fun adminUiStaticContentIsExceptedFromBasicAuth() {
        request("/solr/").assertStatus(200).assertHeaderContains("content-type", "text/html")
    }
}
