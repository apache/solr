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
import org.junit.jupiter.api.AfterEach

/**
 * Port of the CATS `AuthTest`. Every test starts its own node; the ones that need a config file
 * write one below their test directory and name it in `SOLR_CONFIG`.
 */
class AuthE2ETest : SolrCliTestBase() {

    private val basic = mapOf("Authorization" to "Basic " + Base64.getEncoder().encodeToString("name:password".toByteArray()))

    /** Clears security.json, so that a failed test does not leave authentication on for the next. */
    @AfterEach
    fun clearSecurity() {
        if (!PortBlocks.isFree(port("SOLR_PORT"))) cli.tryRun("auth disable -z localhost:\${ZK_PORT}")
    }

    @Test
    fun authRejectsBlockUnknownOptionWithInvalidBoolean() {
        cli.runFail("auth enable --credentials any:other --block-unknown ture").assertContains("ture")
    }

    @Test
    fun configOnlyTakesNoValue() {
        cli.runFail("auth enable --credentials any:other --config-only ture").assertContains("ture")
    }

    @Test
    fun authEnableDisableLifecycle() {
        val config = File(testDir, "solr.yaml").apply { writeText("") }
        val session = cli.withEnv("SOLR_CONFIG" to config.path)
        cli.run("start")
        session.run("auth enable --credentials name:password")
            .assertContains("Successfully enabled basic auth")
            .assertContains("Updated config file")
        assertTrue(File(testDir, "basicAuth.conf").readText().contains("httpBasicAuthUser=name"))
        awaitTrue("unauthenticated requests are refused") { request("/solr/admin/collections?action=LIST").status == 401 }
        session.run("assert --started http://localhost:\${SOLR_PORT} --timeout 5000")

        request(
            "/solr/admin/collections?action=CREATE&collection.configName=_default&name=test" +
                "&numShards=2&replicationFactor=1&router.name=compositeId&wt=json",
            headers = basic,
        ).assertStatus(200).assertContains("\"status\":0")

        assertFalse("password" in config.readText(), "the password belongs in basicAuth.conf only")
        // finds ZooKeeper through the local Solr, with the credentials of the basicAuth.conf the config file names
        session.run("auth disable").assertContains("Security has been disabled.")
        assertTrue("# solr.auth.client-config:" in config.readText(), config.readText())
        awaitTrue("unauthenticated requests are accepted") { request("/solr/test/select?q=*:*").status == 200 }
        assertTrue("\"numFound\":0" in http("/solr/test/select?q=*:*"))
    }

    @Test
    fun enableAuthConnectsViaZookeeper() {
        cli.run("start")
        cli.run("auth enable --credentials name:password -z localhost:\${ZK_PORT}")
            .assertContains("Successfully enabled basic auth")
        awaitTrue("unauthenticated requests are refused") { request("/api/collections").status == 401 }
        request("/api/collections", headers = basic).assertStatus(200)

        cli.run("auth disable -z localhost:\${ZK_PORT}")
        awaitTrue("unauthenticated requests are accepted") { request("/api/collections").status == 200 }
    }
}
