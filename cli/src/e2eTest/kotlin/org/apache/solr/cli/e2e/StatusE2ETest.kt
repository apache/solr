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

import kotlin.test.Test
import org.junit.jupiter.api.BeforeAll

/** Port of the CATS `StatusTest`, against one node for the class. Local URLs use 127.0.0.1. */
class StatusE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    @Test
    fun statusDetectsLocallyRunningSolr() {
        cli.run("status").assertContains("running on port \${SOLR_PORT}")
    }

    @Test
    fun statusWithSolrUrlFromUser() {
        cli.run("status --solr-url http://localhost:\${SOLR_PORT}").assertContains("\"solr_home\":")
    }

    @Test
    fun statusWithPortFromUser() {
        cli.run("status --port \${SOLR_PORT}").assertContains("running on port \${SOLR_PORT}")
    }

    @Test
    fun multipleConnectionOptionsArePrevented() {
        cli.runFail("status --port \${SOLR_PORT} --solr-url http://localhost:\${SOLR_PORT}")
            .assertMatches("(-s|solr-url).*(mutually exclusive|already been selected)")
    }

    @Test
    fun statusWithInvalidSolrUrlFromUser() {
        cli.runFail("status --solr-url http://invalidhost:\${SOLR_PORT}")
            .assertContains("Solr at http://invalidhost:\${SOLR_PORT} not online")
    }

    @Test
    fun statusWithShortFormat() {
        cli.run("status --port \${SOLR_PORT} --short").assertContains("http://127.0.0.1:\${SOLR_PORT}/solr")
    }
}
