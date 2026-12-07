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
import kotlin.test.Test
import kotlin.test.assertTrue
import org.junit.jupiter.api.BeforeAll

/** Port of the CATS `PostlogsTest`: the node's own `solr.log` is indexed into a collection. */
class PostlogsE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    @Test
    fun postSolrLogIntoSolrViaCli() {
        cli.run("create -c logs").assertContains("Created collection 'logs'")
        val log = File(logsDir, "solr.log")
        cli.run(listOf("postlogs", "--solr-url", "http://localhost:\${SOLR_PORT}", "-c", "logs", "--root-dir", log.path))
            .assertContains("Sending last batch")
            .assertContains("Committed")
        fun numFound(query: String) = Regex("\"numFound\":(\\d+)").find(http("/solr/logs/select?q=$query"))?.groupValues?.get(1)?.toInt()
        assertTrue((numFound("*:*") ?: 0) > 0, "numFound: ${numFound("*:*")}")
        // the log lines of creating the collection name it in their MDC block
        assertTrue((numFound("collection_s:logs") ?: 0) > 0, "no record has collection_s:logs")
    }

    @Test
    fun checkHelpCommand() {
        cli.run("postlogs --help").assertContains("Usage: solr postlogs").assertContains("--root-dir")
    }
}
