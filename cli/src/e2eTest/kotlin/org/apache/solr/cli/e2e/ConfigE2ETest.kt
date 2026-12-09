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

/**
 * Port of the CATS `ConfigTest`, against one node for the class. Collections are created over
 * HTTP, so that these tests depend on `config` alone.
 */
class ConfigE2ETest : SolrCliTestBase() {

    @BeforeAll
    fun startSolr() {
        classCli.run("start")
    }

    @Test
    fun settingProperty() {
        createCollection("config_set_property")
        cli.runFail(
            "config collection -c config_set_property --action set-property --property updateHandler.autoCommit.maxDocs" +
                " --solr-url http://localhost:\${SOLR_PORT}",
        ).assertContains("'value' is a required option.")
        cli.run(
            "config collection -c config_set_property --action set-property --property updateHandler.autoCommit.maxDocs" +
                " --value 100 --solr-url http://localhost:\${SOLR_PORT}",
        ).assertContains("Successfully set-property updateHandler.autoCommit.maxDocs to 100")
        cli.run(
            "config collection -c config_set_property --action unset-property --property updateHandler.autoCommit.maxDocs" +
                " --solr-url http://localhost:\${SOLR_PORT}",
        ).assertContains("Successfully unset-property updateHandler.autoCommit.maxDocs")
    }

    @Test
    fun shortFormOfSettingProperty() {
        createCollection("config_short_form")
        cli.run("config -c config_short_form --property updateHandler.autoCommit.maxDocs --value 100")
            .assertContains("Successfully set-property updateHandler.autoCommit.maxDocs to 100")
            .assertContains("assuming solr url is http://127.0.0.1:\${SOLR_PORT}.")
            .assertContains("use 'solr config collection <options>'")
    }

    @Test
    fun connectingToSolrViaVariousConnectionTypes() {
        createCollection("config_connection_types")
        val set = "config collection -c config_connection_types --property updateHandler.autoCommit.maxDocs --value 100"
        val done = "Successfully set-property updateHandler.autoCommit.maxDocs to 100"
        cli.run("$set -s http://localhost:\${SOLR_PORT}").assertContains(done)
        cli.run("$set --solr-url http://localhost:\${SOLR_PORT}/solr").assertContains(done)
        cli.run("$set -z localhost:\${ZK_PORT}").assertContains(done)
        cli.run("$set --zk-host localhost:\${ZK_PORT}").assertContains(done)
        cli.run("$set --solr-connection http://localhost:\${SOLR_PORT}/solr").assertContains(done)
        cli.run("$set --solr-connection localhost:\${ZK_PORT}").assertContains(done)
    }
}
