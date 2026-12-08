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

/**
 * Port of the CATS `HelpTest`. The help of every command starts with `Usage: solr <command>`;
 * `post` and `auth` come with their commands (B8, B11).
 */
class HelpE2ETest : SolrCliTestBase() {

    private fun help(line: String, usage: String) = cli.run(line).assertContains(usage).assertNotContains("ERROR")

    @Test
    fun solrHelpFlagPrintsHelp() {
        help("--help", "Usage: solr")
        help("-h", "Usage: solr")
    }

    @Test
    fun solrWithNoFlagsPrintsHelp() {
        cli.runFail("").assertExitCode(2).assertContains("Usage: solr").assertNotContains("ERROR")
    }

    @Test
    fun aGroupRequiresASubcommand() {
        for (group in listOf("zk", "snapshot", "package", "auth")) {
            cli.runFail(group).assertExitCode(2).assertContains("Usage: solr $group").assertNotContains("ERROR")
            help("$group --help", "Usage: solr $group")
            help("$group -h", "Usage: solr $group")
        }
    }

    @Test
    fun startHelpFlagPrintsHelp() {
        help("start --help", "Usage: solr start")
    }

    @Test
    fun startHFlagPrintsHelp() {
        help("start -h", "Usage: solr start").assertNotContains("Hostname is required")
    }

    @Test
    fun stopHelpFlagPrintsHelp() {
        help("stop --help", "Usage: solr stop")
    }

    @Test
    fun restartHelpFlagPrintsHelp() {
        help("restart --help", "Usage: solr restart")
    }

    @Test
    fun statusHelpFlagPrintsHelp() {
        help("status --help", "Usage: solr status")
    }

    @Test
    fun healthcheckHelpFlagPrintsHelp() {
        help("healthcheck --help", "Usage: solr healthcheck")
    }

    @Test
    fun createHelpFlagPrintsHelp() {
        help("create --help", "Usage: solr create")
    }

    @Test
    fun deleteHelpFlagPrintsHelp() {
        help("delete -h", "Usage: solr delete")
    }

    @Test
    fun zkHelpFlagPrintsHelp() {
        help("zk --help", "Usage: solr zk").assertMatches("(?m)^\\s+ls\\b")
    }

    @Test
    fun assertHelpFlagPrintsHelp() {
        help("assert --help", "Usage: solr assert")
    }
}
