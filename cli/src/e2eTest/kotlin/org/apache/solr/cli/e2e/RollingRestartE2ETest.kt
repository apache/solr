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

/** `solr restart --all`: a rolling restart of the nodes of this host that keeps a collection available. */
class RollingRestartE2ETest : SolrCliTestBase() {

    @Test
    fun restartAllRestartsTheNodesOneByOne() {
        val home2 = File(testDir, "home2").also { it.mkdirs() }
        File(cli.expand("\${SOLR_HOME}"), "solr.xml").copyTo(File(home2, "solr.xml"))
        cli.run("start")
        cli.run("start -z localhost:\${ZK_PORT} -p \${SOLR_PORT2} --solr-home ${home2.path}")
        cli.run("create -c rolling --conf-dir _default --shards 1 --replication-factor 2")

        cli.run("restart --all")
            .assertContains("[1/2] Restarting the Solr node on port \${SOLR_PORT}")
            .assertContains("Solr on port \${SOLR_PORT2} is back").assertContains("with its replicas active")

        cli.run("healthcheck -c rolling").assertContains("\"status\": \"healthy\"")
        cli.run("status").assertContains("running on port \${SOLR_PORT2}")
        cli.run("delete -c rolling")
    }
}
