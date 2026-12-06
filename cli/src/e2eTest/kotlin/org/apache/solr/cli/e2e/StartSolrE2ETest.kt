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
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class StartSolrE2ETest : SolrCliTestBase() {

    @Test
    fun startsAndStops() {
        classCli.run("start")
        cli.run("status").assertContains("running on port \${SOLR_PORT}")
        cli.run("stop").assertContains("stopped")
        cli.run("status").assertContains("No Solr nodes are running.")
    }

    @Test
    fun portsAreFreedAfterStop() {
        classCli.run("start")
        assertFalse(PortBlocks.isFree(classCli.expand("\${SOLR_PORT}").toInt()))
        cli.run("stop")
        assertTrue(PortBlocks.isFree(classCli.expand("\${SOLR_PORT}").toInt()))
    }
}
