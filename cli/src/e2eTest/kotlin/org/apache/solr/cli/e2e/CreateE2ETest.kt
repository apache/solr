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
 * Port of the CATS `CreateTest`. The user-managed test deletes its core again: the class shares one
 * Solr home, and a core directory left behind fails to load in the cloud-mode node.
 */
class CreateE2ETest : SolrCliTestBase() {

    @Test
    fun createForNonCloudMode() {
        cli.run("start --user-managed")
        cli.run("create -c core_non_cloud").assertContains("Created new core 'core_non_cloud'")
        cli.run("delete -c core_non_cloud").assertContains("Deleted core 'core_non_cloud'")
    }

    @Test
    fun createForCloudMode() {
        cli.run("start")
        cli.run("create -c coll_cloud").assertContains("Created collection 'coll_cloud'")
    }

    @Test
    fun multipleConnectionOptionsArePrevented() {
        cli.runFail("create -c COLL_NAME2 --solr-url http://localhost:\${SOLR_PORT} -z localhost:\${ZK_PORT}")
            .assertMatches("(mutually exclusive|already been selected).*(--solr-url|--zk-host|-z|-s)")
    }
}
