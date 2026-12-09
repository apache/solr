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

/** Port of the CATS `HealthcheckTest`. */
class HealthcheckE2ETest : SolrCliTestBase() {

    @Test
    fun healthcheckOnCloudSolr() {
        cli.run("start")
        cli.run("create -c healthcheck_test --conf-dir _default")

        // An empty output would satisfy a bare assertNotContains("error").
        cli.run("healthcheck -c healthcheck_test")
            .assertContains("\"status\": \"healthy\"")
            .assertNotContains("error")
        cli.run("healthcheck -c healthcheck_test --solr-url http://localhost:\${SOLR_PORT}/solr")
            .assertContains("\"collection\": \"healthcheck_test\"")
            .assertNotContains("error")
        cli.run("healthcheck -c healthcheck_test --solr-connection http://localhost:\${SOLR_PORT}/solr")
            .assertContains("\"collection\": \"healthcheck_test\"")
            .assertNotContains("error")
        cli.run("healthcheck -c healthcheck_test -z localhost:\${ZK_PORT}")
            .assertContains("\"status\": \"healthy\"")
        // without a terminal, every refresh of the live view is a line of JSON
        cli.run("healthcheck -c healthcheck_test --watch --count 2 --interval 0.5")
            .assertContains("\"collection\":\"healthcheck_test\"").assertContains("\"state\":\"active\"")
        cli.run("status --watch --count 1").assertContains("\"live\":true")

        // The class shares one Solr home, so the collection goes before the user-managed test.
        cli.run("delete -c healthcheck_test")
    }

    @Test
    fun healthcheckErrorsOnStandaloneSolr() {
        cli.run("start --user-managed")
        cli.runFail("healthcheck -c healthcheck_test")
            .assertContains("Healthcheck tool only works in Solr Cloud mode")
    }
}
