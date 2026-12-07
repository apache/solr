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
 * Port of the CATS `AssertTest`: one node in user-managed mode, one in cloud mode. URLs with the
 * `/solr` context root are accepted without the legacy deprecation warning.
 */
class AssertE2ETest : SolrCliTestBase() {

    @Test
    fun assertForNonCloudMode() {
        cli.run("assert --not-started http://localhost:\${SOLR_PORT} --timeout 5000")
        cli.run("start --user-managed")
        cli.run("assert --started http://localhost:\${SOLR_PORT} --timeout 5000")
        // both URL forms are fine, with or without the context root
        cli.run("assert --not-cloud http://localhost:\${SOLR_PORT}/solr").assertNotContains("Error")
        cli.runFail("assert --cloud http://localhost:\${SOLR_PORT}")
            .assertContains("Solr is not running in cloud mode")
        cli.runFail("assert --cloud http://localhost:\${SOLR_PORT} --exit-code")
    }

    @Test
    fun assertForCloudMode() {
        cli.run("start")
        cli.run("assert --started http://localhost:\${SOLR_PORT} --timeout 5000")
        cli.run("assert --cloud http://localhost:\${SOLR_PORT}").assertNotContains("Error")
        cli.runFail("assert --not-cloud http://localhost:\${SOLR_PORT}/solr")
            .assertContains("Solr is not running in standalone mode")
        cli.runFail("assert --not-cloud http://localhost:\${SOLR_PORT} --exit-code")
    }
}
