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
import kotlin.test.assertFalse
import org.junit.jupiter.api.Assumptions.assumeTrue

/** Port of the CATS `AdminConsoleUrlsTest`: the admin console a started node serves. */
class AdminConsoleUrlsE2ETest : SolrCliTestBase() {

    @Test
    fun assertAbleToLaunchSolrAdminConsole() {
        cli.run("start")
        request("/solr/").assertStatus(200).assertHeaderContains("Content-Type", "text/html").assertContains("<html")
        request("/solr/css/angular/chosen.css")
            .assertStatus(200)
            .assertHeaderContains("Content-Type", "text/css")
            .assertContains("{")
    }

    @Test
    fun assertAdminConsoleStaticAssetsAreRevalidatedAndVersioned() {
        val bundle = File(Distribution.dir, "server/solr-webapp/webapp/libs/solr/index.js")
        assumeTrue(bundle.isFile, "the distribution has no js-client bundle, as built with -PdisableJsClient=true")
        cli.run("start")
        request("/solr/libs/solr/index.js").assertStatus(200).assertHeaderContains("Cache-Control", "no-cache")
        val page = request("/solr/").assertStatus(200)
        assertFalse(Regex("(src|href)=\"[^\"]+\\.(js|css)\"").containsMatchIn(page.body), "unversioned asset in $page")
    }

    @Test
    fun assertCspHeaderContainsCustomConnectSrcUrls() {
        cli.run(
            "start -Dsolr.ui.headers.csp.connect-src.urls=" +
                "http://example1.com/token,https://example2.com/path/uri1,http://example3.com/oauth2/uri2",
        )
        request("/solr/")
            .assertStatus(200)
            .assertHeaderContains("Content-Security-Policy", "http://example1.com/token")
            .assertHeaderContains("Content-Security-Policy", "https://example2.com/path/uri1")
            .assertHeaderContains("Content-Security-Policy", "http://example3.com/oauth2/uri2")
    }
}
