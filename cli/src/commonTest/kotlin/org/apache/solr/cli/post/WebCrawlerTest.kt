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

package org.apache.solr.cli.post

import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.MockRequestHandleScope
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.client.request.HttpResponseData
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.settings.MapSource
import org.apache.solr.cli.settings.Settings

class WebCrawlerTest {

    private val requested = mutableListOf<String>()
    private val out = StringBuilder()
    private val err = StringBuilder()
    private val html = headersOf(HttpHeaders.ContentType, "text/html")

    private fun MockRequestHandleScope.redirect(to: String) =
        respond("", HttpStatusCode.Found, headersOf(HttpHeaders.Location, to))

    private fun MockRequestHandleScope.page(body: String = "<html><body>hi</body></html>") = respond(body, HttpStatusCode.OK, html)

    private fun crawl(
        url: String,
        timeoutMillis: Long = 5_000,
        maxPageBytes: Long = WebCrawler.MAX_PAGE_BYTES,
        robots: suspend MockRequestHandleScope.(HttpRequestData) -> HttpResponseData = { respond("User-agent: *\nDisallow: /private") },
        web: suspend MockRequestHandleScope.(HttpRequestData) -> HttpResponseData?,
    ): Int = runBlocking {
        val engine = MockEngine { request ->
            val target = request.url.toString()
            requested += target
            when {
                target.startsWith("http://solr") -> respond("""{"responseHeader":{"status":0}}""")
                request.url.encodedPath.startsWith("/robots") -> robots(request)
                else -> web(request) ?: respond("", HttpStatusCode.NotFound)
            }
        }
        val options = PostOptions(type = null, solrFormat = false, params = "", fileTypes = DEFAULT_FILE_TYPES + ",html,htm",
            delaySeconds = 0, recursive = 0, dryRun = false, verbose = false)
        SolrHttpClient(engine, Settings(listOf(MapSource(emptyMap())))).use { client ->
            val poster = Poster(client, "http://solr/solr/c/update", options, info = { out.appendLine(it) }, warn = { err.appendLine(it) }, pause = {})
            WebCrawler(poster, engine, options, { out.appendLine(it) }, { err.appendLine(it) }, {}, timeoutMillis, maxPageBytes).use { it.crawl(listOf(url)) }
        }
    }

    @Test
    fun aRedirectOnTheSameHostIsFollowed() {
        val pages = crawl("http://web/old") { request -> if (request.url.encodedPath == "/old") redirect("/new") else page() }
        assertEquals(1, pages, err.toString())
        assertContains(out, "The URL http://web/old caused a redirect to http://web/new")
        assertContains(out, "POSTed web resource http://web/new (depth: 0)")
    }

    @Test
    fun aRedirectToAnotherHostIsNotFollowed() {
        val pages = crawl("http://web/") { redirect("http://elsewhere:8080/admin") }
        assertEquals(0, pages)
        assertFalse(requested.any { "elsewhere" in it }, requested.toString())
        assertContains(err, "The URL http://web redirects to http://elsewhere:8080/admin on another host, which is not crawled.")
    }

    @Test
    fun aRedirectToAPathRobotsTxtDisallowsIsNotFollowed() {
        val pages = crawl("http://web/a") { request -> if (request.url.encodedPath == "/a") redirect("/private/x") else page() }
        assertEquals(0, pages)
        assertFalse(requested.any { "/private/" in it }, requested.toString())
        assertContains(err, "The URL http://web/private/x is disallowed by robots.txt and will not be crawled.")
    }

    @Test
    fun aRedirectFromHttpsToHttpIsNotFollowed() {
        val pages = crawl("https://web/a") { request -> if (request.url.encodedPath == "/a") redirect("http://web/b") else page() }
        assertEquals(0, pages)
        assertFalse(requested.any { it.startsWith("http://web/b") }, requested.toString())
        assertContains(err, "The URL https://web/a redirects from https to http://web/b, which is not crawled.")
    }

    @Test
    fun robotsTxtBehindARedirectOnTheSameHostIsRead() {
        val pages = crawl(
            "http://web/private/a",
            robots = { request -> if (request.url.encodedPath == "/robots.txt") redirect("/robots-moved.txt") else respond("Disallow: /private") },
        ) { page() }
        assertEquals(0, pages)
        assertFalse(requested.any { "/private/a" in it }, requested.toString())
    }

    @Test
    fun robotsTxtThatFailsWithAServerErrorDisallowsEverything() {
        val pages = crawl("http://web/a", robots = { respond("", HttpStatusCode.ServiceUnavailable) }) { page() }
        assertEquals(0, pages)
        assertFalse(requested.any { it == "http://web/a" }, requested.toString())
        assertContains(err, "The URL http://web/a is disallowed by robots.txt and will not be crawled.")
    }

    @Test
    fun robotsTxtThatIsMissingAllowsEverything() {
        val pages = crawl("http://web/a", robots = { respond("", HttpStatusCode.NotFound) }) { page() }
        assertEquals(1, pages, err.toString())
    }

    @Test
    fun endlessRedirectsStop() {
        var hop = 0
        val pages = crawl("http://web/r") { redirect("/r${++hop}") }
        assertEquals(0, pages)
        assertContains(err, "The URL http://web/r redirects more than 5 times")
    }

    @Test
    fun aPageOverTheSizeLimitIsSkipped() {
        val pages = crawl("http://web/big", maxPageBytes = 10) { page("x".repeat(11)) }
        assertEquals(0, pages)
        assertContains(err, "Skipping http://web/big, which is larger than 10 bytes")
    }

    @Test
    fun aSlowPageTimesOut() {
        val pages = crawl("http://web/slow", timeoutMillis = 100) {
            delay(10_000)
            page()
        }
        assertEquals(0, pages)
        assertContains(err, "Caught exception when trying to open connection to http://web/slow")
    }
}
