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

import io.ktor.client.HttpClient
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.statement.bodyAsChannel
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.URLBuilder
import io.ktor.http.Url
import io.ktor.http.content.ByteArrayContent
import io.ktor.http.contentLength
import io.ktor.http.contentType
import io.ktor.http.encodeURLParameter
import io.ktor.http.takeFrom
import io.ktor.utils.io.readRemaining
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.io.readByteArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.utils.SolrJson

/** The host of [url], with its port if the URL names one other than the default of its scheme. */
private fun authority(url: Url): String =
    if (url.specifiedPort == 0 || url.specifiedPort == url.protocol.defaultPort) url.host else "${url.host}:${url.specifiedPort}"

/** [link] without its anchor, a trailing `?` and a trailing `/`. */
internal fun normalizeUrlEnding(link: String): String = link.substringBefore('#').removeSuffix("?").removeSuffix("/")

/**
 * The absolute URL of [link], found on the page at [baseUrl]; `null` for links to images and to
 * other schemes, such as `mailto:`. A relative link is taken as relative to the directory of the
 * page, and a last path segment without `.` or `?` counts as a directory.
 */
internal fun computeFullUrl(baseUrl: String, link: String?): String? {
    if (link.isNullOrEmpty()) return null
    var full = link
    if (!link.startsWith("http")) {
        val base = Url(baseUrl)
        val root = "${base.protocol.name}://${authority(base)}"
        full = if (link.startsWith("/")) {
            root + link
        } else {
            if (':' in link) return null
            var path = base.encodedPath
            if (!path.endsWith("/")) {
                val sep = path.lastIndexOf('/')
                val file = path.substring(sep + 1)
                path = if ('.' in file || '?' in file) path.substring(0, sep + 1) else "$path/"
            }
            root + path + link
        }
    }
    full = normalizeUrlEnding(full)
    val lower = full.lowercase()
    return if (IMAGE_ENDINGS.any { lower.endsWith(it) }) null else full
}

/** The paths that a `robots.txt` disallows, whatever the user agent. */
internal fun parseRobotsTxt(text: String): List<String> = text.lineSequence()
    .map { it.substringBefore('#').trim() }
    .filter { it.startsWith(DISALLOW) }
    .map { it.removePrefix(DISALLOW).trim() }
    .filter { it.isNotEmpty() }
    .toList()

private const val DISALLOW = "Disallow:"
private val IMAGE_ENDINGS = listOf(".jpg", ".jpeg", ".png", ".gif")
private val HREF = Regex("""<a\b[^>]*?\shref\s*=\s*(?:"([^"]*)"|'([^']*)')""", RegexOption.IGNORE_CASE)

private fun decodeEntities(text: String) =
    text.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&#39;", "'").replace("&amp;", "&")

/**
 * A very simple crawler: it posts the pages at the start URLs to Solr's extracting handler and
 * follows their links to pages on the same host, up to the `--recursive` depth. Solr's extracting
 * handler also turns each HTML page into the XHTML the links are read from. Paths that the host's
 * `robots.txt` disallows are skipped, and so are redirects to other hosts. Every request times out
 * after [timeoutMillis], and pages over [maxPageBytes] are skipped.
 */
internal class WebCrawler(
    private val poster: Poster,
    private val engine: HttpClientEngine,
    private val options: PostOptions,
    private val info: (String) -> Unit,
    private val warn: (String) -> Unit,
    private val pause: suspend (seconds: Int) -> Unit,
    private val timeoutMillis: Long,
    private val maxPageBytes: Long = MAX_PAGE_BYTES,
) : AutoCloseable {

    private val http = HttpClient(engine) {
        expectSuccess = false
        // Redirects are followed by hand, so that each target is checked like a link.
        followRedirects = false
        install(HttpTimeout) {
            requestTimeoutMillis = timeoutMillis
            connectTimeoutMillis = timeoutMillis
            socketTimeoutMillis = timeoutMillis
        }
    }
    private val extractUrl = "${poster.updateUrl}/extract"
    private val visited = mutableSetOf<String>()
    private val robots = mutableMapOf<String, List<String>>()
    private val fileTypes = options.fileTypes.split(',').map { it.trim() }.toSet()

    private class Page(val status: Int, val type: String = "", val redirect: String? = null, val content: ByteArray = ByteArray(0))

    /** Crawls from [urls]; returns the number of pages posted. */
    suspend fun crawl(urls: List<String>): Int {
        info("Posting web pages to Solr url $extractUrl")
        info("Entering auto mode. Indexing pages with content-types corresponding to file endings ${options.fileTypes}")
        var depth = options.recursive
        if (depth > 0) {
            if (depth > MAX_DEPTH) {
                depth = MAX_DEPTH
                warn("Too large recursion depth for web mode, limiting to $MAX_DEPTH...")
            }
            if (options.delaySeconds < DEFAULT_DELAY) {
                warn("Never crawl an external web site faster than every 10 seconds, your IP will probably be blocked")
            }
            info("Entering recursive mode, depth=$depth, delay=${options.delaySeconds}s")
        }
        val start = urls.mapNotNull { url ->
            normalizeUrlEnding(url).takeIf { isHttpUrl(it) } ?: null.also { warn("Skipping malformed input URL: $url") }
        }
        val posted = crawlLevel(0, LinkedHashSet(start), depth)
        info("$posted web pages indexed.")
        return posted
    }

    private suspend fun crawlLevel(level: Int, stack: Set<String>, depth: Int): Int {
        val fresh = stack.filterNot { it in visited }
        info("Entering crawl at level $level (${stack.size} links total, ${fresh.size} new)")
        val next = LinkedHashSet<String>()
        var pages = 0
        for (url in fresh) {
            visited += url
            val page = try {
                fetch(url)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                warn("Caught exception when trying to open connection to $url: ${e.message}")
                continue
            }
            if (page.status != OK) {
                warn("The URL $url returned a HTTP result status of ${page.status}")
                continue
            }
            val pageUrl = page.redirect ?: url
            val id = pageUrl.encodeURLParameter()
            val postUrl = "$extractUrl?literal.id=$id&literal.url=$id"
            if (!poster.postData(ByteArrayContent(page.content, ContentType.parse(page.type)), postUrl)) {
                warn("An error occurred while posting $url")
                continue
            }
            info("POSTed web resource $pageUrl (depth: $level)")
            pause(options.delaySeconds)
            pages++
            if (depth > level && page.type == "text/html") next += links(pageUrl, page, postUrl)
        }
        if (next.isNotEmpty()) pages += crawlLevel(level + 1, next, depth)
        return pages
    }

    private suspend fun fetch(url: String): Page {
        var current = url
        for (hop in 0..MAX_REDIRECTS) {
            if (isDisallowedByRobots(current)) {
                warn("The URL $current is disallowed by robots.txt and will not be crawled.")
                return Page(FORBIDDEN)
            }
            val response = http.get(current) { header(HttpHeaders.UserAgent, USER_AGENT) }
            val status = response.status.value
            if (status in REDIRECTS) {
                val location = response.headers[HttpHeaders.Location] ?: return Page(status)
                val target = URLBuilder(current).takeFrom(location).buildString()
                if (!isSameHost(current, target)) {
                    warn("The URL $url redirects to $target on another host, which is not crawled.")
                    return Page(FORBIDDEN)
                }
                if (isDowngrade(current, target)) {
                    warn("The URL $url redirects from https to $target, which is not crawled.")
                    return Page(FORBIDDEN)
                }
                current = target
                continue
            }
            var redirect: String? = null
            if (normalizeUrlEnding(current) != normalizeUrlEnding(url)) {
                info("The URL $url caused a redirect to $current")
                redirect = current
                visited += normalizeUrlEnding(current)
            }
            if (status != OK) return Page(status, redirect = redirect)
            val type = response.contentType()?.withoutParameters()?.toString().orEmpty()
            if (options.fileTypes != "*" && !isSupported(type)) {
                warn("Skipping URL with unsupported type $type")
                return Page(UNSUPPORTED_MEDIA_TYPE, redirect = redirect)
            }
            val length = response.contentLength()
            val content = if (length != null && length > maxPageBytes) null else response.bodyAsChannel().readRemaining(maxPageBytes + 1).readByteArray()
            if (content == null || content.size > maxPageBytes) {
                warn("Skipping $current, which is larger than $maxPageBytes bytes")
                return Page(PAYLOAD_TOO_LARGE, redirect = redirect)
            }
            return Page(status, type, redirect, content)
        }
        warn("The URL $url redirects more than $MAX_REDIRECTS times")
        return Page(LOOP_DETECTED)
    }

    private fun isSupported(type: String) = MIME_TYPES.any { (ending, mime) -> mime == type && ending in fileTypes }

    private suspend fun isDisallowedByRobots(url: String): Boolean {
        val parsed = Url(url)
        val origin = "${parsed.protocol.name}://${authority(parsed)}"
        val disallows = robots.getOrPut(origin) { robotsRules(origin) }
        val file = parsed.encodedPathAndQuery
        return disallows.any { it == "/" || file.startsWith(it) }
    }

    /**
     * The disallowed paths of the `robots.txt` of [origin], as RFC 9309 reads it: redirects on the
     * same host and scheme are followed, a missing file (4xx) allows everything, and a server error,
     * an unreachable host or a redirect elsewhere disallows everything.
     */
    private suspend fun robotsRules(origin: String): List<String> {
        var url = "$origin/robots.txt"
        for (hop in 0..MAX_REDIRECTS) {
            val response = try {
                http.get(url) { header(HttpHeaders.UserAgent, USER_AGENT) }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                return DISALLOW_ALL
            }
            val status = response.status.value
            when {
                status in 200..299 -> return parseRobotsTxt(response.bodyAsText())
                status in REDIRECTS -> {
                    val location = response.headers[HttpHeaders.Location] ?: return DISALLOW_ALL
                    val target = URLBuilder(url).takeFrom(location).buildString()
                    if (!isSameHost(url, target) || isDowngrade(url, target)) return DISALLOW_ALL
                    url = target
                }
                status in 400..499 -> return emptyList()
                else -> return DISALLOW_ALL
            }
        }
        return DISALLOW_ALL
    }

    private fun isSameHost(from: String, to: String) = isHttpUrl(to) && authority(Url(to)) == authority(Url(from))

    private fun isDowngrade(from: String, to: String) = from.startsWith("https:", ignoreCase = true) && !to.startsWith("https:", ignoreCase = true)

    /** Links on the same host as [pageUrl], read from the XHTML Solr's extracting handler makes of the page. */
    private suspend fun links(pageUrl: String, page: Page, postUrl: String): Set<String> {
        if (options.dryRun) return emptySet()
        val answer = poster.send(ByteArrayContent(page.content, ContentType.parse(page.type)), "$postUrl&extractOnly=true&wt=json")
            ?: return emptySet()
        val xhtml = SolrJson.parseToJsonElement(answer).jsonObject.entries
            .firstOrNull { (key, value) -> key != "responseHeader" && value is JsonPrimitive && value.isString }
            ?.value?.let { (it as JsonPrimitive).content }
            ?: return emptySet()
        val authority = authority(Url(pageUrl))
        return HREF.findAll(xhtml.substringAfter("<body", xhtml))
            .mapNotNull { match -> computeFullUrl(pageUrl, decodeEntities(match.groupValues[1].ifEmpty { match.groupValues[2] })) }
            .filter { isHttpUrl(it) && authority(Url(it)) == authority }
            .toSet()
    }

    private fun isHttpUrl(url: String) = url.startsWith("http://", ignoreCase = true) || url.startsWith("https://", ignoreCase = true)

    override fun close() {
        http.close()
        engine.close()
    }

    companion object {
        /** Seconds between pages unless `--delay` is given. */
        const val DEFAULT_DELAY = 10
        const val MAX_DEPTH = 10

        /** Pages larger than this are skipped. */
        const val MAX_PAGE_BYTES = 50L * 1024 * 1024
        private const val MAX_REDIRECTS = 5
        private val DISALLOW_ALL = listOf("/")
        private val REDIRECTS = setOf(301, 302, 303, 307, 308)
        private const val OK = 200
        private const val FORBIDDEN = 403
        private const val PAYLOAD_TOO_LARGE = 413
        private const val UNSUPPORTED_MEDIA_TYPE = 415
        private const val LOOP_DETECTED = 508
        private const val USER_AGENT = "PostTool-crawler (https://solr.apache.org/)"
    }
}
