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

package org.apache.solr.cli.watch

import com.github.ajalt.clikt.core.BaseCliktCommand
import com.github.ajalt.clikt.parameters.groups.OptionGroup
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.double
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlin.time.Clock
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.delay
import kotlinx.serialization.json.JsonPrimitive
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.platform.platform

/** `--watch`, `--interval` and `--count` of a command with a live view. */
internal class WatchOptions : OptionGroup("Live view") {
    val watch by option("--watch").help("Keep showing the cluster, refreshed every --interval seconds, until interrupted.").flag()
    val interval by option("--interval", metavar = "seconds").help("Seconds between refreshes of --watch.").double().restrictTo(min = 0.1).default(2.0)
    val count by option("--count", metavar = "refreshes").help("Stop --watch after this many refreshes.").int().restrictTo(min = 1)
}

/**
 * Shows the cluster at [baseUrl], or only [collection], every [WatchOptions.interval] seconds: at a
 * terminal the screen is redrawn, else every refresh is one line of JSON. A refresh that fails is
 * reported and the next one tried; credentials that Solr refuses end the watch.
 */
internal suspend fun BaseCliktCommand<*>.watchCluster(
    client: SolrHttpClient,
    baseUrl: String,
    options: WatchOptions,
    collection: String? = null,
) {
    val interactive = platform().interactive
    val colors = Colors(interactive)
    val title = "Solr " + (collection?.let { "collection $it" } ?: "cluster") + " at $baseUrl, every ${formatSeconds(options.interval)} s"
    val watcher = ClusterWatcher(client)
    var previous: ClusterSnapshot? = null
    var refreshes = 0
    while (true) {
        val now = Clock.System.now().toEpochMilliseconds()
        val frame = try {
            val snapshot = watcher.snapshot(baseUrl, now, collection)
            val text = if (interactive) renderSnapshot(snapshot, previous, title, colors) + "\nPress Ctrl+C to stop.\n" else snapshot.toJsonLine() + "\n"
            previous = snapshot
            text
        } catch (e: SolrApiException) {
            if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden || e.error is SolrApiError.Tls) throw e
            if (interactive) "$title\n\n${colors.red("Could not reach Solr: ${e.message}")}\n" else """{"timeMillis":$now,"error":${JsonPrimitive(e.message.orEmpty())}}""" + "\n"
        }
        echo((if (interactive) CLEAR_SCREEN else "") + frame, trailingNewline = false)
        refreshes++
        if (options.count?.let { refreshes >= it } == true) return
        delay((options.interval * MILLIS_PER_SECOND).toLong().milliseconds)
    }
}

private fun formatSeconds(seconds: Double) = if (seconds == seconds.toLong().toDouble()) seconds.toLong().toString() else seconds.toString()

private const val CLEAR_SCREEN = "\u001b[H\u001b[2J"
private const val MILLIS_PER_SECOND = 1000
