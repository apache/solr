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

package org.apache.solr.cli.start

import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient

/**
 * Polls the Solr at [baseUrl] (for example `http://127.0.0.1:8983/solr`) until it answers, for at
 * most [timeoutSeconds]. A Solr that asks for credentials, or whose certificate this client does
 * not trust, is up as well. Gives up early once [stillRunning] says the process is gone.
 */
internal suspend fun waitUntilReady(
    client: SolrHttpClient,
    baseUrl: String,
    timeoutSeconds: Int,
    stillRunning: suspend () -> Boolean = { true },
    pollMillis: Long = 1_000,
): Boolean = withTimeoutOrNull(timeoutSeconds.seconds) {
    while (stillRunning()) {
        if (answers(client, "$baseUrl/admin/info/system")) return@withTimeoutOrNull true
        delay(pollMillis.milliseconds)
    }
    false
} ?: false

private suspend fun answers(client: SolrHttpClient, url: String): Boolean = try {
    client.get(url)
    true
} catch (e: SolrApiException) {
    when (e.error) {
        is SolrApiError.Unauthorized, is SolrApiError.Forbidden, is SolrApiError.Tls -> true
        is SolrApiError.Unreachable, is SolrApiError.Http -> false
    }
} catch (e: CancellationException) {
    throw e
}
