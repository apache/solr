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

package org.apache.solr.cli.platform

import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.aSocket
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withTimeoutOrNull

/** Whether a TCP connection to [host]:[port] succeeds within [timeout]. */
internal suspend fun acceptsConnections(host: String, port: Int, timeout: Duration = 1.seconds): Boolean {
    val selector = SelectorManager(Dispatchers.Default)
    return try {
        withTimeoutOrNull(timeout) {
            aSocket(selector).tcp().connect(host, port).close()
            true
        } ?: false
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        false
    } finally {
        selector.close()
    }
}
