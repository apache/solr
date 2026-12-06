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

package org.apache.solr.cli.instance

import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readUTF8Line
import io.ktor.utils.io.writeStringUtf8
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Asks Solr to stop itself through the Jetty stop port, which works the same on every platform:
 * the key and the command `stop` are sent as two lines.
 */
open class StopSignal(private val timeout: Duration = 5.seconds) {

    /** Returns whether the request reached the stop port. Never throws for connection problems. */
    open suspend fun send(port: Int, key: String, host: String = "127.0.0.1"): Boolean {
        val selector = SelectorManager(Dispatchers.Default)
        return try {
            withTimeout(timeout) {
                val socket = aSocket(selector).tcp().connect(host, port)
                try {
                    socket.openWriteChannel(autoFlush = true).writeStringUtf8("$key\nstop\n")
                    // Jetty answers before it shuts down; the answer is not needed
                    withTimeoutOrNull(1.seconds) { socket.openReadChannel().readUTF8Line() }
                } finally {
                    socket.close()
                }
            }
            true
        } catch (e: CancellationException) {
            if (e is kotlinx.coroutines.TimeoutCancellationException) false else throw e
        } catch (_: Exception) {
            false
        } finally {
            selector.close()
        }
    }
}
