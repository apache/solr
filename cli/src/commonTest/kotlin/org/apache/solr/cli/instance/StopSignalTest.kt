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
import io.ktor.network.sockets.InetSocketAddress
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readUTF8Line
import io.ktor.utils.io.writeStringUtf8
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking

class StopSignalTest {

    @Test
    fun sendsKeyAndStopToTheStopPort() = runBlocking {
        val selector = SelectorManager(Dispatchers.Default)
        val server = aSocket(selector).tcp().bind("127.0.0.1", 0)
        val port = (server.localAddress as InetSocketAddress).port
        val received = CompletableDeferred<List<String?>>()
        val serving = launch(Dispatchers.Default) {
            server.accept().let { socket ->
                val input = socket.openReadChannel()
                val lines = listOf(input.readUTF8Line(), input.readUTF8Line())
                received.complete(lines)
                socket.openWriteChannel(autoFlush = true).writeStringUtf8("Stopping\n")
                socket.close()
            }
        }
        try {
            assertTrue(StopSignal().send(port, "SolrRocks"))
            assertEquals(listOf<String?>("SolrRocks", "stop"), received.await())
        } finally {
            serving.cancel()
            server.close()
            selector.close()
        }
    }

    @Test
    fun reportsFalseWhenNobodyListens() = runBlocking {
        val selector = SelectorManager(Dispatchers.Default)
        val server = aSocket(selector).tcp().bind("127.0.0.1", 0)
        val port = (server.localAddress as InetSocketAddress).port
        server.close()
        selector.close()
        assertFalse(StopSignal().send(port, "SolrRocks"))
    }
}
