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

package org.apache.solr.cli.zk

import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readRemaining
import io.ktor.utils.io.writeStringUtf8
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import kotlinx.io.readString

/**
 * Sends a four-letter command such as `srvr` to a ZooKeeper server and returns its answer, `null`
 * if the server cannot be reached. The server has to allow the command (`4lw.commands.whitelist`).
 */
internal suspend fun fourLetterWord(host: String, port: Int, word: String): String? {
  val selector = SelectorManager(Dispatchers.Default)
  return try {
    withTimeout(5.seconds) {
      val socket = aSocket(selector).tcp().connect(host, port)
      try {
        socket.openWriteChannel(autoFlush = true).writeStringUtf8(word)
        // the server answers and closes the connection
        socket.openReadChannel().readRemaining().readString()
      } finally {
        socket.close()
      }
    }
  } catch (e: CancellationException) {
    if (e is TimeoutCancellationException) null else throw e
  } catch (_: Exception) {
    null
  }
}

/** The role in an answer to `srvr`: `leader`, `follower`, `standalone`...; `null` if the server does not serve. */
internal fun zkMode(srvr: String): String? {
  if ("not currently serving requests" in srvr) return null
  return srvr.lineSequence().firstOrNull { it.startsWith("Mode: ") }?.removePrefix("Mode: ")?.trim()?.takeIf { it.isNotEmpty() }
}

/** `host:port`, `host` or `[::1]:2181` as host and port, 2181 if none is given. */
internal fun zkHostAndPort(address: String): Pair<String, Int> {
  val ipv6 = Regex("""^\[(.+)](?::(\d+))?$""").matchEntire(address)
  if (ipv6 != null) return ipv6.groupValues[1] to (ipv6.groupValues[2].toIntOrNull() ?: DEFAULT_ZK_PORT)
  val host = address.substringBefore(':')
  return host to (address.substringAfter(':', "").toIntOrNull() ?: DEFAULT_ZK_PORT)
}

private const val DEFAULT_ZK_PORT = 2181
