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

package org.apache.solr.cli.commands.zookeeper

import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.double
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.TimeSource
import kotlinx.coroutines.delay
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.http.ZkAddress
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.zk.zkHostAndPort
import org.apache.solr.cli.zk.zkMode

/**
 * Waits until the ZooKeeper ensemble serves: one of its servers is the leader, or a standalone
 * server, as the `srvr` four-letter command tells. Every address of a host name counts, such as
 * the pods behind a headless Kubernetes service.
 */
internal class WaitCommand : ZkSubcommand("wait") {

  override fun help(context: Context) = "Wait until ZooKeeper serves: until one of its servers is the leader or a standalone server."

  override fun helpEpilog(context: Context) =
    "The servers have to allow the four-letter command srvr, which ZooKeeper's 4lw.commands.whitelist setting does by default."

  private val timeout by option("--max-wait", metavar = "seconds")
    .help("How long to wait before giving up.").int().restrictTo(min = 1).default(DEFAULT_TIMEOUT_SECONDS)

  private val interval by option("--interval", metavar = "seconds")
    .help("Seconds between checks.").double().restrictTo(min = 0.1).default(DEFAULT_INTERVAL_SECONDS)

  override suspend fun run() {
    val platform = platform()
    val address = ZkAddress(connection.zkHost())
    val start = TimeSource.Monotonic.markNow()
    while (true) {
      for (server in address.hosts) {
        val (host, port) = zkHostAndPort(server)
        for (ip in platform.resolveAll(host)) {
          val answer = platform.zkFourLetterWord(ip, port, "srvr")
          val mode = answer?.let(::zkMode)
          if (mode == "leader" || mode == "standalone") {
            success("ZooKeeper is ready: $ip:$port of $server is the $mode.")
            return
          }
          if (verbose) {
            info(
              when {
                answer == null -> "$server ($ip:$port) cannot be reached yet."
                mode == null -> "$server ($ip:$port) does not serve requests yet."
                else -> "$server ($ip:$port) is a $mode."
              },
            )
          }
        }
      }
      if (start.elapsedNow().inWholeSeconds >= timeout) {
        throw CliktError("ZooKeeper at $address has no leader after $timeout seconds; giving up.")
      }
      delay((interval * MILLIS_PER_SECOND).toLong().milliseconds)
    }
  }

  private companion object {
    const val DEFAULT_TIMEOUT_SECONDS = 600
    const val DEFAULT_INTERVAL_SECONDS = 5.0
    const val MILLIS_PER_SECOND = 1000
  }
}
