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

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.zk.ZkClient

/** A `zk` subcommand: it finds the ZooKeeper through [connection] and runs against a [ZkClient]. */
internal abstract class ZkSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val connection by ConnectionOptions(this)

    protected val verbose by option("-v", "--verbose").help("Print more about what is done.").flag()

    /** Runs [block] with a client of the ZooKeeper and its connection string, and closes the client. */
    protected suspend fun <T> withZk(compressionMinBytes: Int = -1, block: suspend (zk: ZkClient, host: String) -> T): T {
        val host = connection.zkHost()
        debug(verbose) { "Connecting to ZooKeeper at $host ..." }
        return connection.zkClient(host, compressionMinBytes).use { block(it, host) }
    }
}
