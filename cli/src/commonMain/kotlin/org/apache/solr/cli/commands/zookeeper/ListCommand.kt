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

import com.github.ajalt.clikt.core.Context
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import org.apache.solr.cli.options.OutputFormat
import org.apache.solr.cli.options.outputFormatOption
import org.apache.solr.cli.utils.toPrettyString
import org.apache.solr.cli.zk.ZkClient
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.zk.ZkTarget

/** Lists the children of a znode, recursively if asked. */
internal class ListCommand : ZkSubcommand("ls") {

    override fun help(context: Context) = "List the children of a ZooKeeper node."

    private val path by argument(name = "path").help("The znode to list, such as / or zk:/configs.")

    private val recursive by option("-r", "--recursive").help("List the whole tree below the znode.").flag()

    private val output by outputFormatOption()

    override suspend fun run() = withZk { zk, host ->
        val znode = ZkTarget.znode(path, "ls")
        debug(verbose) { "Getting listing for ZooKeeper node $znode from ZooKeeper at $host recursive: $recursive" }
        if (output == OutputFormat.JSON) {
            val paths = if (recursive) descendants(zk, znode) else zk.children(znode).sorted()
            echo(JsonArray(paths.map(::JsonPrimitive)).toPrettyString<JsonArray>())
        } else {
            echo(zk.ls(znode, recursive).trimEnd())
        }
    }

    /** The paths of all znodes below [znode], parents before their children. */
    private suspend fun descendants(zk: ZkClient, znode: String): List<String> =
        zk.children(znode).sorted().flatMap { child ->
            val childPath = "${znode.trimEnd('/')}/$child"
            listOf(childPath) + descendants(zk, childPath)
        }
}
