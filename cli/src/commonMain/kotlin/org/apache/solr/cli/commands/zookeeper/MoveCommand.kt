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
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.zk.ZkTarget

/** Moves (renames) a znode. */
internal class MoveCommand : ZkSubcommand("mv") {

    override fun help(context: Context) = "Move (rename) a ZooKeeper node."

    override fun helpEpilog(context: Context) =
        "The 'zk:' prefix is optional. When <destination> ends with '/', the last element of <source> is appended to it."

    private val source by argument(name = "source").help("The znode to move.")

    private val destination by argument(name = "destination").help("Its new path.")

    override suspend fun run() {
        val src = ZkTarget.znode(source, "mv")
        val dst = ZkTarget.znode(destination, "mv")
        withZk { zk, host ->
            info("Moving ZNode $src to $dst on ZooKeeper at $host")
            zk.mv(src, dst)
        }
    }
}
