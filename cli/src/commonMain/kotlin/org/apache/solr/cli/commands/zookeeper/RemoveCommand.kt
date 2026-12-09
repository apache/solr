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

import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.yesOption
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.zk.ZkTarget

/** Removes a znode; the root and ZooKeeper's own tree are refused. */
internal class RemoveCommand : ZkSubcommand("rm") {

    override fun help(context: Context) = "Remove a ZooKeeper node."

    private val path by argument(name = "path").help("The znode to remove; the 'zk:' prefix is optional.")

    private val recursive by option("-r", "--recursive").help("Also remove everything below the znode.").flag()

    private val yes by yesOption()

    override suspend fun run() {
        val znode = ZkTarget.znode(path, "rm")
        if (recursive) confirm("Remove $znode and everything below it from ZooKeeper?", yes)
        withZk { zk, host ->
            info("Removing ZooKeeper node $znode from ZooKeeper at $host recursive: $recursive")
            zk.rm(znode, recursive)
        }
    }
}
