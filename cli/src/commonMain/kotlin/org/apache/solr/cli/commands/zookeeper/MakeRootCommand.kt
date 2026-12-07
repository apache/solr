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
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.zk.ZkTarget

/** Creates a znode path without data, typically a chroot. */
internal class MakeRootCommand : ZkSubcommand("mkroot") {

    override fun help(context: Context) = "Create a ZooKeeper path without data, such as a chroot."

    private val path by argument(name = "path").help("The znode path to create.")

    private val failOnExists by option("--fail-on-exists").help("Fail if the path exists already.").flag()

    override suspend fun run() {
        val znode = ZkTarget.znode(path, "mkroot")
        withZk { zk, host ->
            info("Creating ZooKeeper path $znode on ZooKeeper at $host")
            zk.mkroot(znode, ignoreExisting = !failOnExists)
        }
    }
}
