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

/** Sets the ACLs of a znode tree from the ACL provider Solr is configured with. */
internal class UpdateAclsCommand : ZkSubcommand("updateacls") {

    override fun help(context: Context) = "Update the ACLs of a ZooKeeper path and everything below it."

    override fun helpEpilog(context: Context) =
        "The ACLs come from the ACL provider and credentials set with -DzkACLProvider and -DzkCredentialsProvider."

    private val path by argument(name = "path").help("The znode whose tree gets the ACLs.")

    override suspend fun run() {
        val znode = ZkTarget.znode(path, "updateacls")
        withZk { zk, host ->
            info("Updating ACLs of $znode on ZooKeeper at $host")
            zk.updateAcls(znode)
        }
    }
}
