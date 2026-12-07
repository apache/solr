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
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import org.apache.solr.cli.EchoUtils.success

/** Sets or removes a cluster property in `/clusterprops.json`. */
internal class ClusterCommand : ZkSubcommand("cluster") {

    override fun help(context: Context) = "Set or remove a cluster property in ZooKeeper."

    private val property by option("--property", metavar = "name").help("Name of the cluster property, such as urlScheme.").required()

    private val value by option("--value", metavar = "value").help("Value of the property; without it, the property is removed.")

    override suspend fun run() = withZk { zk, _ ->
        zk.setClusterProperty(property, value)
        success(value?.let { "Cluster property $property set to $it" } ?: "Cluster property $property removed")
    }
}
