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
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import org.apache.solr.cli.EchoUtils.info

/** Downloads the configset `/configs/<name>` into `<dir>/conf`. */
internal class DownloadCommand : ZkSubcommand("download") {

    override fun help(context: Context) = "Download a configset from ZooKeeper."

    private val name by option("--conf-name", metavar = "name").help("Name of the configset in ZooKeeper.").required()

    private val confDir by option("--conf-dir", metavar = "dir")
        .help("Directory to download to; the files go to its conf directory.")
        .default(".")

    override suspend fun run() = withZk { zk, host ->
        info("Downloading config $name to $confDir from ZooKeeper at $host")
        zk.downloadConfig(name, confDir)
    }
}
