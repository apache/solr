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
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import kotlinx.io.files.Path
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.collections.configsetDir
import org.apache.solr.cli.instance.InstanceResolver
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.forbiddenFilesBelow
import org.apache.solr.cli.utils.linksBelow

/** Uploads a configset to `/configs/<name>`. */
internal class UploadCommand : ZkSubcommand("upload") {

    override fun help(context: Context) =
        "Upload a configset to ZooKeeper. Like Solr's configset upload API, it refuses symbolic links and files " +
            "whose type, by their first bytes, is in solr.configset.upload.mimetypes.forbidden: " +
            "Java classes, zip and jar files, tar files and shell scripts by default."

    private val name by option("--conf-name", metavar = "name").help("Name of the configset in ZooKeeper.").required()

    private val confDir by option("--conf-dir", metavar = "dir")
        .help("Directory with solrconfig.xml (or its conf directory), or the name of a configset bundled with Solr.")
        .required()

    override suspend fun run() {
        val serverDir = InstanceResolver(settings(), platform().defaultInstallDir?.let(::Path)).local().serverDir
        val dir = configsetDir(confDir, serverDir) ?: throw CliktError("Specified configuration directory $confDir not found!")
        withZk { zk, host ->
            info("Uploading $dir for config $name to ZooKeeper at $host")
            // ZooKeeper has no links; SolrJ would follow them, or fail on a link to a directory
            linksBelow(dir).firstOrNull()?.let {
                throw CliktError("Not uploading symbolic link $it to configset, as symbolic links are not supported in ZooKeeper")
            }
            // the checks of Solr's configset upload API, which writing to ZooKeeper directly bypasses
            val forbidden = settings()[SettingKeys.CONFIGSET_FORBIDDEN_MIMETYPES].split(',').map { it.trim() }.filter { it.isNotEmpty() }.toSet()
            forbiddenFilesBelow(dir, forbidden) { platform().guessMimeType(it.toString()) }.firstOrNull()?.let { (file, type) ->
                throw CliktError(
                    "Not uploading file $file to configset, as it matched the MAGIC signature of a forbidden mime type $type",
                )
            }
            zk.uploadConfig(dir.toString(), name)
        }
    }
}
