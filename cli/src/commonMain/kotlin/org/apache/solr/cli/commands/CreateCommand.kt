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

package org.apache.solr.cli.commands

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.info
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.collections.Collections
import org.apache.solr.cli.collections.Configsets
import org.apache.solr.cli.collections.Cores
import org.apache.solr.cli.collections.configsetDir
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.instance.InstanceResolver
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.SolrProbe
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.settingOption
import org.apache.solr.cli.settings.settings
import org.apache.solr.cli.utils.copyDirectory
import org.apache.solr.cli.utils.deleteRecursively
import org.apache.solr.cli.utils.zipDirectory

/**
 * Creates a collection on a SolrCloud cluster or a core on a user-managed node, depending on the
 * mode of the Solr at the URL. A core's configuration is copied into the node's core root, so for a
 * core the CLI has to run on the machine of the node.
 */
internal class CreateCommand : SuspendingCliktCommand(name = "create") {

    override fun help(context: Context) = "Create a collection or core."

    private val name by option("-c", "--name", metavar = "name")
        .help("Name of the collection or core to create.")
        .required()

    private val shards by option("--shards", metavar = "count")
        .help("Number of shards of a collection.")
        .int().restrictTo(min = 1).default(1)

    private val replicas by option("--replication-factor", metavar = "count")
        .help("Number of copies of each document across the collection (replicas per shard).")
        .int().restrictTo(min = 1).default(1)

    private val confDir by option("--conf-dir", metavar = "dir")
        .help("Configuration directory to copy, or the name of a configset bundled with Solr.")
        .default(DEFAULT_CONFIGSET)

    private val confName by option("--conf-name", metavar = "name")
        .help("Name of the configset of a collection; an existing one is reused. Defaults to the collection name.")

    private val solrUrl by settingOption("-s", "--solr-url", key = SettingKeys.URL, metavar = "url")
        .help("Base Solr URL. Defaults to the local Solr on solr.port.")

    private val credentials by settingOption("-u", "--credentials", key = SettingKeys.CREDENTIALS, metavar = "user:password")
        .help("Credentials in the format username:password.")

    private val verbose by option("-v", "--verbose").help("Print the requests made.").flag()

    override suspend fun run() {
        if (!VALID_NAME.matches(name)) {
            throw CliktError(
                "Invalid name '$name'. Names must consist entirely of periods, underscores, hyphens, " +
                    "and alphanumerics, and must not start with a hyphen.",
            )
        }
        val settings = settings().withOverrides(listOfNotNull(credentials?.let { SettingKeys.CREDENTIALS.key to it }).toMap())
        val serverDir = InstanceResolver(settings, platform().defaultInstallDir?.let(::Path)).local().serverDir
        val dir = configsetDir(confDir, serverDir) ?: throw CliktError("Specified configuration directory $confDir not found!")
        val baseUrl = solrUrl?.let(::normalizeSolrUrl) ?: assumeLocalSolrUrl(settings)

        SolrHttpClient(platform().httpEngine(), settings).use { client ->
            val mode = SolrProbe(client).mode(baseUrl)
            warnAboutDefaultConfigset(baseUrl)
            if (mode.isCloud) createCollection(client, baseUrl, dir) else createCore(client, baseUrl, dir)
        }
    }

    private suspend fun createCollection(client: SolrHttpClient, baseUrl: String, dir: Path) {
        val collections = Collections(client, baseUrl)
        if (collections.exists(name)) throw CliktError("Collection '$name' already exists!")
        val configsets = Configsets(client, baseUrl)
        val given = confName?.takeIf { it.isNotBlank() }
        val config = given ?: name
        if (given != null && given in configsets.list()) {
            info("Re-using existing configuration directory $given")
        } else {
            debug(verbose) { "Uploading $dir for config $config using the Configsets V2 API" }
            configsets.upload(config, zipDirectory(dir))
        }
        debug(verbose) { "Creating new collection '$name' using the V2 Collections API" }
        collections.create(name, config = config, shards = shards, replicas = replicas)
        success("Created collection '$name' with $shards shard(s), $replicas replica(s) with config-set '$config'")
    }

    private suspend fun createCore(client: SolrHttpClient, baseUrl: String, dir: Path) {
        val cores = Cores(client, baseUrl)
        if (cores.exists(name)) throw CliktError("Core '$name' already exists!")
        val instanceDir = Path(cores.coreRoot(), name)
        val copied = !SystemFileSystem.exists(instanceDir)
        if (copied) {
            debug(verbose) { "Copying configuration to new core instance directory:\n$instanceDir" }
            copyDirectory(dir, Path(instanceDir, "conf"))
        }
        try {
            cores.create(name, instanceDir = name)
        } catch (e: CliktError) {
            if (copied) deleteRecursively(instanceDir)
            throw e
        }
        success("Created new core '$name'")
    }

    private fun warnAboutDefaultConfigset(baseUrl: String) {
        if (confDir != DEFAULT_CONFIGSET || (confName ?: DEFAULT_CONFIGSET) != DEFAULT_CONFIGSET) return
        warn(
            """
            |WARNING: Using _default configset. Data driven schema functionality is enabled by default, which is
            |         NOT RECOMMENDED for production use.
            |
            |         To turn it off:
            |            solr config -c $name -s $baseUrl --action set-user-property --property update.autoCreateFields --value false
            """.trimMargin(),
        )
    }

    private companion object {
        const val DEFAULT_CONFIGSET = "_default"

        /** Solr's rule for collection and core names. */
        val VALID_NAME = Regex("""(?!-)[._A-Za-z0-9-]+""")
    }
}
