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

import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.yesOption
import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import org.apache.solr.cli.EchoUtils.debug
import org.apache.solr.cli.EchoUtils.success
import org.apache.solr.cli.EchoUtils.warn
import org.apache.solr.cli.collections.Collections
import org.apache.solr.cli.collections.Configsets
import org.apache.solr.cli.collections.Cores
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.SolrProbe

/** Deletes a collection of a SolrCloud cluster or a core of a user-managed node, with its data. */
internal class DeleteCommand : SuspendingCliktCommand(name = "delete") {

    override fun help(context: Context) = "Delete a collection or core."

    private val name by option("-c", "--name", metavar = "name")
        .help("Name of the collection or core to delete.")
        .required()

    private val deleteConfig by option("--delete-config")
        .help("Also delete the collection's configset, unless another collection still uses it.")
        .flag()

    private val connection by ConnectionOptions(this)

    private val verbose by option("-v", "--verbose").help("Print the requests made.").flag()

    private val yes by yesOption()

    override suspend fun run() {
        val settings = connection.effectiveSettings()
        val baseUrl = connection.solrUrl()
        SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
            if (SolrProbe(client).mode(baseUrl).isCloud) deleteCollection(client, baseUrl) else deleteCore(client, baseUrl)
        }
    }

    private suspend fun deleteCollection(client: SolrHttpClient, baseUrl: String) {
        val collections = Collections(client, baseUrl)
        val config = try {
            collections.configName(name)
        } catch (e: SolrApiException) {
            if ((e.error as? SolrApiError.Http)?.code == NOT_FOUND) throw CliktError("Collection $name not found!")
            throw e
        }
        confirm("Delete collection '$name' and all its data" + (if (deleteConfig && config != null) ", and its configset '$config' if unused" else "") + "?", yes)
        debug(verbose) { "Deleting collection '$name' using the V2 Collections API" }
        collections.delete(name)
        if (deleteConfig && config != null) {
            try {
                Configsets(client, baseUrl).delete(config)
            } catch (e: SolrApiException) {
                warn("WARNING: configset $config was not deleted. Most commonly it is still used by another collection. ${e.message}")
            }
        }
        success("Deleted collection '$name'")
    }

    private suspend fun deleteCore(client: SolrHttpClient, baseUrl: String) {
        confirm("Delete core '$name' with its index, data and instance directories?", yes)
        debug(verbose) { "Deleting core '$name' using the V2 Cores API" }
        Cores(client, baseUrl).unload(name)
        success("Deleted core '$name'")
    }

    private companion object {
        const val NOT_FOUND = 404
    }
}
