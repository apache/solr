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
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import kotlinx.serialization.json.JsonObject
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.services.CollectionHealth
import org.apache.solr.cli.services.SolrProbe
import org.apache.solr.cli.utils.toPrettyString
import org.apache.solr.cli.watch.WatchOptions
import org.apache.solr.cli.watch.watchCluster

/** Prints the health of a SolrCloud collection, its shards and replicas as JSON. */
internal class HealthCheckCommand : SuspendingCliktCommand(name = "healthcheck") {

    override fun help(context: Context) = "Check the health of a SolrCloud collection."

    private val collection by option("-c", "--name", metavar = "collection")
        .help("Name of the collection to check.")
        .required()

    private val connection by ConnectionOptions(this)

    private val watchOptions by WatchOptions()

    override suspend fun run() {
        val settings = connection.effectiveSettings()
        val baseUrl = connection.solrUrl()
        val report = SolrHttpClient(platform().httpEngine(settings), settings).use { client ->
            if (!SolrProbe(client).mode(baseUrl).isCloud) throw CliktError("Healthcheck tool only works in Solr Cloud mode.")
            if (watchOptions.watch) return watchCluster(client, baseUrl, watchOptions, collection)
            CollectionHealth(client).report(baseUrl, collection)
        }
        echo(report.toPrettyString<JsonObject>())
    }
}
