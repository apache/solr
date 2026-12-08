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

package org.apache.solr.cli.commands.snapshot

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import org.apache.solr.cli.collections.MalformedSnapshotsAnswer
import org.apache.solr.cli.collections.Snapshots
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.options.ConnectionOptions

/** A `snapshot` subcommand: it works on the snapshots of collection [collection]. */
internal abstract class SnapshotSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val collection by option("-c", "--name", metavar = "collection")
        .help("Name of the collection.")
        .required()

    protected val connection by ConnectionOptions(this)

    /** Runs [block] against the snapshots API; a failed request ends with "[failure]: <reason>". */
    protected suspend fun <T> withSnapshots(failure: String, block: suspend (Snapshots) -> T): T {
        val baseUrl = connection.solrUrl()
        return connection.httpClient().use { client ->
            try {
                block(Snapshots(client, baseUrl))
            } catch (e: SolrApiException) {
                throw CliktError("$failure: ${e.message}", e)
            } catch (e: MalformedSnapshotsAnswer) {
                throw CliktError("$failure: ${e.message}", e)
            }
        }
    }
}

/** Option of the snapshot to work on. */
internal fun SuspendingCliktCommand.snapshotNameOption() =
    option("--snapshot-name", metavar = "name").help("Name of the snapshot.").required()
