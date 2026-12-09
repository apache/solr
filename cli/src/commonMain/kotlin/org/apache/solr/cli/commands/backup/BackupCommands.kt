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

package org.apache.solr.cli.commands.backup

import com.github.ajalt.clikt.command.SuspendingCliktCommand
import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import com.github.ajalt.clikt.parameters.types.int
import com.github.ajalt.clikt.parameters.types.restrictTo
import io.ktor.http.encodeURLParameter
import io.ktor.http.encodeURLPathPart
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.put
import org.apache.solr.cli.collections.v2Url
import org.apache.solr.cli.commands.CommandGroup
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.http.normalizeSolrUrl
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.options.OutputFormat
import org.apache.solr.cli.options.confirm
import org.apache.solr.cli.options.outputFormatOption
import org.apache.solr.cli.options.yesOption
import org.apache.solr.cli.utils.SolrJson
import org.apache.solr.cli.utils.toPrettyString

/** `solr backup`: incremental backups of collections, through the Collections API. */
internal class BackupCommand : CommandGroup(name = "backup") {
    override fun help(context: Context) =
        "Back up SolrCloud collections incrementally to a location every node can reach, list the backup points, restore them and delete them."
}

/** A `backup` subcommand: it works on the backup [backupName] at [location]. */
internal abstract class BackupSubcommand(name: String) : SuspendingCliktCommand(name = name) {

    protected val backupName by option("--name", metavar = "name")
        .help("Name of the backup; one backup holds the backup points of one collection.")
        .required()

    protected val location by option("--location", metavar = "path")
        .help("Where the backups are, in the backup repository; for the local file system, a directory every node can reach, allowed by solr.allowPaths.")
        .required()

    protected val repository by option("--repository", metavar = "name").help("Name of the backup repository; the default one if not given.")

    protected val connection by ConnectionOptions(this)

    /** Runs [block] with a client and the v2 API root; a failed request ends with "[failure]: <reason>". */
    protected suspend fun <T> withApi(failure: String, block: suspend (client: SolrHttpClient, api: String) -> T): T =
        withSolr(failure) { client, solrUrl -> block(client, v2Url(solrUrl)) }

    /** Runs [block] with a client and the base URL of the Solr, such as `http://h:8983/solr`. */
    protected suspend fun <T> withSolr(failure: String, block: suspend (client: SolrHttpClient, solrUrl: String) -> T): T {
        val solrUrl = normalizeSolrUrl(connection.solrUrl())
        return connection.httpClient().use { client ->
            try {
                block(client, solrUrl)
            } catch (e: SolrApiException) {
                throw CliktError("$failure: ${e.message}", e)
            }
        }
    }

    /** The query parameters naming the location and repository. */
    protected fun locationQuery(): String =
        "location=${location.encodeURLParameter()}" + (repository?.let { "&repository=${it.encodeURLParameter()}" } ?: "")

    protected val backupPath: String get() = backupName.encodeURLPathPart()
}

internal class BackupCreateCommand : BackupSubcommand(name = "create") {

    override fun help(context: Context) =
        "Add a backup point of a collection to a backup; only the index files that changed since the last point are copied."

    private val collection by option("-c", "--collection", metavar = "collection").help("Name of the collection to back up.").required()

    private val keep by option("--keep", metavar = "count")
        .help("Keep only this many of the newest backup points, deleting older ones.")
        .int()
        .restrictTo(min = 1)

    private val asyncId by option("--async-id", metavar = "id").help("Run the backup in the background as the async request with this id.")

    override suspend fun run() = withApi("Failed to back up collection $collection") { client, api ->
        val body = buildJsonObject {
            put("location", location)
            repository?.let { put("repository", it) }
            keep?.let { put("maxNumBackupPoints", it) }
            asyncId?.let { put("async", it) }
        }
        client.post("$api/collections/${collection.encodeURLPathPart()}/backups/$backupPath/versions", body.toString())
        echo(if (asyncId == null) "Backed up collection $collection to backup $backupName at $location." else "Started backing up collection $collection as async request $asyncId.")
    }
}

internal class BackupListCommand : BackupSubcommand(name = "list") {

    override fun help(context: Context) = "List the backup points of a backup, oldest first."

    private val output by outputFormatOption()

    override suspend fun run() = withApi("Failed to list backup $backupName") { client, api ->
        val answer = SolrJson.parseToJsonElement(client.get("$api/backups/$backupPath/versions?${locationQuery()}").body).jsonObject
        val points = (answer["backups"] as? JsonArray).orEmpty().mapNotNull { it as? JsonObject }
        if (output == OutputFormat.JSON) {
            echo(JsonArray(points).toPrettyString<JsonArray>())
            return@withApi
        }
        val collection = (answer["collection"] as? JsonPrimitive)?.contentOrNull
        if (points.isEmpty()) {
            echo("Backup $backupName at $location has no backup points.")
            return@withApi
        }
        echo("Backup $backupName of collection ${collection ?: "unknown"} at $location:")
        points.forEach { point ->
            fun text(key: String) = (point[key] as? JsonPrimitive)?.contentOrNull
            echo("  ${text("backupId")}: ${text("startTime")}, ${text("indexFileCount")} files, ${text("indexSizeMB")} MB")
        }
    }
}

internal class BackupRestoreCommand : BackupSubcommand(name = "restore") {

    override fun help(context: Context) =
        "Restore a backup point into a collection; a collection that does not exist is created like the one backed up."

    private val collection by option("-c", "--collection", metavar = "collection").help("Name of the collection to restore into.").required()

    private val backupId by option("--backup-id", metavar = "id").help("The backup point to restore; the newest if not given.").int().restrictTo(min = 0)

    private val asyncId by option("--async-id", metavar = "id").help("Run the restore in the background as the async request with this id.")

    private val yes by yesOption()

    override suspend fun run() = withApi("Failed to restore backup $backupName") { client, api ->
        confirm("Restore backup $backupName into collection $collection? Its current documents are replaced.", yes)
        val body = buildJsonObject {
            put("collection", collection)
            put("location", location)
            repository?.let { put("repository", it) }
            backupId?.let { put("backupId", it) }
            asyncId?.let { put("async", it) }
        }
        client.post("$api/backups/$backupPath/restore", body.toString())
        echo(if (asyncId == null) "Restored backup $backupName into collection $collection." else "Started restoring backup $backupName as async request $asyncId.")
    }
}

internal class BackupDeleteCommand : BackupSubcommand(name = "delete") {

    override fun help(context: Context) =
        "Delete backup points: one by --backup-id, all but the newest by --keep-latest, or the files no point uses any more by --purge-unused."

    private val backupId by option("--backup-id", metavar = "id").help("Delete this backup point.").int().restrictTo(min = 0)

    private val keepLatest by option("--keep-latest", metavar = "count").help("Delete all but this many of the newest backup points.").int().restrictTo(min = 1)

    private val purgeUnused by option("--purge-unused").help("Delete the files that no backup point uses any more.").flag()

    private val yes by yesOption()

    override suspend fun run() {
        val chosen = listOfNotNull(backupId?.let { "--backup-id" }, keepLatest?.let { "--keep-latest" }, "--purge-unused".takeIf { purgeUnused })
        if (chosen.size != 1) throw UsageError("Give exactly one of --backup-id, --keep-latest and --purge-unused.")
        // the v1 API: the v2 DELETE of /backups/{name}/versions is answered with 405, as the listing's resource takes that path
        withSolr("Failed to delete from backup $backupName") { client, solrUrl ->
            val id = backupId
            val keep = keepLatest
            val url = "$solrUrl/admin/collections?action=DELETEBACKUP&name=${backupName.encodeURLParameter()}&${locationQuery()}"
            when {
                id != null -> {
                    confirm("Delete backup point $id of backup $backupName?", yes)
                    client.get("$url&backupId=$id")
                    echo("Deleted backup point $id of backup $backupName.")
                }
                keep != null -> {
                    confirm("Delete all but the $keep newest backup points of backup $backupName?", yes)
                    client.get("$url&maxNumBackupPoints=$keep")
                    echo("Deleted all but the $keep newest backup points of backup $backupName.")
                }
                else -> {
                    client.get("$url&purgeUnused=true")
                    echo("Deleted the unused files of backup $backupName.")
                }
            }
        }
    }
}
