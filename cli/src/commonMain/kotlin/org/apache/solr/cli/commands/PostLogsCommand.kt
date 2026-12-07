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
import io.ktor.http.encodeURLParameter
import kotlin.uuid.Uuid
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readLine
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.post.LogRecordReader

/** Indexes Solr log files, one document per log record, for analysis in a collection. */
internal class PostLogsCommand : SuspendingCliktCommand(name = "postlogs") {

    override fun help(context: Context) = "Index Solr logs in the out-of-the-box log format into a collection."

    private val collection by option("-c", "--name", metavar = "collection").help("Name of the collection.").required()

    private val rootDir by option("--root-dir", metavar = "path")
        .help("A log file, or a directory below which every file is indexed.")
        .required()

    private val connection by ConnectionOptions(this)

    private var failures = 0

    override suspend fun run() {
        val root = Path(platform().absolutePath(rootDir))
        if (!SystemFileSystem.exists(root)) throw CliktError("No log file or directory at $root.")
        val updateUrl = "${connection.solrUrl()}/${collection.encodeURLParameter()}/update"
        connection.httpClient().use { client ->
            val batch = mutableListOf<JsonObject>()
            for (file in files(root)) {
                SystemFileSystem.source(file).buffered().use { source ->
                    val reader = LogRecordReader { source.readLine() }
                    while (true) {
                        val record = reader.readRecord() ?: break
                        batch += document(record, file.name)
                        if (batch.size == BATCH_SIZE) {
                            echo("Sending batch of $BATCH_SIZE log records...")
                            send(client, updateUrl, batch)
                            batch.clear()
                        }
                    }
                }
            }
            if (batch.isNotEmpty()) {
                echo("Sending last batch ...")
                send(client, updateUrl, batch)
                try {
                    client.get("$updateUrl?commit=true")
                    echo("Committed")
                } catch (e: SolrApiException) {
                    echo("Unable to commit documents: ${e.message}", err = true)
                    failures++
                }
            }
        }
        if (failures > 0) throw CliktError("Solr refused $failures of the requests.")
    }

    private suspend fun send(client: SolrHttpClient, updateUrl: String, batch: List<JsonObject>) {
        try {
            client.post(updateUrl, JsonArray(batch).toString())
            echo("Batch sent")
        } catch (e: SolrApiException) {
            echo("Batch sending failed: ${e.message}", err = true)
            failures++
        }
    }

    private fun document(record: Map<String, Any>, fileName: String): JsonObject {
        val fields = record.mapValues { (_, value) ->
            when (value) {
                is List<*> -> JsonArray(value.map { JsonPrimitive(it.toString()) })
                else -> JsonPrimitive(value.toString())
            }
        }
        return JsonObject(fields + mapOf("id" to JsonPrimitive(Uuid.random().toString()), "file_s" to JsonPrimitive(fileName)))
    }

    /** The regular files at or below [root], in name order. */
    private fun files(root: Path): List<Path> {
        val metadata = SystemFileSystem.metadataOrNull(root) ?: return emptyList()
        if (metadata.isRegularFile) return listOf(root)
        if (!metadata.isDirectory) return emptyList()
        return SystemFileSystem.list(root).sortedBy { it.name }.flatMap(::files)
    }

    private companion object {
        const val BATCH_SIZE = 300
    }
}
