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
import com.github.ajalt.clikt.core.Context
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.check
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.options.required
import com.github.ajalt.clikt.parameters.types.choice
import com.github.ajalt.clikt.parameters.types.long
import kotlin.time.TimeSource
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.compress.gzip
import org.apache.solr.cli.export.EXPORT_FORMATS
import org.apache.solr.cli.export.Exporter
import org.apache.solr.cli.export.documentWriter
import org.apache.solr.cli.export.exportPath
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform

/** Exports the documents of a SolrCloud collection to a local file. */
internal class ExportCommand : SuspendingCliktCommand(name = "export") {

    override fun help(context: Context) = "Export the documents of a collection to a local file."

    private val collection by option("-c", "--name", metavar = "collection").help("Name of the collection.").required()

    private val connection by ConnectionOptions(this)

    private val output by option("--output", metavar = "path")
        .help("File to write, or a directory to write <collection>.<format> in; <collection>.<format> by default.")

    private val format by option("--format").help("Format of the file; a jsonl export can be posted back to /update/ndjson.").choice(*EXPORT_FORMATS.toTypedArray()).default("json")

    private val compress by option("--compress").help("Compress the file with gzip.").flag()

    private val limit by option("--limit", metavar = "count")
        .help("Maximum number of documents to export, or -1 for all.")
        .long()
        .default(DEFAULT_LIMIT)
        .check("must be -1, for all documents, or a positive number") { it == -1L || it > 0 }

    private val query by option("--query", metavar = "query").help("Query for the documents to export.").default("*:*")

    private val fields by option("--fields", metavar = "field[,field...]").help("Fields to export; all by default.")

    override suspend fun run() {
        val start = TimeSource.Monotonic.markNow()
        val path = exportPath(output, collection, format, compress) { isDirectory(it) }
        val file = Path(platform().absolutePath(path))
        connection.httpClient().use { client ->
            val exporter = Exporter(client, info = { echo(it) }, progress = { echo(it, trailingNewline = false) })
            val plan = exporter.plan(connection.solrUrl(), collection)
            val raw = SystemFileSystem.sink(file)
            val written = try {
                documentWriter(format, (if (compress) gzip(raw) else raw).buffered()).use { writer ->
                    exporter.export(plan, query, fields, if (limit == -1L) Long.MAX_VALUE else limit, writer)
                }
            } catch (e: Throwable) {
                SystemFileSystem.delete(file, mustExist = false)
                throw e
            }
            echo("\nTotal Docs exported: $written. Time elapsed: ${start.elapsedNow().inWholeSeconds} seconds")
        }
    }

    private fun isDirectory(path: String) = SystemFileSystem.metadataOrNull(Path(platform().absolutePath(path)))?.isDirectory == true

    private companion object {
        const val DEFAULT_LIMIT = 100L
    }
}
