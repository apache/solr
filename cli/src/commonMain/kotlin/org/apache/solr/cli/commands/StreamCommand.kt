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
import com.github.ajalt.clikt.core.UsageError
import com.github.ajalt.clikt.parameters.arguments.argument
import com.github.ajalt.clikt.parameters.arguments.help
import com.github.ajalt.clikt.parameters.arguments.multiple
import com.github.ajalt.clikt.parameters.groups.provideDelegate
import com.github.ajalt.clikt.parameters.options.default
import com.github.ajalt.clikt.parameters.options.flag
import com.github.ajalt.clikt.parameters.options.help
import com.github.ajalt.clikt.parameters.options.option
import com.github.ajalt.clikt.parameters.types.choice
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readString
import org.apache.solr.cli.auth.clientCredentials
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.stream.RemoteStreamEngine
import org.apache.solr.cli.stream.TupleFormatter
import org.apache.solr.cli.stream.readExpression

/** Runs a streaming expression in Solr or in the CLI and prints its tuples. */
internal class StreamCommand : SuspendingCliktCommand(name = "stream") {

    override fun help(context: Context) =
        "Run a streaming expression in Solr or in the CLI and print its tuples, one per line."

    private val execution by option("--execution")
        .help("Where to run the expression: 'remote' in Solr, or 'local' in the CLI, which alone offers stdin() and local cat().")
        .choice("remote", "local")
        .default("remote")

    private val collection by option("-c", "--name", metavar = "collection")
        .help("Collection to run the expression in; required with --execution remote.")

    private val connection by ConnectionOptions(this)

    private val fields by option("--fields", metavar = "field[,field...]")
        .help("Fields of the tuples to print; by default those of the first tuple, sorted.")

    private val header by option("--header").help("Print a header line with the field names.").flag()

    private val delimiter by option("--delimiter", metavar = "text").help("Text between fields; three spaces by default.").default("   ")

    private val arrayDelimiter by option("--array-delimiter", metavar = "text")
        .help("Text between the values of a multi-valued field.")
        .default("|")

    private val expr by argument("expr").help("A streaming expression, or a file ending in .expr that holds one.")

    private val args by argument("args").help("Values for \$1, \$2 and so on in the expression.").multiple()

    override suspend fun run() {
        val expression = readExpression(expressionText(), args)
        val local = execution == "local"
        if (!local) {
            if (collection == null) throw UsageError("You must provide --name COLLECTION with --execution remote.")
            if ("stdin(" in expression.lowercase()) throw UsageError("The stdin() expression is only usable with --execution local.")
        }
        val engine = if (local) {
            val credentials = connection.effectiveSettings().clientCredentials()
            platform().localStreams(localConnection(), credentials)
        } else {
            RemoteStreamEngine(connection.httpClient(), connection.solrUrl(), collection!!)
        }
        val formatter = TupleFormatter(
            fields?.split(',')?.map { it.trim() },
            header,
            delimiter,
            arrayDelimiter,
        ) { echo(it) }
        engine.use { it.run(expression) { tuple -> formatter.accept(tuple) } }
        formatter.finish()
    }

    private fun expressionText(): String {
        if (!expr.lowercase().endsWith(".expr")) return expr
        val file = Path(platform().absolutePath(expr))
        if (!SystemFileSystem.exists(file)) throw CliktError("No expression file at $file")
        return SystemFileSystem.source(file).buffered().use { it.readString() }
    }

    /**
     * The ZooKeeper of the Solr connected to, or the Solr's URL when it runs without one or cannot
     * be asked; refused credentials end the command.
     */
    private suspend fun localConnection(): String = try {
        connection.zkHost()
    } catch (e: SolrApiException) {
        if (e.error is SolrApiError.Unauthorized || e.error is SolrApiError.Forbidden) throw e
        connection.solrUrl()
    } catch (_: CliktError) {
        connection.solrUrl()
    }
}
