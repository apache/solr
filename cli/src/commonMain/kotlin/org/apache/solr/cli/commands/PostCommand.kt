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
import com.github.ajalt.clikt.parameters.options.required
import com.github.ajalt.clikt.parameters.types.choice
import com.github.ajalt.clikt.parameters.types.int
import io.ktor.http.encodeURLParameter
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.delay
import kotlinx.io.files.Path
import org.apache.solr.cli.options.ConnectionOptions
import org.apache.solr.cli.platform.platform
import org.apache.solr.cli.post.DEFAULT_FILE_TYPES
import org.apache.solr.cli.post.PostOptions
import org.apache.solr.cli.post.Poster
import org.apache.solr.cli.post.WebCrawler
import org.apache.solr.cli.post.formatDuration
import org.apache.solr.cli.settings.SettingKeys

/** Posts files, directories, web pages, arguments or standard input to a collection's update handler. */
internal class PostCommand : SuspendingCliktCommand(name = "post") {

    override fun help(context: Context) = "Post files, web pages, arguments or standard input to a collection."

    private val collection by option("-c", "--name", metavar = "collection").help("Name of the collection.").required()

    private val connection by ConnectionOptions(this)

    private val mode by option("--mode")
        .help("'files' posts files and directories, 'web' crawls web pages, 'args' posts the arguments and 'stdin' standard input.")
        .choice("files", "web", "args", "stdin")
        .default("files")

    private val skipCommit by option("--skip-commit").help("Do not commit, so the changes are not visible until a commit occurs.").flag()

    private val optimize by option("--optimize").help("Optimize the index after posting, which also commits.").flag()

    private val recursive by option("-r", "--recursive", metavar = "depth")
        .help("How deep to descend into directories or follow links.")
        .int()
        .default(1)

    private val delay by option("--delay", metavar = "seconds")
        .help("Seconds to wait between posts; 10 by default for web pages, else 0.")
        .int()

    private val type by option("--type", metavar = "content-type")
        .help("Content type of everything posted, such as application/json, instead of one by file ending.")

    private val fileTypes by option("--file-types", metavar = "type[,type...]")
        .help("File endings to post from directories, or * for all.")
        .default(DEFAULT_FILE_TYPES)

    private val params by option("--params", metavar = "key=value[&key=value...]")
        .help("URL-encoded parameters for the update requests.")
        .default("")

    private val format by option("--format").help("Post JSON files as Solr update commands to /update rather than as documents.").flag()

    private val dryRun by option("--dry-run").help("List the files that would be posted, without posting them.").flag()

    private val verbose by option("-v", "--verbose").help("Print Solr's responses.").flag()

    private val inputs by argument("input").help("Files, directories, globs, URLs or data, depending on --mode.").multiple()

    override suspend fun run() {
        if (mode == "web" && type != null) throw UsageError("Specifying content-type with \"--mode=web\" is not supported")
        val start = TimeSource.Monotonic.markNow()
        val updateUrl = "${connection.solrUrl()}/${collection.encodeURLParameter()}/update"
        val options = PostOptions(
            type = type,
            solrFormat = format,
            params = params,
            fileTypes = fileTypes,
            delaySeconds = delay ?: if (mode == "web") WebCrawler.DEFAULT_DELAY else 0,
            recursive = recursive,
            dryRun = dryRun,
            verbose = verbose,
        )
        val pause: suspend (Int) -> Unit = { if (it > 0) delay(it.seconds) }
        val failures = connection.httpClient().use { client ->
            val poster = Poster(
                client,
                updateUrl,
                options,
                info = { echo(it) },
                warn = { echo("WARNING: $it", err = true) },
                pause = pause,
            )
            when (mode) {
                "files" -> poster.postFiles(inputs.map(::absolute))
                "args" -> poster.postArgs(inputs)
                "stdin" -> poster.postStdin(platform().readStdin())
                "web" -> WebCrawler(
                    poster,
                    platform().httpEngine(),
                    options,
                    info = { echo(it) },
                    warn = { echo("WARNING: $it", err = true) },
                    pause,
                    timeoutMillis = connection.effectiveSettings()[SettingKeys.HTTP_TIMEOUT_MS].toLong(),
                ).use { it.crawl(inputs) }
            }
            if (!dryRun) {
                if (optimize) poster.optimize() else if (!skipCommit) poster.commit()
            }
            echo("Time spent: ${formatDuration(start.elapsedNow())}")
            poster.failures
        }
        if (failures > 0) throw CliktError("Solr refused $failures of the posts.")
    }

    /** [input] made absolute; of a glob, such as `*.xml` in a directory, only the directory part. */
    private fun absolute(input: String): String {
        val path = Path(input)
        if ('*' !in path.name && '?' !in path.name) return platform().absolutePath(input)
        return Path(platform().absolutePath(path.parent?.toString() ?: "."), path.name).toString()
    }
}
