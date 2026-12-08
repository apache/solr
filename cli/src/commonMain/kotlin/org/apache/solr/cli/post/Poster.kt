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

package org.apache.solr.cli.post

import io.ktor.http.ContentType
import io.ktor.http.content.ByteArrayContent
import io.ktor.http.content.OutgoingContent
import io.ktor.http.encodeURLParameter
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.writeFully
import kotlin.time.Duration
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import org.apache.solr.cli.http.SolrApiError
import org.apache.solr.cli.http.SolrApiException
import org.apache.solr.cli.http.SolrHttpClient

internal const val DEFAULT_FILE_TYPES =
    "xml,json,jsonl,ndjson,csv,pdf,doc,docx,ppt,pptx,xls,xlsx,odt,odp,ods,ott,otp,ots,rtf,htm,html,txt,log"

internal const val DEFAULT_CONTENT_TYPE = "application/json"

/** Content type of newline-delimited JSON, which Solr's update handler reads one document per line. */
internal const val NDJSON_CONTENT_TYPE = "application/x-ndjson"

/** Content types by file ending. */
internal val MIME_TYPES = mapOf(
    "xml" to "application/xml",
    "csv" to "text/csv",
    "json" to "application/json",
    "jsonl" to NDJSON_CONTENT_TYPE,
    "ndjson" to NDJSON_CONTENT_TYPE,
    "pdf" to "application/pdf",
    "rtf" to "text/rtf",
    "html" to "text/html",
    "htm" to "text/html",
    "doc" to "application/msword",
    "docx" to "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "ppt" to "application/vnd.ms-powerpoint",
    "pptx" to "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "xls" to "application/vnd.ms-excel",
    "xlsx" to "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "odt" to "application/vnd.oasis.opendocument.text",
    "ott" to "application/vnd.oasis.opendocument.text",
    "odp" to "application/vnd.oasis.opendocument.presentation",
    "otp" to "application/vnd.oasis.opendocument.presentation",
    "ods" to "application/vnd.oasis.opendocument.spreadsheet",
    "ots" to "application/vnd.oasis.opendocument.spreadsheet",
    "txt" to "text/plain",
    "log" to "text/plain",
)

/** The content type of a file named [name], `application/octet-stream` if its ending is unknown. */
internal fun guessType(name: String): String = MIME_TYPES[name.substringAfterLast('.').lowercase()] ?: "application/octet-stream"

/** Matches the names of files with one of [fileTypes], a comma separated list of endings or `*`. */
internal fun fileTypeFilter(fileTypes: String): Regex =
    if (fileTypes == "*") Regex(".*") else Regex("^.*\\.(" + fileTypes.replace(",", "|") + ")$", RegexOption.IGNORE_CASE)

/** Matches the names that the file name glob [glob] (with `*` and `?`) matches. */
internal fun globRegex(glob: String): Regex {
    val pattern = glob.replace("^", "\\^").replace("$", "\\$").replace(".", "\\.").replace("(", "\\(")
        .replace(")", "\\)").replace("+", "\\+").replace("*", ".*").replace("?", ".")
    return Regex("^$pattern$", RegexOption.IGNORE_CASE)
}

/** [url] with the `key=value` pairs of [params] (separated by `&`) appended; others are reported to [warn]. */
internal fun appendParams(url: String, params: String, warn: (String) -> Unit): String {
    val result = StringBuilder(url)
    params.split('&').filter { it.isNotBlank() }.forEach { param ->
        val kv = param.split('=')
        if (kv.size == 2) {
            result.append(if ('?' in result) '&' else '?').append(kv[0]).append('=').append(kv[1])
        } else {
            warn("Skipping param $param which is not on form key=value")
        }
    }
    return result.toString()
}

/** [duration] as `H:mm:ss.SSS`. */
internal fun formatDuration(duration: Duration): String {
    val ms = duration.inWholeMilliseconds
    fun pad(n: Long, width: Int) = n.toString().padStart(width, '0')
    return "${ms / 3_600_000}:${pad(ms / 60_000 % 60, 2)}:${pad(ms / 1000 % 60, 2)}.${pad(ms % 1000, 3)}"
}

/** How `post` shapes and sends what it posts. */
internal data class PostOptions(
    /** Content type for everything posted; `null` to choose it by file ending ("auto mode"). */
    val type: String?,
    /** JSON holds Solr update commands rather than documents. */
    val solrFormat: Boolean = false,
    /** URL-encoded `key=value` pairs, separated by `&`, for every update request. */
    val params: String = "",
    val fileTypes: String = DEFAULT_FILE_TYPES,
    val delaySeconds: Int = 0,
    val recursive: Int = 1,
    val dryRun: Boolean = false,
    val verbose: Boolean = false,
)

/**
 * Posts files, directories, globs, strings or bytes to the update handler at [updateUrl]. A
 * request Solr answers with an error is reported to [warn] and counted in [failures]; any other
 * failure, such as Solr being unreachable or refusing the credentials, ends the run.
 */
internal class Poster(
    private val client: SolrHttpClient,
    val updateUrl: String,
    private val options: PostOptions,
    private val info: (String) -> Unit,
    private val warn: (String) -> Unit,
    private val pause: suspend (seconds: Int) -> Unit,
) {
    private val auto = options.type == null
    private val fileFilter = try {
        fileTypeFilter(options.fileTypes)
    } catch (e: IllegalArgumentException) {
        throw IllegalArgumentException("Invalid type list ${options.fileTypes}. ${e.message}", e)
    }

    /** Requests Solr answered with an error. */
    var failures = 0
        private set

    /** Posts the files, directories and globs in [paths], which are absolute. */
    suspend fun postFiles(paths: List<String>): Int {
        info("Posting files to [base] url $updateUrl" + (if (auto) "" else " using content-type ${options.type}") + "...")
        if (auto) info("Entering auto mode. File endings considered are ${options.fileTypes}")
        if (options.recursive > 0 && paths.any { isDirectory(Path(it)) }) {
            info("Entering recursive mode, max depth=${options.recursive}, delay=${options.delaySeconds}s")
        }
        val posted = paths.sumOf { postPath(Path(it)) }
        info(if (options.dryRun) "Dry run complete. $posted would have been indexed." else "$posted files indexed.")
        return posted
    }

    suspend fun postArgs(args: List<String>) {
        info("POSTing args to $updateUrl...")
        args.forEach { postData(ByteArrayContent(it.encodeToByteArray(), contentType()), updateUrl) }
    }

    suspend fun postStdin(data: ByteArray) {
        info("POSTing stdin to $updateUrl...")
        postData(ByteArrayContent(data, contentType()), updateUrl)
    }

    suspend fun commit() {
        info("COMMITting Solr index changes to $updateUrl...")
        client.get("$updateUrl?commit=true")
    }

    suspend fun optimize() {
        info("Performing an OPTIMIZE to $updateUrl...")
        client.get("$updateUrl?optimize=true")
    }

    /**
     * Posts [content] to [url] with the `--params` appended, and prints Solr's answer when verbose.
     * Returns whether Solr accepted it.
     */
    suspend fun postData(content: OutgoingContent, url: String): Boolean {
        if (options.dryRun) return true
        val body = send(content, url) ?: return false
        if (options.verbose) info(body)
        return true
    }

    /** Posts [content] to [url] with the `--params` appended; Solr's answer, `null` if it refused. */
    suspend fun send(content: OutgoingContent, url: String): String? = try {
        client.post(appendParams(url, options.params, warn), content).body
    } catch (e: SolrApiException) {
        if (e.error !is SolrApiError.Http) throw e
        warn(e.error.message)
        failures++
        null
    }

    private fun contentType() = ContentType.parse(options.type ?: DEFAULT_CONTENT_TYPE)

    private suspend fun postPath(path: Path): Int {
        val metadata = SystemFileSystem.metadataOrNull(path)
        return when {
            metadata?.isDirectory == true -> postDirectory(path, 0)
            metadata?.isRegularFile == true -> if (matchesFileTypes(path)) {
                postFileList(listOf(path))
            } else {
                warn("Skipping $path, its file type is not in ${options.fileTypes}")
                0
            }
            else -> postGlob(path)
        }
    }

    private suspend fun postDirectory(dir: Path, depth: Int): Int {
        if (isHidden(dir) && dir.name != ".") return 0
        val entries = list(dir)
        val files = entries.filter { isPostable(it) && fileFilter.containsMatchIn(it.name) }
        info("Indexing directory $dir (${files.size} files, depth=$depth)")
        var posted = postFileList(files)
        if (options.recursive > depth) {
            entries.filter(::isDirectory).forEach { posted += postDirectory(it, depth + 1) }
        }
        return posted
    }

    /** Posts the files whose names match the glob in the last part of [pattern]. */
    private suspend fun postGlob(pattern: Path): Int {
        val parent = pattern.parent ?: Path(".")
        val glob = globRegex(pattern.name)
        val matches = if (isDirectory(parent)) list(parent).filter { glob.containsMatchIn(it.name) } else emptyList()
        val files = matches.filter(::matchesFileTypes)
        return when {
            matches.isEmpty() -> 0.also { warn("No files or directories matching $pattern") }
            files.isEmpty() -> 0.also { warn("No files matching $pattern have a file type in ${options.fileTypes}") }
            else -> postFileList(files)
        }
    }

    private suspend fun postFileList(files: List<Path>): Int {
        var posted = 0
        for (file in files.filter(::isPostable)) {
            postFile(file)
            pause(options.delaySeconds)
            posted++
        }
        return posted
    }

    private suspend fun postFile(file: Path) {
        val type = if (auto) guessType(file.name) else options.type ?: DEFAULT_CONTENT_TYPE
        var suffix = ""
        var url = updateUrl
        if (auto) {
            if (type == "application/json" && !options.solrFormat) {
                suffix = "/json/docs"
                url = "$updateUrl$suffix"
            } else if (type !in SOLR_TYPES) {
                suffix = "/extract"
                val id = file.toString().encodeURLParameter()
                url = "$updateUrl$suffix?resource.name=$id&literal.id=$id"
            }
        }
        val what = "file ${file.name}" + (if (auto) " ($type)" else "") + " to [base]$suffix"
        if (options.dryRun) {
            info("DRY RUN of POSTing $what")
            return
        }
        info("POSTing $what")
        postData(FileContent(file, ContentType.parse(type), SystemFileSystem.metadataOrNull(file)?.size), url)
    }

    private fun matchesFileTypes(path: Path) = !auto || fileFilter.containsMatchIn(path.name)

    private fun list(dir: Path): List<Path> = SystemFileSystem.list(dir).sortedBy { it.name }

    private fun isDirectory(path: Path) = SystemFileSystem.metadataOrNull(path)?.isDirectory == true

    private fun isPostable(path: Path) = SystemFileSystem.metadataOrNull(path)?.isRegularFile == true && !isHidden(path)

    private fun isHidden(path: Path) = path.name.startsWith(".")

    private companion object {
        /** Types Solr's update handler reads itself; the others go to the extracting handler. */
        val SOLR_TYPES = setOf("application/xml", "text/csv", "application/json", NDJSON_CONTENT_TYPE)
    }
}

/** The bytes of [file], streamed as the body of a request. */
private class FileContent(
    private val file: Path,
    override val contentType: ContentType,
    override val contentLength: Long?,
) : OutgoingContent.WriteChannelContent() {
    override suspend fun writeTo(channel: ByteWriteChannel) {
        SystemFileSystem.source(file).buffered().use { source ->
            val buffer = ByteArray(BUFFER_SIZE)
            while (true) {
                val read = source.readAtMostTo(buffer)
                if (read == -1) break
                channel.writeFully(buffer, 0, read)
            }
        }
    }

    private companion object {
        const val BUFFER_SIZE = 8192
    }
}
