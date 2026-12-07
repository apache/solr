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

package org.apache.solr.cli.stream

import com.github.ajalt.clikt.core.CliktError
import java.io.BufferedReader
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.GZIPInputStream
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import org.apache.solr.client.solrj.impl.CloudSolrClient
import org.apache.solr.client.solrj.impl.HttpJdkSolrClient
import org.apache.solr.client.solrj.io.SolrClientCache
import org.apache.solr.client.solrj.io.Tuple
import org.apache.solr.client.solrj.io.comp.StreamComparator
import org.apache.solr.client.solrj.io.stream.StreamContext
import org.apache.solr.client.solrj.io.stream.TupleStream
import org.apache.solr.client.solrj.io.stream.expr.DefaultStreamFactory
import org.apache.solr.client.solrj.io.stream.expr.Explanation
import org.apache.solr.client.solrj.io.stream.expr.Expressible
import org.apache.solr.client.solrj.io.stream.expr.StreamExplanation
import org.apache.solr.client.solrj.io.stream.expr.StreamExpression
import org.apache.solr.client.solrj.io.stream.expr.StreamExpressionParameter
import org.apache.solr.client.solrj.io.stream.expr.StreamFactory

/**
 * Runs streaming expressions in the CLI's process with SolrJ, against [connection], a ZooKeeper
 * connection string or a Solr URL. Besides SolrJ's functions it offers `stdin()`, the lines of
 * standard input, and `cat()` over local files.
 */
internal class SolrJStreamEngine(connection: String, credentials: String?) : StreamEngine {

    private val http = HttpJdkSolrClient.Builder().withOptionalBasicAuthCredentials(credentials).build()
    private val cache = SolrClientCache(http).apply { if (credentials != null) setBasicAuthCredentials(credentials) }
    private val factory: StreamFactory = DefaultStreamFactory()
        .withDefaultSolrConnection(CloudSolrClient.CloudSolrClientConnection.parse(connection))
        .withFunctionName("stdin", StandardInStream::class.java)
        .withFunctionName("cat", LocalCatStream::class.java)

    override suspend fun run(expression: String, emit: (Map<String, Any?>) -> Unit) = runInterruptible(Dispatchers.IO) {
        val stream = try {
            factory.constructStream(expression)
        } catch (e: Exception) {
            throw CliktError("Invalid streaming expression: ${e.message}", e)
        }
        stream.setStreamContext(
            StreamContext().apply {
                setSolrClientCache(cache)
                setStreamFactory(factory)
            },
        )
        try {
            stream.open()
            while (true) {
                val tuple = stream.read()
                if (tuple.EXCEPTION) throw CliktError(tuple.exception)
                if (tuple.EOF) break
                emit(tuple.fields)
            }
        } catch (e: CliktError) {
            throw e
        } catch (e: Exception) {
            throw CliktError("Running the expression failed: ${rootMessage(e)}", e)
        } finally {
            stream.close()
        }
    }

    override fun close() {
        cache.close()
        http.close()
    }

    private fun rootMessage(e: Throwable): String? = generateSequence(e) { it.cause }.mapNotNull { it.message }.lastOrNull() ?: e.toString()
}

/** `stdin()`: the lines of standard input, as tuples of `line` and `file`, which is `cat`. */
internal class StandardInStream(
    @Suppress("unused") expression: StreamExpression,
    @Suppress("unused") factory: StreamFactory,
) : TupleStream(), Expressible {

    private var reader: BufferedReader? = null

    override fun setStreamContext(context: StreamContext) {}

    override fun children(): List<TupleStream> = emptyList()

    override fun open() {
        reader = System.`in`.bufferedReader(Charsets.UTF_8)
    }

    // standard input stays open: the CLI does not own it
    override fun close() {}

    override fun read(): Tuple = reader?.readLine()?.let { Tuple("line", it, "file", "cat") } ?: Tuple.EOF()

    override fun getStreamSort(): StreamComparator? = null

    override fun toExpression(factory: StreamFactory): StreamExpressionParameter = StreamExpression(factory.getFunctionName(javaClass))

    override fun toExplanation(factory: StreamFactory): Explanation = StreamExplanation(streamNodeId.toString())
        .withFunctionName(factory.getFunctionName(javaClass))
        .withImplementingClass(javaClass.name)
        .withExpressionType(Explanation.ExpressionType.STREAM_SOURCE)
}

/**
 * `cat("path[,path...]", maxLines=n)` over local files: the lines of the files, and of the files
 * below directories in name order, as tuples of `file` and `line`. Files ending in `.gz` are
 * decompressed; symbolic links are skipped. Solr's own `cat` reads only below its user files.
 */
internal class LocalCatStream(expression: StreamExpression, factory: StreamFactory) : TupleStream(), Expressible {

    private val paths: String = factory.getValueOperand(expression, 0)?.let(::stripQuotes)?.takeIf { it.isNotEmpty() }
        ?: throw IllegalArgumentException("No filepaths provided to stream")
    private val maxLines: Int = factory.getIntOperand(expression, "maxLines", -1)

    private var files: Iterator<Pair<String, Path>> = emptyList<Pair<String, Path>>().iterator()
    private var current: String? = null
    private var reader: BufferedReader? = null
    private var linesReturned = 0

    override fun setStreamContext(context: StreamContext) {}

    override fun children(): List<TupleStream> = emptyList()

    override fun open() {
        val seeds = paths.split(',').map { root ->
            val path = Path.of(root).normalize()
            if (!Files.exists(path)) throw IOException("file/directory to stream doesn't exist: $root")
            root to path
        }
        files = seeds.flatMap { (display, path) -> readableFiles(display, path) }.iterator()
    }

    override fun read(): Tuple {
        if (maxLines in 0..linesReturned) {
            closeCurrent()
            return Tuple.EOF()
        }
        while (true) {
            val line = reader?.readLine()
            if (line != null) {
                linesReturned++
                return Tuple("file", current, "line", line)
            }
            closeCurrent()
            if (!files.hasNext()) return Tuple.EOF()
            val (display, path) = files.next()
            current = display
            val input = Files.newInputStream(path).let { if (path.toString().endsWith(".gz")) GZIPInputStream(it) else it }
            reader = input.bufferedReader(Charsets.UTF_8)
        }
    }

    override fun close() = closeCurrent()

    override fun getStreamSort(): StreamComparator? = null

    override fun toExpression(factory: StreamFactory): StreamExpressionParameter =
        StreamExpression(factory.getFunctionName(javaClass)).withParameter("\"$paths\"")

    override fun toExplanation(factory: StreamFactory): Explanation = StreamExplanation(streamNodeId.toString())
        .withFunctionName(factory.getFunctionName(javaClass))
        .withImplementingClass(javaClass.name)
        .withExpressionType(Explanation.ExpressionType.STREAM_SOURCE)
        .withExpression(toExpression(factory).toString())

    private fun closeCurrent() {
        reader?.close()
        reader = null
        current = null
    }

    private fun readableFiles(display: String, path: Path): List<Pair<String, Path>> = when {
        !Files.exists(path) || !Files.isReadable(path) || Files.isSymbolicLink(path) -> emptyList()
        Files.isRegularFile(path) -> listOf(display to path)
        Files.isDirectory(path) -> Files.list(path).use { entries ->
            entries.sorted().toList().flatMap { readableFiles("$display${File.separator}${it.fileName}", it) }
        }
        else -> emptyList()
    }

    private fun stripQuotes(value: String): String =
        if (value.length >= 2 && (value.startsWith('"') && value.endsWith('"') || value.startsWith('\'') && value.endsWith('\''))) {
            value.substring(1, value.length - 1)
        } else {
            value
        }
}
