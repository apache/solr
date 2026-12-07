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
import io.ktor.http.ContentType
import io.ktor.http.encodeURLParameter
import io.ktor.http.encodeURLPathPart
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import org.apache.solr.cli.http.SolrHttpClient
import org.apache.solr.cli.utils.SolrJson

/** Runs streaming expressions and hands their tuples, without the closing EOF tuple, to a callback. */
interface StreamEngine : AutoCloseable {

    /** Runs [expression]; fails with the message of an exception tuple. */
    suspend fun run(expression: String, emit: (Map<String, Any?>) -> Unit)

    override fun close() {}
}

/**
 * The expression in [text], its lines joined: lines in `/* ... */` blocks and lines starting with
 * `#` or `//` are left out, and `$1`, `$2` and so on are replaced by [args].
 */
internal fun readExpression(text: String, args: List<String>): String {
    val expression = StringBuilder()
    var comment = false
    for (raw in text.lines()) {
        val trimmed = raw.trim()
        if (trimmed.startsWith("/*")) {
            comment = true
            continue
        }
        if ("*/" in trimmed) {
            comment = false
            continue
        }
        if (comment || trimmed.startsWith("#") || trimmed.startsWith("//")) continue
        var line = raw
        args.forEachIndexed { i, arg -> line = line.replace("$${i + 1}", arg) }
        expression.append(line)
    }
    return expression.toString()
}

/**
 * Prints tuples as lines of [fields], or of the sorted fields of the first tuple, separated by
 * [delimiter]; the values of a multi-valued field are separated by [arrayDelimiter].
 */
internal class TupleFormatter(
    private var fields: List<String>?,
    private val header: Boolean,
    private val delimiter: String,
    private val arrayDelimiter: String,
    private val print: (String) -> Unit,
) {
    private var started = false

    fun accept(tuple: Map<String, Any?>) {
        start { tuple.keys.sorted() }
        print(fields!!.joinToString(delimiter) { text(tuple[it]) })
    }

    /** Ends the output; prints the header if no tuple came. */
    fun finish() = start { emptyList() }

    private fun start(firstFields: () -> List<String>) {
        if (started) return
        started = true
        if (fields == null) fields = firstFields()
        if (header) print(fields!!.joinToString(delimiter))
    }

    private fun text(value: Any?): String = when (value) {
        null -> ""
        is List<*> -> value.joinToString(arrayDelimiter) { it.toString() }
        else -> value.toString()
    }
}

/** Runs expressions in Solr, through the `/stream` handler of [collection]. */
internal class RemoteStreamEngine(
    private val client: SolrHttpClient,
    private val solrUrl: String,
    private val collection: String,
) : StreamEngine {

    override suspend fun run(expression: String, emit: (Map<String, Any?>) -> Unit) {
        val url = "$solrUrl/${collection.encodeURLPathPart()}/stream"
        val body = client.post(url, "expr=${expression.encodeURLParameter()}", ContentType.Application.FormUrlEncoded).body
        val docs = (SolrJson.parseToJsonElement(body) as? JsonObject)?.get("result-set")?.jsonObject?.get("docs")?.jsonArray
            ?: throw CliktError("Solr answered $url without a result set: $body")
        for (doc in docs) {
            val tuple = doc.jsonObject
            tuple["EXCEPTION"]?.let { throw CliktError(plain(it).toString()) }
            if ((tuple["EOF"] as? JsonPrimitive)?.content == "true") return
            emit(tuple.mapValues { plain(it.value) })
        }
    }

    override fun close() = client.close()

    private fun plain(value: JsonElement): Any? = when (value) {
        is JsonNull -> null
        is JsonPrimitive -> value.content
        is JsonArray -> value.map(::plain)
        is JsonObject -> value.toString()
    }
}
