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

import io.ktor.http.decodeURLQueryComponent

/** Names of the shard request purposes by their bit, in the order of the bits. */
private val PURPOSES = listOf(
    0x01 to "PRIVATE",
    0x04 to "GET_TOP_IDS",
    0x08 to "REFINE_TOP_IDS",
    0x10 to "GET_FACETS",
    0x20 to "REFINE_FACETS",
    0x40 to "GET_FIELDS",
    0x80 to "GET_HIGHLIGHTS",
    0x100 to "GET_DEBUG",
    0x200 to "GET_STATS",
    0x400 to "GET_TERMS",
    0x800 to "GET_TOP_GROUPS",
    0x1000 to "GET_MLT_RESULTS",
    0x2000 to "REFINE_PIVOT_FACETS",
    0x4000 to "SET_TERM_STATS",
    0x8000 to "GET_TERM_STATS",
)

/** The names of the purposes set in the `shards.purpose` bits [purpose], or `Unknown`. */
internal fun requestPurposeNames(purpose: Int): List<String> =
    PURPOSES.filter { (bit, _) -> purpose and bit != 0 }.map { it.second }.ifEmpty { listOf("Unknown") }

private val DATE = Regex("""^(\d\d\d\d-\d\d-\d\d[\s|T]\d\d:\d\d:\d\d.\d\d\d)""")
private val MINUTE = Regex("""^(\d\d\d\d-\d\d-\d\d[\s|T]\d\d:\d\d)""")
private val TEN_SECOND = Regex("""^(\d\d\d\d-\d\d-\d\d[\s|T]\d\d:\d\d:\d)""")
private const val MAX_TRACE = 10_000

/** [text] split at [delimiter] without trailing empty parts, as Java's `String.split` does. */
private fun split(text: String, delimiter: String) = text.split(delimiter).dropLastWhile { it.isEmpty() }

/** [text] up to the first of [stops]. */
private fun readUntil(text: String, vararg stops: Char): String = text.takeWhile { it !in stops }

/** The value after the first [marker] in [line], up to one of [stops]; `null` without a marker. */
private fun after(line: String, marker: String, vararg stops: Char): String? =
    split(line, marker).takeIf { it.size >= 2 }?.let { readUntil(it[1], *stops) }

/** Like [after], but only when [marker] occurs exactly once. */
private fun afterOnly(line: String, marker: String, vararg stops: Char): String? =
    split(line, marker).takeIf { it.size == 2 }?.let { readUntil(it[1], *stops) }

/** [text] with the characters that HTML gives a meaning escaped. */
private fun escapeHtml(text: String) =
    text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;").replace("'", "&#39;")

/** The level after the timestamp of [line], such as `ERROR`; `null` without a timestamp. */
private fun level(line: String): String? =
    DATE.find(line)?.let { line.substring(it.range.last + 1).trimStart().substringBefore(' ') }

/** The tokens of the bracketed MDC block of [line], such as `c:films`, the first `[...]` in it. */
private fun mdc(line: String): List<String> {
    val start = line.indexOf('[')
    val end = line.indexOf(']', start + 1)
    if (start < 0 || end < 0) return emptyList()
    return line.substring(start + 1, end).split(' ').filter { it.isNotEmpty() }
}

/**
 * Reads the records of a Solr log in the out-of-the-box format from [readLine], one document per
 * record, as `postlogs` indexes them. A line starting with a timestamp starts a record; the lines
 * after an `ERROR` line without one are its stack trace. Fields without a value are left out.
 * Collection, shard, replica and core come only from the line's MDC block and the type only from
 * the parts Solr writes, as logged request parameters are URL-encoded and contain no spaces.
 */
internal class LogRecordReader(private val readLine: () -> String?) {

    private var pushedBack: String? = null
    private var finished = false
    private var cause: String? = null

    /** The next record, `null` at the end. */
    fun readRecord(): Map<String, Any>? {
        if (finished) return null
        val line = pushedBack?.also { pushedBack = null } ?: readLine() ?: return null
        val record = linkedMapOf<String, Any>()
        record.putIfValue("date_dt", DATE.find(line)?.groupValues?.get(1)?.let { it.replace(" ", "T") + "Z" })
        record.putIfValue("time_minute_s", MINUTE.find(line)?.groupValues?.get(1)?.let { it.replace(" ", "T") + ":00Z" })
        record.putIfValue("time_ten_second_s", TEN_SECOND.find(line)?.groupValues?.get(1)?.let { it.replace(" ", "T") + "0Z" })
        record["line_t"] = line
        record["type_s"] = "other"
        when {
            "Registered new searcher" in line -> parseNewSearcher(record, line)
            " path=/update" in line -> parseUpdate(record, line)
            level(line) == "ERROR" -> {
                cause = null
                parseError(record, line, readTrace())
            }
            " QTime=" in line -> parseQuery(record, line)
        }
        return record
    }

    private fun readTrace(): String {
        val trace = StringBuilder("%html ")
        while (true) {
            val line = readLine()
            if (line == null) {
                finished = true
                return trace.toString()
            }
            if (DATE.containsMatchIn(line) || trace.length >= MAX_TRACE) {
                pushedBack = line
                return trace.toString()
            }
            trace.append(escapeHtml(line.replace("\t", "    "))).append("<br/>")
            if (line.startsWith("Caused by:")) cause = line
        }
    }

    private fun parseError(record: MutableMap<String, Any>, line: String, trace: String) {
        record["type_s"] = "error"
        // a trace of only the "%html " header is left out
        if (trace.length > 6) record["stack_t"] = trace
        cause?.let { record["root_cause_t"] = it.replace("Caused by:", "").trim() }
        putLocation(record, line)
    }

    private fun parseQuery(record: MutableMap<String, Any>, line: String) {
        record.putIfValue("qtime_i", afterOnly(line, " QTime=", '\n', '\r'))
        record.putIfValue("status_s", afterOnly(line, " status=", ' ', '\n', '\r'))
        val path = afterOnly(line, " path=", ' ')
        record.putIfValue("path_s", path)
        if ("hits=" in line) record.putIfValue("hits_l", afterOnly(line, " hits=", ' '))
        val params = split(line, " params=").takeIf { it.size == 2 }?.let { readUntil(it[1].drop(1), ' ').dropLast(1) }
        record.putIfValue("params_t", params)
        addParams(record, params.orEmpty())
        putLocation(record, line)
        record.putIfValue("node_s", after(line, "node_name=n:", ' ', ']', '}', ','))
        record["type_s"] = when {
            path != null && "/admin" in path -> "admin"
            path != null && "/replication" in params.orEmpty() -> "replication"
            path != null && "/get" in path -> "get"
            else -> "query"
        }
    }

    private fun parseNewSearcher(record: MutableMap<String, Any>, line: String) {
        record["type_s"] = "newSearcher"
        putLocation(record, line)
    }

    private fun parseUpdate(record: MutableMap<String, Any>, line: String) {
        record["type_s"] = when {
            "deleteByQuery=" in line -> "deleteByQuery"
            "delete=" in line -> "delete"
            "commit=true" in line -> "commit"
            else -> "update"
        }
        putLocation(record, line)
    }

    private fun putLocation(record: MutableMap<String, Any>, line: String) {
        val tokens = mdc(line)
        fun value(prefix: String) = tokens.firstOrNull { it.startsWith(prefix) }?.let { readUntil(it.removePrefix(prefix), ',', '}') }
        record.putIfValue("collection_s", value("c:"))
        record.putIfValue("core_s", value("x:"))
        record.putIfValue("shard_s", value("s:"))
        record.putIfValue("replica_s", value("r:"))
    }

    private fun addParams(record: MutableMap<String, Any>, params: String) {
        for (pair in params.split('&')) {
            val parts = split(pair, "=")
            val name = parts.firstOrNull() ?: continue
            val value = parts.getOrNull(1)
            fun decoded() = value?.let { runCatching { it.decodeURLQueryComponent(plusIsSpace = true) }.getOrDefault(it) }
            when (name) {
                "q" -> if (parts.size == 2) {
                    record.putIfAbsentValue("q_s", decoded())
                    record.putIfAbsentValue("q_t", decoded())
                }
                "rows" -> record.putIfAbsentValue("rows_i", decoded())
                "start" -> record.putIfAbsentValue("start_i", decoded())
                "distrib" -> record.putIfAbsentValue("distrib_s", decoded())
                "shards" -> record.putIfAbsentValue("shards_s", "true")
                "ids" -> if (record["path_s"] != "/get") record.putIfAbsentValue("ids_s", "true")
                "isShard" -> record.putIfAbsentValue("isShard_s", decoded())
                "wt" -> record.putIfAbsentValue("wt_s", decoded())
                "facet" -> record.putIfAbsentValue("facet_s", decoded())
                "shards.purpose" -> value?.toIntOrNull()?.let { record["purpose_ss"] = requestPurposeNames(it) }
            }
        }
        // without these parameters a request is the top level of a distributed query
        record.putIfAbsentValue("distrib_s", "true")
        record.putIfAbsentValue("shards_s", "false")
        record.putIfAbsentValue("ids_s", "false")
    }

    private fun MutableMap<String, Any>.putIfValue(name: String, value: String?) {
        if (value != null) this[name] = value
    }

    private fun MutableMap<String, Any>.putIfAbsentValue(name: String, value: String?) {
        if (value != null && name !in this) this[name] = value
    }
}
