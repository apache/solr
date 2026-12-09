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

package org.apache.solr.cli.logs

/** Log levels of Solr's log4j2 layout, least severe first. */
internal val LOG_LEVELS = listOf("TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL")

private val RECORD_START = Regex("""^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\S*\s+([A-Z]+)\b""")

/**
 * Splits [lines] of `solr.log` into records: a line that starts with a timestamp opens a record,
 * and the lines after it, such as a stack trace, belong to it.
 */
internal fun logRecords(lines: List<String>): List<List<String>> {
    val records = mutableListOf<MutableList<String>>()
    lines.forEach { line ->
        if (RECORD_START.containsMatchIn(line) || records.isEmpty()) records += mutableListOf(line) else records.last() += line
    }
    return records
}

/** The level of a [record], `null` if its first line has none. */
internal fun recordLevel(record: List<String>): String? =
    RECORD_START.find(record.first())?.groupValues?.get(1)?.takeIf { it in LOG_LEVELS }

/** Whether [record] is at [minLevel] or more severe; records without a level always pass. */
internal fun atLeast(record: List<String>, minLevel: String?): Boolean {
    if (minLevel == null) return true
    val level = recordLevel(record) ?: return true
    return LOG_LEVELS.indexOf(level) >= LOG_LEVELS.indexOf(minLevel)
}

/** The last [count] records of [text] at [minLevel] or more severe, as lines. */
internal fun lastRecords(text: String, count: Int, minLevel: String?): List<String> =
    logRecords(text.lines().dropLastWhile { it.isEmpty() }).filter { atLeast(it, minLevel) }.takeLast(count).flatten()
