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

package org.apache.solr.cli.watch

import kotlin.math.roundToLong
import kotlin.time.Instant

/** ANSI colours of the view at a terminal; plain text elsewhere. */
internal class Colors(enabled: Boolean) {
    private val on = enabled
    fun red(s: String) = if (on) "\u001b[31m$s\u001b[0m" else s
    fun yellow(s: String) = if (on) "\u001b[33m$s\u001b[0m" else s
    fun bold(s: String) = if (on) "\u001b[1m$s\u001b[0m" else s
}

/**
 * The text of one refresh: the nodes with heap and requests per second since [previous], the
 * replicas with their state, and a summary. States other than active are upper-cased and
 * coloured, and a replica whose state changed since [previous] says what it was.
 */
internal fun renderSnapshot(
    snapshot: ClusterSnapshot,
    previous: ClusterSnapshot?,
    title: String,
    colors: Colors = Colors(false),
): String = buildString {
    val time = Instant.fromEpochMilliseconds(snapshot.timeMillis).toString().replace('T', ' ').substringBefore('.').removeSuffix("Z")
    append(colors.bold(title)).append(" · ").append(time).append(" UTC\n\n")

    val seconds = previous?.let { (snapshot.timeMillis - it.timeMillis) / MILLIS_PER_SECOND }
    val nodeRows = snapshot.nodes.map { node ->
        val before = previous?.nodes?.firstOrNull { it.name == node.name }?.requests
        val rate = if (node.requests != null && before != null && seconds != null && seconds > 0) {
            formatRate((node.requests - before).coerceAtLeast(0) / seconds)
        } else {
            ""
        }
        listOf(
            node.name,
            if (node.live) "live" else colors.red("DOWN"),
            node.version.orEmpty(),
            if (node.heapUsed != null) "${node.heapUsed} / ${node.heapMax ?: "?"}" else "",
            rate,
        )
    }
    append(table(listOf("NODE", "STATE", "VERSION", "HEAP", "REQ/S"), nodeRows))

    if (snapshot.cloud) {
        append('\n')
        if (snapshot.replicas.isEmpty()) {
            append("No collections.\n")
        } else {
            val replicaRows = snapshot.replicas.map { replica ->
                val was = previous?.replicas?.firstOrNull { it.collection == replica.collection && it.name == replica.name }?.state
                val state = when (replica.state) {
                    "active" -> "active"
                    "recovering" -> colors.yellow("RECOVERING")
                    else -> colors.red(replica.state.uppercase().ifEmpty { "UNKNOWN" })
                }
                listOf(
                    replica.collection,
                    replica.shard,
                    replica.name + if (replica.leader) " *" else "",
                    replica.node,
                    state + if (was != null && was != replica.state) "  (was $was)" else "",
                )
            }
            append(table(listOf("COLLECTION", "SHARD", "REPLICA", "NODE", "STATE"), replicaRows))
        }
    }

    append('\n')
    val live = snapshot.nodes.count { it.live }
    append("${snapshot.nodes.size} node(s), $live live")
    if (snapshot.cloud) {
        val byState = snapshot.replicas.groupingBy { it.state }.eachCount().toSortedMap()
        append(" · ${snapshot.replicas.map { it.collection }.distinct().size} collection(s) · ${snapshot.replicas.size} replica(s)")
        if (byState.isNotEmpty()) append(": ").append(byState.entries.joinToString { "${it.value} ${it.key}" })
        append(" · * marks leaders")
    }
    append('\n')
}

/** Whether every node is live and every replica active. */
internal fun ClusterSnapshot.healthy(): Boolean = nodes.all { it.live } && replicas.all { it.state == "active" }

private fun formatRate(perSecond: Double): String =
    if (perSecond >= RATE_PRECISION_LIMIT) perSecond.roundToLong().toString() else ((perSecond * 10).roundToLong() / 10.0).toString()

/** Columns padded to their widest cell; ANSI codes do not count towards the width. */
private fun table(header: List<String>, rows: List<List<String>>): String {
    fun width(s: String) = s.replace(ANSI, "").length
    val widths = header.indices.map { column -> (rows.map { width(it[column]) } + width(header[column])).max() }
    return (listOf(header) + rows).joinToString("") { row ->
        row.mapIndexed { i, cell -> if (i == row.lastIndex) cell else cell + " ".repeat(widths[i] - width(cell) + 2) }
            .joinToString("").trimEnd() + "\n"
    }
}

private val ANSI = Regex("\u001b\\[[0-9;]*m")
private const val MILLIS_PER_SECOND = 1000.0
private const val RATE_PRECISION_LIMIT = 100.0
