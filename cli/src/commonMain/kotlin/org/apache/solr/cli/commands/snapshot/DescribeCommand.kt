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

package org.apache.solr.cli.commands.snapshot

import com.github.ajalt.clikt.core.CliktError
import com.github.ajalt.clikt.core.Context
import kotlin.time.Instant
import kotlinx.datetime.TimeZone
import kotlinx.datetime.UtcOffset
import kotlinx.datetime.format.DateTimeComponents
import kotlinx.datetime.format.format
import kotlinx.datetime.offsetAt

/** Prints a snapshot of a collection and the cores that hold it. */
internal class DescribeCommand : SnapshotSubcommand(name = "describe") {

    override fun help(context: Context) = "Describe a snapshot of a collection."

    private val snapshot by snapshotNameOption()

    override suspend fun run() {
        val found = withSnapshots("Failed to fetch snapshot details") { it.list(collection) }
            .firstOrNull { it.name == snapshot }
            ?: throw CliktError("No snapshot named $snapshot for collection $collection")
        echo("Name: ${found.name}")
        echo("Status: ${found.status}")
        val created = found.creationDate
        echo("Time of creation: " + if (created == null) "unknown" else formatCreationTime(created, TimeZone.currentSystemDefault().offsetAt(created)))
        echo("Total number of cores with snapshot: ${found.replicas.size}")
        echo("-----------------------------------")
        found.replicas.forEach {
            echo("Core [name=${it.core}, leader=${it.leader}, generation=${it.generation}, indexDirPath=${it.indexDirPath}]")
        }
    }
}

/** [time] at [offset] as `Sun, 7 Dec 2025 10:00:00 GMT`, the format the Java tool printed. */
internal fun formatCreationTime(time: Instant, offset: UtcOffset): String =
    DateTimeComponents.Formats.RFC_1123.format { setDateTimeOffset(time, offset) }
