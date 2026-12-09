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

import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readByteArray

/**
 * Reads what is appended to the log [file] from [offset] on, record by record at [minLevel] or
 * more severe. A file that got shorter was rotated and is read again from its start.
 */
internal class LogFollower(private val file: Path, private val minLevel: String?, private var offset: Long) {

    private var partial = ""
    private var passing = true

    /** The complete lines appended since the last call that pass the level filter. */
    fun poll(): List<String> {
        val size = SystemFileSystem.metadataOrNull(file)?.size ?: return emptyList()
        if (size < offset) {
            offset = 0
            partial = ""
        }
        if (size == offset) return emptyList()
        val bytes = SystemFileSystem.source(file).buffered().use { source ->
            source.skip(offset)
            source.readByteArray((size - offset).toInt())
        }
        offset = size
        val text = partial + bytes.decodeToString()
        val lines = text.split('\n')
        partial = lines.last()
        return lines.dropLast(1).map { it.removeSuffix("\r") }.filter { line ->
            val level = recordLevel(listOf(line))
            if (level != null) passing = atLeast(listOf(line), minLevel)
            passing
        }
    }
}
