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

package org.apache.solr.cli.service

import com.github.ajalt.clikt.core.CliktError
import java.io.EOFException
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.util.zip.GZIPInputStream

/**
 * Extracts gzipped tar archives as Gradle's Tar task writes them: ustar entries of directories and
 * regular files, with GNU long names (`L`) and PAX `path` records. Links and devices are refused,
 * and so is any entry that would land outside the target directory.
 */
internal object TarGz {

    private const val BLOCK = 512

    fun extract(archive: Path, dir: Path) {
        val root = dir.toAbsolutePath().normalize()
        GZIPInputStream(Files.newInputStream(archive)).buffered().use { input ->
            var longName: String? = null
            while (true) {
                val header = input.readBlock() ?: break
                if (header.all { it.toInt() == 0 }) break
                val size = octal(header, 124, 12)
                val type = header[156].toInt().toChar()
                when (type) {
                    'L' -> longName = String(input.readBody(size), Charsets.UTF_8).trimEnd('\u0000')
                    'x' -> longName = paxPath(String(input.readBody(size), Charsets.UTF_8)) ?: longName
                    'g', 'K' -> input.readBody(size)
                    '0', '\u0000', '5' -> {
                        val name = longName ?: headerName(header)
                        longName = null
                        val target = root.resolve(name).normalize()
                        if (name.startsWith("/") || !target.startsWith(root) || target == root && type != '5') {
                            throw CliktError("The archive entry $name would be extracted outside $dir; not extracting $archive.")
                        }
                        if (type == '5') {
                            Files.createDirectories(target)
                        } else {
                            Files.createDirectories(target.parent)
                            Files.copy(Bounded(input, size), target, StandardCopyOption.REPLACE_EXISTING)
                            input.skipFully(padding(size))
                        }
                    }
                    else -> throw CliktError("The archive entry ${longName ?: headerName(header)} is a link or a special file; not extracting $archive.")
                }
            }
        }
    }

    private fun headerName(header: ByteArray): String {
        val name = text(header, 0, 100)
        val prefix = if (String(header, 257, 5, Charsets.US_ASCII) == "ustar") text(header, 345, 155) else ""
        return if (prefix.isEmpty()) name else "$prefix/$name"
    }

    private fun text(header: ByteArray, offset: Int, length: Int): String {
        val end = (offset until offset + length).firstOrNull { header[it].toInt() == 0 } ?: (offset + length)
        return String(header, offset, end - offset, Charsets.UTF_8)
    }

    private fun octal(header: ByteArray, offset: Int, length: Int): Long {
        val value = text(header, offset, length).trim().trimEnd('\u0000')
        return if (value.isEmpty()) 0 else value.toLong(8)
    }

    /** The `path` of PAX extended header [records] (`<length> <key>=<value>\n` each). */
    private fun paxPath(records: String): String? {
        var rest = records
        while (rest.isNotEmpty()) {
            val length = rest.substringBefore(' ').toIntOrNull() ?: return null
            val record = rest.take(length).substringAfter(' ').removeSuffix("\n")
            if (record.startsWith("path=")) return record.removePrefix("path=")
            rest = rest.drop(length)
        }
        return null
    }

    private fun padding(size: Long) = (BLOCK - size % BLOCK) % BLOCK

    private fun InputStream.readBlock(): ByteArray? {
        val block = ByteArray(BLOCK)
        val read = readNBytes(block, 0, BLOCK)
        return when (read) {
            0 -> null
            BLOCK -> block
            else -> throw EOFException("Truncated tar archive")
        }
    }

    private fun InputStream.readBody(size: Long): ByteArray {
        if (size > Int.MAX_VALUE / 2) throw CliktError("A tar header record of $size bytes is too large.")
        val body = readNBytes(size.toInt())
        if (body.size.toLong() != size) throw EOFException("Truncated tar archive")
        skipFully(padding(size))
        return body
    }

    private fun InputStream.skipFully(count: Long) {
        if (readNBytes(count.toInt()).size.toLong() != count) throw EOFException("Truncated tar archive")
    }

    /** The next [remaining] bytes of [input], without closing it. */
    private class Bounded(private val input: InputStream, private var remaining: Long) : InputStream() {
        override fun read(): Int = if (remaining <= 0) -1 else input.read().also { if (it >= 0) remaining-- }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            if (remaining <= 0) return -1
            val n = input.read(b, off, minOf(len.toLong(), remaining).toInt())
            if (n > 0) remaining -= n
            if (n < 0) throw EOFException("Truncated tar archive")
            return n
        }

        override fun close() {
            if (remaining > 0) throw EOFException("Truncated tar archive")
        }
    }
}
