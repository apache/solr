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

package org.apache.solr.cli.utils

import kotlinx.io.Buffer
import kotlinx.io.buffered
import kotlinx.io.files.Path
import kotlinx.io.files.SystemFileSystem
import kotlinx.io.readByteArray
import kotlinx.io.writeIntLe
import kotlinx.io.writeShortLe

/** The regular files below [dir], sorted, with their path relative to [dir] using `/`. */
internal fun filesBelow(dir: Path): List<Pair<String, Path>> {
    val result = mutableListOf<Pair<String, Path>>()
    fun walk(current: Path, prefix: String) {
        SystemFileSystem.list(current).sortedBy { it.name }.forEach { child ->
            val relative = prefix + child.name
            if (SystemFileSystem.metadataOrNull(child)?.isDirectory == true) walk(child, "$relative/") else result += relative to child
        }
    }
    walk(dir, "")
    return result
}

/**
 * The files below [dir] whose MIME type, by [mimeType], is one of [forbidden], with that type:
 * code that a configset could get Solr to load or run.
 */
internal fun forbiddenFilesBelow(dir: Path, forbidden: Set<String>, mimeType: (Path) -> String): List<Pair<Path, String>> =
    filesBelow(dir).map { (_, file) -> file to mimeType(file) }.filter { (_, type) -> type in forbidden }

/** The links below [dir], sorted; links to directories are not followed. */
internal fun linksBelow(dir: Path): List<Path> {
    val result = mutableListOf<Path>()
    fun walk(current: Path) {
        SystemFileSystem.list(current).sortedBy { it.name }.forEach { child ->
            when {
                isLink(child) -> result += child
                SystemFileSystem.metadataOrNull(child)?.isDirectory == true -> walk(child)
            }
        }
    }
    walk(dir)
    return result
}

internal fun readBytes(file: Path): ByteArray = SystemFileSystem.source(file).buffered().use { it.readByteArray() }

/** Copies the file [source] to [target], replacing it, and creates the parent directories. */
internal fun copyFile(source: Path, target: Path) {
    target.parent?.let { SystemFileSystem.createDirectories(it) }
    SystemFileSystem.sink(target).buffered().use { it.write(readBytes(source)) }
}

/** Copies every file below [source] to the same place below [target], creating directories. */
internal fun copyDirectory(source: Path, target: Path) {
    SystemFileSystem.createDirectories(target)
    filesBelow(source).forEach { (relative, file) ->
        copyFile(file, Path(target, *relative.split('/').toTypedArray()))
    }
}

/**
 * Deletes [path] and, if it is a directory, everything below it; a missing path is no error. A
 * link is deleted itself: what it points to stays.
 */
internal fun deleteRecursively(path: Path) {
    val link = isLink(path)
    if (!link && !SystemFileSystem.exists(path)) return
    if (!link && SystemFileSystem.metadataOrNull(path)?.isDirectory == true) SystemFileSystem.list(path).forEach(::deleteRecursively)
    SystemFileSystem.delete(path)
}

/** Whether [path] is a symbolic link, or another kind of link such as a Windows junction, even a dangling one. */
internal expect fun isLink(path: Path): Boolean

/** A ZIP archive (entries stored, not compressed) of the files below [dir], with their paths relative to it. */
internal fun zipDirectory(dir: Path): ByteArray {
    val out = Buffer()
    val central = Buffer()
    var offset = 0L
    val entries = filesBelow(dir)
    entries.forEach { (relative, file) ->
        val name = relative.encodeToByteArray()
        val data = readBytes(file)
        val crc = crc32(data)
        out.writeIntLe(LOCAL_HEADER)
        out.writeEntryFields(name, data.size, crc)
        out.writeShortLe(0) // extra field length
        out.write(name)
        out.write(data)

        central.writeIntLe(CENTRAL_HEADER)
        central.writeShortLe(ZIP_VERSION) // version made by
        central.writeEntryFields(name, data.size, crc)
        central.writeShortLe(0) // extra field length
        central.writeShortLe(0) // comment length
        central.writeShortLe(0) // disk number
        central.writeShortLe(0) // internal attributes
        central.writeIntLe(0) // external attributes
        central.writeIntLe(offset.toInt())
        central.write(name)
        offset += 30 + name.size + data.size
    }
    val centralSize = central.size
    out.transferFrom(central)
    out.writeIntLe(END_OF_CENTRAL)
    out.writeShortLe(0) // this disk
    out.writeShortLe(0) // disk with the central directory
    out.writeShortLe(entries.size.toShort())
    out.writeShortLe(entries.size.toShort())
    out.writeIntLe(centralSize.toInt())
    out.writeIntLe(offset.toInt())
    out.writeShortLe(0) // comment length
    return out.readByteArray()
}

private fun Buffer.writeEntryFields(name: ByteArray, size: Int, crc: Int) {
    writeShortLe(ZIP_VERSION) // version needed
    writeShortLe(UTF8_NAMES)
    writeShortLe(0) // stored
    writeShortLe(0) // time 00:00
    writeShortLe(DATE_1980_01_01)
    writeIntLe(crc)
    writeIntLe(size) // compressed size
    writeIntLe(size)
    writeShortLe(name.size.toShort())
}

private val CRC_TABLE = IntArray(256) { n ->
    var c = n
    repeat(8) { c = if (c and 1 != 0) (c ushr 1) xor 0xEDB88320.toInt() else c ushr 1 }
    c
}

internal fun crc32(data: ByteArray): Int {
    var crc = -1
    for (b in data) crc = CRC_TABLE[(crc xor b.toInt()) and 0xFF] xor (crc ushr 8)
    return crc.inv()
}

private const val LOCAL_HEADER = 0x04034b50
private const val CENTRAL_HEADER = 0x02014b50
private const val END_OF_CENTRAL = 0x06054b50
private const val ZIP_VERSION: Short = 20
private const val UTF8_NAMES: Short = 0x0800
private const val DATE_1980_01_01: Short = 0x21
