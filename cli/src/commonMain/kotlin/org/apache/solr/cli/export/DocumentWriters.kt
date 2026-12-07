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

package org.apache.solr.cli.export

import kotlinx.io.Sink
import kotlinx.io.writeString
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.double
import kotlinx.serialization.json.longOrNull

/** The file formats of `export`. */
internal val EXPORT_FORMATS = listOf("json", "jsonl", "javabin")

/** Fields Solr maintains itself, which an export leaves out. */
private val LEFT_OUT = setOf("_version_", "_root_")

/**
 * The file `export` writes: [output], or [collection] when `null`, or [collection] in [output] when
 * that is a directory; with `.`[format] appended unless it has the ending of a format, and `.gz`
 * when [compress]ed.
 */
internal fun exportPath(output: String?, collection: String, format: String, compress: Boolean, isDirectory: (String) -> Boolean): String {
    var path = when {
        output == null -> collection
        isDirectory(output) -> "$output/$collection"
        else -> output
    }
    if (EXPORT_FORMATS.none { path.removeSuffix(".gz").endsWith(".$it") }) path = "$path.$format"
    if (compress && !path.endsWith(".gz")) path = "$path.gz"
    return path
}

/** Writes exported documents to a file; closing it ends the file and closes its sink. */
internal interface DocumentWriter : AutoCloseable {
    fun write(document: JsonObject)
}

/** The writer of [format] into [sink]. */
internal fun documentWriter(format: String, sink: Sink): DocumentWriter = when (format) {
    "json" -> JsonArrayWriter(sink)
    "jsonl" -> JsonLinesWriter(sink)
    "javabin" -> JavaBinWriter(sink)
    else -> throw IllegalArgumentException("format must be one of: ${EXPORT_FORMATS.joinToString()}")
}

/** [document] without the fields Solr maintains, and with single values out of their lists. */
private fun forJson(document: JsonObject) = JsonObject(
    document.filterKeys { it !in LEFT_OUT }.mapValues { (_, value) -> if (value is JsonArray && value.size == 1) value[0] else value },
)

/** A JSON array, one document per line. */
private class JsonArrayWriter(private val sink: Sink) : DocumentWriter {
    private var first = true

    init {
        sink.writeString("[")
    }

    override fun write(document: JsonObject) {
        if (!first) sink.writeString(",")
        first = false
        sink.writeString(forJson(document).toString())
        sink.writeString("\n")
    }

    override fun close() {
        sink.writeString("]")
        sink.close()
    }
}

/** One JSON document per line. */
private class JsonLinesWriter(private val sink: Sink) : DocumentWriter {
    override fun write(document: JsonObject) {
        sink.writeString(forJson(document).toString())
        sink.writeString("\n")
    }

    override fun close() = sink.close()
}

/**
 * JavaBin as Solr's update handler reads it: a named list of empty `params` and the `docs` as an
 * iterator of input documents. JSON integers are written as longs and other numbers as doubles;
 * Solr converts them to the types of their fields.
 */
internal class JavaBinWriter(private val sink: Sink) : DocumentWriter {
    private val externed = mutableMapOf<String, Int>()

    init {
        sink.writeByte(VERSION)
        tag(NAMED_LST, 2)
        string("params")
        tag(NAMED_LST, 0)
        string("docs")
        sink.writeByte(ITERATOR)
    }

    override fun write(document: JsonObject) {
        val fields = document.filterKeys { it !in LEFT_OUT }
        sink.writeByte(SOLRINPUTDOC)
        vlong(fields.size.toLong())
        // the document boost, which Solr reads and ignores
        sink.writeByte(FLOAT)
        sink.writeInt(1f.toRawBits())
        for ((name, value) in fields) {
            externString(name)
            value(value)
        }
    }

    override fun close() {
        sink.writeByte(END)
        sink.close()
    }

    private fun value(value: JsonElement) {
        when (value) {
            is JsonNull -> sink.writeByte(NULL)
            is JsonArray -> {
                tag(ARR, value.size)
                value.forEach(::value)
            }
            is JsonObject -> string(value.toString())
            is JsonPrimitive -> when {
                value.isString -> string(value.content)
                value.booleanOrNull != null -> sink.writeByte(if (value.booleanOrNull == true) BOOL_TRUE else BOOL_FALSE)
                value.longOrNull != null -> long(value.longOrNull!!)
                else -> {
                    sink.writeByte(DOUBLE)
                    sink.writeLong(value.double.toRawBits())
                }
            }
        }
    }

    private fun long(value: Long) {
        if (value and HIGH_BYTE == 0L) {
            val low = SLONG or (value.toInt() and 0x0f)
            if (value >= 0x0f) {
                sink.writeByte((low or 0x10).toByte())
                vlong(value ushr 4)
            } else {
                sink.writeByte(low.toByte())
            }
        } else {
            sink.writeByte(LONG)
            sink.writeLong(value)
        }
    }

    private fun string(text: String) {
        val bytes = text.encodeToByteArray()
        tag(STR, bytes.size)
        sink.write(bytes)
    }

    private fun externString(text: String) {
        val index = externed[text]
        if (index != null) {
            tag(EXTERN_STRING, index)
        } else {
            tag(EXTERN_STRING, 0)
            string(text)
            externed[text] = externed.size + 1
        }
    }

    /** A tag that carries its size in its low five bits, and in a variable-length int above that. */
    private fun tag(tag: Int, size: Int) {
        if (size < 0x1f) {
            sink.writeByte((tag or size).toByte())
        } else {
            sink.writeByte((tag or 0x1f).toByte())
            vlong((size - 0x1f).toLong())
        }
    }

    private fun vlong(value: Long) {
        var rest = value
        while (rest and 0x7fL.inv() != 0L) {
            sink.writeByte(((rest and 0x7f) or 0x80).toByte())
            rest = rest ushr 7
        }
        sink.writeByte(rest.toByte())
    }

    private companion object {
        const val VERSION: Byte = 2
        const val NULL: Byte = 0
        const val BOOL_TRUE: Byte = 1
        const val BOOL_FALSE: Byte = 2
        const val DOUBLE: Byte = 5
        const val LONG: Byte = 7
        const val FLOAT: Byte = 8
        const val ITERATOR: Byte = 14
        const val END: Byte = 15
        const val SOLRINPUTDOC: Byte = 16
        const val STR = 1 shl 5
        const val SLONG = 3 shl 5
        const val ARR = 4 shl 5
        const val NAMED_LST = 6 shl 5
        const val EXTERN_STRING = 7 shl 5
        const val HIGH_BYTE = -0x100000000000000L
    }
}
