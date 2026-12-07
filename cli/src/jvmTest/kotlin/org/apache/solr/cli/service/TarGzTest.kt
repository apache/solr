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
import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.GZIPOutputStream
import kotlin.io.path.exists
import kotlin.io.path.isDirectory
import kotlin.io.path.readText
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TarGzTest {

    private val dir: Path = Files.createTempDirectory("solr-cli-tar")

    @AfterTest
    fun cleanup() {
        dir.toFile().deleteRecursively()
    }

    private class Entry(val name: String, val type: Char, val body: ByteArray = ByteArray(0))

    /** A gzipped tar of [entries], with ustar headers as Gradle's Tar task writes them. */
    private fun tarGz(vararg entries: Entry): Path {
        val tar = ByteArrayOutputStream()
        for (entry in entries) {
            val header = ByteArray(512)
            fun put(offset: Int, text: String) = text.toByteArray().copyInto(header, offset)
            put(0, entry.name.take(100))
            put(100, "0000644\u0000")
            put(108, "0000000\u0000")
            put(116, "0000000\u0000")
            put(124, entry.body.size.toString(8).padStart(11, '0') + "\u0000")
            put(136, "00000000000\u0000")
            header[156] = entry.type.code.toByte()
            put(257, "ustar\u000000")
            put(148, "        ")
            put(148, header.sumOf { it.toInt() and 0xff }.toString(8).padStart(6, '0') + "\u0000 ")
            tar.write(header)
            tar.write(entry.body)
            tar.write(ByteArray((512 - entry.body.size % 512) % 512))
        }
        tar.write(ByteArray(1024))
        return dir.resolve("archive.tgz").also { file ->
            GZIPOutputStream(Files.newOutputStream(file)).use { it.write(tar.toByteArray()) }
        }
    }

    private val out get() = dir.resolve("out").also { Files.createDirectories(it) }

    @Test
    fun extractsDirectoriesFilesAndLongNames() {
        val long = "solr-10.0.0/" + "x".repeat(120) + ".txt"
        val archive = tarGz(
            Entry("solr-10.0.0/", '5'),
            Entry("solr-10.0.0/bin/solr", '0', "#!/bin/sh".toByteArray()),
            Entry("././@LongLink", 'L', (long + "\u0000").toByteArray()),
            Entry(long.take(100), '0', "long".toByteArray()),
            Entry("PaxHeader", 'x', paxRecord("path", "solr-10.0.0/pax.txt")),
            Entry("truncated", '0', "pax".toByteArray()),
        )
        val target = out
        TarGz.extract(archive, target)
        assertTrue(target.resolve("solr-10.0.0").isDirectory())
        assertEquals("#!/bin/sh", target.resolve("solr-10.0.0/bin/solr").readText())
        assertEquals("long", target.resolve(long).readText())
        assertEquals("pax", target.resolve("solr-10.0.0/pax.txt").readText())
        assertFalse(target.resolve("truncated").exists())
    }

    @Test
    fun entriesOutsideTheDirectoryAreRefused() {
        listOf("../evil.txt", "solr/../../evil.txt", "/etc/evil.txt").forEach { name ->
            val e = assertFailsWith<CliktError>(name) { TarGz.extract(tarGz(Entry(name, '0', "x".toByteArray())), out) }
            assertContains(e.message.orEmpty(), "outside")
        }
        assertFalse(dir.resolve("evil.txt").exists())
    }

    @Test
    fun linksAreRefused() {
        val e = assertFailsWith<CliktError> { TarGz.extract(tarGz(Entry("solr/link", '2')), out) }
        assertContains(e.message.orEmpty(), "solr/link")
    }

    private fun paxRecord(key: String, value: String): ByteArray {
        val body = " $key=$value\n"
        var length = body.length + 1
        while ((length.toString() + body).length != length) length++
        return (length.toString() + body).toByteArray()
    }
}
