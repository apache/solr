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

import java.io.ByteArrayInputStream
import java.io.File
import java.nio.file.Files
import java.util.zip.ZipInputStream
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlinx.io.files.Path
import org.junit.jupiter.api.condition.DisabledOnOs
import org.junit.jupiter.api.condition.OS

/** Checks the pure-Kotlin ZIP writer against the JDK's reader, which Solr uses as well. */
class FileTreesTest {

    private val dir: File = Files.createTempDirectory("file trees ö").toFile()

    @AfterTest
    fun cleanup() {
        dir.deleteRecursively()
    }

    private fun tree(): File {
        val conf = File(dir, "conf")
        File(conf, "lang").mkdirs()
        File(conf, "solrconfig.xml").writeText("<config/>")
        File(conf, "lang/stopwords_ö.txt").writeBytes(ByteArray(70_000) { (it % 251).toByte() })
        File(conf, "empty.txt").writeText("")
        return conf
    }

    @Test
    fun zipOfADirectoryHasItsFilesAtTheRootAndReadsBackWithTheJdk() {
        val conf = tree()
        val zip = zipDirectory(Path(conf.path))

        val entries = mutableMapOf<String, ByteArray>()
        ZipInputStream(ByteArrayInputStream(zip)).use { input ->
            generateSequence { input.nextEntry }.forEach { entries[it.name] = input.readBytes() }
        }
        assertEquals(setOf("solrconfig.xml", "lang/stopwords_ö.txt", "empty.txt"), entries.keys)
        assertEquals("<config/>", entries.getValue("solrconfig.xml").decodeToString())
        assertEquals(File(conf, "lang/stopwords_ö.txt").readBytes().toList(), entries.getValue("lang/stopwords_ö.txt").toList())
        assertEquals(0, entries.getValue("empty.txt").size)
    }

    @Test
    @DisabledOnOs(OS.WINDOWS, disabledReason = "Creating a symlink on Windows needs privileges a test cannot assume.")
    fun linksBelowFindsFileAndDirectoryLinksWithoutFollowingThem() {
        val conf = tree().toPath()
        Files.createSymbolicLink(conf.resolve("stopwords.txt"), conf.resolve("empty.txt"))
        Files.createSymbolicLink(conf.resolve("language"), conf.resolve("lang"))
        Files.createSymbolicLink(conf.resolve("lang/gone.txt"), conf.resolve("missing.txt"))

        assertEquals(
            listOf("lang/gone.txt", "language", "stopwords.txt"),
            linksBelow(Path(conf.toString())).map { conf.relativize(java.nio.file.Path.of(it.toString())).toString().replace('\\', '/') },
        )
    }

    @Test
    fun copyDirectoryCopiesEveryFile() {
        val conf = tree()
        val target = File(dir, "core one/conf")
        copyDirectory(Path(conf.path), Path(target.path))

        assertEquals("<config/>", File(target, "solrconfig.xml").readText())
        assertEquals(70_000, File(target, "lang/stopwords_ö.txt").length())
        assertEquals(0, File(target, "empty.txt").length())
    }
}
