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

package org.apache.solr.cli.platform

import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import org.junit.jupiter.api.io.TempDir

/** The samples of Solr's `FileTypeMagicUtilTest`, typed as Solr types them. */
class FileTypesTest {

    private fun sample(name: String): Path = Path.of(requireNotNull(javaClass.getResource("/magic/$name")).toURI())

    @Test
    fun guessesTheTypesSolrForbids() {
        assertEquals("application/x-java-applet", FileTypes.guessMimeType(sample("HelloWorldJavaClass.class.bin")))
        assertEquals("text/x-shellscript", FileTypes.guessMimeType(sample("shell.sh.txt")))
        assertEquals("application/x-tar", FileTypes.guessMimeType(sample("hello.tar.bin")))
    }

    @Test
    fun guessesAZip(@TempDir dir: Path) {
        val zip = dir.resolve("a.jar")
        ZipOutputStream(Files.newOutputStream(zip)).use { it.putNextEntry(ZipEntry("a.txt")); it.write(1) }
        assertEquals("application/zip", FileTypes.guessMimeType(zip))
    }

    @Test
    fun plainTextIsUnknown() {
        assertEquals("application/octet-stream", FileTypes.guessMimeType(sample("plain.txt")))
    }
}
