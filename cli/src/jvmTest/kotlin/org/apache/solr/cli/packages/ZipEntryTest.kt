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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError
import java.io.ByteArrayOutputStream
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** A release without a manifest in repository.json has one as manifest.json in a jar. */
class ZipEntryTest {

    private fun jar(vararg entries: Pair<String, ByteArray>): ByteArray = ByteArrayOutputStream().also { bytes ->
        ZipOutputStream(bytes).use { zip ->
            entries.forEach { (name, data) ->
                zip.putNextEntry(ZipEntry(name))
                zip.write(data)
                zip.closeEntry()
            }
        }
    }.toByteArray()

    @Test
    fun readsTheNamedEntry() {
        val jar = jar("META-INF/MANIFEST.MF" to "x".toByteArray(), "manifest.json" to """{"plugins":[]}""".toByteArray())
        assertEquals("""{"plugins":[]}""", zipEntry(jar, "manifest.json")?.decodeToString())
        assertNull(zipEntry(jar, "other.json"))
    }

    @Test
    fun refusesAnEntryOverOneMebibyte() {
        val jar = jar("manifest.json" to ByteArray((1 shl 20) + 1))
        assertFailsWith<CliktError> { zipEntry(jar, "manifest.json") }
    }
}
