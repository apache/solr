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

import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.io.TempDir
import kotlinx.io.files.Path as IoPath

class DeleteRecursivelyTest {

    @TempDir
    lateinit var tmp: Path

    /** A symbolic link, or on Windows, where those need a privilege, a directory junction. */
    private fun link(link: Path, target: Path): Boolean = try {
        if (System.getProperty("os.name").startsWith("Windows")) {
            ProcessBuilder("cmd", "/c", "mklink", "/J", link.toString(), target.toString())
                .redirectErrorStream(true).start().also { it.inputStream.readAllBytes() }.waitFor() == 0
        } else {
            Files.createSymbolicLink(link, target)
            true
        }
    } catch (e: IOException) {
        false
    }

    @Test
    fun aLinkIsRemovedButNotWhatItPointsTo() {
        val target = Files.createDirectories(tmp.resolve("elsewhere"))
        val kept = Files.writeString(target.resolve("keep.txt"), "keep me")
        val home = Files.createDirectories(tmp.resolve("home"))
        assumeTrue(link(home.resolve("node1"), target), "no link could be created")

        deleteRecursively(IoPath(home.toString()))

        assertFalse(Files.exists(home))
        assertTrue(Files.exists(kept), "the link's target survives")
    }
}
