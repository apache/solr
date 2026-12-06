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

package org.apache.solr.cli

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals

/** Keeps the structural promises of the design: no shells, no OS checks outside platform code. */
class ArchitectureTest {

    private val mainSources: List<File> by lazy {
        val root = generateSequence(File("").absoluteFile) { it.parentFile }
            .first { File(it, "settings.gradle.kts").exists() && File(it, "src").isDirectory }
        File(root, "src").listFiles { f -> f.isDirectory && f.name.endsWith("Main") }.orEmpty()
            .flatMap { it.walkTopDown().filter { f -> f.extension == "kt" }.toList() }
    }

    private fun offenders(vararg needles: String, allowPlatform: Boolean = false): List<String> =
        mainSources
            .filter { !allowPlatform || !it.path.replace('\\', '/').contains("/platform/") }
            .flatMap { file ->
                file.readLines().mapIndexedNotNull { i, line ->
                    val code = line.substringBefore("//")
                    if (needles.any { it in code }) "${file.name}:${i + 1}: ${line.trim()}" else null
                }
            }

    @Test
    fun noShellOuts() {
        val forbidden = arrayOf(
            "\"bash\"", "\"sh\"", "\"cmd\"", "\"/c\"", "taskkill", "\"kill\"", "whoami",
            "\"id\", \"-u\"", "powershell", "wmic", "\"which\"", "\"where\"", "\"ps\"",
        )
        assertEquals(emptyList(), offenders(*forbidden))
    }

    @Test
    fun osChecksStayInsidePlatformPackage() {
        assertEquals(
            emptyList(),
            offenders("os.name", "OperatingSystem.current", "isWindows", allowPlatform = true),
        )
    }
}
