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
    fun commonMainHasNoJvmApis() {
        val root = generateSequence(File("").absoluteFile) { it.parentFile }
            .first { File(it, "settings.gradle.kts").exists() && File(it, "src").isDirectory }
        val offenders = File(root, "src/commonMain").walkTopDown()
            .filter { it.extension == "kt" }
            .flatMap { file ->
                file.readLines().mapIndexedNotNull { i, line ->
                    val jvmApi = Regex("""^import (java|javax|kotlin\.io\.path|kotlin\.jvm|kotlin\.system|com\.sun)\.|System\.(getenv|getProperty|exit)""")
                    if (jvmApi.containsMatchIn(line.trim())) "${file.name}:${i + 1}: ${line.trim()}" else null
                }
            }.toList()
        assertEquals(emptyList(), offenders)
    }

    /**
     * commonMain is compiled together with jvmMain in a single-target build, so the compiler does
     * not notice common code that uses declarations of jvmMain. Detect them by name.
     */
    @Test
    fun commonMainDoesNotUseJvmMainDeclarations() {
        val root = generateSequence(File("").absoluteFile) { it.parentFile }
            .first { File(it, "settings.gradle.kts").exists() && File(it, "src").isDirectory }
        fun sources(set: String) = File(root, "src/$set").walkTopDown().filter { it.extension == "kt" }.toList()
        val declaration = Regex("""^(?:[a-z ]*)(?:class|object|interface|typealias|fun(?:\s+<[^>]*>)?(?:\s+[\w.<>?]+\.)?|val|var)\s+(\w+)""")
        fun pkg(file: File) = file.readLines().first { it.startsWith("package ") }.removePrefix("package ").trim()
        val jvmDeclarations: Map<String, Set<String>> = sources("jvmMain")
            .groupBy({ pkg(it) }) { file ->
                file.readLines()
                    .filterNot { Regex("""^\s*(?:[a-z]+\s+)*actual\s""").containsMatchIn(it) }
                    .mapNotNull { declaration.find(it)?.groupValues?.get(1) }
            }.mapValues { (_, lists) -> lists.flatten().toSet() }
        val offenders = sources("commonMain").flatMap { file ->
            val text = file.readText()
            val code = text.lines().filterNot { it.trimStart().startsWith("import ") || it.trimStart().startsWith("package ") }.joinToString("\n")
            val imports = text.lines().filter { it.startsWith("import ") }.map { it.removePrefix("import ").trim() }
            val importedFromJvm = imports.filter { import ->
                val name = import.substringAfterLast('.')
                jvmDeclarations[import.substringBeforeLast('.')]?.contains(name) == true
            }
            val samePackage = jvmDeclarations[pkg(file)].orEmpty()
                .filter { name -> Regex("\b" + name + "\b").containsMatchIn(code) }
                .filter { name -> imports.none { it.endsWith(".$name") } }
            (importedFromJvm + samePackage).map { "${file.name} uses jvmMain declaration $it" }
        }
        assertEquals(emptyList(), offenders)
    }

    @Test
    fun osChecksStayInsidePlatformPackage() {
        assertEquals(
            emptyList(),
            offenders("os.name", "OperatingSystem.current", "isWindows", allowPlatform = true),
        )
    }
}
