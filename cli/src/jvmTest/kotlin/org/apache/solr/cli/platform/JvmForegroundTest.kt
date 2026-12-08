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

import java.io.File
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking

/** Main class of the child process of [JvmForegroundTest]. */
object SleepForever {
    @JvmStatic
    fun main(args: Array<String>) {
        File(args[0]).writeText(ProcessHandle.current().pid().toString())
        Thread.sleep(Long.MAX_VALUE)
    }
}

class JvmForegroundTest {

    private val java = File(System.getProperty("java.home"), "bin/java").path

    private fun spec(marker: String, vararg extra: String) = LaunchSpec(
        command = listOf(java, "-Dsolr.test.marker=$marker", "-cp", System.getProperty("java.class.path")) + extra,
        workDir = System.getProperty("java.io.tmpdir"),
        env = emptyMap(),
        logFile = null,
        detached = false,
    )

    @Test
    fun runForegroundReturnsTheExitCodeOfTheProcess() = runBlocking {
        val marker = UUID.randomUUID().toString()
        val code = JvmProcessManager().runForeground(
            spec(marker, "org.apache.solr.cli.platform.ExitWith", "7"),
        )
        assertEquals(7, code)
    }

    @Test
    fun foregroundForwardsInterruptToChild() = runBlocking {
        val marker = UUID.randomUUID().toString()
        val pidFile = File.createTempFile("solr-cli-child", ".pid").also { it.delete() }
        val job = launch(Dispatchers.IO) {
            JvmProcessManager().runForeground(
                spec(marker, "org.apache.solr.cli.platform.SleepForever", pidFile.path),
            )
        }
        repeat(100) { if (!pidFile.exists()) delay(100) }
        val running = ProcessHandle.of(pidFile.readText().trim().toLong()).orElseThrow()
        assertTrue(running.isAlive)

        job.cancelAndJoin()

        assertFalse(running.onExit().get().isAlive)
        pidFile.delete()
        Unit
    }

    @Test
    fun javaMajorVersionIsReadFromTheFirstLineOfJavaVersion() {
        assertEquals(21, parseJavaMajorVersion("""openjdk version "21.0.5" 2024-10-15 LTS"""))
        assertEquals(17, parseJavaMajorVersion("""openjdk version "17" 2021-09-14"""))
        assertEquals(8, parseJavaMajorVersion("""java version "1.8.0_292""""))
        assertNull(parseJavaMajorVersion("not java"))
        assertNull(parseJavaMajorVersion(null))
    }

    @Test
    fun javaMajorVersionSkipsTheLinesBeforeTheVersion() {
        val output = listOf(
            """Picked up JAVA_TOOL_OPTIONS: -Dfile.encoding="8" -Xss"2m"""",
            "OpenJDK 64-Bit Server VM warning: Options -Xverify:none and -noverify were deprecated in JDK 13",
            """openjdk version "21.0.5" 2024-10-15 LTS""",
            """OpenJDK Runtime Environment (build 21.0.5+11-LTS)""",
        ).joinToString("\n")
        assertEquals(21, parseJavaMajorVersion(output))
        assertNull(parseJavaMajorVersion("""Picked up _JAVA_OPTIONS: -Dsome.version="17""""))
    }

    @Test
    fun javaMajorVersionOfTheRunningJavaIsKnown() = runBlocking {
        val version = JvmPlatformServices.javaMajorVersion(java)
        assertTrue((version ?: 0) >= 21, "got $version")
        assertNull(JvmPlatformServices.javaMajorVersion("/no/such/java"))
    }
}

/** Main class of a child process that ends with the given exit code. */
object ExitWith {
    @JvmStatic
    fun main(args: Array<String>) {
        System.exit(args[0].toInt())
    }
}
