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
import java.nio.file.Files
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking

/**
 * Main class of the CLI stand-in of [ForegroundShutdownTest]: it runs [SleepForever] in the
 * foreground and, once that is up, ends its JVM as a SIGTERM or Ctrl+C would, through the shutdown.
 */
object ExitWhileInForeground {
    @JvmStatic
    fun main(args: Array<String>) {
        val pidFile = File(args[0])
        val java = ProcessHandle.current().info().command().get()
        val spec = LaunchSpec(
            command = listOf(java, "-cp", System.getProperty("java.class.path"), SleepForever::class.java.name, pidFile.path),
            workDir = pidFile.parent,
            env = emptyMap(),
            logFile = null,
            detached = false,
        )
        Thread { runBlocking { JvmProcessManager().runForeground(spec) } }.apply { isDaemon = true }.start()
        while (pidFile.length() == 0L) Thread.sleep(50)
        exitProcess(0)
    }
}

class ForegroundShutdownTest {

    @Test
    fun solrInTheForegroundStopsWhenTheCliIsStopped() {
        val dir = Files.createTempDirectory("solr-cli-foreground").toFile()
        val pidFile = File(dir, "child.pid")
        val java = ProcessHandle.current().info().command().get()
        val cli = ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), ExitWhileInForeground::class.java.name, pidFile.path)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.DISCARD)
            .start()
        var child: ProcessHandle? = null
        try {
            assertTrue(cli.waitFor(60, TimeUnit.SECONDS), "the CLI stand-in did not exit")
            child = ProcessHandle.of(pidFile.readText().trim().toLong()).orElse(null)
            child?.onExit()?.get(30, TimeUnit.SECONDS)
            assertFalse(child?.isAlive ?: false, "the child outlived the CLI")
        } catch (e: java.util.concurrent.TimeoutException) {
            throw AssertionError("the child outlived the CLI", e)
        } finally {
            cli.destroyForcibly()
            child?.destroyForcibly()
            dir.deleteRecursively()
        }
    }
}
