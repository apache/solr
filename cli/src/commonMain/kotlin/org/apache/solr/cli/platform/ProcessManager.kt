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

/**
 * What to run.
 *
 * @property logFile receives stdout and stderr if set; otherwise output is discarded for detached
 * processes and inherited by the CLI for non-detached ones
 * @property detached the process keeps running when the CLI exits
 */
data class LaunchSpec(
    val command: List<String>,
    val workDir: String,
    val env: Map<String, String>,
    val logFile: String?,
    val detached: Boolean = true,
)

/**
 * What the operating system tells about a process. [arguments] is `null` where the OS does not
 * expose them (for example other users' processes, and Windows).
 */
data class ProcessInfo(
    val pid: Long,
    val command: String?,
    val arguments: List<String>?,
    val startTimeMillis: Long?,
)

/** Whether the executable of this process is `java` or `javaw`. */
fun ProcessInfo.isJavaProcess(): Boolean {
    val executable = command.orEmpty().substringAfterLast('/').substringAfterLast('\\').lowercase().removeSuffix(".exe")
    return executable == "java" || executable == "javaw"
}

/**
 * Whether this is a `java`/`javaw` process whose arguments include each of [required] as a whole
 * argument. Substrings do not match, so `-Djetty.port=8983` never matches `-Djetty.port=89831`.
 */
fun ProcessInfo.isJavaProcessWith(vararg required: String): Boolean {
    val actual = arguments ?: return false
    return isJavaProcess() && required.all { it in actual }
}

/** Starts, inspects and stops operating system processes without going through a shell. */
interface ProcessManager {

    suspend fun isRunning(pid: Long): Boolean

    /** Returns `null` if no such process exists. */
    suspend fun info(pid: Long): ProcessInfo?

    /** Asks the process to end ([force]: kill it). Returns whether the request was delivered. */
    suspend fun terminate(pid: Long, force: Boolean): Boolean

    /**
     * PIDs of running Java processes of the current user that were started with every one of the
     * given [arguments], each compared as a whole argument (see [isJavaProcessWith]).
     */
    suspend fun findJavaProcesses(vararg arguments: String): List<Long>

    /** Starts a process and returns its PID. */
    suspend fun launch(spec: LaunchSpec): Long

    /**
     * Runs a process with the console of the CLI as its own and waits for it to end, returning its
     * exit code. If the calling coroutine is cancelled, for example by Ctrl+C, the process is asked
     * to end first.
     */
    suspend fun runForeground(spec: LaunchSpec): Int
}
