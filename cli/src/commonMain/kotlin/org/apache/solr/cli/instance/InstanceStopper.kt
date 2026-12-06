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

package org.apache.solr.cli.instance

import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.delay
import org.apache.solr.cli.platform.ProcessManager

/** How [InstanceStopper.stop] ended. */
internal enum class StopResult { NotRunning, Graceful, Terminated, Killed, Failed }

/**
 * Stops a Solr process in escalating steps: ask it through the stop port and wait, then ask the
 * operating system to terminate it, then kill it.
 */
internal class InstanceStopper(
    private val processes: ProcessManager,
    private val signal: StopSignal,
    private val pollInterval: Duration = 500.milliseconds,
    private val terminateWait: Duration = 10.seconds,
) {

    suspend fun stop(
        pid: Long,
        stopPort: Int,
        stopKey: String,
        wait: Duration,
        host: String = "127.0.0.1",
    ): StopResult {
        if (!processes.isRunning(pid)) return StopResult.NotRunning
        if (signal.send(stopPort, stopKey, host) && awaitExit(pid, wait)) return StopResult.Graceful
        processes.terminate(pid, force = false)
        if (awaitExit(pid, terminateWait)) return StopResult.Terminated
        processes.terminate(pid, force = true)
        return if (awaitExit(pid, terminateWait)) StopResult.Killed else StopResult.Failed
    }

    private suspend fun awaitExit(pid: Long, timeout: Duration): Boolean {
        var waited = Duration.ZERO
        while (processes.isRunning(pid)) {
            if (waited >= timeout) return false
            delay(pollInterval)
            waited += pollInterval
        }
        return true
    }
}
