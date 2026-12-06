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

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.test.runTest
import org.apache.solr.cli.testing.FakeProcessManager

class InstanceStopperTest {

    private val processes = FakeProcessManager().apply { solr(10, 8983) }

    private class FakeSignal(val onSend: suspend () -> Boolean) : StopSignal() {
        val sent = mutableListOf<Triple<Int, String, String>>()
        override suspend fun send(port: Int, key: String, host: String): Boolean {
            sent += Triple(port, key, host)
            return onSend()
        }
    }

    private fun stopper(signal: StopSignal) = InstanceStopper(processes, signal)

    @Test
    fun stopsGracefullyThroughTheStopPortAndNeverTerminates() = runTest {
        val signal = FakeSignal { processes.processes.remove(10); true }
        val result = stopper(signal).stop(10, stopPort = 7983, stopKey = "k", wait = 30.seconds)
        assertEquals(StopResult.Graceful, result)
        assertEquals(listOf(Triple(7983, "k", "127.0.0.1")), signal.sent)
        assertEquals(emptyList(), processes.terminated)
    }

    @Test
    fun terminatesWhenTheGracefulStopDoesNotEndTheProcessInTime() = runTest {
        val signal = FakeSignal { true }
        val result = stopper(signal).stop(10, 7983, "k", wait = 5.seconds)
        assertEquals(StopResult.Terminated, result)
        assertEquals(listOf(10L to false), processes.terminated)
    }

    @Test
    fun killsWhenTerminateIsIgnored() = runTest {
        processes.terminateEndsProcess = { _, force -> force }
        val result = stopper(FakeSignal { true }).stop(10, 7983, "k", wait = 5.seconds)
        assertEquals(StopResult.Killed, result)
        assertEquals(listOf(10L to false, 10L to true), processes.terminated)
    }

    @Test
    fun failsWhenEvenKillDoesNotEndTheProcess() = runTest {
        processes.terminateEndsProcess = { _, _ -> false }
        val result = stopper(FakeSignal { true }).stop(10, 7983, "k", wait = 5.seconds)
        assertEquals(StopResult.Failed, result)
        assertEquals(listOf(10L to false, 10L to true), processes.terminated)
    }

    @Test
    fun terminatesAtOnceWhenTheStopPortCannotBeReached() = runTest {
        val result = stopper(FakeSignal { false }).stop(10, 7983, "k", wait = 180.seconds)
        assertEquals(StopResult.Terminated, result)
        assertTrue(testScheduler.currentTime < 30_000, "must not wait for a stop that was never delivered")
    }

    @Test
    fun anAlreadyStoppedProcessIsReportedAsSuch() = runTest {
        processes.processes.clear()
        val signal = FakeSignal { true }
        assertEquals(StopResult.NotRunning, stopper(signal).stop(10, 7983, "k", wait = 5.seconds))
        assertEquals(emptyList(), signal.sent)
    }
}
