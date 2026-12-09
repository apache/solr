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

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class ProcLimitsParserTest {

    private val sample = """
        Limit                     Soft Limit           Hard Limit           Units
        Max cpu time              unlimited            unlimited            seconds
        Max address space         unlimited            unlimited            bytes
        Max processes             63000                63000                processes
        Max open files            1024                 1048576              files
        Max resident set          4096                 unlimited            bytes
    """.trimIndent()

    @Test
    fun parsesSoftLimitsAndMapsUnlimitedToNegative() {
        val limits = parseProcLimits(sample)
        assertEquals(1024L, limits.openFiles)
        assertEquals(63000L, limits.maxProcesses)
        assertEquals(-1L, limits.virtualMemory)
        assertEquals(4096L, limits.maxMemory)
    }

    @Test
    fun missingLinesAreUnlimited() {
        val limits = parseProcLimits("Limit Soft Hard Units\n")
        assertEquals(-1L, limits.openFiles)
    }

    @Test
    fun parsesUlimitOutputWithMemoryInBytes() {
        val limits = parseUlimitOutput("1048576\n2666\nunlimited\n4\n")
        assertEquals(1048576L, limits.openFiles)
        assertEquals(2666L, limits.maxProcesses)
        assertEquals(-1L, limits.virtualMemory)
        assertEquals(4096L, limits.maxMemory)
    }

    @Test
    fun incompleteUlimitOutputIsRefused() {
        assertFailsWith<IllegalArgumentException> { parseUlimitOutput("1024\n") }
    }
}
