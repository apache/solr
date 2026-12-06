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

package org.apache.solr.cli.e2e

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class HarnessTest {

    private val session = CliSession(env = mapOf("SOLR_PID_DIR" to System.getProperty("java.io.tmpdir")), variables = mapOf("SOLR_PORT" to "20000", "TEST_DIR" to "C:\\Program Files\\x"))

    @Test
    fun expandsVariablesInArgumentsAndExpectedText() {
        assertEquals("20000", session.expand("\${SOLR_PORT}"))
        assertEquals("port 20000!", session.expand("port \${SOLR_PORT}!"))
        CliResult(0, "running on port 20000", session::expand).assertContains("port \${SOLR_PORT}")
    }

    @Test
    fun anUnknownVariableFailsImmediately() {
        val failure = assertFailsWith<IllegalArgumentException> { session.run("status --port \${NOPE}") }
        assertTrue("NOPE" in failure.message.orEmpty())
    }

    @Test
    fun tokenizerHandlesQuotesAndEscapesLikeAShellWithoutOne() {
        assertEquals(listOf("a", "b c", "d", "e\\f"), CliSession.tokenize("""a 'b c' "d" e\\f"""))
        assertEquals(listOf("say \"hi\""), CliSession.tokenize("""  "say \"hi\""  """))
        assertEquals(listOf("", "x"), CliSession.tokenize("'' x"))
        assertFailsWith<IllegalArgumentException> { CliSession.tokenize("'open") }
    }

    @Test
    fun expansionKeepsBackslashesOfPathValues() {
        assertEquals("C:\\Program Files\\x", session.expand("\${TEST_DIR}"))
    }

    @Test
    fun outputIsFreeOfColorCodes() {
        assertEquals("red and bold", CliSession.stripAnsi("[38;2;224;108;117mred[39m and [1mbold[0m"))
    }

    @Test
    fun runFailFailsWhenTheCommandSucceeds() {
        val failure = assertFailsWith<IllegalStateException> { session.runFail("status") }
        assertTrue("expected to fail" in failure.message.orEmpty())
    }

    @Test
    fun runFailsWhenTheCommandFails() {
        assertFailsWith<IllegalStateException> { session.run("status --no-such-option") }
        session.runFail("status --no-such-option")
    }

    @Test
    fun portBlocksOfDifferentClassesAreDisjoint() {
        val first = PortBlocks.acquire()
        val second = PortBlocks.acquire()
        try {
            assertNotEquals(first.index, second.index)
            assertTrue(first.allPorts.intersect(second.allPorts.toSet()).isEmpty())
        } finally {
            PortBlocks.release(first)
            PortBlocks.release(second)
        }
    }
}
