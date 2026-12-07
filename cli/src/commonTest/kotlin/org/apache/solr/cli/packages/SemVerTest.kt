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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SemVerTest {

    @Test
    fun comparesBySemanticVersionPrecedence() {
        val ordered = listOf("1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta", "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0", "1.2.0", "1.10.0", "2.0.0")
        ordered.zipWithNext().forEach { (a, b) ->
            assertTrue(SemVer.compare(a, b) < 0, "$a < $b")
            assertTrue(SemVer.compare(b, a) > 0, "$b > $a")
        }
        assertEquals(0, SemVer.compare("1.0.0+build.1", "1.0.0+build.2"))
    }

    @Test
    fun aVersionMustHaveThreeNumbers() {
        assertFailsWith<CliktError> { SemVer.compare("1.0", "1.0.0") }
        assertFailsWith<CliktError> { SemVer.compare("one", "1.0.0") }
    }

    @Test
    fun comparatorsAndConjunctions() {
        assertTrue(SemVer.satisfies("9.4.0", ">=8.0.0 <10.0.0"))
        assertFalse(SemVer.satisfies("10.0.0", ">=8.0.0 <10.0.0"))
        assertTrue(SemVer.satisfies("9.4.0", ">= 8 < 10"))
        assertTrue(SemVer.satisfies("8.0.0", ">7"))
        assertFalse(SemVer.satisfies("7.9.0", ">7"))
        assertTrue(SemVer.satisfies("7.9.9", "<=7"))
        assertFalse(SemVer.satisfies("8.0.0", "<=7"))
        assertTrue(SemVer.satisfies("1.2.3", "=1.2.3"))
    }

    @Test
    fun xRangesTildeAndCaret() {
        assertTrue(SemVer.satisfies("10.1.0", "10.x"))
        assertTrue(SemVer.satisfies("10.1.5", "10.1"))
        assertFalse(SemVer.satisfies("10.2.0", "10.1.x"))
        assertTrue(SemVer.satisfies("3.0.0", "*"))
        assertTrue(SemVer.satisfies("1.2.9", "~1.2.3"))
        assertFalse(SemVer.satisfies("1.3.0", "~1.2.3"))
        assertTrue(SemVer.satisfies("1.9.0", "^1.2.3"))
        assertFalse(SemVer.satisfies("2.0.0", "^1.2.3"))
        assertTrue(SemVer.satisfies("0.2.9", "^0.2.3"))
        assertFalse(SemVer.satisfies("0.3.0", "^0.2.3"))
        assertFalse(SemVer.satisfies("0.0.4", "^0.0.3"))
    }

    @Test
    fun hyphenRangesAndAlternatives() {
        assertTrue(SemVer.satisfies("2.3.4", "1.2 - 2.3.4"))
        assertFalse(SemVer.satisfies("2.3.5", "1.2 - 2.3.4"))
        assertTrue(SemVer.satisfies("2.3.9", "1.2.3 - 2.3"))
        assertTrue(SemVer.satisfies("9.0.0", "8.x || 9.x"))
        assertFalse(SemVer.satisfies("10.0.0", "8.x || 9.x"))
    }

    @Test
    fun theTestedVersionsPrereleaseIsIgnored() {
        assertTrue(SemVer.satisfies("10.1.0-SNAPSHOT", ">=10.1.0"))
    }

    @Test
    fun anUnreadableRangeIsAnError() {
        assertFailsWith<CliktError> { SemVer.satisfies("1.0.0", ">=banana") }
    }
}
