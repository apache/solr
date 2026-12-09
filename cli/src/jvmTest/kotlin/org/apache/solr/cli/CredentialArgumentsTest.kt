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

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.apache.solr.cli.testing.FakePlatformServices

class CredentialArgumentsTest {

    private val platform = FakePlatformServices().apply { interactive = true }
    private val warnings = StringBuilder()

    private fun complete(vararg args: String) = credentialArguments(args.toList(), platform) { warnings.append(it) }

    @Test
    fun aUsernameAloneAsksForThePassword() {
        platform.passwords += listOf("pw1", "pw2")
        assertEquals(listOf("status", "-u", "alice:pw1"), complete("status", "-u", "alice"))
        assertEquals(listOf("api", "--credentials=bob:pw2", "-s", "x"), complete("api", "--credentials=bob", "-s", "x"))
        assertEquals("", warnings.toString())
    }

    @Test
    fun aPasswordOnTheCommandLineIsWarnedAbout() {
        assertEquals(listOf("status", "--credentials", "alice:pw"), complete("status", "--credentials", "alice:pw"))
        assertTrue("other users of this machine can see a password" in warnings)
    }

    @Test
    fun scriptsAreNeitherAskedNorWarned() {
        platform.interactive = false
        assertEquals(listOf("status", "-u", "alice"), complete("status", "-u", "alice"))
        assertEquals(listOf("status", "-u", "alice:pw"), complete("status", "-u", "alice:pw"))
        assertEquals("", warnings.toString())
    }
}
