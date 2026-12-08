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

package org.apache.solr.cli.commands

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlinx.coroutines.test.runTest
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.testing.FakeServiceHost

/** Exit codes of help and of an incomplete command, as SOLR-18649 and SOLR-18654 set them. */
class HelpExitCodeTest {

    private val platform = FakePlatformServices().apply { serviceHost = FakeServiceHost() }

    private suspend fun run(vararg args: String): Pair<Int, String> {
        val text = StringBuilder()
        val code = runCli(args = args.toList(), env = emptyMap(), out = { text.append(it) }, err = { text.append(it) }, platform = platform)
        return code to text.toString()
    }

    @Test
    fun helpExitsZero() = runTest {
        for (option in listOf("-h", "--help")) {
            val (code, text) = run(option)
            assertEquals(0, code, "solr $option")
            assertContains(text, "Usage: solr")
        }
    }

    @Test
    fun noCommandPrintsTheHelpAndExitsTwo() = runTest {
        val (code, text) = run()
        assertEquals(2, code)
        assertContains(text, "Usage: solr")
    }

    @Test
    fun aGroupWithoutSubcommandPrintsItsHelpAndExitsTwo() = runTest {
        for (group in listOf("zk", "snapshot", "package", "auth", "service")) {
            val (code, text) = run(group)
            assertEquals(2, code, "solr $group")
            assertContains(text, "Usage: solr $group")
        }
    }

    @Test
    fun aGroupsHelpExitsZero() = runTest {
        for (group in listOf("zk", "snapshot", "package", "auth", "service")) {
            assertEquals(0, run(group, "--help").first, "solr $group --help")
        }
    }
}
