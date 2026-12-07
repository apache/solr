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
import kotlin.test.assertTrue
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

class SolrCommandTest {

    private fun solr(vararg args: String): Pair<Int, String> = runBlocking {
        val output = StringBuilder()
        val code = runCli(
            args = args.toList(),
            env = emptyMap(),
            out = { output.append(it) },
            err = { output.append(it) },
            platform = FakePlatformServices(),
        )
        code to output.toString()
    }

    @Test
    fun withoutArgumentsTheHelpIsPrintedAndTheExitCodeIsOne() {
        val (code, output) = solr()
        assertEquals(1, code, output)
        assertContains(output, "Usage: solr")
    }

    @Test
    fun helpListsEveryCommandGroup() {
        val (code, output) = solr("--help")
        assertEquals(0, code, output)
        val commands = output.substringAfter("Commands:").substringBefore("\n\n").lines().filter { it.isNotBlank() }
        val names = commands.filter { it.startsWith("  ") && !it.startsWith("    ") }.map { it.trim().substringBefore(' ') }
        assertEquals(
            listOf(
                "version", "start", "restart", "stop", "healthcheck", "status", "api", "create", "delete",
                "config", "zk", "snapshot", "assert", "export", "post", "postlogs", "stream", "package", "auth",
            ),
            names,
        )
        commands.filter { it.startsWith("  ") && !it.startsWith("    ") }.forEach { line ->
            assertTrue(line.trim().contains(' '), "no description for command: ${line.trim()}")
        }
    }
}
