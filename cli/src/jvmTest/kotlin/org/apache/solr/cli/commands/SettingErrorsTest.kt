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

import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlinx.coroutines.test.runTest
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices

/** A bad setting ends the command with an `Error:` line and exit code 1, never with a stack trace. */
class SettingErrorsTest {

    private val dir = Files.createTempDirectory("solr-cli-settings")

    @AfterTest
    fun cleanup() {
        dir.toFile().deleteRecursively()
    }

    private suspend fun run(env: Map<String, String>, vararg args: String): Pair<Int, String> {
        val err = StringBuilder()
        val code = runCli(args = args.toList(), env = env, out = {}, err = { err.append(it) }, platform = FakePlatformServices())
        return code to err.toString()
    }

    @Test
    fun anInvalidBooleanIsAnError() = runTest {
        val (code, err) = run(
            mapOf("SOLR_AUTH_BASIC_USER_AS_PASSWORD_ENABLED" to "yes"),
            "auth", "enable", "-u", "name:pw", "-z", "zk1:2181",
        )
        assertEquals(1, code, err)
        assertContains(err, "Error: ")
        assertContains(err, "yes")
        assertFalse("\tat " in err, err)
    }

    @Test
    fun aBrokenConfigFileIsAnError() = runTest {
        val config = dir.resolve("solr.yaml").also { Files.writeString(it, "solr.port: [8983\n") }
        val (code, err) = run(mapOf("SOLR_CONFIG" to config.toString()), "status", "-s", "http://h:8983")
        assertEquals(1, code, err)
        assertContains(err, "Error: ")
        assertFalse("\tat " in err, err)
    }
}
